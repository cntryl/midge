use super::range::{lookup_range_index, read_range_header, write_range_index_file, RangeHeader};
use super::{
    consider_lookup, op_heap_bytes, op_primary_key_bytes, IntentLookup, OrdinalOp, SpillDiskBudget,
    SpillDiskCharge, SpillReaderCache, SpillRoot, SpillRun, TransactionMemoryPool, TransactionOp,
    MAX_FRAME_BYTES, RUN_HEADER_LEN, RUN_MAGIC, RUN_VERSION, SPARSE_INDEX_STRIDE,
};
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::stream::{FileReader, FileWriter};
use cntryl_midge_core::io::{File, Fs, FsError, FsPath, OpenMode, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

/// Read-ahead window for one open spill file.
///
/// Runs are read as long chains of small CRC frames, so an unbuffered handle
/// costs several syscalls per field. The window stays small because the reader
/// cache bounds how many runs can retain handles at once.
const RUN_READ_BUFFER_BYTES: usize = 16 * 1024;
const SPARSE_SLOT_BYTES: usize = 20;
const ORDINAL_FRAME_BYTES: u64 = 24;

fn spill_frame_limit(ops: &[OrdinalOp]) -> MidgeResult<usize> {
    // Range-tree nodes may repeat an end key from another operation. Twice
    // the largest operation body covers that duplication and every index
    // frame; fixed framing fits the additional 64 bytes.
    ops.iter()
        .map(|entry| op_heap_bytes(&entry.op))
        .max()
        .unwrap_or(0)
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(64))
        .map(|bytes| bytes.min(MAX_FRAME_BYTES))
        .ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "transaction spill decode bound overflow".into(),
            )
        })
}

#[cfg(test)]
thread_local! {
    static RUN_FILE_TRACKER: std::cell::RefCell<Option<Arc<RunFileTracker>>> = const {
        std::cell::RefCell::new(None)
    };
    static SPARSE_INDEX_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static SPARSE_INDEX_FRAME_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[derive(Debug, Default)]
struct RunFileTracker {
    live: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl RunFileTracker {
    fn opened(&self) {
        let live = self.live.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
        self.peak
            .fetch_max(live, std::sync::atomic::Ordering::AcqRel);
    }

    fn closed(&self) {
        let previous = self.live.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        debug_assert!(previous > 0, "spill file handle accounting underflow");
    }
}

#[cfg(test)]
pub(super) fn reset_peak_run_files() {
    RUN_FILE_TRACKER.with(|tracker| {
        *tracker.borrow_mut() = Some(Arc::new(RunFileTracker::default()));
    });
}

#[cfg(test)]
pub(super) fn peak_run_files() -> usize {
    RUN_FILE_TRACKER.with(|tracker| {
        tracker.borrow().as_ref().map_or(0, |tracker| {
            tracker.peak.load(std::sync::atomic::Ordering::Acquire)
        })
    })
}

#[cfg(test)]
pub(super) fn reset_sparse_index_decodes() {
    SPARSE_INDEX_DECODES.with(|decodes| decodes.set(0));
}

#[cfg(test)]
pub(super) fn sparse_index_decodes() -> usize {
    SPARSE_INDEX_DECODES.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn take_sparse_index_frame_reads() -> usize {
    SPARSE_INDEX_FRAME_READS.with(|reads| reads.replace(0))
}

/// Buffered, position-tracking reader over one immutable spill file.
///
/// Every read path used to seek by absolute offset and then ask the kernel for
/// the resulting position. Tracking the offset here keeps `BufReader`'s window
/// intact across frames and removes an `lseek` per field.
#[derive(Debug)]
pub(super) struct RunFile {
    reader: BufReader<FileReader<Box<dyn File>>>,
    position: u64,
    decode_budget: Option<ResourceBudget>,
    frame_limit: usize,
    _read_buffer: Option<ResourceReservation>,
    #[cfg(test)]
    tracker: Option<Arc<RunFileTracker>>,
}

/// Classify a failure on a spill file the write set itself owns, never as a
/// caller's mistake: a run that vanished lost intents the transaction still
/// needs, and a name collision is an engine fault.
fn spill_file_error(error: FsError) -> MidgeError {
    match error {
        FsError::NotFound(path) => {
            MidgeError::Corruption(format!("transaction spill run is missing: {path}"))
        }
        FsError::AlreadyExists(path) => {
            MidgeError::Internal(format!("transaction spill file already exists: {path}"))
        }
        error => error.into_midge(),
    }
}

impl RunFile {
    #[cfg(test)]
    pub(super) fn open(root: &dyn Fs, path: &FsPath) -> MidgeResult<Self> {
        Self::open_bounded(root, path, None, MAX_FRAME_BYTES)
    }

    pub(super) fn open_bounded(
        root: &dyn Fs,
        path: &FsPath,
        budget: Option<&ResourceBudget>,
        frame_limit: usize,
    ) -> MidgeResult<Self> {
        Self::open_with_budgets(root, path, budget, budget, frame_limit)
    }

    fn open_with_budgets(
        root: &dyn Fs,
        path: &FsPath,
        decode_budget: Option<&ResourceBudget>,
        file_budget: Option<&ResourceBudget>,
        frame_limit: usize,
    ) -> MidgeResult<Self> {
        let read_buffer = file_budget
            .map(|budget| budget.reserve(RUN_READ_BUFFER_BYTES, "spill reader and buffer"))
            .transpose()?;
        let file = cntryl_midge_core::io::open_persistent_handle(
            root,
            path,
            OpenOptions {
                mode: OpenMode::ReadOnly,
                create: false,
                create_new: false,
                truncate: false,
            },
        )
        .map_err(spill_file_error)?;
        let file = FileReader::new(file)?;
        #[cfg(test)]
        let tracker = RUN_FILE_TRACKER.with(|tracker| tracker.borrow().clone());
        #[cfg(test)]
        if let Some(tracker) = &tracker {
            tracker.opened();
        }
        Ok(Self {
            reader: BufReader::with_capacity(RUN_READ_BUFFER_BYTES, file),
            position: 0,
            decode_budget: decode_budget.cloned(),
            frame_limit,
            _read_buffer: read_buffer,
            #[cfg(test)]
            tracker,
        })
    }

    pub(super) fn seek_to(&mut self, offset: u64) -> MidgeResult<()> {
        if offset == self.position {
            return Ok(());
        }
        // A relative seek keeps buffered bytes when the target is still inside
        // the window, which is the common case while walking one sparse chunk.
        match (i64::try_from(offset), i64::try_from(self.position)) {
            (Ok(target), Ok(current)) if target.checked_sub(current).is_some() => {
                self.reader.seek_relative(target - current)?;
            }
            _ => {
                self.reader.seek(SeekFrom::Start(offset))?;
            }
        }
        self.position = offset;
        Ok(())
    }

    #[must_use]
    pub(super) fn position(&self) -> u64 {
        self.position
    }

    fn len(&self) -> u64 {
        self.reader.get_ref().len()
    }
}

#[cfg(test)]
impl Drop for RunFile {
    fn drop(&mut self) {
        if let Some(tracker) = &self.tracker {
            tracker.closed();
        }
    }
}

impl Read for RunFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.reader.read(buf)?;
        self.position = self
            .position
            .saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
        Ok(read)
    }
}

/// One run's open handles plus its decoded sparse index.
///
/// Point lookups used to reopen both files and re-walk the whole sparse index
/// for every key. The reader keeps the handles open for the life of the run and
/// binary-searches an in-memory index whose bytes are charged to the pool.
#[derive(Debug)]
pub(super) struct RunReader {
    data: RunFile,
    range: RunFile,
    header: RunHeader,
    range_header: RangeHeader,
    sparse: Option<Vec<(Bytes, u64)>>,
    _sparse_charge: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
}

impl RunReader {
    pub(super) fn range_header(&self) -> RangeHeader {
        self.range_header
    }

    pub(super) fn open(run: &SpillRun) -> MidgeResult<Self> {
        Self::open_bounded(run, None)
    }

    pub(super) fn open_bounded(
        run: &SpillRun,
        budget: Option<&ResourceBudget>,
    ) -> MidgeResult<Self> {
        let file_budget = Some(budget.unwrap_or(&run.pool.spill_memory));
        let mut data = RunFile::open_with_budgets(
            &*run.root,
            &run.path,
            budget,
            file_budget,
            run.frame_limit,
        )?;
        let header = read_header(&mut data)?;
        if header.record_count != run.record_count {
            return Err(MidgeError::Corruption(
                "transaction spill record count changed".to_string(),
            ));
        }
        let mut range = RunFile::open_with_budgets(
            &*run.root,
            &run.range_path,
            budget,
            file_budget,
            run.frame_limit,
        )?;
        let range_header = read_range_header(&mut range)?;
        if range_header.node_count() != run.range_count {
            return Err(MidgeError::Corruption(
                "transaction spill range count changed".into(),
            ));
        }
        let charge = sparse_charge_upper_bound(&header)?;
        let sparse_charge = if budget.is_none() {
            run.pool
                .reserve(charge, "transaction spill sparse index")
                .ok()
        } else {
            None
        };
        let sparse = sparse_charge
            .as_ref()
            .map(|_| read_sparse_entries(&mut data, &header))
            .transpose()?;
        Ok(Self {
            data,
            range,
            header,
            range_header,
            sparse,
            _sparse_charge: sparse_charge,
        })
    }

    pub(super) fn header(&self) -> RunHeader {
        self.header
    }

    pub(super) fn sparse_start(&mut self, target: Option<&[u8]>) -> MidgeResult<u64> {
        if let Some(entries) = &self.sparse {
            return Ok(sparse_start_in(entries, target));
        }
        sparse_start_for_key(&mut self.data, &self.header, target)
    }
}

fn sparse_charge_upper_bound(header: &RunHeader) -> MidgeResult<usize> {
    let encoded_bytes = header
        .sparse_directory_offset
        .checked_sub(header.sparse_index_offset)
        .ok_or_else(|| {
            MidgeError::Corruption(
                "transaction spill sparse index starts beyond end of file".to_string(),
            )
        })?;
    let encoded_bytes = u64_to_usize(encoded_bytes)?;
    let slots = header
        .sparse_count
        .checked_mul(size_of::<(Bytes, u64)>())
        .ok_or_else(|| {
            MidgeError::Corruption(
                "transaction spill sparse index reservation overflow".to_string(),
            )
        })?;
    slots.checked_add(encoded_bytes).ok_or_else(|| {
        MidgeError::Corruption("transaction spill sparse index reservation overflow".to_string())
    })
}

/// Offset of the last indexed record whose key is strictly below `target`.
///
/// Runs are key-sorted, so every record for the target lies at or after that
/// offset however many index strides the target's own records span.
fn sparse_start_in(entries: &[(Bytes, u64)], target: Option<&[u8]>) -> u64 {
    let Some(target) = target else {
        return RUN_HEADER_LEN as u64;
    };
    let index = entries.partition_point(|(key, _)| key.as_ref() < target);
    if index == 0 {
        RUN_HEADER_LEN as u64
    } else {
        entries[index - 1].1
    }
}

#[cfg(test)]
pub(super) fn write_run(
    root: &SpillRoot,
    txn_id: u64,
    run_number: usize,
    ops: &mut [OrdinalOp],
) -> MidgeResult<SpillRun> {
    write_run_with_budget(
        root,
        txn_id,
        run_number,
        ops,
        None,
        &Arc::new(TransactionMemoryPool::new(usize::MAX)),
    )
}

#[cfg(test)]
pub(super) fn write_run_with_budget(
    root: &SpillRoot,
    txn_id: u64,
    run_number: usize,
    ops: &mut [OrdinalOp],
    budget: Option<&SpillDiskBudget>,
    pool: &Arc<TransactionMemoryPool>,
) -> MidgeResult<SpillRun> {
    write_run_with_reader_cache(
        root,
        txn_id,
        run_number,
        ops,
        budget,
        pool,
        &Arc::new(SpillReaderCache::default()),
    )
}

pub(super) fn write_run_with_reader_cache(
    root: &SpillRoot,
    txn_id: u64,
    run_number: usize,
    ops: &mut [OrdinalOp],
    budget: Option<&SpillDiskBudget>,
    pool: &Arc<TransactionMemoryPool>,
    reader_cache: &Arc<SpillReaderCache>,
) -> MidgeResult<SpillRun> {
    let name = format!("{txn_id:016x}-{run_number:08x}");
    let path = super::spill_path(&format!("{name}.run"));
    let temp_path = super::spill_path(&format!("{name}.run.tmp"));
    let range_path = super::spill_path(&format!("{name}.ranges"));
    let range_temp_path = super::spill_path(&format!("{name}.ranges.tmp"));
    let max_key_bytes = ops
        .iter()
        .map(|op| op.primary_key().len())
        .max()
        .unwrap_or(0);
    let descriptor_bytes = (2 * size_of::<SpillRun>())
        .saturating_add(2 * size_of::<super::OwnedSpillPaths>())
        .saturating_add(range_temp_path.0.len().saturating_mul(8))
        .saturating_add(max_key_bytes.saturating_mul(2));
    let descriptor_charge = pool
        .spill_memory
        .reserve(descriptor_bytes, "transaction spill run ownership")?;
    let frame_limit = spill_frame_limit(ops)?;
    let budget = budget.unwrap_or(&pool.local_disk);
    let bytes = spill_size_bound(ops)?;
    budget.admit(bytes)?;
    let disk_charge = SpillDiskCharge {
        budget: budget.clone(),
        bytes,
        root: root.clone(),
        owned_paths: super::OwnedSpillPaths::default(),
    };
    let owned_paths = &disk_charge.owned_paths;
    root.create_dir_all(&FsPath::new(super::SPILL_DIR))
        .map_err(FsError::into_midge)?;
    let result: MidgeResult<()> = (|| {
        write_run_file(&**root, &temp_path, ops, owned_paths)?;
        write_range_index_file(&**root, &range_temp_path, ops, owned_paths)?;

        // Reserve the final names with create_new before replacement renames.
        // A collision must never let rename_atomic replace another run.
        let range_reservation = create_spill_file(&**root, &range_path)?;
        drop(range_reservation);
        owned_paths.track(&range_path);
        let run_reservation = create_spill_file(&**root, &path)?;
        drop(run_reservation);
        owned_paths.track(&path);

        root.rename_atomic(&range_temp_path, &range_path)
            .map_err(FsError::into_midge)?;
        owned_paths.forget(&range_temp_path);
        root.rename_atomic(&temp_path, &path)
            .map_err(FsError::into_midge)?;
        owned_paths.forget(&temp_path);
        // Spill files are private pre-commit scratch. WAL commit is their
        // durability boundary, so no parent-directory fsync is required.
        Ok(())
    })();
    result?;
    Ok(SpillRun {
        root: root.clone(),
        path,
        range_path,
        record_count: ops.len(),
        max_key_bytes: ops
            .iter()
            .map(|entry| op_primary_key_bytes(&entry.op).len())
            .max()
            .unwrap_or(0),
        max_operation_bytes: ops
            .iter()
            .map(|entry| op_heap_bytes(&entry.op))
            .max()
            .unwrap_or(0),
        frame_limit,
        key_bounds: ops.first().zip(ops.last()).map(|(first, last)| {
            (
                op_primary_key_bytes(&first.op),
                op_primary_key_bytes(&last.op),
            )
        }),
        range_count: ops
            .iter()
            .filter(|entry| matches!(entry.op, TransactionOp::DeleteRange { .. }))
            .count(),
        pool: Arc::clone(pool),
        reader_cache: Arc::clone(reader_cache),
        _descriptor_charge: descriptor_charge,
        _disk_charge: disk_charge,
    })
}

fn spill_size_bound(ops: &[OrdinalOp]) -> MidgeResult<u64> {
    let largest_range_end = ops
        .iter()
        .filter_map(|entry| match &entry.op {
            TransactionOp::DeleteRange { end_key, .. } => Some(end_key.len()),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    let mut bytes = usize_to_u64(RUN_HEADER_LEN + super::RANGE_HEADER_LEN)?;
    for entry in ops {
        // Data frame, ordinal frame, and a sparse frame for every entry
        // conservatively cover any key ordering selected by run sorting.
        let mut fields = [
            82 + SPARSE_SLOT_BYTES,
            op_heap_bytes(&entry.op),
            entry.primary_key().len(),
            0,
            0,
            0,
            0,
        ];
        if let TransactionOp::DeleteRange {
            start_key, end_key, ..
        } = &entry.op
        {
            // Each tree node can inherit the largest endpoint from another
            // range. Charge that bound as well as its own keys and table slot.
            fields[3..].copy_from_slice(&[80, start_key.len(), end_key.len(), largest_range_end]);
        }
        for field in fields {
            bytes = bytes.checked_add(usize_to_u64(field)?).ok_or_else(|| {
                MidgeError::NoSpace("transaction spill disk reservation overflow".into())
            })?;
        }
    }
    Ok(bytes)
}

/// Create a spill file that must not already exist.
pub(super) fn create_spill_file(root: &dyn Fs, path: &FsPath) -> MidgeResult<FileWriter> {
    let file = cntryl_midge_core::io::open_persistent_handle(
        root,
        path,
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: false,
            create_new: true,
            truncate: false,
        },
    )
    .map_err(spill_file_error)?;
    Ok(FileWriter::new(file))
}

fn write_run_file(
    root: &dyn Fs,
    path: &FsPath,
    ops: &mut [OrdinalOp],
    owned_paths: &super::OwnedSpillPaths,
) -> MidgeResult<()> {
    ops.sort_unstable_by(|left, right| {
        left.primary_key()
            .cmp(right.primary_key())
            .then_with(|| left.ordinal.cmp(&right.ordinal))
    });
    let mut file = create_spill_file(root, path)?;
    owned_paths.track(path);
    file.write_all(&[0; RUN_HEADER_LEN])?;

    let mut ordinal_offsets = Vec::with_capacity(ops.len());
    let mut sparse_entries = Vec::with_capacity(ops.len().div_ceil(SPARSE_INDEX_STRIDE));
    for (index, ordinal_op) in ops.iter().enumerate() {
        let offset = file.stream_position()?;
        write_op_frame(&mut file, ordinal_op)?;
        ordinal_offsets.push((ordinal_op.ordinal, offset));
        if index % SPARSE_INDEX_STRIDE == 0 {
            sparse_entries.push((
                op_primary_key_bytes(&ordinal_op.op),
                SparseSlot {
                    frame_offset: 0,
                    data_offset: offset,
                },
            ));
        }
    }

    let ordinal_table_offset = file.stream_position()?;
    ordinal_offsets.sort_unstable_by_key(|(ordinal, _)| *ordinal);
    for (ordinal, offset) in ordinal_offsets {
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&ordinal.to_le_bytes());
        payload.extend_from_slice(&offset.to_le_bytes());
        write_frame(&mut file, &payload)?;
    }

    let sparse_index_offset = file.stream_position()?;
    for (key, slot) in &mut sparse_entries {
        slot.frame_offset = file.stream_position()?;
        write_sparse_frame(&mut file, key, slot.data_offset)?;
    }
    let sparse_directory_offset = file.stream_position()?;
    for (index, (_, slot)) in sparse_entries.iter().enumerate() {
        file.write_all(&slot.encode(usize_to_u64(index)?))?;
    }

    let header = encode_header(
        ops.len(),
        ordinal_table_offset,
        sparse_index_offset,
        sparse_entries.len(),
        sparse_directory_offset,
    )?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header)?;
    file.flush()?;
    // Spill runs are pre-commit scratch that startup deletes wholesale, so an
    // fsync here buys no durability and only costs write latency.
    Ok(())
}

fn encode_header(
    record_count: usize,
    ordinal_table_offset: u64,
    sparse_index_offset: u64,
    sparse_count: usize,
    sparse_directory_offset: u64,
) -> MidgeResult<[u8; RUN_HEADER_LEN]> {
    let mut header = [0_u8; RUN_HEADER_LEN];
    header[..8].copy_from_slice(RUN_MAGIC);
    header[8..12].copy_from_slice(&RUN_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&usize_to_u64(record_count)?.to_le_bytes());
    header[20..28].copy_from_slice(&ordinal_table_offset.to_le_bytes());
    header[28..36].copy_from_slice(&sparse_index_offset.to_le_bytes());
    header[36..44].copy_from_slice(&usize_to_u64(sparse_count)?.to_le_bytes());
    header[44..52].copy_from_slice(&sparse_directory_offset.to_le_bytes());
    let crc = crc32c::crc32c(&header[..52]);
    header[52..56].copy_from_slice(&crc.to_le_bytes());
    Ok(header)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct RunHeader {
    pub(super) record_count: usize,
    pub(super) ordinal_table_offset: u64,
    pub(super) sparse_index_offset: u64,
    pub(super) sparse_count: usize,
    pub(super) sparse_directory_offset: u64,
}

impl RunHeader {
    fn validate_sections(&self, file_len: u64) -> MidgeResult<()> {
        let ordinal_end = usize_to_u64(self.record_count)?
            .checked_mul(ORDINAL_FRAME_BYTES)
            .and_then(|bytes| self.ordinal_table_offset.checked_add(bytes));
        let directory_end = usize_to_u64(self.sparse_count)?
            .checked_mul(SPARSE_SLOT_BYTES as u64)
            .and_then(|bytes| self.sparse_directory_offset.checked_add(bytes));
        if self.ordinal_table_offset < RUN_HEADER_LEN as u64
            || ordinal_end != Some(self.sparse_index_offset)
            || self.sparse_index_offset > self.sparse_directory_offset
            || self.sparse_count != self.record_count.div_ceil(SPARSE_INDEX_STRIDE)
            || directory_end != Some(file_len)
        {
            return Err(MidgeError::Corruption(
                "transaction spill run sections are out of bounds".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct SparseSlot {
    frame_offset: u64,
    data_offset: u64,
}

impl SparseSlot {
    fn encode(self, index: u64) -> [u8; SPARSE_SLOT_BYTES] {
        let mut bytes = [0; SPARSE_SLOT_BYTES];
        bytes[..8].copy_from_slice(&self.frame_offset.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.data_offset.to_le_bytes());
        let crc = Self::checksum(index, &bytes[..16]);
        bytes[16..].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    fn checksum(index: u64, bytes: &[u8]) -> u32 {
        crc32c::crc32c_append(crc32c::crc32c(&index.to_le_bytes()), bytes)
    }

    fn read(file: &mut RunFile, header: &RunHeader, index: usize) -> MidgeResult<Self> {
        if index >= header.sparse_count {
            return Err(MidgeError::Corruption(
                "transaction spill sparse slot is out of bounds".into(),
            ));
        }
        let index = usize_to_u64(index)?;
        // Header validation bounds the entire directory inside the file.
        file.seek_to(header.sparse_directory_offset + index * SPARSE_SLOT_BYTES as u64)?;
        let mut bytes = [0; SPARSE_SLOT_BYTES];
        file.read_exact(&mut bytes)?;
        #[cfg(test)]
        SPARSE_INDEX_FRAME_READS.with(|reads| reads.set(reads.get() + 1));
        let slot = Self {
            frame_offset: read_u64_at(&bytes, 0)?,
            data_offset: read_u64_at(&bytes, 8)?,
        };
        if Self::checksum(index, &bytes[..16]) != read_u32_at(&bytes, 16)?
            || !(header.sparse_index_offset..header.sparse_directory_offset)
                .contains(&slot.frame_offset)
            || !(RUN_HEADER_LEN as u64..header.ordinal_table_offset).contains(&slot.data_offset)
            || (index == 0 && slot.data_offset != RUN_HEADER_LEN as u64)
        {
            return Err(MidgeError::Corruption(
                "transaction spill sparse directory entry is corrupt".into(),
            ));
        }
        Ok(slot)
    }
}

pub(super) fn read_sparse_chunk_start(
    file: &mut RunFile,
    header: &RunHeader,
    index: usize,
) -> MidgeResult<u64> {
    Ok(SparseSlot::read(file, header, index)?.data_offset)
}

pub(super) fn read_header(file: &mut RunFile) -> MidgeResult<RunHeader> {
    let mut header = [0_u8; RUN_HEADER_LEN];
    file.seek_to(0)?;
    file.read_exact(&mut header)?;
    if &header[..8] != RUN_MAGIC {
        return Err(MidgeError::Corruption(
            "transaction spill run has invalid magic".to_string(),
        ));
    }
    let version = read_u32_at(&header, 8)?;
    if version != RUN_VERSION {
        return Err(MidgeError::Corruption(format!(
            "unsupported transaction spill version {version}"
        )));
    }
    let expected_crc = read_u32_at(&header, 52)?;
    if crc32c::crc32c(&header[..52]) != expected_crc {
        return Err(MidgeError::Corruption(
            "transaction spill header checksum mismatch".to_string(),
        ));
    }
    let header = RunHeader {
        record_count: u64_to_usize(read_u64_at(&header, 12)?)?,
        ordinal_table_offset: read_u64_at(&header, 20)?,
        sparse_index_offset: read_u64_at(&header, 28)?,
        sparse_count: u64_to_usize(read_u64_at(&header, 36)?)?,
        sparse_directory_offset: read_u64_at(&header, 44)?,
    };
    header.validate_sections(file.len())?;
    Ok(header)
}

#[cfg(test)]
pub(super) fn for_each_run_ordinal<F>(run: &SpillRun, mut visitor: F) -> MidgeResult<()>
where
    F: FnMut(OrdinalOp) -> MidgeResult<()>,
{
    for_each_run_ordinal_bounded(run, None, &mut visitor)
}

pub(super) fn for_each_run_ordinal_bounded<F>(
    run: &SpillRun,
    budget: Option<&ResourceBudget>,
    mut visitor: F,
) -> MidgeResult<()>
where
    F: FnMut(OrdinalOp) -> MidgeResult<()>,
{
    let mut file = RunFile::open_bounded(&*run.root, &run.path, budget, run.frame_limit)?;
    let header = read_header(&mut file)?;
    if header.record_count != run.record_count {
        return Err(MidgeError::Corruption(
            "transaction spill record count changed".to_string(),
        ));
    }
    let mut table_cursor = header.ordinal_table_offset;
    for _ in 0..header.record_count {
        file.seek_to(table_cursor)?;
        let (payload, next_cursor) = read_frame(&mut file)?;
        table_cursor = next_cursor;
        if payload.len() != 16 {
            return Err(MidgeError::Corruption(
                "transaction spill ordinal entry has invalid length".to_string(),
            ));
        }
        let ordinal = read_u64_at(&payload, 0)?;
        let record_offset = read_u64_at(&payload, 8)?;
        if record_offset < RUN_HEADER_LEN as u64 || record_offset >= header.ordinal_table_offset {
            return Err(MidgeError::Corruption(
                "transaction spill ordinal offset is out of bounds".to_string(),
            ));
        }
        file.seek_to(record_offset)?;
        let (ordinal_op, _) = read_op_frame(&mut file)?;
        if ordinal_op.ordinal != ordinal {
            return Err(MidgeError::Corruption(
                "transaction spill ordinal index does not match record".to_string(),
            ));
        }
        visitor(ordinal_op)?;
    }
    validate_sparse_index(&mut file, &header)?;
    super::range::validate_range_index_bounded(&*run.root, &run.range_path, budget, run.frame_limit)
}

fn validate_sparse_index(file: &mut RunFile, header: &RunHeader) -> MidgeResult<()> {
    for_each_sparse_entry(file, header, |_, _| {})
}

/// Decode and validate each frame when loading the full index or preparing WAL.
fn for_each_sparse_entry<F>(
    file: &mut RunFile,
    header: &RunHeader,
    mut visitor: F,
) -> MidgeResult<()>
where
    F: FnMut(&Bytes, u64),
{
    let mut cursor = header.sparse_index_offset;
    let mut previous_key: Option<Bytes> = None;
    let mut previous_offset: Option<u64> = None;
    for index in 0..header.sparse_count {
        let slot = SparseSlot::read(file, header, index)?;
        if slot.frame_offset != cursor {
            return Err(MidgeError::Corruption(
                "transaction spill sparse directory does not cover its frames".into(),
            ));
        }
        let (key, next_cursor) = read_sparse_key(file, header, slot)?;
        cursor = next_cursor;
        if previous_key
            .as_ref()
            .is_some_and(|previous| previous > &key)
        {
            return Err(MidgeError::Corruption(
                "transaction spill sparse index is not sorted".to_string(),
            ));
        }
        if previous_offset.is_some_and(|previous| previous >= slot.data_offset) {
            return Err(MidgeError::Corruption(
                "transaction spill sparse offsets are not increasing".to_string(),
            ));
        }
        visitor(&key, slot.data_offset);
        previous_key = Some(key);
        previous_offset = Some(slot.data_offset);
    }
    if cursor != header.sparse_directory_offset {
        return Err(MidgeError::Corruption(
            "transaction spill sparse directory does not cover its frames".into(),
        ));
    }
    Ok(())
}

fn read_sparse_entries(file: &mut RunFile, header: &RunHeader) -> MidgeResult<Vec<(Bytes, u64)>> {
    #[cfg(test)]
    SPARSE_INDEX_DECODES.with(|decodes| decodes.set(decodes.get().saturating_add(1)));
    let mut entries = Vec::with_capacity(header.sparse_count);
    for_each_sparse_entry(file, header, |key, offset| {
        entries.push((key.clone(), offset));
    })?;
    Ok(entries)
}

fn read_sparse_key(
    file: &mut RunFile,
    header: &RunHeader,
    slot: SparseSlot,
) -> MidgeResult<(Bytes, u64)> {
    file.seek_to(slot.frame_offset)?;
    let (payload, next_cursor) = read_frame(file)?;
    #[cfg(test)]
    SPARSE_INDEX_FRAME_READS.with(|reads| reads.set(reads.get() + 1));
    if payload.len() < 12 || next_cursor > header.sparse_directory_offset {
        return Err(MidgeError::Corruption(
            "transaction spill sparse frame exceeds its section".into(),
        ));
    }
    let key_len = read_u32_at(&payload, 0)? as usize;
    let key_end = 4_usize.checked_add(key_len).ok_or_else(|| {
        MidgeError::Corruption("transaction spill sparse key length overflow".into())
    })?;
    if key_end.checked_add(8) != Some(payload.len())
        || read_u64_at(&payload, key_end)? != slot.data_offset
    {
        return Err(MidgeError::Corruption(
            "transaction spill sparse frame does not match its directory entry".into(),
        ));
    }
    Ok((payload.slice(4..key_end), next_cursor))
}

pub(super) fn sparse_start_for_key(
    file: &mut RunFile,
    header: &RunHeader,
    target: Option<&[u8]>,
) -> MidgeResult<u64> {
    // Start at the last indexed record whose key is strictly below the
    // target. Runs are sorted by key, so every record for the target lies at
    // or after it, however many index strides those records span.
    let mut selected_offset = RUN_HEADER_LEN as u64;
    let Some(target) = target else {
        return Ok(selected_offset);
    };
    let (mut left, mut right) = (0, header.sparse_count);
    while left < right {
        let middle = left + (right - left) / 2;
        let slot = SparseSlot::read(file, header, middle)?;
        let (key, _) = read_sparse_key(file, header, slot)?;
        if key.as_ref() < target {
            selected_offset = slot.data_offset;
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    Ok(selected_offset)
}

/// Newest intent in `run` for `key` below `ordinal_ceiling`, point writes and
/// range deletes alike.
pub(super) fn lookup_run_key(
    run: &SpillRun,
    key: &[u8],
    ordinal_ceiling: u64,
    latest: &mut Option<(u64, IntentLookup)>,
) -> MidgeResult<()> {
    lookup_run_key_bounded(run, key, ordinal_ceiling, latest, None)
}

pub(super) fn lookup_run_key_bounded(
    run: &SpillRun,
    key: &[u8],
    ordinal_ceiling: u64,
    latest: &mut Option<(u64, IntentLookup)>,
    budget: Option<&ResourceBudget>,
) -> MidgeResult<()> {
    lookup_run_points_bounded(run, key, ordinal_ceiling, latest, budget)?;
    lookup_run_ranges(run, key, ordinal_ceiling, latest, budget)
}

/// Point writes only. Skips the run without opening it when `key` lies
/// outside the run's key bounds.
pub(super) fn lookup_run_points(
    run: &SpillRun,
    key: &[u8],
    ordinal_ceiling: u64,
    latest: &mut Option<(u64, IntentLookup)>,
) -> MidgeResult<()> {
    lookup_run_points_bounded(run, key, ordinal_ceiling, latest, None)
}

fn lookup_run_points_bounded(
    run: &SpillRun,
    key: &[u8],
    ordinal_ceiling: u64,
    latest: &mut Option<(u64, IntentLookup)>,
    budget: Option<&ResourceBudget>,
) -> MidgeResult<()> {
    if !run.holds_point_key(key) {
        return Ok(());
    }
    run.with_reader_bounded(budget, |reader| {
        let header = reader.header();
        let mut cursor = reader.sparse_start(Some(key))?;
        while cursor < header.ordinal_table_offset {
            reader.data.seek_to(cursor)?;
            let (ordinal_op, next_cursor) = read_op_frame(&mut reader.data)?;
            if next_cursor > header.ordinal_table_offset {
                return Err(MidgeError::Corruption(
                    "transaction spill data frame overlaps ordinal table".to_string(),
                ));
            }
            cursor = next_cursor;
            match ordinal_op.primary_key().cmp(key) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => match &ordinal_op.op {
                    TransactionOp::Put { .. } | TransactionOp::Delete { .. } => {
                        if ordinal_op.ordinal < ordinal_ceiling {
                            consider_lookup(&ordinal_op, key, latest);
                        }
                    }
                    TransactionOp::DeleteRange { .. } => {}
                },
                std::cmp::Ordering::Greater => break,
            }
        }
        Ok(())
    })
}

/// Range deletes only. Skips runs that hold none without opening them.
fn lookup_run_ranges(
    run: &SpillRun,
    key: &[u8],
    ordinal_ceiling: u64,
    latest: &mut Option<(u64, IntentLookup)>,
    budget: Option<&ResourceBudget>,
) -> MidgeResult<()> {
    if run.range_count == 0 {
        return Ok(());
    }
    run.with_reader_bounded(budget, |reader| {
        lookup_range_index(
            &mut reader.range,
            &reader.range_header,
            key,
            ordinal_ceiling,
            latest,
        )
    })
}

fn write_op_frame(file: &mut FileWriter, ordinal_op: &OrdinalOp) -> MidgeResult<()> {
    let (tag, cf_id, ttl, key, second) = match &ordinal_op.op {
        TransactionOp::Put {
            cf_id,
            key,
            value,
            ttl_seconds,
            insert_only,
        } => (
            u8::from(*insert_only),
            *cf_id,
            *ttl_seconds,
            key.as_ref(),
            value.as_ref(),
        ),
        TransactionOp::Delete { cf_id, key } => (2, *cf_id, None, key.as_ref(), &[][..]),
        TransactionOp::DeleteRange {
            cf_id,
            start_key,
            end_key,
        } => (3, *cf_id, None, start_key.as_ref(), end_key.as_ref()),
    };
    let ordinal = ordinal_op.ordinal.to_le_bytes();
    let tag = [tag];
    let cf_id = cf_id.to_le_bytes();
    let ttl_present = [u8::from(ttl.is_some())];
    let ttl = ttl.unwrap_or(0).to_le_bytes();
    let key_len = field_len_bytes(key.len())?;
    let second_len = field_len_bytes(second.len())?;
    write_frame_parts(
        file,
        &[
            &ordinal,
            &tag,
            &cf_id,
            &ttl_present,
            &ttl,
            &key_len,
            key,
            &second_len,
            second,
        ],
    )
}

pub(super) fn read_op_frame(file: &mut RunFile) -> MidgeResult<(OrdinalOp, u64)> {
    let (payload_len, expected_crc) = read_frame_header(file)?;
    if payload_len < 30 {
        return Err(MidgeError::Corruption(
            "transaction spill operation is truncated".to_string(),
        ));
    }
    let mut crc = 0_u32;
    let mut fixed = [0_u8; 22];
    read_crc_exact(file, &mut fixed, &mut crc)?;
    let ordinal = read_u64_at(&fixed, 0)?;
    let tag = fixed[8];
    let cf_id = read_u32_at(&fixed, 9)?;
    let ttl_present = fixed[13];
    if ttl_present > 1 {
        return Err(MidgeError::Corruption(format!(
            "transaction spill operation has invalid TTL-presence byte {ttl_present}"
        )));
    }
    let ttl = read_u64_at(&fixed, 14)?;
    if ttl_present == 0 && ttl != 0 {
        return Err(MidgeError::Corruption(
            "transaction spill operation without TTL has nonzero TTL bytes".to_string(),
        ));
    }

    let mut key_len_bytes = [0_u8; 4];
    read_crc_exact(file, &mut key_len_bytes, &mut crc)?;
    let key_len = read_u32_at(&key_len_bytes, 0)? as usize;
    let mut consumed = 26_usize;
    if consumed.saturating_add(key_len).saturating_add(4) > payload_len {
        return Err(MidgeError::Corruption(
            "transaction spill key length exceeds its frame".to_string(),
        ));
    }
    let key = read_crc_bytes(file, key_len, &mut crc)?;
    consumed = consumed.saturating_add(key_len);

    let mut second_len_bytes = [0_u8; 4];
    read_crc_exact(file, &mut second_len_bytes, &mut crc)?;
    consumed = consumed.saturating_add(4);
    let second_len = read_u32_at(&second_len_bytes, 0)? as usize;
    if consumed.saturating_add(second_len) != payload_len {
        return Err(MidgeError::Corruption(
            "transaction spill value length does not match its frame".to_string(),
        ));
    }
    let second = read_crc_bytes(file, second_len, &mut crc)?;
    if crc != expected_crc {
        return Err(MidgeError::Corruption(
            "transaction spill frame checksum mismatch".to_string(),
        ));
    }
    let op = match tag {
        0 | 1 => TransactionOp::Put {
            cf_id,
            key,
            value: second,
            ttl_seconds: (ttl_present == 1).then_some(ttl),
            insert_only: tag == 1,
        },
        2 if second.is_empty() => TransactionOp::Delete { cf_id, key },
        3 => TransactionOp::DeleteRange {
            cf_id,
            start_key: key,
            end_key: second,
        },
        _ => {
            return Err(MidgeError::Corruption(format!(
                "transaction spill operation has invalid tag {tag}"
            )))
        }
    };
    if tag >= 2 && ttl_present != 0 {
        return Err(MidgeError::Corruption(
            "transaction spill delete operation carries a TTL".to_string(),
        ));
    }
    Ok((OrdinalOp { ordinal, op }, file.position()))
}

/// Read and checksum one key-sorted operation while retaining only its key.
///
/// A spilled value may be as large as a WAL frame. Scan cursors must not
/// reconstruct that value merely to merge intent keys, so the second field is
/// checksummed through a fixed scratch buffer and discarded.
pub(super) fn read_op_primary_key_frame(file: &mut RunFile) -> MidgeResult<(Bytes, u64)> {
    let (payload_len, expected_crc) = read_frame_header(file)?;
    if payload_len < 30 {
        return Err(MidgeError::Corruption(
            "transaction spill operation is truncated".to_string(),
        ));
    }

    let mut crc = 0_u32;
    let mut fixed = [0_u8; 22];
    read_crc_exact(file, &mut fixed, &mut crc)?;
    let tag = fixed[8];
    if tag > 3 {
        return Err(MidgeError::Corruption(format!(
            "transaction spill operation has invalid tag {tag}"
        )));
    }
    let ttl_present = fixed[13];
    let ttl = read_u64_at(&fixed, 14)?;
    if ttl_present > 1 || (ttl_present == 0 && ttl != 0) || (tag >= 2 && ttl_present != 0) {
        return Err(MidgeError::Corruption(
            "transaction spill operation has invalid TTL encoding".to_string(),
        ));
    }

    let mut key_len_bytes = [0_u8; 4];
    read_crc_exact(file, &mut key_len_bytes, &mut crc)?;
    let key_len = read_u32_at(&key_len_bytes, 0)? as usize;
    let mut consumed = 26_usize;
    if consumed.saturating_add(key_len).saturating_add(4) > payload_len {
        return Err(MidgeError::Corruption(
            "transaction spill key length exceeds its frame".to_string(),
        ));
    }
    let key = read_crc_bytes(file, key_len, &mut crc)?;
    consumed = consumed.saturating_add(key_len);

    let mut second_len_bytes = [0_u8; 4];
    read_crc_exact(file, &mut second_len_bytes, &mut crc)?;
    consumed = consumed.saturating_add(4);
    let second_len = read_u32_at(&second_len_bytes, 0)? as usize;
    if consumed.saturating_add(second_len) != payload_len {
        return Err(MidgeError::Corruption(
            "transaction spill value length does not match its frame".to_string(),
        ));
    }
    if tag == 2 && second_len != 0 {
        return Err(MidgeError::Corruption(
            "transaction spill delete has a value".to_string(),
        ));
    }

    let mut remaining = second_len;
    let mut scratch = [0_u8; 8192];
    while remaining != 0 {
        let chunk_len = remaining.min(scratch.len());
        read_crc_exact(file, &mut scratch[..chunk_len], &mut crc)?;
        remaining -= chunk_len;
    }
    if crc != expected_crc {
        return Err(MidgeError::Corruption(
            "transaction spill frame checksum mismatch".to_string(),
        ));
    }
    Ok((key, file.position()))
}

fn write_frame(file: &mut FileWriter, payload: &[u8]) -> MidgeResult<()> {
    let length = u32::try_from(payload.len()).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::TransactionTooLarge {
                bytes: payload.len(),
                limit: MAX_FRAME_BYTES,
            },
            "transaction spill frame exceeds u32 length".to_string(),
        )
    })?;
    file.write_all(&length.to_le_bytes())?;
    file.write_all(&crc32c::crc32c(payload).to_le_bytes())?;
    file.write_all(payload)?;
    Ok(())
}

pub(super) fn write_frame_parts(file: &mut FileWriter, parts: &[&[u8]]) -> MidgeResult<()> {
    let payload_len = parts.iter().try_fold(0_usize, |total, part| {
        total.checked_add(part.len()).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "transaction spill frame length overflow".to_string(),
            )
        })
    })?;
    if payload_len > MAX_FRAME_BYTES {
        return Err(MidgeError::resource_limit(
            ResourceLimitReason::TransactionTooLarge {
                bytes: payload_len,
                limit: MAX_FRAME_BYTES,
            },
            format!("transaction spill frame length {payload_len} exceeds WAL frame limit"),
        ));
    }
    let payload_len_u32 = u32::try_from(payload_len).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::TransactionTooLarge {
                bytes: payload_len,
                limit: MAX_FRAME_BYTES,
            },
            "transaction spill frame exceeds u32 length".to_string(),
        )
    })?;
    let crc = parts
        .iter()
        .fold(0_u32, |crc, part| crc32c::crc32c_append(crc, part));
    file.write_all(&payload_len_u32.to_le_bytes())?;
    file.write_all(&crc.to_le_bytes())?;
    for part in parts {
        file.write_all(part)?;
    }
    Ok(())
}

fn write_sparse_frame(file: &mut FileWriter, key: &[u8], offset: u64) -> MidgeResult<()> {
    let key_len = field_len_bytes(key.len())?;
    let offset = offset.to_le_bytes();
    write_frame_parts(file, &[&key_len, key, &offset])
}

pub(super) fn field_len_bytes(length: usize) -> MidgeResult<[u8; 4]> {
    u32::try_from(length).map(u32::to_le_bytes).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::TransactionTooLarge {
                bytes: length,
                limit: u32::MAX as usize,
            },
            "transaction spill field is too large".to_string(),
        )
    })
}

pub(super) fn read_frame_header(file: &mut RunFile) -> MidgeResult<(usize, u32)> {
    let mut frame_header = [0_u8; 8];
    file.read_exact(&mut frame_header)?;
    let length = read_u32_at(&frame_header, 0)? as usize;
    if length > MAX_FRAME_BYTES || length > file.frame_limit {
        return Err(MidgeError::Corruption(format!(
            "transaction spill frame length {length} exceeds accepted limit {}",
            file.frame_limit
        )));
    }
    Ok((length, read_u32_at(&frame_header, 4)?))
}

pub(super) fn read_crc_exact(file: &mut RunFile, dst: &mut [u8], crc: &mut u32) -> MidgeResult<()> {
    file.read_exact(dst)?;
    *crc = crc32c::crc32c_append(*crc, dst);
    Ok(())
}

pub(super) fn read_crc_bytes(
    file: &mut RunFile,
    length: usize,
    crc: &mut u32,
) -> MidgeResult<Bytes> {
    let reservation = reserve_decoded(file, length)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(length).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::Memory,
            format!("transaction spill cannot allocate {length} bytes for one operation field"),
        )
    })?;
    bytes.resize(length, 0);
    read_crc_exact(file, &mut bytes, crc)?;
    Ok(own_decoded(bytes, reservation))
}

fn read_frame(file: &mut RunFile) -> MidgeResult<(Bytes, u64)> {
    let (length, expected_crc) = read_frame_header(file)?;
    let reservation = reserve_decoded(file, length)?;
    let mut payload = Vec::new();
    payload.try_reserve_exact(length).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::Memory,
            format!("transaction spill cannot allocate {length} bytes for an index frame"),
        )
    })?;
    payload.resize(length, 0);
    file.read_exact(&mut payload)?;
    if crc32c::crc32c(&payload) != expected_crc {
        return Err(MidgeError::Corruption(
            "transaction spill frame checksum mismatch".to_string(),
        ));
    }
    Ok((own_decoded(payload, reservation), file.position()))
}

struct DecodedSpillBytes {
    bytes: Vec<u8>,
    _reservation: ResourceReservation,
}

impl AsRef<[u8]> for DecodedSpillBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn reserve_decoded(file: &RunFile, length: usize) -> MidgeResult<Option<ResourceReservation>> {
    file.decode_budget
        .as_ref()
        .map(|budget| {
            let bytes = length
                .checked_add(size_of::<DecodedSpillBytes>())
                .ok_or_else(|| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::OverCapacity,
                        "spill decoded ownership overflow".into(),
                    )
                })?;
            budget.reserve(bytes, "decoded spill field")
        })
        .transpose()
}

fn own_decoded(bytes: Vec<u8>, reservation: Option<ResourceReservation>) -> Bytes {
    match reservation {
        Some(reservation) => Bytes::from_owner(DecodedSpillBytes {
            bytes,
            _reservation: reservation,
        }),
        None => Bytes::from(bytes),
    }
}

pub(super) fn read_u32_at(bytes: &[u8], offset: usize) -> MidgeResult<u32> {
    let end = offset.checked_add(4).ok_or_else(|| {
        MidgeError::Corruption("transaction spill u32 offset overflow".to_string())
    })?;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| MidgeError::Corruption("transaction spill u32 is truncated".to_string()))?;
    Ok(u32::from_le_bytes(
        slice.try_into().expect("validated u32 slice"),
    ))
}

pub(super) fn read_u64_at(bytes: &[u8], offset: usize) -> MidgeResult<u64> {
    let end = offset.checked_add(8).ok_or_else(|| {
        MidgeError::Corruption("transaction spill u64 offset overflow".to_string())
    })?;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| MidgeError::Corruption("transaction spill u64 is truncated".to_string()))?;
    Ok(u64::from_le_bytes(
        slice.try_into().expect("validated u64 slice"),
    ))
}

pub(super) fn usize_to_u64(value: usize) -> MidgeResult<u64> {
    u64::try_from(value).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::Exhausted,
            "transaction spill count exceeds u64".to_string(),
        )
    })
}

pub(super) fn u64_to_usize(value: u64) -> MidgeResult<usize> {
    usize::try_from(value).map_err(|_| {
        MidgeError::Corruption("transaction spill count exceeds platform size".to_string())
    })
}
