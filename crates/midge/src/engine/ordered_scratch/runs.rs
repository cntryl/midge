use super::{check_cancelled, reserve_record, OrderedScratchRecord};
use crate::runtime::transaction_spill::SpillDiskBudget;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{File, Fs, FsError, FsPath, OpenMode, OpenOptions};
use std::cmp::Ordering;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use uuid::Uuid;

pub(super) const FAN_IN: usize = 4;
const HEADER_SIZE: usize = 24;
const HEADER_BYTES: u64 = HEADER_SIZE as u64;
const COPY_CHUNK_BYTES: usize = 64 * 1024;

pub(super) struct Item {
    pub(super) record: OrderedScratchRecord,
    ordinal: u64,
}

impl Item {
    pub(super) fn new(record: OrderedScratchRecord, ordinal: u64) -> Self {
        Self { record, ordinal }
    }

    pub(super) fn compare(&self, other: &Self) -> Ordering {
        self.record
            .key()
            .cmp(other.record.key())
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }

    pub(super) fn encoded_len(&self) -> u64 {
        HEADER_BYTES + self.record.data.len() as u64
    }

    fn write(
        &self,
        file: &mut dyn File,
        mut offset: u64,
        cancelled: &AtomicBool,
    ) -> MidgeResult<u64> {
        #[cfg(feature = "failpoints")]
        cntryl_midge_core::failpoints::evaluate_owned_callback("midge::ordered_scratch::run_write");
        check_cancelled(cancelled)?;
        let mut header = [0u8; HEADER_SIZE];
        header[0..8].copy_from_slice(&self.ordinal.to_le_bytes());
        header[8..16].copy_from_slice(&(self.record.key_len as u64).to_le_bytes());
        header[16..24].copy_from_slice(&(self.record.data.len() as u64).to_le_bytes());
        file.write_at(offset, Bytes::copy_from_slice(&header))
            .map_err(FsError::into_midge)?;
        offset += HEADER_BYTES;
        let mut position = 0;
        while position < self.record.data.len() {
            check_cancelled(cancelled)?;
            let end = position
                .saturating_add(COPY_CHUNK_BYTES)
                .min(self.record.data.len());
            file.write_at(offset, self.record.data.slice(position..end))
                .map_err(FsError::into_midge)?;
            offset += (end - position) as u64;
            position = end;
        }
        Ok(offset)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Run {
    id: u64,
    pub(super) bytes: u64,
    pub(super) level: u8,
}

pub(super) struct ScratchFiles {
    root: Arc<dyn Fs>,
    directory: FsPath,
    budget: SpillDiskBudget,
    limit: u64,
    charged: u64,
    next_id: u64,
    opened_directory: bool,
    #[cfg(test)]
    pub(super) peak_bytes: u64,
}

impl ScratchFiles {
    pub(super) fn new(root: Arc<dyn Fs>, id: Uuid, budget: SpillDiskBudget, limit: u64) -> Self {
        Self {
            root,
            directory: FsPath::new(format!("txn/ordered-scratch/{id}")),
            budget,
            limit,
            charged: 0,
            next_id: 0,
            opened_directory: false,
            #[cfg(test)]
            peak_bytes: 0,
        }
    }

    fn path(&self, run: Run) -> FsPath {
        FsPath::new(format!("{}/{:016x}.run", self.directory, run.id))
    }

    fn reserve_run(&mut self, bytes: u64, level: u8) -> MidgeResult<Run> {
        let total = self
            .charged
            .checked_add(bytes)
            .filter(|total| *total <= self.limit)
            .ok_or_else(|| {
                MidgeError::NoSpace(format!(
                    "ordered scratch run requires {bytes} bytes with {} of {} bytes reserved",
                    self.charged, self.limit
                ))
            })?;
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "ordered scratch run identifier exhausted".into(),
            )
        })?;
        self.budget.admit(bytes)?;
        self.charged = total;
        #[cfg(test)]
        {
            self.peak_bytes = self.peak_bytes.max(total);
        }
        if !self.opened_directory {
            // Track partial creation as owned as well.
            self.opened_directory = true;
            self.root
                .create_dir_all(&self.directory)
                .map_err(FsError::into_midge)?;
        }
        Ok(Run { id, bytes, level })
    }

    pub(super) fn write_run(
        &mut self,
        bytes: u64,
        level: u8,
        cancelled: &AtomicBool,
        mut next: impl FnMut() -> MidgeResult<Option<Item>>,
    ) -> MidgeResult<Run> {
        check_cancelled(cancelled)?;
        let run = self.reserve_run(bytes, level)?;
        let mut file = self
            .root
            .open(
                &self.path(run),
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: true,
                    create_new: true,
                    truncate: false,
                },
            )
            .map_err(FsError::into_midge)?;
        let mut offset = 0;
        loop {
            check_cancelled(cancelled)?;
            let Some(item) = next()? else {
                break;
            };
            if item.encoded_len() > bytes - offset {
                return Err(MidgeError::Corruption(
                    "scratch output exceeds its reservation".into(),
                ));
            }
            offset = item.write(file.as_mut(), offset, cancelled)?;
        }
        if offset != bytes {
            return Err(MidgeError::Corruption(
                "scratch output does not match its reserved size".into(),
            ));
        }
        Ok(run)
    }

    pub(super) fn unlink(&mut self, run: Run) -> MidgeResult<()> {
        match self.root.remove_file(&self.path(run)) {
            Ok(()) | Err(FsError::NotFound(_)) => {
                self.budget.release(run.bytes);
                self.charged -= run.bytes;
                Ok(())
            }
            Err(error) => Err(error.into_midge()),
        }
    }
}

impl Drop for ScratchFiles {
    fn drop(&mut self) {
        if self.opened_directory {
            match self.root.remove_dir_all(&self.directory) {
                Ok(()) | Err(FsError::NotFound(_)) => self.budget.release(self.charged),
                Err(error) => {
                    tracing::warn!(path = %self.directory, %error, "could not unlink ordered scratch");
                }
            }
        }
    }
}

enum RunFile {
    Persistent(Box<dyn File>),
    Scoped { root: Arc<dyn Fs>, path: FsPath },
}

impl RunFile {
    fn read_at(&self, offset: u64, len: u64) -> MidgeResult<Bytes> {
        match self {
            Self::Persistent(file) => file.read_at(offset, len),
            Self::Scoped { root, path } => root
                .open(path, OpenOptions::READ_ONLY)
                .and_then(|file| file.read_at(offset, len)),
        }
        .map_err(FsError::into_midge)
    }
}

struct Cursor {
    file: RunFile,
    len: u64,
    offset: u64,
    item: Option<Item>,
    _memory: ResourceReservation,
}

impl Cursor {
    fn open(
        files: &ScratchFiles,
        run: Run,
        memory: &ResourceBudget,
        cancelled: &AtomicBool,
    ) -> MidgeResult<Self> {
        #[cfg(feature = "failpoints")]
        cntryl_midge_core::failpoints::evaluate_owned_callback(
            "midge::ordered_scratch::cursor_setup",
        );
        check_cancelled(cancelled)?;
        let charge = memory.reserve(size_of::<Cursor>() + 256, "ordered scratch cursor")?;
        let path = files.path(run);
        let (file, len) = if let Some(capability) = files.root.persistent_handle_capability() {
            let file = capability
                .open_persistent(&path, OpenOptions::READ_ONLY)
                .map_err(FsError::into_midge)?;
            let len = file.len().map_err(FsError::into_midge)?;
            (RunFile::Persistent(file), len)
        } else {
            let len = files.root.metadata(&path).map_err(FsError::into_midge)?.len;
            (
                RunFile::Scoped {
                    root: Arc::clone(&files.root),
                    path,
                },
                len,
            )
        };
        check_cancelled(cancelled)?;
        if len != run.bytes {
            return Err(MidgeError::Corruption(
                "ordered scratch run length changed".into(),
            ));
        }
        Ok(Self {
            file,
            len,
            offset: 0,
            item: None,
            _memory: charge,
        })
    }

    fn fill(&mut self, memory: &ResourceBudget, cancelled: &AtomicBool) -> MidgeResult<()> {
        if self.item.is_some() || self.offset == self.len {
            return Ok(());
        }
        check_cancelled(cancelled)?;
        let payload = self
            .offset
            .checked_add(HEADER_BYTES)
            .filter(|end| *end <= self.len)
            .ok_or_else(|| MidgeError::Corruption("truncated ordered scratch header".into()))?;
        let header = self.file.read_at(self.offset, HEADER_BYTES)?;
        let header: &[u8; HEADER_SIZE] = header
            .as_ref()
            .try_into()
            .map_err(|_| MidgeError::Corruption("short ordered scratch header read".into()))?;
        let ordinal = u64::from_le_bytes(header[0..8].try_into().expect("scratch ordinal field"));
        let key_len =
            u64::from_le_bytes(header[8..16].try_into().expect("scratch key length field"));
        let data_len = u64::from_le_bytes(
            header[16..24]
                .try_into()
                .expect("scratch payload length field"),
        );
        if key_len > data_len || data_len > self.len - payload {
            return Err(MidgeError::Corruption(
                "invalid ordered scratch record lengths".into(),
            ));
        }
        let size = usize::try_from(data_len).map_err(|_| {
            MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "ordered scratch record exceeds address space".into(),
            )
        })?;
        let charge = reserve_record(memory, size)?;
        check_cancelled(cancelled)?;
        let data = if data_len == 0 {
            Bytes::new()
        } else {
            self.file.read_at(payload, data_len)?
        };
        check_cancelled(cancelled)?;
        if data.len() != size {
            return Err(MidgeError::Corruption(
                "short ordered scratch payload read".into(),
            ));
        }
        let key_len = usize::try_from(key_len).expect("key length fits checked payload size");
        self.item = Some(Item::new(
            OrderedScratchRecord {
                data,
                key_len,
                _memory: charge,
            },
            ordinal,
        ));
        self.offset = payload + data_len;
        Ok(())
    }
}

pub(super) struct Merge {
    cursors: [Option<Cursor>; FAN_IN],
}

impl Merge {
    pub(super) fn open(
        files: &ScratchFiles,
        runs: &[Run],
        memory: &ResourceBudget,
        cancelled: &AtomicBool,
    ) -> MidgeResult<Self> {
        assert!(runs.len() <= FAN_IN);
        let mut cursors = std::array::from_fn(|_| None);
        for (slot, run) in cursors.iter_mut().zip(runs) {
            *slot = Some(Cursor::open(files, *run, memory, cancelled)?);
        }
        Ok(Self { cursors })
    }

    pub(super) fn next(
        &mut self,
        memory: &ResourceBudget,
        cancelled: &AtomicBool,
    ) -> MidgeResult<Option<Item>> {
        for cursor in self.cursors.iter_mut().flatten() {
            cursor.fill(memory, cancelled)?;
        }
        let minimum = self
            .cursors
            .iter()
            .enumerate()
            .filter_map(|(index, cursor)| Some((index, cursor.as_ref()?.item.as_ref()?)))
            .min_by(|(_, left), (_, right)| left.compare(right))
            .map(|(index, _)| index);
        Ok(minimum.and_then(|index| self.cursors[index].as_mut()?.item.take()))
    }

    #[cfg(test)]
    pub(super) fn reader_count(&self) -> usize {
        self.cursors.iter().flatten().count()
    }
}
