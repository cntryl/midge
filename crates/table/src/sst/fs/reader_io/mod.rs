//! Filesystem-backed SST reader using `io::Fs` abstraction (new approach)
//!
//! This reader uses the base `io::Fs` trait instead of `std::fs` directly,
//! allowing for swappable real and mock implementations in tests.

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use std::sync::Arc;

use crate::sst::bloom::BlockBloomFilter;
use crate::sst::cache::{BlockCache, CacheFill};
use crate::sst::index::tuner::IndexKind;
use crate::sst::read_memory::ReadMemory;
use crate::sst::trie::TrieReader;
use crate::sst::types::{BlockHandle, Footer, SST_FORMAT_V5};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{File, Fs, FsError, FsPath, OpenMode, OpenOptions};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};

struct IndexLease {
    index: block_index::BlockIndex,
    reservation: Option<ResourceReservation>,
}

impl std::ops::Deref for IndexLease {
    type Target = block_index::BlockIndex;

    fn deref(&self) -> &Self::Target {
        &self.index
    }
}

type IndexEntries = Arc<IndexLease>;

/// Exercise the same restart/entry decoder used by point and streaming reads.
///
/// # Errors
/// Returns the production decoder error for malformed data or restart entries.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub fn validate_data_block(data: &[u8]) -> MidgeResult<()> {
    let layout = crate::sst::data_block::DataBlockLayout::parse(data)?;
    let block = Bytes::copy_from_slice(data);
    let mut decoder = BlockEntryDecoder::default();
    while decoder
        .next(&block, SST_FORMAT_V5, None, "fuzz data key")?
        .is_some()
    {}
    for key in [
        b"".as_slice(),
        &data[..data.len().min(32)],
        &data[data.len().saturating_sub(32)..],
    ] {
        let _ = layout.seek_interval(key)?;
    }
    for reverse in [false, true] {
        let mut cursor = BlockEntryCursor::new(
            block.clone(),
            SST_FORMAT_V5,
            reverse,
            None,
            state::ScanIntervalScratch::default(),
        )?;
        while cursor.next()?.is_some() {}
    }
    Ok(())
}

/// Decode sparse index bytes through the production extent/order validator.
///
/// # Errors
/// Returns corruption for malformed entries, handles or key ordering.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub fn validate_index_block(data: &[u8]) -> MidgeResult<()> {
    let mut reader = SstFileIo::new("fuzz.sst", Arc::new(cntryl_midge_core::io::MockFs::new()));
    reader.block_region_end = u64::MAX - crate::sst::types::SST_FOOTER_SIZE as u64;
    reader.decode_index_entries(data).map(|_| ())
}

/// Stable summary of the physical contents of a single SST file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstFileSummary {
    pub earliest_expiration_millis: Option<u64>,
    pub size_bytes: u64,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    pub smallest_seq: u64,
    pub largest_seq: u64,
}

/// Counts produced by a complete checksummed SST verification pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstVerificationStats {
    pub size_bytes: u64,
    pub data_blocks: u64,
    pub summary: SstFileSummary,
}

/// Physical work performed by one point lookup against one SST.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SstPointReadStats {
    pub sst_touched: bool,
    pub blocks_read: u64,
    pub entries_decoded: u64,
}

/// SST file reader using `io::Fs` abstraction
/// Identical to `SstFile` but accepts `Arc<dyn Fs>` for the filesystem backend
pub struct SstFileIo {
    path: FsPath,
    fs: Arc<dyn Fs>,
    /// The file handle held for the reader's lifetime when the backend offers
    /// owned handles (#919): block reads and scans share it, so the file is
    /// opened and its path checked once per reader instead of once per block.
    /// Backends without owned handles leave it `None` and open per read.
    handle: Option<Box<dyn File>>,
    footer: Option<Footer>,
    /// Exclusive end of the block region (the footer starts here).
    block_region_end: u64,
    sst_id: u64,
    block_bloom_filter: Option<BlockBloomFilter>,
    trie_reader: Option<Arc<TrieReader>>,
    block_cache: Option<Arc<BlockCache>>,
    data_budget: Option<ReadMemory>,
    /// Where read-path activity is reported. Standalone readers count into a
    /// detached observer until a runtime attaches its own.
    diagnostics: Arc<dyn crate::sst::read_path_metrics::SstReadObserver>,
    /// Immutable index publication. The common lookup path loads this
    /// atomically without taking a reader-wide mutex.
    index_entries: ArcSwapOption<IndexLease>,
    format_version: u32,
    index_kind: IndexKind,
    smallest_key: Option<Vec<u8>>,
    largest_key: Option<Vec<u8>>,
    range_tombstone_handle: Option<BlockHandle>,
    range_tombstones: Vec<RangeTombstone>,
    /// Fragmented view of `range_tombstones` for point lookups, built once at
    /// open; `None` when they nest too deeply for its memory bound (#921).
    range_tombstone_index:
        Option<crate::memtable::range_tombstone_index::FragmentedRangeTombstones>,
    metadata_budget: Option<ReadMemory>,
    metadata_reservations: Vec<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    /// Charges of the filter, the trie and the range tombstone index. These
    /// never borrow memory.
    accelerator_reservations: Vec<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    /// A part that makes reads faster was left out only because other readers
    /// held the memory at that moment.
    accelerator_postponed: bool,
}

/// Exact immutable blocks emitted by the production SST writer for decoder
/// compatibility fixtures. This is test support only; production readers
/// retain the same validation path used to obtain every block.
#[cfg(feature = "internal-testing")]
#[derive(Debug, Clone)]
pub struct DecoderFixtureBlocks {
    pub data: Bytes,
    pub index: Bytes,
    pub block_bloom: Bytes,
    pub range_tombstones: Bytes,
    pub footer: Bytes,
}

/// Walks one decoded block's entries in either direction without copying.
struct BlockEntryCursor {
    encoded: Bytes,
    data_budget: Option<ReadMemory>,
    format_version: u32,
    block: Option<state::DecodedScanBlock>,
    /// Entries handed out so far, counted from the walk's starting end.
    taken: usize,
    reverse: bool,
    next_interval: usize,
    remaining_intervals: usize,
    scratch: state::ScanIntervalScratch,
}

impl BlockEntryCursor {
    fn new(
        encoded: Bytes,
        format_version: u32,
        reverse: bool,
        data_budget: Option<ReadMemory>,
        mut scratch: state::ScanIntervalScratch,
    ) -> MidgeResult<Self> {
        let count = scratch.attach(&encoded)?;
        Ok(Self {
            encoded,
            data_budget,
            format_version,
            block: None,
            taken: 0,
            reverse,
            next_interval: if reverse { count - 1 } else { 0 },
            remaining_intervals: count,
            scratch,
        })
    }

    /// Ends the walk, keeping its scratch for the next block.
    fn into_scratch(mut self) -> state::ScanIntervalScratch {
        if let Some(consumed) = self.block.take() {
            self.scratch.recycle(consumed);
        }
        self.scratch
    }

    fn next(&mut self) -> MidgeResult<Option<state::ScanEntry>> {
        let remaining = self
            .block
            .as_ref()
            .map_or(0, |block| block.len().saturating_sub(self.taken));
        if remaining == 0 {
            if let Some(consumed) = self.block.take() {
                self.scratch.recycle(consumed);
            }
            if self.remaining_intervals == 0 {
                return Ok(None);
            }
            self.block = Some(SstFileIo::decode_scan_interval(
                &self.encoded,
                self.format_version,
                self.next_interval,
                self.data_budget.as_ref(),
                &mut self.scratch,
            )?);
            self.remaining_intervals -= 1;
            self.next_interval = if self.reverse {
                self.next_interval.saturating_sub(1)
            } else {
                self.next_interval + 1
            };
            self.taken = 0;
        }
        let block = self.block.as_ref().expect("decoded restart interval");
        let remaining = block.len() - self.taken;
        let index = if self.reverse {
            remaining - 1
        } else {
            self.taken
        };
        self.taken += 1;
        Ok(Some(block.entry(index)))
    }
}

/// Shared restart cursor for formats with the same row grammar.
pub(crate) fn visit_point_page(
    bytes: Bytes,
    reverse: bool,
    memory: ReadMemory,
    mut visit: impl FnMut(Bytes, KeyState) -> MidgeResult<bool>,
) -> MidgeResult<bool> {
    let mut cursor = BlockEntryCursor::new(
        bytes,
        SST_FORMAT_V5,
        reverse,
        Some(memory),
        state::ScanIntervalScratch::default(),
    )?;
    while let Some(row) = cursor.next()? {
        let state = match row.value {
            Some(value) => KeyState::Value(value, row.sequence, row.expiration, row.entry_type),
            None => KeyState::Tombstone(row.sequence),
        };
        if !visit(row.key, state)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reconstructs prefix-compressed keys once for point, range, and raw scans.
#[derive(Default)]
struct BlockEntryDecoder {
    offset: usize,
    previous_key: Vec<u8>,
    key_reservation: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    data_end: Option<usize>,
    restart_count: usize,
    next_restart: usize,
    entries_in_interval: usize,
    skip_initial_continuation: bool,
    /// `(next_restart, offset, continued)`: the directory word `next` checks
    /// each entry against, read once each time `next_restart` moves.
    upcoming_restart: Option<(usize, usize, bool)>,
}

impl BlockEntryDecoder {
    fn at_restart(block: &Bytes, restart: usize) -> MidgeResult<Self> {
        let layout = crate::sst::data_block::DataBlockLayout::read(block)?;
        let (offset, _) = layout.restart(restart)?;
        Ok(Self {
            offset,
            data_end: Some(layout.data_end),
            restart_count: layout.restart_count,
            next_restart: restart,
            skip_initial_continuation: restart > 0,
            ..Self::default()
        })
    }

    /// Switches to a new block, keeping the key buffer and its reservation.
    /// Call `seek_restart` before decoding.
    fn attach(&mut self, layout: &crate::sst::data_block::DataBlockLayout<'_>) {
        self.data_end = Some(layout.data_end);
        self.restart_count = layout.restart_count;
        self.offset = layout.data_end;
        self.next_restart = layout.restart_count;
        self.entries_in_interval = 0;
        self.skip_initial_continuation = false;
        self.upcoming_restart = None;
        self.previous_key.clear();
    }

    /// Positions at `restart` of the attached block, as `at_restart` would
    /// without reading the directory header again, and returns the end of
    /// that interval.
    fn seek_restart(&mut self, block: &Bytes, restart: usize) -> MidgeResult<usize> {
        if restart >= self.restart_count {
            return Err(MidgeError::Corruption(
                "restart ordinal exceeds directory".into(),
            ));
        }
        let (offset, _) = self.restart_at(block, restart)?;
        let end = if restart + 1 == self.restart_count {
            self.data_end.expect("attached layout")
        } else {
            self.restart_at(block, restart + 1)?.0
        };
        self.offset = offset;
        self.next_restart = restart;
        self.entries_in_interval = 0;
        self.skip_initial_continuation = restart > 0;
        self.upcoming_restart = None;
        self.previous_key.clear();
        Ok(end)
    }

    fn exhausted(&self) -> bool {
        self.data_end.is_some_and(|end| self.offset >= end)
    }

    /// The directory word at `next_restart`, read once per position.
    fn upcoming_restart(&mut self, block: &Bytes) -> MidgeResult<(usize, bool)> {
        if let Some((index, offset, continued)) = self.upcoming_restart {
            if index == self.next_restart {
                return Ok((offset, continued));
            }
        }
        let (offset, continued) = self.restart_at(block, self.next_restart)?;
        self.upcoming_restart = Some((self.next_restart, offset, continued));
        Ok((offset, continued))
    }

    fn restart_at(&self, block: &Bytes, index: usize) -> MidgeResult<(usize, bool)> {
        let start = self.data_end.expect("initialized layout") + index * 4;
        let bytes = block
            .get(start..start + 4)
            .ok_or_else(|| MidgeError::Corruption("truncated restart offset".into()))?;
        let raw = u32::from_le_bytes(bytes.try_into().expect("restart word"));
        Ok((
            (raw & !crate::sst::data_block::CONTINUED_KEY) as usize,
            raw & crate::sst::data_block::CONTINUED_KEY != 0,
        ))
    }

    fn next<'a>(
        &mut self,
        block: &'a Bytes,
        format_version: u32,
        budget: Option<&ReadMemory>,
        resource: &'static str,
    ) -> MidgeResult<Option<crate::sst::encoding::EntryView<'a>>> {
        if self.data_end.is_none() {
            *self = Self::at_restart(block, 0)?;
        }
        let data_end = self.data_end.expect("initialized layout");
        if self.offset >= data_end {
            return Ok(None);
        }
        let restart = if self.next_restart < self.restart_count {
            let (offset, continued) = self.upcoming_restart(block)?;
            if self.offset > offset {
                return Err(MidgeError::Corruption(
                    "restart offset is inside an SST entry".into(),
                ));
            }
            (self.offset == offset).then_some(continued)
        } else {
            None
        };
        if restart.is_some() {
            if self.entries_in_interval != 0
                && self.entries_in_interval != crate::sst::data_block::RESTART_INTERVAL
            {
                return Err(MidgeError::Corruption(
                    "incorrect SST restart interval".into(),
                ));
            }
            self.entries_in_interval = 0;
            self.next_restart += 1;
        } else if self.entries_in_interval == crate::sst::data_block::RESTART_INTERVAL {
            return Err(MidgeError::Corruption("missing SST restart entry".into()));
        }
        let (entry, next_offset) = crate::sst::encoding::decode_with_format(
            &block[..data_end],
            self.offset,
            format_version,
        )?;
        if let Some(continued) = restart {
            if entry.shared_len != 0
                || (!self.skip_initial_continuation
                    && continued != (self.offset > 0 && self.previous_key == entry.key_delta))
            {
                return Err(MidgeError::Corruption(
                    "invalid independent SST restart key".into(),
                ));
            }
            self.skip_initial_continuation = false;
        }
        if self.next_restart < self.restart_count && next_offset > self.upcoming_restart(block)?.0 {
            return Err(MidgeError::Corruption(
                "SST entry crosses a restart offset".into(),
            ));
        }
        let shared_len =
            SstFileIo::shared_prefix_len(usize::from(entry.shared_len), self.previous_key.len())?;
        let key_len = shared_len
            .checked_add(entry.key_delta.len())
            .ok_or_else(|| {
                MidgeError::Corruption("SST reconstructed key length overflow".into())
            })?;
        if let Some(budget) = budget.filter(|_| key_len > self.previous_key.capacity()) {
            let reservation = budget.reserve(key_len, resource)?;
            let mut key = Vec::with_capacity(key_len);
            key.extend_from_slice(&self.previous_key[..shared_len]);
            key.extend_from_slice(entry.key_delta);
            self.previous_key = key;
            self.key_reservation = Some(reservation);
        } else {
            self.previous_key.truncate(shared_len);
            self.previous_key.extend_from_slice(entry.key_delta);
        }
        self.offset = next_offset;
        self.entries_in_interval += 1;
        Ok(Some(entry))
    }

    fn key(&self) -> &[u8] {
        &self.previous_key
    }
}

/// Fallible, block-at-a-time cursor over the visible key states in one SST.
///
/// Index metadata is loaded on the first call to `next`; data blocks are read
/// only as the caller advances the cursor. This keeps a small query limit from
/// turning into a full-table read and lets corruption discovered in a later
/// block surface from the corresponding iterator item.
pub struct SstStateScan {
    reader: Arc<SstFileIo>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    reverse: bool,
    snapshot_seq: u64,
    now_millis: u64,
    raw_state: bool,
    /// Whether blocks this scan fetches are inserted into the block cache.
    cache_fill: CacheFill,
    initialized: bool,
    lifecycle: SstScanLifecycle,
    blocks: Vec<BlockHandle>,
    plan_reservation: Option<ResourceReservation>,
    first_block: usize,
    last_block: usize,
    next_block: usize,
    block_entries: Option<BlockEntryCursor>,
    pending_entry: Option<state::ScanEntry>,
    /// Bytes read ahead of the current block for large scans (#945).
    readahead: index::ScanReadahead,
}

/// Fallible, block-at-a-time cursor over every persisted logical version.
///
/// Unlike [`SstStateScan`], this cursor does not collapse equal keys or apply a
/// snapshot/TTL view. Compaction needs the exact persisted ordering and decides
/// which versions remain authoritative itself.
struct SstRawVersionScan {
    reader: Arc<SstFileIo>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    initialized: bool,
    lifecycle: SstScanLifecycle,
    blocks: Vec<BlockHandle>,
    plan_reservation: Option<ResourceReservation>,
    first_block: usize,
    last_block: usize,
    next_block: usize,
    block: Option<Bytes>,
    decoder: BlockEntryDecoder,
    budget: Option<ReadMemory>,
    _bounds_reservation: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    block_reservation: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    yield_reservation: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
}

impl SstRawVersionScan {
    fn new(
        reader: Arc<SstFileIo>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        budget: Option<ResourceBudget>,
    ) -> MidgeResult<Self> {
        let budget = budget.map(ReadMemory::from);
        let bounds_bytes = start
            .as_ref()
            .map_or(0, Vec::capacity)
            .saturating_add(end.as_ref().map_or(0, Vec::capacity));
        let bounds_reservation = budget
            .as_ref()
            .map(|budget| budget.reserve(bounds_bytes, "raw cursor bounds"))
            .transpose()?;
        Ok(Self {
            reader,
            start,
            end,
            initialized: false,
            lifecycle: SstScanLifecycle::Active,
            blocks: Vec::new(),
            plan_reservation: None,
            first_block: 0,
            last_block: 0,
            next_block: 0,
            block: None,
            decoder: BlockEntryDecoder::default(),
            budget,
            _bounds_reservation: bounds_reservation,
            block_reservation: None,
            yield_reservation: None,
        })
    }

    fn initialize(&mut self) -> MidgeResult<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        if self
            .reader
            .range_outside_persisted_bounds(self.start.as_deref(), self.end.as_deref())
        {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        }

        let index = self
            .reader
            .ephemeral_index_entries_from(self.reader.handle.as_deref())?;
        if index.is_empty() {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        }
        let Some(span) =
            self.reader
                .block_span(index.as_ref(), self.start.as_deref(), self.end.as_deref())
        else {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        };
        let plan_bytes = span
            .clone()
            .count()
            .saturating_mul(std::mem::size_of::<BlockHandle>());
        self.plan_reservation = self.reader.reserve_scan_plan(plan_bytes)?;
        self.blocks = span.map(|block| index.handle(block)).collect::<Vec<_>>();
        self.first_block = 0;
        self.last_block = self.blocks.len().saturating_sub(1);
        self.next_block = 0;
        Ok(())
    }

    fn load_next_block(&mut self) -> MidgeResult<bool> {
        self.initialize()?;
        if matches!(self.lifecycle, SstScanLifecycle::Exhausted) {
            return Ok(false);
        }
        let block_index = self.next_block;
        let handle = self.blocks.get(block_index).copied().ok_or_else(|| {
            MidgeError::Corruption("SST raw cursor block index is invalid".into())
        })?;
        if block_index == self.last_block {
            self.lifecycle = SstScanLifecycle::Exhausted;
        } else {
            self.next_block = block_index + 1;
        }

        let opened_file = if self.reader.handle.is_none() {
            Some(
                self.reader
                    .fs
                    .open(
                        &self.reader.path,
                        OpenOptions {
                            mode: OpenMode::ReadOnly,
                            create: false,
                            create_new: false,
                            truncate: false,
                        },
                    )
                    .map_err(FsError::into_midge)?,
            )
        } else {
            None
        };
        let file = self
            .reader
            .handle
            .as_deref()
            .or(opened_file.as_deref())
            .expect("SST file opened");
        let (block, decompressed_reservation) = self.reader.read_framed_block(
            file,
            &handle,
            |size| {
                self.budget
                    .as_ref()
                    .map(|budget| budget.reserve(size, "compressed SST block"))
                    .transpose()
            },
            |decoded_size| {
                self.budget
                    .as_ref()
                    .map(|budget| budget.reserve(decoded_size, "decompressed SST block"))
                    .transpose()
            },
        )?;

        self.reader
            .diagnostics
            .sst_metrics()
            .record_candidate_blocks_checked(1);
        self.reader
            .diagnostics
            .sst_metrics()
            .record_data_block_read();
        self.block = Some(block);
        self.block_reservation = decompressed_reservation;
        self.decoder = BlockEntryDecoder::default();
        Ok(true)
    }

    fn next_version(&mut self) -> MidgeResult<Option<crate::sst::traits::RawSstVersion>> {
        self.yield_reservation = None;
        loop {
            let needs_block = self.block.as_ref().is_none_or(|_| self.decoder.exhausted());
            if needs_block {
                self.block = None;
                self.block_reservation = None;
                self.decoder = BlockEntryDecoder::default();
                if !self.load_next_block()? {
                    return Ok(None);
                }
            }

            let block = self.block.as_ref().expect("raw cursor loaded a block");
            let entry = self
                .decoder
                .next(
                    block,
                    self.reader.format_version,
                    self.budget.as_ref(),
                    "raw cursor decoder key",
                )?
                .ok_or_else(|| MidgeError::Corruption("raw cursor lost its block entry".into()))?;
            let key_len = self.decoder.key().len();
            let value_len = entry.value.map_or(0, <[u8]>::len);
            let yield_bytes = std::mem::size_of::<crate::sst::traits::RawSstVersion>()
                .saturating_add(key_len)
                .saturating_add(value_len);
            let yield_reservation = self
                .budget
                .as_ref()
                .map(|budget| budget.reserve(yield_bytes, "raw cursor yielded version"))
                .transpose()?;

            let key = self.decoder.key().to_vec();
            if self
                .start
                .as_deref()
                .is_some_and(|start| key.as_slice() < start)
                || self.end.as_deref().is_some_and(|end| key.as_slice() >= end)
            {
                continue;
            }

            let value = entry.value_offset.map(|offset| {
                let end = offset.saturating_add(value_len);
                block[offset..end].to_vec()
            });
            self.yield_reservation = yield_reservation;
            return Ok(Some(crate::sst::traits::RawSstVersion {
                key,
                seq: entry.sequence,
                is_tombstone: matches!(entry.entry_type, EntryType::Delete),
                value,
                expiration: entry.expiration,
            }));
        }
    }
}

impl Iterator for SstRawVersionScan {
    type Item = MidgeResult<crate::sst::traits::RawSstVersion>;

    fn next(&mut self) -> Option<Self::Item> {
        match &self.lifecycle {
            SstScanLifecycle::Failed(error) => return Some(Err(error.replay())),
            SstScanLifecycle::Exhausted if self.block.is_none() => return None,
            SstScanLifecycle::Active | SstScanLifecycle::Exhausted => {}
        }

        match self.next_version() {
            Ok(Some(version)) => Some(Ok(version)),
            Ok(None) => {
                self.lifecycle = SstScanLifecycle::Exhausted;
                None
            }
            Err(error) => {
                self.block = None;
                self.lifecycle = SstScanLifecycle::Failed(error);
                match &self.lifecycle {
                    SstScanLifecycle::Failed(error) => Some(Err(error.replay())),
                    SstScanLifecycle::Active | SstScanLifecycle::Exhausted => unreachable!(),
                }
            }
        }
    }
}

enum SstScanLifecycle {
    Active,
    Exhausted,
    Failed(MidgeError),
}

impl SstStateScan {
    fn new(
        reader: Arc<SstFileIo>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        snapshot_seq: u64,
        now_millis: u64,
    ) -> Self {
        Self {
            reader,
            start,
            end,
            reverse,
            snapshot_seq,
            now_millis,
            raw_state: false,
            cache_fill: CacheFill::Normal,
            initialized: false,
            lifecycle: SstScanLifecycle::Active,
            blocks: Vec::new(),
            plan_reservation: None,
            first_block: 0,
            last_block: 0,
            next_block: 0,
            block_entries: None,
            pending_entry: None,
            readahead: index::ScanReadahead::default(),
        }
    }

    fn initialize(&mut self) -> MidgeResult<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;

        if self
            .reader
            .range_outside_persisted_bounds(self.start.as_deref(), self.end.as_deref())
        {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        }

        let index = self
            .reader
            .ephemeral_index_entries_from(self.reader.handle.as_deref())?;
        if index.is_empty() {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        }

        let Some(span) =
            self.reader
                .block_span(index.as_ref(), self.start.as_deref(), self.end.as_deref())
        else {
            self.lifecycle = SstScanLifecycle::Exhausted;
            return Ok(());
        };
        let plan_bytes = span
            .clone()
            .count()
            .saturating_mul(std::mem::size_of::<BlockHandle>());
        self.plan_reservation = self.reader.reserve_scan_plan(plan_bytes)?;
        self.blocks = span.map(|block| index.handle(block)).collect();
        self.first_block = 0;
        self.last_block = self.blocks.len().saturating_sub(1);
        self.next_block = if self.reverse {
            self.last_block
        } else {
            self.first_block
        };
        Ok(())
    }

    fn load_next_block(&mut self, scratch: state::ScanIntervalScratch) -> MidgeResult<bool> {
        self.initialize()?;
        if matches!(self.lifecycle, SstScanLifecycle::Exhausted) {
            return Ok(false);
        }

        let block_index = self.next_block;
        let handle = self
            .blocks
            .get(block_index)
            .copied()
            .ok_or_else(|| MidgeError::Corruption("SST scan block index is invalid".into()))?;

        if self.reverse {
            if block_index == self.first_block {
                self.lifecycle = SstScanLifecycle::Exhausted;
            } else {
                self.next_block = block_index - 1;
            }
        } else if block_index == self.last_block {
            self.lifecycle = SstScanLifecycle::Exhausted;
        } else {
            self.next_block = block_index + 1;
        }

        self.reader
            .diagnostics
            .sst_metrics()
            .record_candidate_blocks_checked(1);
        // The bytes this scan can still visit: readahead never leaves them.
        let span = self
            .blocks
            .first()
            .zip(self.blocks.last())
            .map(|(first, last)| first.offset..last.offset.saturating_add(last.size))
            .unwrap_or(handle.offset..handle.offset.saturating_add(handle.size));
        // A bypassing scan still caches the block it seeks to, read alone: a
        // reopened scan then starts from the cache, and a pass over many blocks
        // inserts one block per SST.
        let seek_block = if self.reverse {
            self.last_block
        } else {
            self.first_block
        };
        let cache_fill = if block_index == seek_block {
            CacheFill::Normal
        } else {
            self.cache_fill
        };
        let block = self.reader.read_cached_data_block_windowed(
            &handle,
            self.reader.handle.as_deref(),
            cache_fill,
            self.reverse,
            &span,
            &mut self.readahead,
        )?;
        self.block_entries = Some(BlockEntryCursor::new(
            block,
            self.reader.format_version,
            self.reverse,
            self.reader.data_budget.clone(),
            scratch,
        )?);
        Ok(true)
    }

    fn next_raw_entry(&mut self) -> MidgeResult<Option<state::ScanEntry>> {
        loop {
            let next = self
                .block_entries
                .as_mut()
                .map(BlockEntryCursor::next)
                .transpose()?
                .flatten();
            if let Some(entry) = next {
                if self
                    .start
                    .as_deref()
                    .is_some_and(|start| entry.key.as_ref() < start)
                    || self
                        .end
                        .as_deref()
                        .is_some_and(|end| entry.key.as_ref() >= end)
                {
                    continue;
                }
                return Ok(Some(entry));
            }
            let scratch = self
                .block_entries
                .take()
                .map(BlockEntryCursor::into_scratch)
                .unwrap_or_default();
            if !self.load_next_block(scratch)? {
                return Ok(None);
            }
        }
    }

    fn consider_entry(&self, best: &mut KeyState, entry: state::ScanEntry) -> MidgeResult<()> {
        if self.snapshot_seq != u64::MAX && entry.sequence > self.snapshot_seq {
            return Ok(());
        }
        SstFileIo::merge_newer_state(best, SstFileIo::state_from_scan_entry(entry))
    }

    fn next_state(&mut self) -> MidgeResult<Option<(Bytes, KeyState)>> {
        loop {
            let Some(first) = self
                .pending_entry
                .take()
                .map_or_else(|| self.next_raw_entry(), |entry| Ok(Some(entry)))?
            else {
                return Ok(None);
            };

            // A reference count, not a copy: the key is a slice of its
            // block's key arena (#945).
            let key = first.key.clone();
            let mut best = KeyState::Absent;
            self.consider_entry(&mut best, first)?;

            while let Some(entry) = self.next_raw_entry()? {
                if entry.key == key {
                    self.consider_entry(&mut best, entry)?;
                } else {
                    self.pending_entry = Some(entry);
                    break;
                }
            }

            if !matches!(best, KeyState::Absent) {
                let state = if self.raw_state {
                    best
                } else {
                    match best {
                        KeyState::Value(_, seq, expiration, _)
                            if cntryl_midge_core::common::time::is_expired_at(
                                expiration,
                                self.now_millis,
                            ) =>
                        {
                            KeyState::Tombstone(seq)
                        }
                        state => state,
                    }
                };
                return Ok(Some((key, state)));
            }
        }
    }
}

impl std::iter::Iterator for SstStateScan {
    type Item = MidgeResult<(Bytes, KeyState)>;

    fn next(&mut self) -> Option<Self::Item> {
        match &self.lifecycle {
            SstScanLifecycle::Failed(error) => return Some(Err(error.replay())),
            SstScanLifecycle::Exhausted
                if self.block_entries.is_none() && self.pending_entry.is_none() =>
            {
                return None;
            }
            SstScanLifecycle::Active | SstScanLifecycle::Exhausted => {}
        }

        match self.next_state() {
            Ok(Some(state)) => Some(Ok(state)),
            Ok(None) => {
                self.lifecycle = SstScanLifecycle::Exhausted;
                None
            }
            Err(error) => {
                self.block_entries = None;
                self.pending_entry = None;
                self.lifecycle = SstScanLifecycle::Failed(error);
                match &self.lifecycle {
                    SstScanLifecycle::Failed(error) => Some(Err(error.replay())),
                    SstScanLifecycle::Active | SstScanLifecycle::Exhausted => unreachable!(),
                }
            }
        }
    }
}

mod progress;
pub(crate) use progress::SstSummaryProgress;

mod block_index;
mod index;
mod io;
mod scan;
mod state;

impl SstFileIo {
    /// On-disk control metadata used by the V5 point benchmark.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn point_metadata_bytes(&self) -> MidgeResult<u64> {
        let index = self.index_entries()?;
        let last = index.handle(
            index
                .len()
                .checked_sub(1)
                .ok_or_else(|| MidgeError::InvalidArgument("empty point table".into()))?,
        );
        Ok(self.file_size() - (last.offset + last.size))
    }

    /// Create a new SST reader using the provided filesystem
    #[must_use]
    pub fn new(path_str: &str, fs: Arc<dyn Fs>) -> Self {
        Self {
            path: FsPath::new(path_str),
            fs,
            handle: None,
            footer: None,
            block_region_end: 0,
            // Readers without a cache never consume this placeholder. Cache
            // attachment requires a generation-scoped identity explicitly.
            sst_id: 0,
            block_bloom_filter: None,
            trie_reader: None,
            block_cache: None,
            data_budget: None,
            diagnostics: Arc::new(
                crate::sst::read_path_metrics::DetachedSstReadObserver::default(),
            ),
            index_entries: ArcSwapOption::empty(),
            format_version: SST_FORMAT_V5,
            index_kind: IndexKind::Sparse,
            smallest_key: None,
            largest_key: None,
            range_tombstone_handle: None,
            range_tombstones: Vec::new(),
            range_tombstone_index: None,
            metadata_budget: None,
            metadata_reservations: Vec::new(),
            accelerator_reservations: Vec::new(),
            accelerator_postponed: false,
        }
    }

    /// Open and load metadata from an SST file
    ///
    /// # Errors
    ///
    /// Returns an error when the SST footer, metadata, or backing file cannot be read.
    pub fn open(path_str: &str, fs: Arc<dyn Fs>) -> MidgeResult<Self> {
        let fs = fs
            .immutable_read_view(&FsPath::new(path_str))
            .map_err(FsError::into_midge)?
            .unwrap_or(fs);
        let mut reader = Self::new(path_str, fs);
        reader.load_metadata()?;
        let _ = reader.index_entries()?;
        reader.load_accelerators()?;
        Ok(reader)
    }

    /// Return the first data block, index, bloom, range-tombstone block, and
    /// exact footer bytes from this opened reader. The data block is decoded
    /// and the bloom block is deserialized before returning, preserving the
    /// production decoder checks used by the compatibility corpus.
    #[cfg(feature = "internal-testing")]
    pub fn decoder_fixture_blocks(&self) -> MidgeResult<DecoderFixtureBlocks> {
        let footer = self.footer.as_ref().ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::Internal(
                "SST footer is unavailable for decoder fixture".to_string(),
            )
        })?;
        let data = self.read_block(&self.index_entries()?.handle(0))?;
        let index = self.read_block(&footer.index_handle)?;
        let block_bloom_handle = footer.block_bloom_handle.ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::Internal(
                "SST block bloom is unavailable for decoder fixture".to_string(),
            )
        })?;
        let block_bloom = self.read_block(&block_bloom_handle)?;
        let range_handle = self.range_tombstone_handle.ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::Internal(
                "SST range tombstones are unavailable for decoder fixture".to_string(),
            )
        })?;
        let range_tombstones = self.read_block(&range_handle)?;
        if self.decode_scan_block(&data)?.len() == 0 {
            return Err(cntryl_midge_core::common::MidgeError::Internal(
                "SST decoder fixture data block is empty".to_string(),
            ));
        }
        BlockBloomFilter::deserialize(&block_bloom)?;
        let file = self.fs.open_read(&self.path).map_err(FsError::into_midge)?;
        let file_len = file.len().map_err(FsError::into_midge)?;
        let footer_len = crate::sst::types::SST_FOOTER_SIZE as u64;
        if file_len < footer_len {
            return Err(cntryl_midge_core::common::MidgeError::Internal(
                "SST decoder fixture is shorter than its footer".to_string(),
            ));
        }
        let footer_bytes = file
            .read_at(file_len - footer_len, footer_len)
            .map_err(FsError::into_midge)?;
        Ok(DecoderFixtureBlocks {
            data,
            index,
            block_bloom,
            range_tombstones,
            footer: footer_bytes,
        })
    }

    /// Open an SST while charging all eagerly retained metadata to `budget`.
    pub fn open_for_compaction(
        path_str: &str,
        fs: Arc<dyn Fs>,
        budget: impl Into<ReadMemory>,
    ) -> MidgeResult<Self> {
        Self::open_for_budget(path_str, fs, budget, false)
    }

    pub fn open_for_read(
        path_str: &str,
        fs: Arc<dyn Fs>,
        budget: impl Into<ReadMemory>,
    ) -> MidgeResult<Self> {
        Self::open_for_budget(path_str, fs, budget, true)
    }

    fn open_for_budget(
        path_str: &str,
        fs: Arc<dyn Fs>,
        budget: impl Into<ReadMemory>,
        load_accelerators: bool,
    ) -> MidgeResult<Self> {
        let budget = budget.into();
        let fs = fs
            .immutable_read_view(&FsPath::new(path_str))
            .map_err(FsError::into_midge)?
            .unwrap_or(fs);
        let mut reader = Self::new(path_str, fs);
        reader.metadata_reservations.push(budget.reserve(
            std::mem::size_of::<Self>().saturating_add(path_str.len()),
            "SST reader",
        )?);
        reader.metadata_budget = Some(budget);
        reader.load_metadata()?;
        if load_accelerators {
            let _index = reader.index_entries()?;
            if reader.index_entries.load_full().is_some() {
                reader.load_accelerators()?;
            }
        }
        Ok(reader)
    }

    /// Bytes this open reader keeps charged for its file's metadata.
    #[must_use]
    pub fn metadata_bytes(&self) -> usize {
        self.metadata_reservations
            .iter()
            .chain(&self.accelerator_reservations)
            .map(ResourceReservation::bytes)
            .sum::<usize>()
            .saturating_add(self.index_entries.load_full().map_or(0, |index| {
                index
                    .reservation
                    .as_ref()
                    .map_or(0, ResourceReservation::bytes)
            }))
    }

    /// Release what only speeds up lookups. A reader that merges whole files
    /// has no use for it once opening the file has checked it.
    #[must_use]
    pub fn without_accelerators(mut self) -> Self {
        self.trie_reader = None;
        self.block_bloom_filter = None;
        self.range_tombstone_index = None;
        self.accelerator_reservations = Vec::new();
        self
    }

    /// Whether later reads may reuse this reader. One that holds borrowed
    /// memory ends with the reads that share it, and one that missed the
    /// memory for its filter or an index should be opened again.
    #[must_use]
    pub fn is_reusable(&self) -> bool {
        if self.accelerator_postponed {
            return false;
        }
        let Some(memory) = &self.metadata_budget else {
            return true;
        };
        if self
            .metadata_reservations
            .iter()
            .any(|charge| memory.is_borrowed(charge))
        {
            return false;
        }
        let index = self.index_entries.load_full();
        index.is_none_or(|index| {
            index
                .reservation
                .as_ref()
                .is_none_or(|charge| !memory.is_borrowed(charge))
        })
    }

    pub fn file_size(&self) -> u64 {
        self.block_region_end
            .saturating_add(crate::sst::types::SST_FOOTER_SIZE as u64)
    }

    /// Stream a summary through the caller's filesystem abstraction.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn summarize_with_fs(path: &str, fs: Arc<dyn Fs>) -> MidgeResult<SstFileSummary> {
        Self::open(path, fs)?.into_streaming_summary()
    }

    pub fn summarize_with_fs_for_compaction(
        path: &str,
        fs: Arc<dyn Fs>,
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<SstFileSummary> {
        Self::open_for_compaction(path, fs, budget)?.into_streaming_summary()
    }

    /// Enable the block cache with a generation-scoped immutable SST identity.
    ///
    /// The identity must change when a logical path is replaced with different
    /// contents. Keeping it in the same operation makes unsafe path-derived
    /// cache identities unrepresentable.
    #[must_use]
    pub fn with_block_cache(mut self, cache: Arc<BlockCache>, sst_id: u64) -> Self {
        self.sst_id = sst_id;
        self.block_cache = Some(cache);
        self
    }

    /// Use the engine's working memory budget for decoded data reads.
    #[must_use]
    pub fn with_data_budget(mut self, budget: impl Into<ReadMemory>) -> Self {
        self.data_budget = Some(budget.into());
        self
    }

    /// Borrow validated range tombstones without allocating a second copy.
    #[must_use]
    pub fn range_tombstones_ref(&self) -> &[RangeTombstone] {
        &self.range_tombstones
    }

    /// The identity this reader's blocks are cached under.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn block_cache_sst_id(&self) -> u64 {
        self.sst_id
    }

    /// Attach the runtime that owns this reader's diagnostics.
    #[must_use]
    pub fn with_read_path_diagnostics(
        mut self,
        diagnostics: Arc<dyn crate::sst::read_path_metrics::SstReadObserver>,
    ) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    pub fn state_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        snapshot_seq: u64,
        now_millis: u64,
    ) -> SstStateScan {
        SstStateScan::new(
            Arc::clone(self),
            start,
            end,
            reverse,
            snapshot_seq,
            now_millis,
        )
    }

    pub fn raw_state_scan(
        self: &Arc<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        snapshot_seq: u64,
        cache_fill: CacheFill,
    ) -> SstStateScan {
        let mut scan = self.state_scan(start, end, reverse, snapshot_seq, 0);
        scan.raw_state = true;
        scan.cache_fill = cache_fill;
        scan
    }

    pub fn newer_overlapping_range_tombstone_seq(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        threshold: u64,
    ) -> Option<u64> {
        self.range_tombstones
            .iter()
            .find(|range| {
                range.seq > threshold
                    && end.is_none_or(|end| range.start.as_slice() < end)
                    && start.is_none_or(|start| range.end.as_slice() > start)
            })
            .map(|range| range.seq)
    }

    fn into_streaming_summary(self) -> MidgeResult<SstFileSummary> {
        use crate::sst::traits::SstStateReader;

        let size_bytes = self
            .fs
            .metadata(&self.path)
            .map_err(FsError::into_midge)?
            .len;
        let budget = self
            .metadata_budget
            .as_ref()
            .map(|memory| memory.share().clone());
        let mut accumulator = SstSummaryProgress::default();
        for range in &self.range_tombstones {
            accumulator.observe(size_bytes, &range.start, range.seq, budget.as_ref())?;
            accumulator.observe(size_bytes, &range.end, range.seq, budget.as_ref())?;
        }
        let mut cursor =
            Box::new(self).raw_version_cursor_with_budget(None, None, budget.clone())?;
        for version in &mut cursor {
            let version = version?;
            accumulator.observe(size_bytes, &version.key, version.seq, budget.as_ref())?;
            accumulator.observe_expiration(version.expiration);
        }
        accumulator
            .summary
            .ok_or_else(|| MidgeError::Corruption("SST contains no publishable entries".into()))
    }
}

#[cfg(test)]
mod tests;
