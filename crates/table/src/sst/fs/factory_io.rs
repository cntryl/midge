//! Factory for creating `io::Fs-backed` SST readers and writers

use crate::sst::traits::{DynSstWriter, SstFactory};
use cntryl_midge_core::common::MidgeResult;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use self::sink::BlockSink;
use cntryl_midge_core::io::Fs;

use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::types::{EntryType, RangeTombstone};

/// SST factory that uses the `io::Fs` abstraction.
///
/// Readers and writers both address `fs`: a writer carries it from creation
/// and publishes through [`cntryl_midge_core::io::staging`], so mock and fault-injecting
/// filesystems observe the staging write, fsync, rename, and directory sync
/// that publish an SST. Writers map their target onto `fs` and refuse a target
/// outside its root rather than publishing somewhere the caller did not name.
pub struct FsSstFactoryIo {
    write_limiter: Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
    fs: Arc<dyn Fs>,
    block_size: usize,
    compression_policy: CompressionPolicy,
    scratch_outstanding: Arc<std::sync::atomic::AtomicUsize>,
    compaction_scratch_directory: Option<std::path::PathBuf>,
    reader_metadata_limit: Option<usize>,
}

impl FsSstFactoryIo {
    pub fn create_for_flush(
        &self,
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Box<dyn DynSstWriter>> {
        let mut writer = FsSstWriter::new_with_budget(
            Arc::clone(&self.fs),
            self.compression_policy.clone(),
            self.block_size,
            Some(budget.clone()),
        );
        writer.streaming = Some(StreamingState::new_tracked(
            Some(budget),
            self.output_fs(),
            Arc::clone(&self.scratch_outstanding),
            self.compaction_scratch_directory.as_deref(),
        )?);
        writer.set_write_limiter(self.write_limiter.clone());
        Ok(Box::new(writer))
    }
    /// Create a new factory with a custom filesystem implementation
    pub fn new(fs: Arc<dyn Fs>, block_size: usize) -> Self {
        Self {
            write_limiter: None,
            fs,
            block_size,
            compression_policy: CompressionPolicy::default(),
            scratch_outstanding: Arc::default(),
            compaction_scratch_directory: None,
            reader_metadata_limit: None,
        }
    }

    #[must_use]
    pub fn with_write_limiter(
        mut self,
        limiter: Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
    ) -> Self {
        self.write_limiter = limiter;
        self
    }

    /// Keep build scratch in `directory`, a location in the output filesystem.
    #[must_use]
    pub fn with_compaction_scratch_directory(mut self, directory: std::path::PathBuf) -> Self {
        self.compaction_scratch_directory = Some(directory);
        self
    }

    /// Let compaction start a new file before the index, filter and range
    /// tombstones of the current one exceed `bytes`.
    #[must_use]
    pub fn with_reader_metadata_limit(mut self, bytes: Option<usize>) -> Self {
        self.reader_metadata_limit = bytes;
        self
    }

    /// Create with custom block size
    #[cfg(test)]
    #[must_use]
    pub fn with_block_size(mut self, block_size: usize) -> Self {
        self.block_size = block_size;
        self
    }

    /// Set the compression policy for SST blocks produced by this factory.
    #[must_use]
    pub fn with_compression_policy(mut self, policy: CompressionPolicy) -> Self {
        self.compression_policy = policy;
        self
    }

    /// Open an SST file using the `io::Fs` backend
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or parsed as an SST reader.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn open(&self, path: &Path) -> MidgeResult<Box<dyn crate::sst::traits::SstReaderExt>> {
        self.open_internal(path, None)
    }

    fn open_internal(
        &self,
        path: &Path,
        budget: Option<cntryl_midge_core::common::resource_budget::ResourceBudget>,
    ) -> MidgeResult<Box<dyn crate::sst::traits::SstReaderExt>> {
        let path_str = path.to_str().unwrap_or("").to_string();
        let start = std::time::Instant::now();
        let reader = if let Some(budget) = budget {
            super::SstFileIo::open_for_compaction(&path_str, Arc::clone(&self.fs), budget)?
                .without_accelerators()
        } else {
            super::SstFileIo::open(&path_str, Arc::clone(&self.fs))?
        };
        let elapsed = start.elapsed();
        // Try to gather file size for diagnostics (best-effort)
        let size = self
            .fs
            .metadata(&cntryl_midge_core::io::FsPath::new(path_str.as_str()))
            .ok()
            .map_or(0, |m| m.len);
        tracing::info!(path = ?path, size_bytes = size, open_ms = elapsed.as_secs_f64() * 1000.0, "sst reader opened");
        Ok(Box::new(reader))
    }
}

/// Write an SST whose single entry holds an uncompressed value larger than the
/// decompressed-block ceiling, exactly as the writer produced before that
/// admission limit existed.
///
/// Compaction owns the round-trip assertion for these files, so the fixture is
/// built here — where the writer's pending-entry representation lives — and the
/// behaviour is asserted in `crate::compaction`.
#[cfg(any(test, feature = "internal-testing"))]
pub fn write_legacy_oversized_uncompressed_sst(
    fs: Arc<dyn Fs>,
    path: &Path,
    key: &[u8],
    value: Vec<u8>,
    sequence: u64,
) -> MidgeResult<()> {
    let mut legacy = FsSstWriter::new(
        fs,
        CompressionPolicy::Fixed(cntryl_midge_core::codec::CompressionAlgo::None),
        4096,
    );
    legacy.entries.push(PendingEntry {
        key: key.to_vec(),
        value: Some(value),
        sequence,
        op_type: EntryType::Put,
        expiration: Some(u64::MAX),
    });
    super::finish_writer_to_path(Box::new(legacy), path)
}

/// Range metadata and the exact sizing bound for the retained entries.
#[derive(Default)]
struct RetainedRanges {
    entries: Vec<RangeTombstone>,
    encoded_bound: usize,
}

impl RetainedRanges {
    fn push(&mut self, range: RangeTombstone) {
        let growth = crate::memtable::size_bound::range_bytes(range.start.len(), range.end.len());
        self.entries.push(range);
        self.encoded_bound = self.encoded_bound.saturating_add(growth);
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &RangeTombstone> {
        self.entries.iter().inspect(|_| {
            #[cfg(test)]
            size_preflight_tests::record_visit();
        })
    }
}

impl std::ops::Deref for RetainedRanges {
    type Target = [RangeTombstone];

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

/// Simple in-memory SST writer that applies block-level compression.
pub(super) struct FsSstWriter {
    write_limiter: Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
    /// Filesystem this writer publishes through, injected by the factory so
    /// staging writes, fsyncs, the rename, and the directory sync all reach
    /// the same backend the factory reads from.
    fs: Arc<dyn Fs>,
    entries: Vec<PendingEntry>,
    range_tombstones: RetainedRanges,
    block_size: usize,
    compression_policy: CompressionPolicy,
    /// Activated only by `add_sorted_with_meta`, which is the compaction
    /// contract. Complete encoded blocks are spilled to a scratch file rather
    /// than retained as logical entries until finalization.
    streaming: Option<StreamingState>,
    budget: Option<cntryl_midge_core::common::resource_budget::ResourceBudget>,
    range_tombstone_reservations:
        Vec<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    /// Only budgeted compaction writers may rewrite existing entries beyond
    /// new-write admission limits. Oversized output blocks stay uncompressed.
    preserve_legacy_entries: bool,
}

#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub sequence: u64,
    pub op_type: EntryType,
    pub expiration: Option<u64>,
}
pub(crate) use pipeline::BlockPipeline;

struct StreamingState {
    sink: sink::ScratchBlockSink,
    pipeline: pipeline::BlockPipeline,
}

impl StreamingState {
    /// Untracked scratch at the root of the writer's output filesystem.
    fn new(
        budget: Option<cntryl_midge_core::common::resource_budget::ResourceBudget>,
        fs: &Arc<dyn Fs>,
    ) -> MidgeResult<Self> {
        let fs = fs.local_output_view().unwrap_or_else(|| Arc::clone(fs));
        Self::new_tracked(budget, fs, Arc::default(), None)
    }

    fn new_tracked(
        budget: Option<cntryl_midge_core::common::resource_budget::ResourceBudget>,
        fs: Arc<dyn Fs>,
        outstanding: Arc<std::sync::atomic::AtomicUsize>,
        directory: Option<&Path>,
    ) -> MidgeResult<Self> {
        Ok(Self {
            sink: sink::ScratchBlockSink::new(budget, fs, outstanding, directory)?,
            pipeline: pipeline::BlockPipeline::new(),
        })
    }
}

impl DynSstWriter for FsSstWriter {
    fn encoded_size_upper_bound_after_sorted_entry(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Option<usize> {
        // A new block may add one index/trie boundary, filter framing and two
        // key bounds. Its uncompressed data includes at most 32 framing bytes;
        // doubling the payload also covers fixed-compressor expansion.
        self.encoded_size_upper_bound().map(|bound| {
            bound
                .saturating_add(512)
                .saturating_add(key.len().saturating_mul(12))
                .saturating_add(value.map_or(0, <[u8]>::len).saturating_mul(2))
        })
    }

    fn additional_range_tombstone_size_upper_bound(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Option<usize> {
        Some(crate::memtable::size_bound::range_bytes(
            start.len(),
            end.len(),
        ))
    }

    fn encoded_size_upper_bound(&self) -> Option<usize> {
        // A trie has at most two nodes per boundary key; each node and edge
        // uses fewer than 64 bytes of integer framing. Key payloads also
        // appear in the block index and the two metadata bounds. The factors
        // below allow their copies plus worst-case fixed-compressor growth.
        let fixed = self
            .range_tombstones
            .encoded_bound
            .saturating_add(crate::memtable::size_bound::FIXED_SST_BYTES);
        let Some(streaming) = &self.streaming else {
            return Some(self.entries.iter().fold(fixed, |total, entry| {
                total.saturating_add(crate::memtable::size_bound::point_bytes(
                    entry.key.len(),
                    entry.value.as_ref().map_or(0, Vec::len),
                ))
            }));
        };
        let pipeline = &streaming.pipeline;
        let index = pipeline.block_index_entries.encoded_bound();
        let current_index = pipeline.current_first_key.as_ref().map_or(0, |key| {
            256usize.saturating_add(key.len().saturating_mul(8))
        });
        let current_bloom = crate::sst::bloom::BloomWriter::data_block_size_bytes(
            pipeline.current_block_keys.len(),
        );
        let key_bounds = pipeline
            .smallest_key
            .as_ref()
            .map_or(0, Vec::len)
            .saturating_add(pipeline.largest_key.as_ref().map_or(0, Vec::len))
            .saturating_mul(2);
        Some(
            fixed
                .saturating_add(
                    usize::try_from(streaming.sink.offset().unwrap_or(u64::MAX))
                        .unwrap_or(usize::MAX),
                )
                .saturating_add(
                    pipeline
                        .current_block
                        .len()
                        .saturating_add(
                            pipeline
                                .restart_offsets
                                .len()
                                .saturating_add(1)
                                .saturating_mul(4),
                        )
                        .saturating_mul(2),
                )
                .saturating_add(index)
                .saturating_add(current_index)
                .saturating_add(key_bounds)
                .saturating_add(
                    pipeline
                        .block_bloom
                        .size_bytes()
                        .saturating_add(current_bloom)
                        .saturating_mul(2),
                ),
        )
    }

    fn reader_metadata_bytes(&self) -> usize {
        self.streaming.as_ref().map_or(0, |streaming| {
            streaming
                .pipeline
                .block_index_entries
                .retained_bytes()
                .saturating_add(streaming.pipeline.filter_bytes())
        })
    }

    fn estimated_size_bytes(&self) -> usize {
        if let Some(streaming) = &self.streaming {
            let pipeline = &streaming.pipeline;
            let persisted =
                usize::try_from(streaming.sink.offset().unwrap_or(u64::MAX)).unwrap_or(usize::MAX);
            let index = pipeline.block_index_entries.retained_bytes();
            let bloom = pipeline.filter_bytes();
            return persisted
                .saturating_add(pipeline.current_block.len())
                .saturating_add(index.saturating_mul(2))
                .saturating_add(bloom)
                .saturating_add(16 * 1024);
        }
        self.entries.iter().fold(0usize, |total, entry| {
            total
                .saturating_add(entry.key.len())
                .saturating_add(entry.value.as_ref().map_or(0, Vec::len))
                .saturating_add(32)
        })
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn add_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        Self::writable_entry_type(op_type)?;
        if value.is_none() && op_type != EntryType::Delete {
            return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                "SST value writes require a value, including an empty value".into(),
            ));
        }
        if !self.preserve_legacy_entries {
            crate::sst::encoding::validate_entry_size(key.len(), value.map_or(0, <[u8]>::len))?;
        }
        if self.streaming.is_some() {
            return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                "cannot append unordered entries after sorted SST streaming has started"
                    .to_string(),
            ));
        }
        self.entries.push(PendingEntry {
            key: key.to_vec(),
            value: value.map(<[u8]>::to_vec),
            sequence: seq,
            op_type,
            expiration,
        });
        Ok(())
    }

    fn add_sorted_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        Self::writable_entry_type(op_type)?;
        if value.is_none() && op_type != EntryType::Delete {
            return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                "SST value writes require a value, including an empty value".into(),
            ));
        }
        if !self.preserve_legacy_entries {
            crate::sst::encoding::validate_entry_size(key.len(), value.map_or(0, <[u8]>::len))?;
        }
        if !self.entries.is_empty() {
            return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                "cannot start sorted SST streaming after unordered entries were added".to_string(),
            ));
        }
        if self.streaming.is_none() {
            self.streaming = Some(StreamingState::new(self.budget.clone(), &self.fs)?);
        }

        let block_size = self.block_size;
        let compression_policy = self.compression_policy.clone();
        let retained_bytes = std::mem::size_of::<PendingEntry>()
            .saturating_add(key.len().saturating_mul(4))
            .saturating_add(value.map_or(0, <[u8]>::len))
            .saturating_add(64);
        let streaming = self
            .streaming
            .as_mut()
            .expect("streaming state is initialized above");
        let entry_reservation = streaming.sink.reserve_entry(retained_bytes)?;
        let entry = PendingEntry {
            key: key.to_vec(),
            value: value.map(<[u8]>::to_vec),
            sequence: seq,
            op_type,
            expiration,
        };
        streaming.pipeline.append_sorted_entry(
            &mut streaming.sink,
            entry,
            block_size,
            &compression_policy,
            entry_reservation,
        )
    }

    fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
        if !self.preserve_legacy_entries {
            crate::sst::types::validate_range_tombstone_size(start.len(), end.len())?;
        }
        let retained_bytes = std::mem::size_of::<RangeTombstone>()
            .saturating_add(start.len())
            .saturating_add(end.len())
            .saturating_add(if self.range_tombstones.is_empty() {
                std::mem::size_of::<usize>()
            } else {
                0
            });
        let reservation = self
            .budget
            .as_ref()
            .map(|budget| budget.reserve(retained_bytes, "SST range tombstone metadata"))
            .transpose()?;
        self.range_tombstones
            .push(RangeTombstone::new(start.to_vec(), end.to_vec(), seq));
        if let Some(reservation) = reservation {
            self.range_tombstone_reservations.push(reservation);
        }
        Ok(())
    }

    fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
        self.finalize_to_path(path).map(|_| ())
    }

    fn finish_to_path_with_summary(
        self: Box<Self>,
        path: &Path,
    ) -> MidgeResult<Option<crate::sst::traits::FinalizedSst>> {
        self.finalize_to_path(path).map(Some)
    }

    fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
        let FsSstWriter {
            entries,
            range_tombstones,
            block_size,
            compression_policy,
            streaming,
            ..
        } = *self;

        if let Some(streaming) = streaming {
            let scratch =
                Self::finish_streaming(streaming, &range_tombstones, &compression_policy)?;
            let mut bytes = Vec::new();
            scratch
                .reader()
                .read_to_end(&mut bytes)
                .map_err(cntryl_midge_core::common::MidgeError::Io)?;
            scratch.close()?;
            return Ok(bytes);
        }

        Self::finish_buffered(entries, &range_tombstones, block_size, &compression_policy)
    }
}

impl FsSstWriter {
    fn set_write_limiter(
        &mut self,
        limiter: Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
    ) {
        self.write_limiter.clone_from(&limiter);
        if let Some(streaming) = &mut self.streaming {
            streaming.sink.set_write_limiter(limiter);
        }
    }

    fn logical_summary(&self) -> crate::sst::traits::FinalizedSst {
        let mut smallest_key = None;
        let mut largest_key = None;
        let mut smallest_seq = None;
        let mut largest_seq = 0;
        let mut earliest_expiration_millis = None;
        let point_count = if let Some(streaming) = &self.streaming {
            smallest_key.clone_from(&streaming.pipeline.smallest_key);
            largest_key.clone_from(&streaming.pipeline.largest_key);
            smallest_seq = streaming.pipeline.smallest_sequence;
            largest_seq = streaming.pipeline.largest_sequence;
            earliest_expiration_millis = streaming.pipeline.earliest_expiration_millis;
            streaming.pipeline.point_count
        } else {
            for entry in &self.entries {
                if let Some(expiration) = entry.expiration {
                    earliest_expiration_millis = Some(
                        earliest_expiration_millis
                            .map_or(expiration, |previous: u64| previous.min(expiration)),
                    );
                }
                Self::update_key_bounds(&mut smallest_key, &mut largest_key, &entry.key);
                smallest_seq =
                    Some(smallest_seq.map_or(entry.sequence, |seq: u64| seq.min(entry.sequence)));
                largest_seq = largest_seq.max(entry.sequence);
            }
            self.entries.len() as u64
        };
        for tombstone in self.range_tombstones.iter() {
            Self::update_key_bounds(&mut smallest_key, &mut largest_key, &tombstone.start);
            Self::update_key_bounds(&mut smallest_key, &mut largest_key, &tombstone.end);
            smallest_seq = Some(smallest_seq.map_or(tombstone.seq, |seq| seq.min(tombstone.seq)));
            largest_seq = largest_seq.max(tombstone.seq);
        }
        crate::sst::traits::FinalizedSst {
            summary: smallest_key
                .zip(largest_key)
                .map(|(smallest_key, largest_key)| super::SstFileSummary {
                    earliest_expiration_millis,
                    size_bytes: 0,
                    smallest_key,
                    largest_key,
                    smallest_seq: smallest_seq.expect("nonempty SST has a sequence"),
                    largest_seq,
                }),
            size_bytes: 0,
            content_crc32c: 0,
            point_count,
            range_count: self.range_tombstones.len() as u64,
        }
    }

    fn finalize_to_path(
        self: Box<Self>,
        path: &Path,
    ) -> MidgeResult<crate::sst::traits::FinalizedSst> {
        let mut finalized = self.logical_summary();
        if self.streaming.is_none() {
            let fs = Arc::clone(&self.fs);
            let bytes = self.finish_bytes()?;
            crate::sst::fs::persist_sst_bytes_to_path(&fs, &bytes, path)?;
            finalized.size_bytes = bytes.len() as u64;
            finalized.content_crc32c = crc32c::crc32c(&bytes);
            if let Some(summary) = &mut finalized.summary {
                summary.size_bytes = finalized.size_bytes;
            }
            return Ok(finalized);
        }

        let FsSstWriter {
            write_limiter,
            fs,
            entries,
            range_tombstones,
            block_size: _,
            compression_policy,
            streaming,
            budget: _,
            range_tombstone_reservations: _range_tombstone_reservations,
            preserve_legacy_entries: _,
        } = *self;
        debug_assert!(entries.is_empty());
        let scratch = Self::finish_streaming(
            streaming.expect("streaming writer checked above"),
            &range_tombstones,
            &compression_policy,
        )?;
        let mut reader = cntryl_midge_core::common::write_rate::RateLimitedReader::new(
            scratch.reader(),
            write_limiter,
        );
        let result = crate::sst::fs::persist_sst_stream_with_identity(&fs, &mut reader, path);
        let cleanup = scratch.close();
        let (size, crc) = result?;
        cleanup?;
        finalized.size_bytes = size;
        finalized.content_crc32c = crc;
        if let Some(summary) = &mut finalized.summary {
            summary.size_bytes = size;
        }
        Ok(finalized)
    }
}

impl SstFactory for FsSstFactoryIo {
    fn fork_for_worker(&self) -> Option<Arc<dyn SstFactory>> {
        Some(Arc::new(Self {
            fs: Arc::clone(&self.fs),
            block_size: self.block_size,
            compression_policy: self.compression_policy.clone(),
            scratch_outstanding: Arc::default(),
            compaction_scratch_directory: self.compaction_scratch_directory.clone(),
            reader_metadata_limit: self.reader_metadata_limit,
            write_limiter: self.write_limiter.clone(),
        }))
    }
    fn reader_metadata_limit(&self) -> Option<usize> {
        self.reader_metadata_limit
    }
    fn output_fs(&self) -> Arc<dyn Fs> {
        self.fs
            .local_output_view()
            .unwrap_or_else(|| Arc::clone(&self.fs))
    }

    fn compaction_scratch_cleanup_verified(&self) -> bool {
        self.scratch_outstanding
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
    }
    /// Create a new SST writer
    #[cfg(any(test, feature = "internal-testing"))]
    fn create(&self) -> MidgeResult<Box<dyn DynSstWriter>> {
        Ok(Box::new(FsSstWriter::new(
            Arc::clone(&self.fs),
            self.compression_policy.clone(),
            self.block_size,
        )))
    }

    fn create_for_compaction(
        &self,
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Box<dyn DynSstWriter>> {
        let mut writer = FsSstWriter::new_with_budget(
            Arc::clone(&self.fs),
            self.compression_policy.clone(),
            self.block_size,
            Some(budget.clone()),
        );
        writer.streaming = Some(StreamingState::new_tracked(
            Some(budget),
            self.output_fs(),
            Arc::clone(&self.scratch_outstanding),
            self.compaction_scratch_directory.as_deref(),
        )?);
        writer.preserve_legacy_entries = true;
        writer.set_write_limiter(self.write_limiter.clone());
        Ok(Box::new(writer))
    }

    /// Open an existing SST file
    #[cfg(any(test, feature = "internal-testing"))]
    fn open(&self, path: &Path) -> MidgeResult<Box<dyn crate::sst::traits::SstReaderExt>> {
        FsSstFactoryIo::open(self, path)
    }

    fn open_for_compaction(
        &self,
        path: &Path,
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Box<dyn crate::sst::traits::SstReaderExt>> {
        self.open_internal(path, Some(budget))
    }
}

mod pipeline;
mod sink;

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "factory_io/tests/size_preflights.rs"]
mod size_preflight_tests;
