use super::block_index::BlockIndex;
use super::{BlockHandle, IndexEntries, IndexLease, SstFileIo};
use crate::sst::cache::{CacheFill, CacheKey};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::File;
use std::sync::Arc;

impl SstFileIo {
    pub(super) fn parse_index_entries(&self) -> MidgeResult<BlockIndex> {
        self.parse_index_entries_from(None)
    }

    pub(super) fn parse_index_entries_from(
        &self,
        file: Option<&dyn File>,
    ) -> MidgeResult<BlockIndex> {
        let footer = self
            .footer
            .as_ref()
            .ok_or_else(|| MidgeError::Corruption("No footer".into()))?;

        let index_data = file.map_or_else(
            || self.read_block(&footer.index_handle),
            |file| self.read_block_from(file, &footer.index_handle),
        )?;
        let index = self.decode_index_entries(&index_data)?;
        self.validate_nonoverlapping_references(&index)?;
        Ok(index)
    }

    pub(super) fn decode_index_entries(&self, index_data: &[u8]) -> MidgeResult<BlockIndex> {
        BlockIndex::decode(index_data, self.block_region_end)
    }

    pub(super) fn index_entries(&self) -> MidgeResult<IndexEntries> {
        self.index_entries_from(None)
    }

    pub(super) fn index_entries_from(&self, file: Option<&dyn File>) -> MidgeResult<IndexEntries> {
        if let Some(cached) = self.index_entries.load_full() {
            return Ok(cached);
        }

        let parsed = Arc::new(self.load_index_lease_from(file)?);
        let borrowed = parsed.reservation.as_ref().is_some_and(|reservation| {
            self.metadata_budget
                .as_ref()
                .is_some_and(|memory| memory.is_borrowed(reservation))
        });
        if borrowed {
            return Ok(parsed);
        }
        // Concurrent cold readers may parse the same immutable index more
        // than once. Publishing either equivalent result is safe, and avoids
        // placing a mutex in every subsequent point-read hot path.
        self.index_entries.store(Some(Arc::clone(&parsed)));
        Ok(parsed)
    }

    pub(super) fn ephemeral_index_entries_from(
        &self,
        file: Option<&dyn File>,
    ) -> MidgeResult<IndexEntries> {
        if let Some(cached) = self.index_entries.load_full() {
            return Ok(cached);
        }
        self.load_index_lease_from(file).map(Arc::new)
    }

    fn load_index_lease_from(&self, _file: Option<&dyn File>) -> MidgeResult<IndexLease> {
        let index_handle = self
            .footer
            .as_ref()
            .ok_or_else(|| MidgeError::Corruption("No footer".into()))?
            .index_handle;
        let block = self.read_metadata_block(&index_handle, "SST index")?;
        let mut reservation = self.reserve_required_metadata(
            super::block_index::BlockIndex::memory_bound(&block.bytes),
            "SST index",
        )?;
        let index = self.decode_index_entries(&block.bytes)?;
        drop(block);
        self.validate_nonoverlapping_references(&index)?;
        if let Some(charge) = &mut reservation {
            charge.resize(index.retained_bytes(), "SST index")?;
        }
        Ok(IndexLease {
            index,
            reservation: self.settle_required_metadata(reservation),
        })
    }

    pub(super) fn key_outside_persisted_range(&self, key: &[u8]) -> bool {
        self.smallest_key
            .as_ref()
            .zip(self.largest_key.as_ref())
            .is_some_and(|(smallest_key, largest_key)| {
                key < smallest_key.as_slice() || key > largest_key.as_slice()
            })
    }

    pub(super) fn range_outside_persisted_bounds(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> bool {
        self.smallest_key
            .as_ref()
            .zip(self.largest_key.as_ref())
            .is_some_and(|(smallest_key, largest_key)| {
                end.is_some_and(|end| end <= smallest_key.as_slice())
                    || start.is_some_and(|start| start > largest_key.as_slice())
            })
    }

    fn trie_search_bounds(&self, index: &BlockIndex, key: &[u8]) -> Option<(usize, usize)> {
        let last_index = index.len().checked_sub(1)?;
        let trie = self.trie_reader.as_ref()?;
        let block_index = trie
            .find_block(key)
            .or_else(|| trie.seek_next(key))
            .and_then(|block_index| usize::try_from(block_index).ok())
            .filter(|block_index| *block_index <= last_index)?;
        let first = block_index.saturating_sub(1);
        // A successor with duplicate boundaries points at its last block.
        // Trust a hint only when the omitted index entries cannot contain the
        // query's predecessor; otherwise search the complete sparse index.
        let lower_brackets = first == 0 || index.key(first) <= key;
        let upper_brackets = block_index == last_index || index.key(block_index + 1) > key;
        (lower_brackets && upper_brackets).then_some((first, block_index))
    }

    fn search_bounds(&self, index: &BlockIndex, key: &[u8]) -> Option<(usize, usize)> {
        if self.key_outside_persisted_range(key) {
            return None;
        }

        if let Some(bounds) = self.trie_search_bounds(index, key) {
            return Some(bounds);
        }

        Some((0, index.len().checked_sub(1)?))
    }

    /// The blocks that can hold keys in `[start, end]`, clamped to `index`;
    /// `None` when no block can. Every range reader selects blocks here.
    pub(super) fn block_span(
        &self,
        index: &BlockIndex,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Option<std::ops::RangeInclusive<usize>> {
        let last = index.len().checked_sub(1)?;
        let first_block = start
            .and_then(|key| self.candidate_block_indices(index, key))
            .map_or(0, |range| *range.start());
        let last_block = end
            .and_then(|key| self.candidate_block_indices(index, key))
            .map_or(last, |range| *range.end())
            .min(last);
        (first_block <= last_block).then_some(first_block..=last_block)
    }

    pub(super) fn candidate_block_indices(
        &self,
        index: &BlockIndex,
        key: &[u8],
    ) -> Option<std::ops::RangeInclusive<usize>> {
        if index.is_empty() {
            return None;
        }

        let (mut start_bound, end_bound) = self.search_bounds(index, key)?;

        if start_bound > end_bound {
            start_bound = end_bound;
        }
        start_bound = start_bound.saturating_sub(1);

        let mut left = start_bound;
        let mut right = end_bound + 1;
        while left < right {
            let mid = usize::midpoint(left, right);
            if index.key(mid) <= key {
                left = mid + 1;
            } else {
                right = mid;
            }
        }

        let last_candidate = if left == start_bound {
            start_bound
        } else {
            left - 1
        };
        let mut first_candidate = last_candidate;

        // A single logical key can span arbitrarily many data blocks when it
        // has large or numerous retained versions. The trie deliberately
        // keeps the last block id for duplicate block-boundary keys, so its
        // narrow search window is only a lookup accelerator. Expand through
        // the complete equal-key run before selecting the predecessor block
        // that may contain the first versions of the key.
        while first_candidate > 0 && index.key(first_candidate - 1) == key {
            first_candidate -= 1;
        }

        if index.key(first_candidate) == key && first_candidate > 0 {
            first_candidate -= 1;
        }

        Some(first_candidate..=last_candidate)
    }

    pub(super) fn candidate_data_blocks<'a>(
        &self,
        index: &'a BlockIndex,
        key: &[u8],
    ) -> impl ExactSizeIterator<Item = (usize, BlockHandle)> + 'a {
        let blocks = self
            .candidate_block_indices(index, key)
            .map_or(0..0, |range| *range.start()..*range.end() + 1);
        blocks.map(|idx| (idx, index.handle(idx)))
    }

    pub(super) fn read_cached_data_block(&self, handle: &BlockHandle) -> MidgeResult<bytes::Bytes> {
        self.read_cached_data_block_from(handle, self.handle.as_deref(), CacheFill::Normal)
    }

    /// Serve a data block from the cache or the file; a miss is inserted only
    /// under [`CacheFill::Normal`], so scans can read without evicting the
    /// point-read working set (#944).
    pub(super) fn read_cached_data_block_from(
        &self,
        handle: &BlockHandle,
        file: Option<&dyn File>,
        cache_fill: CacheFill,
    ) -> MidgeResult<bytes::Bytes> {
        let cache_key = CacheKey::for_data(self.sst_id, handle.offset);
        let read_metrics = self.diagnostics.sst_metrics();

        if let Some(ref cache) = self.block_cache {
            if let Some(cached_value) = cache.get(&cache_key) {
                read_metrics.record_block_cache_hit();
                self.diagnostics.record_block_cache_lookup(true);
                Ok(cached_value.data)
            } else {
                read_metrics.record_block_cache_miss();
                self.diagnostics.record_block_cache_lookup(false);
                let (bytes, cacheable) = self.read_data_block(handle, file)?;
                // Immutable cached blocks carry a checked restart directory.
                // Cache hits need only constant framing and binary key probes.
                crate::sst::data_block::DataBlockLayout::parse(&bytes)?;
                read_metrics.record_data_block_read();
                if cacheable && cache_fill == CacheFill::Normal {
                    cache.put(cache_key, &bytes);
                }
                Ok(bytes)
            }
        } else {
            let (bytes, _) = self.read_data_block(handle, file)?;
            crate::sst::data_block::DataBlockLayout::parse(&bytes)?;
            read_metrics.record_data_block_read();
            Ok(bytes)
        }
    }

    /// Like [`Self::read_cached_data_block_from`], but a scan that bypasses the
    /// cache reads ahead: a miss fetches the next readahead window of the block
    /// region in the scan's direction, and later blocks inside it are served
    /// from that buffer, so a long scan costs one read per window instead of
    /// one per block (#945). Each window doubles the next, from
    /// [`INITIAL_READAHEAD_BYTES`] up to [`READAHEAD_BYTES`], so a scan that
    /// stops after a few blocks never pays for a full window. Small scans fill
    /// the cache instead and read one block at a time, since their next block
    /// is rarely wanted.
    pub(super) fn read_cached_data_block_windowed(
        &self,
        handle: &BlockHandle,
        file: Option<&dyn File>,
        cache_fill: CacheFill,
        reverse: bool,
        span: &std::ops::Range<u64>,
        readahead: &mut ScanReadahead,
    ) -> MidgeResult<bytes::Bytes> {
        let (Some(file), CacheFill::Bypass) = (file, cache_fill) else {
            return self.read_cached_data_block_from(handle, file, cache_fill);
        };
        let cache_key = CacheKey::for_data(self.sst_id, handle.offset);
        let read_metrics = self.diagnostics.sst_metrics();
        if let Some(cache) = &self.block_cache {
            if let Some(cached_value) = cache.get(&cache_key) {
                read_metrics.record_block_cache_hit();
                self.diagnostics.record_block_cache_lookup(true);
                return Ok(cached_value.data);
            }
            read_metrics.record_block_cache_miss();
            self.diagnostics.record_block_cache_lookup(false);
        }
        Self::validate_block_handle(*handle, self.block_region_end, "referenced")?;
        let window = &mut readahead.window;
        let frame = if let Some(frame) = window.as_ref().and_then(|window| window.frame(handle)) {
            frame
        } else {
            *window = None;
            let desired = readahead.next_bytes;
            let Some(fetched) = self.try_read_window(file, handle, reverse, span, desired)? else {
                return self
                    .read_data_block(handle, Some(file))
                    .and_then(|(block, _)| {
                        crate::sst::data_block::DataBlockLayout::parse(&block)?;
                        read_metrics.record_data_block_read();
                        Ok(block)
                    });
            };
            let frame = fetched
                .frame(handle)
                .ok_or_else(|| MidgeError::Internal("read window misses its block".into()))?;
            *window = Some(fetched);
            readahead.next_bytes = desired.saturating_mul(2).min(READAHEAD_BYTES);
            frame
        };
        let decoded = Self::decode_framed_block(&frame, |size| self.reserve_decoded_data(size));
        drop(frame);
        let block = match decoded {
            Ok((block, charge)) => Self::retain_data_bytes(block, charge),
            Err(MidgeError::ResourceLimit(_)) => {
                *window = None;
                self.read_data_block(handle, Some(file))?.0
            }
            Err(error) => return Err(error),
        };
        crate::sst::data_block::DataBlockLayout::parse(&block)?;
        read_metrics.record_data_block_read();
        Ok(block)
    }

    /// Fetch the window that starts at `handle` going forward, or ends at it
    /// going backward, clipped to `span`: the byte range of the blocks the scan
    /// can still visit, so a narrow range scan never reads past its own end.
    fn try_read_window(
        &self,
        file: &dyn File,
        handle: &BlockHandle,
        reverse: bool,
        span: &std::ops::Range<u64>,
        desired: u64,
    ) -> MidgeResult<Option<ReadWindow>> {
        for desired in [desired, desired / 4] {
            if let Some(window) = self.read_window(file, handle, reverse, span, desired)? {
                return Ok(Some(window));
            }
        }
        Ok(None)
    }

    fn read_window(
        &self,
        file: &dyn File,
        handle: &BlockHandle,
        reverse: bool,
        span: &std::ops::Range<u64>,
        desired: u64,
    ) -> MidgeResult<Option<ReadWindow>> {
        let block_end = handle.offset.saturating_add(handle.size);
        let (offset, len) = if reverse {
            let offset = block_end
                .saturating_sub(desired.max(handle.size))
                .max(span.start.min(handle.offset));
            (offset, block_end - offset)
        } else {
            let end = handle
                .offset
                .saturating_add(desired.max(handle.size))
                .min(span.end.max(block_end))
                .min(self.block_region_end);
            (handle.offset, end - handle.offset)
        };
        let charge = if let Some(budget) = &self.data_budget {
            let len = usize::try_from(len).map_err(|_| {
                MidgeError::ResourceLimit("SST read window exceeds addressable memory".into())
            })?;
            // Leave room to decode the current block. A tight budget can
            // shrink the window further or fall back to reading one frame.
            let share = budget.share();
            if len > share.limit().saturating_sub(share.used()) / 2 {
                return Ok(None);
            }
            match budget.reserve_spare(len, "SST scan readahead") {
                Ok(charge) => Some(charge),
                Err(MidgeError::ResourceLimit(_)) => return Ok(None),
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let bytes = file
            .read_at(offset, len)
            .map_err(cntryl_midge_core::io::FsError::into_midge)?;
        Ok(Some(ReadWindow {
            offset,
            bytes: Self::retain_data_bytes(bytes, charge),
        }))
    }
}

/// The most bytes a bypassing scan reads ahead of its current block.
pub(super) const READAHEAD_BYTES: u64 = 256 * 1024;

/// A bypassing scan's first readahead window; each later window doubles.
const INITIAL_READAHEAD_BYTES: u64 = 16 * 1024;

/// A bypassing scan's buffered window and the size of its next fetch.
pub(super) struct ScanReadahead {
    window: Option<ReadWindow>,
    next_bytes: u64,
}

impl Default for ScanReadahead {
    fn default() -> Self {
        Self {
            window: None,
            next_bytes: INITIAL_READAHEAD_BYTES,
        }
    }
}

pub(super) struct ReadWindow {
    offset: u64,
    bytes: bytes::Bytes,
}

impl ReadWindow {
    /// The framed block for `handle` when the window covers it entirely.
    fn frame(&self, handle: &BlockHandle) -> Option<bytes::Bytes> {
        let start = handle.offset.checked_sub(self.offset)?;
        let end = start.checked_add(handle.size)?;
        let (start, end) = (usize::try_from(start).ok()?, usize::try_from(end).ok()?);
        (end <= self.bytes.len()).then(|| self.bytes.slice(start..end))
    }
}
