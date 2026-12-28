use super::directory::{self, Child, Directory};
use super::{
    checked_end, decode_frame, invalid, BlockHandle, Buf, Bytes, Footer, Kind, MidgeResult, Page,
    ReadMemory, ResourceReservation, FOOTER_SIZE, TAIL_BYTES,
};
use crate::sst::bloom::reader::BloomView;
use crate::sst::cache::{BlockCache, CacheKey, CachePolicyType};
use crate::sst::fs::SstFileIo;
use crate::sst::types::{decode_range_tombstones, range_tombstone_memory_bound, SST_FORMAT_V5};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::io::{FsError, ReadFile};
use cntryl_midge_core::types::KeyState;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

mod inspect;
mod walk;
pub use inspect::{Boundary, IndexEntry, Properties};

/// One immutable handle backs the tail and all later reads. A remote caller
/// must open this handle against the exact version selected by the manifest.
pub struct Reader<'a> {
    family: u32,
    file: Box<dyn ReadFile + 'a>,
    cache: Option<BlockCache>,
    reads: ReadCounts,
    memory: ReadMemory,
    footer: Footer,
    tail: Bytes,
    tail_start: u64,
    _tail_charge: ResourceReservation,
}

#[derive(Default)]
struct ReadCounts {
    index_bytes: AtomicU64,
    data_pages: AtomicU64,
    decoded_bytes: AtomicU64,
}

fn sequence(state: &KeyState) -> u64 {
    match state {
        KeyState::Absent => 0,
        KeyState::Value(_, seq, ..) | KeyState::Tombstone(seq) => *seq,
    }
}

impl<'a> Reader<'a> {
    /// # Errors
    /// Refuses mismatched identities, corrupt metadata and insufficient memory.
    pub fn open(
        file: Box<dyn ReadFile + 'a>,
        table: [u8; 16],
        family: u32,
        memory: ReadMemory,
    ) -> MidgeResult<Self> {
        let len = file.len().map_err(FsError::into_midge)?;
        if len < FOOTER_SIZE as u64 {
            return Err(invalid("missing footer"));
        }
        let extent = len.min(TAIL_BYTES as u64);
        let tail_start = len - extent;
        let charge = memory.reserve(
            usize::try_from(extent).map_err(|_| invalid("tail length"))?,
            "V6 tail",
        )?;
        let tail = file
            .read_at(tail_start, extent)
            .map_err(FsError::into_midge)?;
        if tail.len() as u64 != extent {
            return Err(invalid("short tail read"));
        }
        let footer = Footer::decode(&tail[tail.len() - FOOTER_SIZE..], len, table)?;
        let capacity = memory.share().limit() / 3;
        let reader = Self {
            family,
            file,
            cache: Some(BlockCache::new(capacity as u64, 1, CachePolicyType::Lru)),
            reads: ReadCounts::default(),
            memory,
            footer,
            tail,
            tail_start,
            _tail_charge: charge,
        };
        reader.reads.index_bytes.store(extent, Ordering::Relaxed);
        reader.properties()?;
        Ok(reader)
    }

    fn parse_properties(&self, page: &Page) -> MidgeResult<Properties> {
        let mut bytes = page.data();
        if bytes.len() < 49 || bytes.get_u32_le() != self.family {
            return Err(invalid("properties or column family"));
        }
        let pages = bytes.get_u32_le();
        let points = bytes.get_u64_le();
        let ranges = bytes.get_u64_le();
        let min = bytes.get_u64_le();
        let max = bytes.get_u64_le();
        let expiry = bytes.get_u64_le();
        let present = bytes.get_u8();
        if pages == 0
            || pages >= page.ordinal
            || (points != 0) != self.footer.points.is_some()
            || (ranges != 0) != self.footer.ranges.is_some()
            || min > max
            || present > 1
            || (present == 0 && expiry != 0)
        {
            return Err(invalid("property summary"));
        }
        let mut pos = 0;
        let low = directory::key(bytes, &mut pos)?;
        let high = directory::key(bytes, &mut pos)?;
        if low > high || pos != bytes.len() {
            return Err(invalid("property bounds"));
        }
        Ok(Properties {
            table: self.footer.table,
            family: self.family,
            file_bytes: self.footer.length,
            data_pages: pages,
            points,
            ranges,
            min_sequence: min,
            max_sequence: max,
            earliest_expiry: (present == 1).then_some(expiry),
            lower: page.data.slice_ref(low),
            upper: page.data.slice_ref(high),
        })
    }

    fn frame(
        &self,
        handle: BlockHandle,
        kind: Kind,
        ordinal: Option<u32>,
    ) -> MidgeResult<Arc<Page>> {
        let end = checked_end(handle, self.footer.length - FOOTER_SIZE as u64)?;
        if handle.offset >= self.tail_start {
            let relative =
                |pos| usize::try_from(pos - self.tail_start).map_err(|_| invalid("tail offset"));
            let bytes = &self.tail[relative(handle.offset)?..relative(end)?];
            return decode_frame(bytes, kind, ordinal, &self.memory);
        }
        let extent = usize::try_from(handle.size).map_err(|_| invalid("page size"))?;
        let _stored = self.memory.reserve(extent, "V6 stored frame")?;
        let bytes = self
            .file
            .read_at(handle.offset, handle.size)
            .map_err(FsError::into_midge)?;
        if bytes.len() != extent {
            return Err(invalid("short page read"));
        }
        decode_frame(&bytes, kind, ordinal, &self.memory)
    }

    fn child(&self, child: Child, kind: Kind) -> MidgeResult<Arc<Page>> {
        // The cache belongs to this exact table version. A child identity
        // includes its kind, ordinal and full extent within that table.
        let identity = (u64::from(child.ordinal) << 32) | ((kind as u64) << 28) | child.handle.size;
        let key = CacheKey::for_data(identity, child.handle.offset);
        if let Some(hit) = self.cache.as_ref().and_then(|cache| cache.get(&key)) {
            return Ok(Arc::new(Page {
                ordinal: child.ordinal,
                data: hit.data,
            }));
        }
        let page = self.frame(child.handle, kind, Some(child.ordinal))?;
        if matches!(kind, Kind::Points | Kind::Ranges) {
            self.reads.data_pages.fetch_add(1, Ordering::Relaxed);
            self.reads
                .decoded_bytes
                .fetch_add(page.data.len() as u64, Ordering::Relaxed);
        } else if child.handle.offset < self.tail_start {
            self.reads
                .index_bytes
                .fetch_add(child.handle.size, Ordering::Relaxed);
        }
        if let Some(cache) = &self.cache {
            cache.put(key, &page.data);
        }
        Ok(page)
    }

    /// Keep the charged tail but bypass all page admission.
    #[must_use]
    pub fn without_cache(mut self) -> Self {
        self.cache = None;
        self
    }

    /// Read traffic for the tail plus external partition loads, data page
    /// decodes and decoded data bytes. Cache hits incur none of these costs.
    #[must_use]
    pub fn read_counts(&self) -> (u64, u64, u64) {
        (
            self.reads.index_bytes.load(Ordering::Relaxed),
            self.reads.data_pages.load(Ordering::Relaxed),
            self.reads.decoded_bytes.load(Ordering::Relaxed),
        )
    }

    /// Resolve the snapshot before interpreting expiration. A Bloom miss
    /// skips only point data. Covering tombstones have their own index.
    ///
    /// # Errors
    /// Returns any read, budget, integrity or equal-sequence conflict error.
    pub fn get(&self, key: &[u8], snapshot: u64, now: u64) -> MidgeResult<KeyState> {
        let result = self.lookup(key, snapshot, now);
        if matches!(result, Err(MidgeError::ResourceLimit(_))) {
            if let Some(cache) = &self.cache {
                if cache.evict_one().is_some() {
                    // Bound this pass even if concurrent readers keep
                    // populating the cache. Pinned values retain their charge.
                    let mut remaining = cache.size_bytes();
                    while remaining > 0 {
                        let Some(bytes) = cache.evict_one() else {
                            break;
                        };
                        remaining = remaining.saturating_sub(bytes.max(1) as u64);
                    }
                    return self.lookup(key, snapshot, now);
                }
            }
        }
        result
    }

    fn lookup(&self, key: &[u8], snapshot: u64, now: u64) -> MidgeResult<KeyState> {
        let mut best = KeyState::Absent;
        if let Some(handle) = self.footer.points {
            let root = self.frame(handle, Kind::PointIndex, None)?;
            let dir = Directory::parse(root.data(), handle.offset, root.ordinal, true)?;
            self.point(&dir, key, snapshot, &mut best)?;
        }
        if let Some(handle) = self.footer.ranges {
            let root = self.frame(handle, Kind::RangeIndex, None)?;
            let dir = Directory::parse(root.data(), handle.offset, root.ordinal, false)?;
            self.covering(&dir, key, snapshot, &mut best)?;
        }
        match best {
            KeyState::Value(_, seq, Some(expiry), _) if expiry <= now => {
                Ok(KeyState::Tombstone(seq))
            }
            other => Ok(other),
        }
    }

    fn point(
        &self,
        dir: &Directory<'_>,
        key: &[u8],
        snapshot: u64,
        best: &mut KeyState,
    ) -> MidgeResult<bool> {
        let _scratch = self.memory.reserve(dir.key_bound(), "V6 point fence")?;
        let mut upper = Vec::with_capacity(dir.key_bound());
        let start = dir.seek(key, snapshot, &mut upper)?;
        for index in start..dir.count {
            let record = dir.point(index, &mut upper)?;
            if dir.depth != 0 {
                let page = self.child(record.child, Kind::PointIndex)?;
                let child =
                    Directory::parse(page.data(), record.child.handle.offset, page.ordinal, true)?;
                if child.depth + 1 != dir.depth {
                    return Err(invalid("point tree depth"));
                }
                if self.point(&child, key, snapshot, best)? {
                    return Ok(true);
                }
            } else {
                if !record.bloom.is_empty()
                    && BloomView::parse(record.bloom)?
                        .contains(key)
                        .definitely_not_present()
                {
                    return Ok(true);
                }
                let page = self.child(record.child, Kind::Points)?;
                // V6 retains the restart and row grammar of V5.
                let (_, done) = SstFileIo::merge_point_run(
                    &page.data,
                    key,
                    snapshot,
                    best,
                    Some(&self.memory),
                    SST_FORMAT_V5,
                )?;
                if done || !record.continues {
                    return Ok(true);
                }
            }
            if upper != key || sequence(best) > record.sequence {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn covering(
        &self,
        dir: &Directory<'_>,
        key: &[u8],
        snapshot: u64,
        best: &mut KeyState,
    ) -> MidgeResult<()> {
        for index in 0..dir.count {
            let record = dir.range(index)?;
            if record.start > key {
                break;
            }
            if record.end <= key || record.min > snapshot || record.max < sequence(best) {
                continue;
            }
            if dir.depth == 0 {
                let page = self.child(record.child, Kind::Ranges)?;
                let _ranges = self
                    .memory
                    .reserve(range_tombstone_memory_bound(page.data()), "V6 range page")?;
                for range in decode_range_tombstones(page.data())? {
                    if range.visible_at(snapshot)
                        && range.covers(key)
                        && range.seq >= sequence(best)
                    {
                        *best = KeyState::Tombstone(range.seq);
                    }
                }
            } else {
                let page = self.child(record.child, Kind::RangeIndex)?;
                let child =
                    Directory::parse(page.data(), record.child.handle.offset, page.ordinal, false)?;
                if child.depth + 1 != dir.depth {
                    return Err(invalid("range tree depth"));
                }
                self.covering(&child, key, snapshot, best)?;
            }
        }
        Ok(())
    }
}
