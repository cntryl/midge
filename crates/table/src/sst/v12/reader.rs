use super::directory::{self, Child, Directory, PointFenceScratch};
use super::{
    checked_end, decode_frame, invalid, BlockHandle, Buf, Bytes, Footer, Kind, MidgeResult, Page,
    ReadMemory, ResourceReservation, FOOTER_SIZE, TAIL_BYTES,
};
use crate::sst::bloom::reader::BloomView;
use crate::sst::cache::{CacheKey, CacheShard};
use crate::sst::read_path_metrics::SstReadObserver;
use crate::sst::rows::merge_point_run;
use crate::sst::types::{decode_range_tombstones, range_tombstone_memory_bound};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::io::{FsError, ReadFile};
use cntryl_midge_core::types::{KeyState, RangeTombstone};
use parking_lot::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

mod batch;
mod cursor;
mod directories;
mod inspect;
mod merge;
mod read_ahead;
mod walk;
pub use cursor::{RawCursor, SnapshotCursor};
use directories::{root_slot, CachedPointRoute, DirectoryCache};
pub use inspect::{Boundary, IndexEntry, Properties};
use read_ahead::ReadAhead;

fn merge_cover(
    ranges: &[RangeTombstone],
    key: &[u8],
    snapshot: u64,
    point_sequence: u64,
    cover: &mut Option<u64>,
) {
    for range in ranges {
        if range.visible_at(snapshot)
            && range.covers(key)
            && range.seq >= cover.unwrap_or(point_sequence)
        {
            *cover = Some(range.seq);
        }
    }
}

/// One immutable handle backs the tail and all later reads. A remote caller
/// must open this handle against the exact version selected by the manifest.
pub struct Reader<'a> {
    family: u32,
    file: Box<dyn ReadFile + 'a>,
    cache: Option<ReaderCache>,
    reads: ReadCounts,
    observer: OnceLock<Arc<dyn SstReadObserver>>,
    memory: ReadMemory,
    footer: Footer,
    tail: Bytes,
    tail_start: u64,
    _tail_charge: Arc<ResourceReservation>,
    #[cfg(test)]
    directory_validations: AtomicU64,
}

struct ReaderCache {
    pages: Arc<CacheShard>,
    directories: RwLock<DirectoryCache>,
}

enum ChildPage {
    Cached(Bytes),
    Decoded(Arc<Page>),
}

impl ChildPage {
    fn bytes(&self) -> &Bytes {
        match self {
            Self::Cached(data) => data,
            Self::Decoded(page) => &page.data,
        }
    }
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

fn bloom_rejection(bloom: &[u8], key: &[u8]) -> MidgeResult<Option<bool>> {
    if bloom.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        BloomView::parse(bloom)?
            .contains(key)
            .definitely_not_present(),
    ))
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
        let charge = Arc::new(memory.reserve(
            usize::try_from(extent).map_err(|_| invalid("tail length"))?,
            "V12 tail",
        )?);
        let tail = file
            .read_at_charged(tail_start, extent, Arc::clone(&charge))
            .map_err(FsError::into_midge)?;
        if tail.len() as u64 != extent {
            return Err(invalid("short tail read"));
        }
        let footer = Footer::decode(&tail[tail.len() - FOOTER_SIZE..], len, table)?;
        // Split the existing page allowance between data and parsed child
        // directories. Roots and in-flight reads have separate headroom.
        let capacity = memory.share().limit() / 3;
        let directory_capacity = capacity / 4;
        let reader = Self {
            family,
            file,
            cache: Some(ReaderCache {
                pages: CacheShard::for_reader((capacity - directory_capacity) as u64),
                directories: RwLock::new(DirectoryCache::new(directory_capacity)),
            }),
            reads: ReadCounts::default(),
            observer: OnceLock::new(),
            memory,
            footer,
            tail,
            tail_start,
            _tail_charge: charge,
            #[cfg(test)]
            directory_validations: AtomicU64::new(0),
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
        self.frame_with_read_ahead(handle, kind, ordinal, None)
    }

    fn frame_with_read_ahead(
        &self,
        handle: BlockHandle,
        kind: Kind,
        ordinal: Option<u32>,
        mut read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<Arc<Page>> {
        let result = self.read_frame(handle, kind, ordinal, read_ahead.as_deref_mut());
        if matches!(result, Err(MidgeError::ResourceLimit(_))) {
            let dropped_window = read_ahead.is_some_and(ReadAhead::clear_scan);
            if self.evict_cache() || dropped_window {
                return self.read_frame(handle, kind, ordinal, None);
            }
        }
        result
    }

    fn read_frame(
        &self,
        handle: BlockHandle,
        kind: Kind,
        ordinal: Option<u32>,
        read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<Arc<Page>> {
        let end = checked_end(handle, self.footer.length - FOOTER_SIZE as u64)?;
        if handle.offset >= self.tail_start {
            let relative =
                |pos| usize::try_from(pos - self.tail_start).map_err(|_| invalid("tail offset"));
            let bytes = &self.tail[relative(handle.offset)?..relative(end)?];
            return decode_frame(bytes, kind, ordinal, &self.memory);
        }
        let extent = usize::try_from(handle.size).map_err(|_| invalid("page size"))?;
        let stored = self.memory.reserve(extent, "V12 stored frame")?;
        let prefetched = if let Some(read_ahead) = read_ahead {
            read_ahead.read(
                self.file.as_ref(),
                handle.offset..end,
                self.tail_start,
                &self.memory,
            )?
        } else {
            None
        };
        let mut transport_charge = None;
        let bytes = if let Some(bytes) = prefetched {
            bytes
        } else if self.file.prefers_read_ahead() {
            let charge = transport_charge.insert(Arc::new(stored));
            self.file
                .read_at_charged(handle.offset, handle.size, Arc::clone(charge))
                .map_err(FsError::into_midge)?
        } else {
            self.file
                .read_at(handle.offset, handle.size)
                .map_err(FsError::into_midge)?
        };
        if bytes.len() != extent {
            return Err(invalid("short page read"));
        }
        if matches!(kind, Kind::PointIndex | Kind::RangeIndex) {
            self.reads
                .index_bytes
                .fetch_add(handle.size, Ordering::Relaxed);
        }
        decode_frame(&bytes, kind, ordinal, &self.memory)
    }

    fn root_directory(&self, handle: BlockHandle, kind: Kind) -> MidgeResult<Arc<Directory>> {
        let Some(cache) = &self.cache else {
            return self.read_root(handle, kind);
        };
        let slot = root_slot(kind)?;
        if let Some(root) = cache.directories.read().root(slot) {
            return Ok(Arc::clone(root));
        }
        // Do not hold the cache lock over I/O or memory admission. Both can
        // trigger eviction. The validated directory retains the page charge.
        let mut root = self.read_root(handle, kind)?;
        // The block cache uses one third of the share. Limit the two roots
        // together to another third, leaving space for active reads.
        let limit = self.memory.share().limit() / 6;
        if !root.cacheable || root.decoded_len() > limit {
            return Ok(root);
        }
        let spare = limit - root.decoded_len();
        if kind == Kind::PointIndex {
            if let Some(root) = Arc::get_mut(&mut root) {
                root.prepare_point_search(&self.memory, spare);
            }
        }
        Ok(cache.directories.write().insert_root(slot, root))
    }

    fn read_root(&self, handle: BlockHandle, kind: Kind) -> MidgeResult<Arc<Directory>> {
        self.read_directory(handle, kind, None)
    }

    fn read_directory(
        &self,
        handle: BlockHandle,
        kind: Kind,
        ordinal: Option<u32>,
    ) -> MidgeResult<Arc<Directory>> {
        let page = self.frame(handle, kind, ordinal)?;
        let directory = Directory::parse(&page, handle.offset, kind == Kind::PointIndex)?;
        #[cfg(test)]
        self.directory_validations.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(directory))
    }

    #[cfg(test)]
    pub(super) fn directory_validations(&self) -> u64 {
        self.directory_validations.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn point_index_depth(&self) -> MidgeResult<u32> {
        let Some(handle) = self.footer.points else {
            return Ok(0);
        };
        let page = self.frame(handle, Kind::PointIndex, None)?;
        Ok(Directory::parse(&page, handle.offset, true)?.depth)
    }

    // Evict before retrying a scratch allocation. Restarting an entire walk
    // could repeat delivered rows or repopulate the cache on every lookup.
    fn reserve_walk(&self, bytes: usize, label: &'static str) -> MidgeResult<ResourceReservation> {
        let result = self.memory.reserve(bytes, label);
        if matches!(result, Err(MidgeError::ResourceLimit(_))) && self.evict_cache() {
            return self.memory.reserve(bytes, label);
        }
        result
    }

    fn evict_cache(&self) -> bool {
        let Some(cache) = &self.cache else {
            return false;
        };
        let removed = cache.directories.write().evict_all();
        cache.pages.evict_reader_pages() || removed
    }

    /// Bind this immutable reader to the diagnostics of its owning engine.
    pub fn observe_reads<T: SstReadObserver + 'static>(&self, observer: &Arc<T>) {
        self.observer.get_or_init(|| observer.clone());
    }

    fn child(&self, child: Child, kind: Kind) -> MidgeResult<Arc<Page>> {
        self.cached_child(child, kind, true, None)
    }

    fn cached_child(
        &self,
        child: Child,
        kind: Kind,
        insert: bool,
        read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<Arc<Page>> {
        match self.load_child(child, kind, insert, read_ahead)? {
            ChildPage::Cached(data) => Ok(Arc::new(Page {
                ordinal: child.ordinal,
                data,
                cacheable: true,
            })),
            ChildPage::Decoded(page) => Ok(page),
        }
    }

    fn load_child(
        &self,
        child: Child,
        kind: Kind,
        insert: bool,
        read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<ChildPage> {
        if let Some(data) = self.cached_child_bytes(child, kind) {
            return Ok(ChildPage::Cached(data));
        }
        let page = self.read_child_with_read_ahead(child, kind, read_ahead)?;
        if insert {
            self.retain_child(child, kind, &page);
        }
        Ok(ChildPage::Decoded(page))
    }

    fn cached_child_bytes(&self, child: Child, kind: Kind) -> Option<Bytes> {
        if let Some(observer) = self.observer.get() {
            observer.sst_metrics().record_candidate_blocks_checked(1);
        }
        // The cache belongs to this exact table version. A child identity
        // includes its kind, ordinal and full extent within that table.
        let key = Self::child_key(child, kind);
        let hit = self.cache.as_ref().and_then(|cache| cache.pages.get(&key));
        if let (Some(_), Some(observer)) = (&self.cache, self.observer.get()) {
            observer.record_block_cache_lookup(hit.is_some());
            if hit.is_some() {
                observer.sst_metrics().record_block_cache_hit();
            } else {
                observer.sst_metrics().record_block_cache_miss();
            }
        }
        hit.map(|hit| hit.data)
    }

    fn retain_child(&self, child: Child, kind: Kind, page: &Page) {
        if page.cacheable {
            if let Some(cache) = &self.cache {
                cache
                    .pages
                    .put_for_reader(Self::child_key(child, kind), &page.data, &self.memory);
            }
        }
    }

    fn child_key(child: Child, kind: Kind) -> CacheKey {
        let identity = (u64::from(child.ordinal) << 32) | ((kind as u64) << 28) | child.handle.size;
        CacheKey::for_data(identity, child.handle.offset)
    }

    fn directory_child(&self, child: Child, kind: Kind) -> MidgeResult<Arc<Directory>> {
        if !matches!(kind, Kind::PointIndex | Kind::RangeIndex) {
            return Err(invalid("non-directory child"));
        }
        let key = Self::child_key(child, kind);
        if let Some(cache) = &self.cache {
            if let Some(directory) = cache.directories.read().get(&key) {
                return Ok(Arc::clone(directory));
            }
        }
        // Directory pages have their own bounded parsed-view cache. Do not
        // also retain them in the generic block cache.
        let mut directory = self.read_directory(child.handle, kind, Some(child.ordinal))?;
        if let Some(cache) = &self.cache {
            cache.directories.write().insert(
                key,
                &mut directory,
                &self.memory,
                kind == Kind::PointIndex,
            );
        }
        Ok(directory)
    }

    fn read_child(&self, child: Child, kind: Kind) -> MidgeResult<Arc<Page>> {
        self.read_child_with_read_ahead(child, kind, None)
    }

    fn read_child_with_read_ahead(
        &self,
        child: Child,
        kind: Kind,
        read_ahead: Option<&mut ReadAhead>,
    ) -> MidgeResult<Arc<Page>> {
        let page =
            self.frame_with_read_ahead(child.handle, kind, Some(child.ordinal), read_ahead)?;
        self.record_child_decode(kind, &page);
        Ok(page)
    }

    fn record_child_decode(&self, kind: Kind, page: &Page) {
        if matches!(kind, Kind::Points | Kind::Ranges) {
            if let Some(observer) = self.observer.get() {
                observer.sst_metrics().record_data_block_read();
            }
            self.reads.data_pages.fetch_add(1, Ordering::Relaxed);
            self.reads
                .decoded_bytes
                .fetch_add(page.data.len() as u64, Ordering::Relaxed);
        }
    }

    /// Keep the charged tail but bypass all page admission.
    #[must_use]
    pub fn without_cache(mut self) -> Self {
        self.cache = None;
        self
    }

    /// Estimate what dropping an idle reader can release. Returned values
    /// may still pin individual pages, so admission must retry the budget.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let Some(cache) = &self.cache else {
            return self.tail.len();
        };
        let pages = cache.pages.reader_resident_bytes();
        let directories = cache.directories.read().retained_bytes();
        self.tail
            .len()
            .saturating_add(pages)
            .saturating_add(directories)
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
        let (state, cover) = self.raw_state_at(key, snapshot)?;
        if let Some(seq) = cover {
            return Ok(KeyState::Tombstone(seq));
        }
        match state {
            KeyState::Value(_, seq, Some(expiry), _) if expiry <= now => {
                Ok(KeyState::Tombstone(seq))
            }
            other => Ok(other),
        }
    }

    /// Return the winning point before expiration and any covering range
    /// at least as new. A merge must resolve equal point versions across
    /// all sources before applying the range delete or evaluating TTL.
    ///
    /// # Errors
    /// Propagates read, budget, integrity and equal-sequence conflicts.
    pub fn raw_state_at(&self, key: &[u8], snapshot: u64) -> MidgeResult<(KeyState, Option<u64>)> {
        self.raw_state_at_with_stats(key, snapshot)
            .map(|(state, cover, _)| (state, cover))
    }

    /// Return the point, covering deletion and logical blocks visited.
    /// Each lookup counts its own index and data pages, including cache hits.
    ///
    /// # Errors
    /// Propagates the same errors as [`Self::raw_state_at`].
    pub fn raw_state_at_with_stats(
        &self,
        key: &[u8],
        snapshot: u64,
    ) -> MidgeResult<(KeyState, Option<u64>, u64)> {
        let result = self.lookup(key, snapshot, true);
        if matches!(result, Err(MidgeError::ResourceLimit(_))) && self.evict_cache() {
            return self.lookup(key, snapshot, false);
        }
        result
    }

    fn lookup(
        &self,
        key: &[u8],
        snapshot: u64,
        cache_roots: bool,
    ) -> MidgeResult<(KeyState, Option<u64>, u64)> {
        let directory = |handle, kind| {
            if cache_roots {
                self.root_directory(handle, kind)
            } else {
                self.read_root(handle, kind)
            }
        };
        let mut best = KeyState::Absent;
        let mut blocks = 0;
        if let Some(handle) = self.footer.points {
            let routed =
                cache_roots && self.point_from_cache(key, snapshot, &mut best, &mut blocks)?;
            if !routed {
                let dir = directory(handle, Kind::PointIndex)?;
                self.point(&dir, key, snapshot, &mut best, &mut blocks)?;
            }
        }
        let mut cover = None;
        if let Some(handle) = self.footer.ranges {
            let dir = directory(handle, Kind::RangeIndex)?;
            self.covering(
                &dir,
                key,
                snapshot,
                sequence(&best),
                &mut cover,
                &mut blocks,
            )?;
        }
        Ok((best, cover, blocks))
    }

    fn point_from_cache(
        &self,
        key: &[u8],
        snapshot: u64,
        best: &mut KeyState,
        blocks: &mut u64,
    ) -> MidgeResult<bool> {
        let Some(cache) = &self.cache else {
            return Ok(false);
        };
        let route = cache.directories.read().point_route(key, snapshot);
        let (directory, index, routing_blocks) = match route {
            CachedPointRoute::Unavailable => return Ok(false),
            CachedPointRoute::DepthMismatch => return Err(invalid("point tree depth")),
            CachedPointRoute::Leaf {
                directory,
                index,
                blocks,
            } => (directory, index, blocks),
        };
        let (child, reject) = directory.probe_cached_leaf(index, key)?;
        // The child extent identifies immutable bytes. No directory needs to
        // be pinned when reading the data page, which may evict the cache.
        drop(directory);
        *blocks += routing_blocks;
        if !self.record_point_bloom(reject) {
            self.merge_point_child(child, key, snapshot, best, blocks)?;
        }
        Ok(true)
    }

    fn record_point_bloom(&self, reject: Option<bool>) -> bool {
        if let (Some(reject), Some(observer)) = (reject, self.observer.get()) {
            observer.sst_metrics().record_bloom_check();
            if reject {
                observer.sst_metrics().record_bloom_reject();
            }
        }
        reject.unwrap_or(false)
    }

    fn merge_point_child(
        &self,
        child: Child,
        key: &[u8],
        snapshot: u64,
        best: &mut KeyState,
        blocks: &mut u64,
    ) -> MidgeResult<bool> {
        *blocks += 1;
        let page = self.load_child(child, Kind::Points, true, None)?;
        let (_, done) = merge_point_run(page.bytes(), key, snapshot, best, Some(&self.memory))?;
        Ok(done)
    }

    fn point(
        &self,
        dir: &Directory,
        key: &[u8],
        snapshot: u64,
        best: &mut KeyState,
        blocks: &mut u64,
    ) -> MidgeResult<bool> {
        *blocks += 1;
        let mut scratch = PointFenceScratch::new(&self.memory, dir.key_bound());
        let Some(mut probe) = dir.seek_point_for_lookup(key, snapshot, &mut scratch)? else {
            return Ok(false);
        };
        loop {
            let record = &probe.record;
            if dir.depth != 0 {
                let child = self.directory_child(record.child, Kind::PointIndex)?;
                if child.depth + 1 != dir.depth {
                    return Err(invalid("point tree depth"));
                }
                if self.point(&child, key, snapshot, best, blocks)? {
                    return Ok(true);
                }
            } else {
                if self.record_point_bloom(bloom_rejection(record.bloom, key)?) {
                    return Ok(true);
                }
                if self.merge_point_child(record.child, key, snapshot, best, blocks)?
                    || !record.continues
                {
                    return Ok(true);
                }
            }
            if probe
                .continuation(key)
                .is_none_or(|seq| sequence(best) > seq)
            {
                return Ok(true);
            }
            let next = probe.index + 1;
            if next == dir.count {
                return Ok(false);
            }
            probe = dir.next_point_for_lookup(next, &mut scratch)?;
        }
    }

    fn covering(
        &self,
        dir: &Directory,
        key: &[u8],
        snapshot: u64,
        point_sequence: u64,
        cover: &mut Option<u64>,
        blocks: &mut u64,
    ) -> MidgeResult<()> {
        *blocks += 1;
        for index in 0..dir.count {
            let record = dir.range(index)?;
            if record.start > key {
                break;
            }
            if !record.can_cover(key, snapshot, cover.unwrap_or(point_sequence)) {
                continue;
            }
            if dir.depth == 0 {
                *blocks += 1;
                let page = self.child(record.child, Kind::Ranges)?;
                let _ranges =
                    self.reserve_walk(range_tombstone_memory_bound(page.data()), "V12 range page")?;
                merge_cover(
                    &decode_range_tombstones(page.data())?,
                    key,
                    snapshot,
                    point_sequence,
                    cover,
                );
            } else {
                let child = self.directory_child(record.child, Kind::RangeIndex)?;
                if child.depth + 1 != dir.depth {
                    return Err(invalid("range tree depth"));
                }
                self.covering(&child, key, snapshot, point_sequence, cover, blocks)?;
            }
        }
        Ok(())
    }
}
