//! Bounded admission for parsed child index directories.
use super::{invalid, Directory, Kind, MidgeResult, ReadMemory, Reader};
use crate::sst::cache::CacheKey;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

#[cfg(test)]
mod tests;

const MIN_DIRECTORY_PAGE_BYTES: usize = 4096;
const MAX_DIRECTORY_ENTRIES: usize = 512;
const DIRECTORY_METADATA_BYTES_PER_ENTRY: usize = 256;

struct Entry {
    directory: Arc<Directory>,
    bytes: usize,
}

/// The parsed views retain their decoded page owners. Their map and FIFO
/// storage is charged once when this cache admits its first entry.
pub(super) struct DirectoryCache {
    roots: [Option<Arc<Directory>>; 2],
    entries: HashMap<CacheKey, Entry>,
    order: VecDeque<CacheKey>,
    bytes: usize,
    page_capacity: usize,
    entry_capacity: usize,
    metadata_charge: Option<ResourceReservation>,
}

pub(super) enum CachedPointRoute {
    Unavailable,
    DepthMismatch,
    Leaf {
        directory: Arc<Directory>,
        index: usize,
        blocks: u64,
    },
}

const POINT_ROOT: usize = 0;
const RANGE_ROOT: usize = 1;

pub(super) fn root_slot(kind: Kind) -> MidgeResult<usize> {
    match kind {
        Kind::PointIndex => Ok(POINT_ROOT),
        Kind::RangeIndex => Ok(RANGE_ROOT),
        _ => Err(invalid("non-directory root")),
    }
}

impl DirectoryCache {
    pub fn new(capacity: usize) -> Self {
        let entry_capacity = (capacity / MIN_DIRECTORY_PAGE_BYTES).min(MAX_DIRECTORY_ENTRIES);
        Self {
            roots: [None, None],
            entries: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            page_capacity: capacity - entry_capacity * DIRECTORY_METADATA_BYTES_PER_ENTRY,
            entry_capacity,
            metadata_charge: None,
        }
    }

    pub fn root(&self, slot: usize) -> Option<&Arc<Directory>> {
        self.roots[slot].as_ref()
    }

    pub fn insert_root(&mut self, slot: usize, root: Arc<Directory>) -> Arc<Directory> {
        Arc::clone(self.roots[slot].get_or_insert(root))
    }

    pub fn get(&self, key: &CacheKey) -> Option<&Arc<Directory>> {
        self.entries.get(key).map(|entry| &entry.directory)
    }

    /// Borrow the whole resident path under one read guard. The returned
    /// leaf owns its filter until the lookup has checked it outside the cache.
    pub fn point_route(&self, key: &[u8], snapshot: u64) -> CachedPointRoute {
        let Some(mut directory) = self.root(POINT_ROOT) else {
            return CachedPointRoute::Unavailable;
        };
        let mut blocks = 1;
        loop {
            let Some(probe) = directory.seek_cached_point(key, snapshot) else {
                return CachedPointRoute::Unavailable;
            };
            if directory.depth == 0 {
                if probe.record.continues {
                    return CachedPointRoute::Unavailable;
                }
                return CachedPointRoute::Leaf {
                    directory: Arc::clone(directory),
                    index: probe.index,
                    blocks,
                };
            }
            let child_key = Reader::child_key(probe.record.child, Kind::PointIndex);
            let Some(child) = self.get(&child_key) else {
                return CachedPointRoute::Unavailable;
            };
            if child.depth + 1 != directory.depth {
                return CachedPointRoute::DepthMismatch;
            }
            directory = child;
            blocks += 1;
        }
    }

    pub fn insert(
        &mut self,
        key: CacheKey,
        directory: &mut Arc<Directory>,
        memory: &ReadMemory,
        points: bool,
    ) {
        let decoded = directory.decoded_len();
        if !directory.cacheable
            || decoded > self.page_capacity
            || self.entries.contains_key(&key)
            || !self.admit(memory)
        {
            return;
        }
        if points {
            if let Some(directory) = Arc::get_mut(directory) {
                let spare = self
                    .page_capacity
                    .saturating_sub(self.bytes)
                    .saturating_sub(decoded);
                directory.prepare_point_search(memory, spare);
            }
        }
        let bytes = directory.retained_len();
        while self.entries.len() >= self.entry_capacity
            || self.bytes.saturating_add(bytes) > self.page_capacity
        {
            let Some(oldest) = self.order.pop_front() else {
                return;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.bytes);
            }
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.order.push_back(key);
        self.entries.insert(
            key,
            Entry {
                directory: Arc::clone(directory),
                bytes,
            },
        );
    }

    pub fn retained_bytes(&self) -> usize {
        let children = self.bytes.saturating_add(
            self.metadata_charge
                .as_ref()
                .map_or(0, ResourceReservation::bytes),
        );
        self.roots.iter().flatten().fold(children, |bytes, root| {
            bytes.saturating_add(root.retained_len())
        })
    }

    pub fn evict_all(&mut self) -> bool {
        let removed = self.roots.iter().any(Option::is_some)
            || !self.entries.is_empty()
            || self.metadata_charge.is_some();
        self.roots = [None, None];
        self.entries = HashMap::new();
        self.order = VecDeque::new();
        self.bytes = 0;
        self.metadata_charge = None;
        removed
    }

    fn admit(&mut self, memory: &ReadMemory) -> bool {
        if self.metadata_charge.is_some() {
            return true;
        }
        let entries = self.entry_capacity;
        if entries == 0 {
            return false;
        }
        let metadata_bytes = entries.saturating_mul(DIRECTORY_METADATA_BYTES_PER_ENTRY);
        let Ok(charge) = memory.reserve_spare(metadata_bytes, "V12 directory cache metadata")
        else {
            return false;
        };
        self.entries = HashMap::with_capacity(entries);
        self.order = VecDeque::with_capacity(entries);
        self.metadata_charge = Some(charge);
        true
    }
}
