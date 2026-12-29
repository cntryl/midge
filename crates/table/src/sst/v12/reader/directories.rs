//! Bounded admission for parsed child index directories.
use super::{Directory, ReadMemory};
use crate::sst::cache::CacheKey;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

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
    entries: HashMap<CacheKey, Entry>,
    order: VecDeque<CacheKey>,
    bytes: usize,
    page_capacity: usize,
    entry_capacity: usize,
    metadata_charge: Option<ResourceReservation>,
}

impl DirectoryCache {
    pub fn new(capacity: usize) -> Self {
        let entry_capacity = (capacity / MIN_DIRECTORY_PAGE_BYTES).min(MAX_DIRECTORY_ENTRIES);
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            page_capacity: capacity - entry_capacity * DIRECTORY_METADATA_BYTES_PER_ENTRY,
            entry_capacity,
            metadata_charge: None,
        }
    }

    pub fn get(&self, key: &CacheKey) -> Option<Arc<Directory>> {
        self.entries
            .get(key)
            .map(|entry| Arc::clone(&entry.directory))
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
        self.bytes.saturating_add(
            self.metadata_charge
                .as_ref()
                .map_or(0, ResourceReservation::bytes),
        )
    }

    pub fn evict_all(&mut self) -> bool {
        let removed = !self.entries.is_empty() || self.metadata_charge.is_some();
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
