use crate::storage::{FilePin, Object, Store};
use crate::{Error, Fault, Key, Metrics, Result};
use serde::Serialize;
use serde_bytes::ByteBuf;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

mod compact;
mod pack;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Single,
    Dual,
}

pub struct Config {
    /// Stable partitioning function. Compaction never mixes partitions.
    pub partition: fn(&[u8]) -> u32,
    /// Shared decoded-strip cache for all snapshots of this engine.
    pub cache_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            partition: |_| 0,
            cache_bytes: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Mutation {
    Put(Key, Vec<u8>, Option<u64>),
    Delete(Key),
    DeleteRange(Key, Key),
}

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub(crate) struct Record {
    #[serde(with = "serde_bytes")]
    pub key: Key,
    pub seq: u64,
    pub expires: Option<u64>,
    pub value: Option<ByteBuf>,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(crate) struct Location {
    pub strip: u64,
    pub slot: usize,
    pub seq: u64,
}

#[derive(Clone, Default, Serialize)]
pub(crate) struct Entry {
    pub versions: Vec<Location>,
    pub copy: Option<Location>,
}

impl Entry {
    pub fn current(&self) -> Location {
        *self
            .versions
            .last()
            .expect("a directory entry has a version")
    }

    pub fn valid_copy(&self) -> Option<Location> {
        self.copy
            .filter(|copy| self.versions.len() == 1 && copy.seq == self.current().seq)
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct Strip {
    pub object: Object,
    pub offset: u64,
    pub len: usize,
    pub checksum: u32,
    pub low: Key,
    pub high: Key,
    pub first_seq: u64,
    pub last_seq: u64,
    pub records: usize,
}

#[derive(Clone, Serialize)]
pub(crate) struct Tombstone {
    pub start: Key,
    pub end: Key,
    pub seq: u64,
}

impl Tombstone {
    pub fn covers(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && key < self.end.as_slice()
    }
}

#[derive(Clone, Default, Serialize)]
pub(crate) struct View {
    pub sequence: u64,
    pub directory: BTreeMap<Key, Entry>,
    pub ranges: Vec<Tombstone>,
    pub strips: BTreeMap<u64, Strip>,
    #[serde(skip)]
    pub files: BTreeMap<u64, Arc<FilePin>>,
    #[serde(skip)]
    manifest: Option<Arc<FilePin>>,
}

impl View {
    fn retain_live(&mut self) {
        let ids: BTreeSet<_> = self
            .directory
            .values()
            .flat_map(|e| e.versions.iter().chain(&e.copy))
            .map(|loc| loc.strip)
            .collect();
        self.strips.retain(|id, _| ids.contains(id));
        let objects: BTreeSet<_> = self.strips.values().map(|s| s.object.id).collect();
        self.files.retain(|id, _| objects.contains(id));
    }
}

pub(crate) struct Shared {
    pub store: Store,
    pub cache: crate::read::Cache,
}

pub struct Engine {
    config: Config,
    shared: Arc<Mutex<Shared>>,
    current: Arc<View>,
    next_strip: u64,
    dirty: BTreeSet<u32>,
    observed: BTreeSet<u32>,
    layout: Option<Layout>,
}

#[derive(Clone)]
pub struct Snapshot {
    pub(crate) view: Arc<View>,
    pub(crate) shared: Arc<Mutex<Shared>>,
    pub(crate) now: u64,
}

impl Engine {
    /// # Errors
    /// Returns an I/O error if the simulated object store cannot be created.
    pub fn new(config: Config) -> Result<Self> {
        Ok(Self {
            shared: Arc::new(Mutex::new(Shared {
                store: Store::new()?,
                cache: crate::read::Cache::new(config.cache_bytes),
            })),
            config,
            current: Arc::new(View::default()),
            next_strip: 1,
            dirty: BTreeSet::new(),
            observed: BTreeSet::new(),
            layout: None,
        })
    }

    #[must_use]
    pub fn snapshot(&self, time_millis: u64) -> Snapshot {
        Snapshot {
            view: self.current.clone(),
            shared: self.shared.clone(),
            now: time_millis,
        }
    }

    #[must_use]
    pub fn metrics(&self) -> Metrics {
        self.shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .store
            .metrics
    }

    pub fn inject(&self, fault: Option<Fault>) {
        self.shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .store
            .fault = fault;
    }

    pub fn clear_cache(&self) {
        self.shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cache
            .clear();
    }

    /// Publish one atomic batch. The optional TTL in a put is in seconds.
    ///
    /// # Errors
    /// Rejects invalid ranges, exhausted sequence numbers and failed writes.
    pub fn commit(&mut self, time_millis: u64, batch: Vec<Mutation>) -> Result<()> {
        let mut view = (*self.current).clone();
        let mut records = BTreeMap::new();
        let mut dirty = BTreeSet::new();
        for mutation in batch {
            view.sequence = view.sequence.checked_add(1).ok_or(Error::Overflow)?;
            let seq = view.sequence;
            let (key, value, ttl) = match mutation {
                Mutation::Put(key, value, ttl) => (key, Some(ByteBuf::from(value)), ttl),
                Mutation::Delete(key) => (key, None, None),
                Mutation::DeleteRange(start, end) => {
                    if start >= end {
                        return Err(Error::Invalid("empty or reversed delete range"));
                    }
                    for (key, entry) in view.directory.range_mut(start.clone()..end.clone()) {
                        entry.copy = None;
                        dirty.insert((self.config.partition)(key));
                    }
                    view.ranges.push(Tombstone { start, end, seq });
                    continue;
                }
            };
            let expires = ttl
                .filter(|&t| t > 0)
                .map(|t| time_millis.saturating_add(t.saturating_mul(1000)));
            dirty.insert((self.config.partition)(&key));
            view.directory.entry(key.clone()).or_default().copy = None;
            records.insert(
                key.clone(),
                Record {
                    key,
                    seq,
                    expires,
                    value,
                },
            );
        }
        let mut slab = pack::Slab::default();
        for partition in pack::partition(records.into_values(), self.config.partition).into_values()
        {
            slab.pack(partition, None, &view, pack::Purpose::Append)?;
        }
        self.publish(view, slab)?;
        self.dirty.extend(dirty);
        Ok(())
    }

    fn publish(&mut self, mut view: View, slab: pack::Slab) -> Result<()> {
        let mut shared = self.shared.lock().unwrap();
        let store = &mut shared.store;
        let before = store.metrics.written;
        let result = (|| {
            slab.attach(&mut view, store, &mut self.next_strip)?;
            view.retain_live();
            let mut bytes = rmp_serde::to_vec(&view)?;
            bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
            view.manifest = Some(store.put(&bytes, true)?);
            if store.fault == Some(Fault::BeforePublish) {
                store.fault = None;
                return Err(Error::Injected("publication"));
            }
            Ok(())
        })();
        if result.is_err() {
            store.metrics.failed_writes += store.metrics.written - before;
        }
        result?;
        self.current = Arc::new(view);
        Ok(())
    }
}

impl Snapshot {
    #[must_use]
    pub fn sequence(&self) -> u64 {
        self.view.sequence
    }
}

#[cfg(test)]
mod tests;
