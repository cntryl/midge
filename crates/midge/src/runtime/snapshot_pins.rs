//! Concurrent snapshot pin registry shared by API threads and the runtime.

use crate::runtime::read_snapshot::{MemtableSwitch, SnapshotCell};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::types::SnapshotPinSnapshot;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use parking_lot::{RwLock, RwLockReadGuard};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// Number of owners of a registered pin. A pin is registered by exactly one
/// transaction and unregistered when that transaction drops it, so the count
/// reported to observability is always one; the registry keeps no per-pin
/// counter to increment.
const PIN_REF_COUNT: usize = 1;

/// Hashes the registry's internal integer keys: pin ids, acquisition tokens
/// and generation addresses. None is caller-controlled, so `SipHash`'s flood
/// resistance buys nothing on this per-transaction path. The `SplitMix64`
/// finalizer spreads sequential ids across the high bits `DashMap` uses to
/// pick a shard, so concurrent transactions do not share one shard lock.
#[derive(Clone, Copy, Default)]
struct IdHasher(u64);

impl std::hash::Hasher for IdHasher {
    fn finish(&self) -> u64 {
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(u64::from(byte));
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }
}

type IdBuildHasher = std::hash::BuildHasherDefault<IdHasher>;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum PinId {
    Transaction(u64),
    Validation(u64),
}

impl PinId {
    fn number(self) -> u64 {
        match self {
            Self::Transaction(id) | Self::Validation(id) => id,
        }
    }
}

/// An internal read job owns its source pin through its final storage read.
pub(crate) struct OwnedSnapshotPin {
    registry: Arc<SnapshotPinRegistry>,
    id: u64,
}

impl Drop for OwnedSnapshotPin {
    fn drop(&mut self) {
        let _guard = self.registry.acquisition.read();
        self.registry.active.remove(&PinId::Validation(self.id));
    }
}

struct SnapshotPin {
    sequence: u64,
    created_at: Instant,
    pinned_ssts: Arc<HashSet<String>>,
    /// The sources of a transaction, which a flush can replace. Empty for an
    /// internal read job, which keeps what it captured.
    reader: Weak<SnapshotCell>,
}

/// What memory-mode reclamation may drop without changing any reader's results.
#[derive(Clone, Copy)]
pub(crate) struct ReclamationCut {
    /// Not newer than the sequence of any reader.
    pub(crate) horizon: u64,
    /// Not later than the read time of any reader: a row that expires after it
    /// can still be visible.
    pub(crate) expiry_millis: u64,
}

#[derive(Default)]
pub(crate) struct SnapshotPinRegistry {
    active: DashMap<PinId, SnapshotPin, IdBuildHasher>,
    next_validation: std::sync::atomic::AtomicU64,
    /// Serializes snapshot capture/pin registration with GC's pin sampling.
    acquisition: RwLock<()>,
    /// Lower bounds of snapshots being captured but not yet registered, keyed
    /// by acquisition token. The compaction horizon must not pass them.
    inflight_floors: DashMap<u64, u64, IdBuildHasher>,
    next_acquisition: std::sync::atomic::AtomicU64,
    /// Replaced memtables that are still alive. A reader that captured one
    /// before its replacement was published can register after the sweep and takes its
    /// replacement from here. Only the holder of the write lock replaces a
    /// reader's sources. Lock order: this, then `active`.
    switches: RwLock<Vec<MemtableSwitch>>,
    /// Test-only step that runs once between the two scans of a horizon
    /// sample, so a test can let a reader start exactly there.
    #[cfg(test)]
    between_horizon_scans: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

pub(crate) struct SnapshotAcquisitionGuard<'a> {
    registry: &'a SnapshotPinRegistry,
    token: u64,
    _guard: RwLockReadGuard<'a, ()>,
}

impl Drop for SnapshotAcquisitionGuard<'_> {
    fn drop(&mut self) {
        self.registry.inflight_floors.remove(&self.token);
    }
}

impl SnapshotPinRegistry {
    #[cfg(test)]
    pub(crate) fn register(
        &self,
        snapshot_id: u64,
        sequence: u64,
        pinned_sst_names: Vec<String>,
    ) -> bool {
        let _guard = self.acquisition.write();
        self.register_while_acquired(
            snapshot_id,
            sequence,
            Arc::new(pinned_sst_names.into_iter().collect()),
        )
    }

    /// A pin without sources, for tests of the registry itself.
    #[cfg(test)]
    pub(crate) fn register_while_acquired(
        &self,
        snapshot_id: u64,
        sequence: u64,
        pinned_ssts: Arc<HashSet<String>>,
    ) -> bool {
        self.insert(snapshot_id, sequence, pinned_ssts, Weak::new())
    }

    /// Register a transaction and bring its sources up to date with the
    /// flushes published since it captured them.
    ///
    /// The pin is inserted before `switches` is read, and a sweep holds that
    /// lock while it walks the pins. So each sweep either finds this pin or
    /// is found here.
    pub(crate) fn register_reader_while_acquired(
        &self,
        snapshot_id: u64,
        sequence: u64,
        reader: &Arc<SnapshotCell>,
    ) -> bool {
        let pinned_ssts = reader.load().pinned_sst_names();
        if !self.insert(snapshot_id, sequence, pinned_ssts, Arc::downgrade(reader)) {
            return false;
        }
        if !self.switches.read().is_empty() {
            let mut switches = self.switches.write();
            switches.retain(MemtableSwitch::is_live);
            if let Some(mut pin) = self.active.get_mut(&PinId::Transaction(snapshot_id)) {
                for switch in switches.iter() {
                    Self::switch_reader(&mut pin, switch, &mut HashMap::new());
                }
            }
        }
        true
    }

    /// Move every registered reader of a replaced memtable to its replacement.
    pub(crate) fn switch_readers(&self, switch: MemtableSwitch) {
        // Declared first, so a replaced memtable is freed after the lock is released.
        let mut replacements = HashMap::new();
        let mut switches = self.switches.write();
        switches.retain(MemtableSwitch::is_live);
        for mut pin in self.active.iter_mut() {
            Self::switch_reader(&mut pin, &switch, &mut replacements);
        }
        switches.push(switch);
    }

    /// `replacements` lets readers of the same sources share one replacement.
    fn switch_reader(
        pin: &mut SnapshotPin,
        switch: &MemtableSwitch,
        replacements: &mut HashMap<usize, crate::runtime::read_snapshot::Replacement>,
    ) {
        let Some(cell) = pin.reader.upgrade() else {
            return;
        };
        let snapshot = cell.load_full();
        if !switch.applies_to(&snapshot) {
            return;
        }
        let replacement = replacements
            .entry(snapshot.sources_id())
            .or_insert_with(|| switch.replacement(&snapshot));
        if let Some(replaced) = replacement.apply(&snapshot) {
            // Name the new table before a read can open it.
            pin.pinned_ssts = replaced.pinned_sst_names();
            cell.store(Arc::new(replaced));
        }
    }

    fn insert(
        &self,
        snapshot_id: u64,
        sequence: u64,
        pinned_ssts: Arc<HashSet<String>>,
        reader: Weak<SnapshotCell>,
    ) -> bool {
        match self.active.entry(PinId::Transaction(snapshot_id)) {
            Entry::Occupied(_) => false,
            Entry::Vacant(entry) => {
                entry.insert(SnapshotPin {
                    sequence,
                    created_at: Instant::now(),
                    pinned_ssts,
                    reader,
                });
                true
            }
        }
    }

    /// A transaction drops this pin only after it has stopped using the
    /// captured snapshot. Its read view owns the files it can still open.
    pub(crate) fn unregister(&self, snapshot_id: u64) -> bool {
        let removed = {
            let _guard = self.acquisition.read();
            self.active
                .remove(&PinId::Transaction(snapshot_id))
                .is_some()
        };
        // The last reader of a replaced memtable releases its replacement here.
        let finished = |switch: &MemtableSwitch| !switch.is_live();
        if self.switches.read().iter().any(finished) {
            self.switches.write().retain(MemtableSwitch::is_live);
        }
        removed
    }

    fn contains_generation(
        generations: &[Arc<HashSet<String>>],
        candidate: &Arc<HashSet<String>>,
    ) -> bool {
        generations
            .iter()
            .any(|generation| Arc::ptr_eq(generation, candidate))
    }

    /// Start capturing a snapshot whose sequence will be at least
    /// `sequence_floor` (the committed sequence read before capture). Until
    /// the guard drops, `oldest_sequence` treats that floor as a live reader,
    /// closing the capture-to-registration window for the compaction horizon.
    pub(crate) fn begin_acquisition(&self, sequence_floor: u64) -> SnapshotAcquisitionGuard<'_> {
        let token = self
            .next_acquisition
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inflight_floors.insert(token, sequence_floor);
        SnapshotAcquisitionGuard {
            registry: self,
            token,
            _guard: self.acquisition.read(),
        }
    }

    /// Register an internally captured source view in its own ID domain.
    /// The caller must hold capture-to-registration exclusion for this registry.
    pub(crate) fn pin_sources_while_acquiring(
        self: &Arc<Self>,
        sequence: u64,
        pinned_ssts: Arc<HashSet<String>>,
        acquisition: &SnapshotAcquisitionGuard<'_>,
    ) -> cntryl_midge_core::common::MidgeResult<OwnedSnapshotPin> {
        if !std::ptr::eq(self.as_ref(), acquisition.registry) {
            return Err(cntryl_midge_core::common::MidgeError::Internal(
                "validation pin belongs to a different snapshot registry".into(),
            ));
        }
        let id = self
            .next_validation
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| {
                cntryl_midge_core::common::MidgeError::resource_limit(
                    ResourceLimitReason::Exhausted,
                    "validation pin identity space exhausted".into(),
                )
            })?;
        self.active.insert(
            PinId::Validation(id),
            SnapshotPin {
                sequence,
                created_at: Instant::now(),
                pinned_ssts,
                reader: Weak::new(),
            },
        );
        Ok(OwnedSnapshotPin {
            registry: Arc::clone(self),
            id,
        })
    }

    pub(crate) fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Pin sample for metrics. It skips the acquisition exclusion because a
    /// gauge can tolerate the capture-to-registration window, and the event
    /// loop must not wait on an acquiring API thread.
    pub(crate) fn observed_pinned_sst_count(&self) -> usize {
        let mut generations: Vec<Arc<HashSet<String>>> = Vec::new();
        for entry in &self.active {
            let generation = &entry.value().pinned_ssts;
            if Self::contains_generation(&generations, generation) {
                continue;
            }
            generations.push(Arc::clone(generation));
        }
        match generations.as_slice() {
            [] => 0,
            [only] => only.len(),
            _ => Self::union_generations(&generations).len(),
        }
    }

    /// Flatten distinct generations into the set of pinned SST names.
    fn union_generations(generations: &[Arc<HashSet<String>>]) -> HashSet<String> {
        match generations {
            [] => HashSet::new(),
            [only] => (**only).clone(),
            _ => {
                let mut pinned = HashSet::new();
                for generation in generations {
                    pinned.extend(generation.iter().cloned());
                }
                pinned
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn pinned_sst_names(&self) -> HashSet<String> {
        let generations: Vec<_> = (self.active.iter())
            .map(|entry| Arc::clone(&entry.value().pinned_ssts))
            .collect();
        Self::union_generations(&generations)
    }

    pub(crate) fn oldest_sequence(&self) -> Option<u64> {
        let _guard = self.acquisition.read();
        self.sample_oldest_sequence()
    }

    /// Sample the horizon while excluding acquisition-to-registration
    /// transitions. Future acquisitions start at or beyond the published
    /// frontier. An acquiring reader may be waiting on the dispatcher.
    /// `now_millis` is read while no reader is starting, so a later reader has
    /// a later read time.
    pub(crate) fn try_reclamation_cut(
        &self,
        published: u64,
        now_millis: impl FnOnce() -> u64,
    ) -> Option<ReclamationCut> {
        let _guard = self.acquisition.try_write()?;
        let horizon = self
            .sample_oldest_sequence()
            .map_or(published, |oldest| oldest.min(published));
        let expiry_millis = self
            .active
            .iter()
            .filter_map(|pin| Some(pin.reader.upgrade()?.load().read_time_millis))
            .fold(now_millis(), u64::min);
        Some(ReclamationCut {
            horizon,
            expiry_millis,
        })
    }

    /// The oldest sequence that a registered or a starting reader can use.
    ///
    /// The order of the two scans matters. A reader registers its pin before
    /// it releases its floor, so one whose floor is already gone from the
    /// first scan has its pin in the second. The other order misses a reader
    /// that moves from floor to pin between the scans, and a compaction could
    /// then drop versions that it still reads.
    fn sample_oldest_sequence(&self) -> Option<u64> {
        let inflight = self
            .inflight_floors
            .iter()
            .map(|entry| *entry.value())
            .min();
        #[cfg(test)]
        if let Some(step) = self.between_horizon_scans.lock().take() {
            step();
        }
        let pinned = self.active.iter().map(|entry| entry.value().sequence).min();
        inflight.into_iter().chain(pinned).min()
    }

    pub(crate) fn oldest_age_seconds(&self, now: Instant) -> Option<u64> {
        self.active
            .iter()
            .map(|entry| now.duration_since(entry.value().created_at).as_secs())
            .max()
    }

    pub(crate) fn warn_timed_out(&self, max_lifetime: Duration) -> usize {
        let now = Instant::now();
        let mut timed_out = 0usize;
        for entry in &self.active {
            let snapshot_id = entry.key().number();
            let snapshot = entry.value();
            let age = now.duration_since(snapshot.created_at);
            if age > max_lifetime {
                timed_out += 1;
                tracing::warn!(
                    snapshot_id,
                    age_secs = age.as_secs(),
                    max_secs = max_lifetime.as_secs(),
                    "Long-lived snapshot exceeds max lifetime; retaining pin until transaction closes"
                );
            }
        }
        timed_out
    }

    pub(crate) fn snapshots(&self, now: Instant) -> Vec<SnapshotPinSnapshot> {
        let mut snapshots = self
            .active
            .iter()
            .map(|entry| {
                let snapshot = entry.value();
                SnapshotPinSnapshot {
                    snapshot_id: entry.key().number(),
                    sequence: snapshot.sequence,
                    age_seconds: now.duration_since(snapshot.created_at).as_secs(),
                    ref_count: PIN_REF_COUNT,
                }
            })
            .collect::<Vec<_>>();
        snapshots.sort_by_key(|snapshot| snapshot.snapshot_id);
        snapshots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::BuildHasher;

    #[test]
    fn should_spread_sequential_pin_ids_across_shard_bits_when_hashed() {
        // Arrange: DashMap keeps the top 7 hash bits for hashbrown's tag and
        // picks a shard from the bits just below them.
        const SHARD_BITS: u32 = 6;
        let hasher = IdBuildHasher::default();

        // Act
        let shards: HashSet<u64> = (0..1024_u64)
            .map(|id| (hasher.hash_one(PinId::Transaction(id)) << 7) >> (64 - SHARD_BITS))
            .collect();

        // Assert
        assert_eq!(shards.len(), 1 << SHARD_BITS, "sequential ids crowd shards");
    }

    #[test]
    fn should_track_pinned_sst_names_when_snapshot_pin_registered() {
        // Arrange
        let registry = SnapshotPinRegistry::default();

        // Act
        let registered = registry.register(7, 42, vec!["a.sst".to_string(), "b.sst".to_string()]);

        // Assert
        assert!(registered);
        assert_eq!(registry.active_count(), 1);
        assert_eq!(registry.oldest_sequence(), Some(42));
        let pinned = registry.pinned_sst_names();
        assert!(pinned.contains("a.sst"));
        assert!(pinned.contains("b.sst"));
    }

    #[test]
    fn should_hold_horizon_at_inflight_acquisition_floor_until_it_ends() {
        // Arrange: a transaction has captured (or is capturing) a snapshot at
        // or above sequence 5 but has not registered its pin yet.
        let registry = SnapshotPinRegistry::default();
        assert!(registry.register(1, 42, Vec::new()));

        // Act
        let acquisition = registry.begin_acquisition(5);
        let during = registry.oldest_sequence();
        drop(acquisition);
        let after = registry.oldest_sequence();

        // Assert
        assert_eq!(
            during,
            Some(5),
            "compaction must not drop versions an in-flight snapshot can still read"
        );
        assert_eq!(after, Some(42));
    }

    #[test]
    fn should_report_a_reader_when_it_registers_while_the_horizon_is_sampled() {
        // Arrange: a starting reader holds its floor. Between the two scans of
        // one sample it registers its pin and then releases the floor, so it
        // is protected without a gap.
        use std::sync::mpsc::channel;
        let registry = SnapshotPinRegistry::default();
        let (started, reader_started) = channel();
        let (scanned, first_scan_done) = channel();
        let (registered, reader_registered) = channel();

        // Act
        let horizon = std::thread::scope(|scope| {
            let registry = &registry;
            scope.spawn(move || {
                let acquisition = registry.begin_acquisition(5);
                started.send(()).expect("sampler waits");
                first_scan_done.recv().expect("first scan");
                assert!(registry.register_while_acquired(1, 5, Arc::new(HashSet::new())));
                drop(acquisition);
                registered.send(()).expect("sampler waits");
            });
            reader_started.recv().expect("reader started");
            *registry.between_horizon_scans.lock() = Some(Box::new(move || {
                scanned.send(()).expect("reader waits");
                reader_registered.recv().expect("reader registered");
            }));
            registry.oldest_sequence()
        });

        // Assert
        assert!(registry.inflight_floors.is_empty());
        assert_eq!(horizon, Some(5));
    }

    #[test]
    fn should_reject_duplicate_snapshot_pin_ids() {
        // Arrange
        let registry = SnapshotPinRegistry::default();
        assert!(registry.register(7, 42, Vec::new()));

        // Act
        let registered = registry.register(7, 43, Vec::new());

        // Assert
        assert!(!registered);
        assert_eq!(registry.oldest_sequence(), Some(42));
    }

    #[test]
    fn should_unregister_snapshot_pin() {
        // Arrange
        let registry = SnapshotPinRegistry::default();
        assert!(registry.register(7, 42, vec!["a.sst".to_string()]));

        // Act
        let removed = registry.unregister(7);

        // Assert
        assert!(removed);
        assert_eq!(registry.active_count(), 0);
        assert!(registry.pinned_sst_names().is_empty());
    }

    fn generation(names: &[&str]) -> Arc<HashSet<String>> {
        Arc::new(names.iter().map(|name| (*name).to_string()).collect())
    }

    #[test]
    fn should_sample_union_of_names_when_pins_hold_distinct_generations() {
        // Arrange
        let registry = SnapshotPinRegistry::default();
        {
            let _guard = registry.acquisition.write();
            assert!(registry.register_while_acquired(7, 42, generation(&["a.sst", "b.sst"])));
            assert!(registry.register_while_acquired(8, 43, generation(&["b.sst", "c.sst"])));
            let shared = generation(&["d.sst"]);
            assert!(registry.register_while_acquired(9, 44, Arc::clone(&shared)));
            assert!(registry.register_while_acquired(10, 45, shared));
        }

        // Act
        let pinned = registry.pinned_sst_names();

        // Assert: deduplicating generations must never drop a pinned name.
        assert_eq!(
            pinned,
            ["a.sst", "b.sst", "c.sst", "d.sst"]
                .iter()
                .map(|name| (*name).to_string())
                .collect::<HashSet<String>>()
        );
        assert_eq!(registry.observed_pinned_sst_count(), 4);
    }

    #[test]
    fn should_count_shared_generation_once_when_many_pins_hold_it() {
        // Arrange
        let registry = SnapshotPinRegistry::default();
        let shared = generation(&["a.sst", "b.sst"]);
        {
            let _guard = registry.acquisition.write();
            for snapshot_id in 0..8 {
                assert!(registry.register_while_acquired(snapshot_id, 42, Arc::clone(&shared)));
            }
        }

        // Act
        let observed = registry.observed_pinned_sst_count();

        // Assert
        assert_eq!(observed, 2);
        assert_eq!(registry.pinned_sst_names(), (*shared).clone());
    }

    #[test]
    fn should_retain_timed_out_snapshot_pin_until_unregister() {
        // Arrange
        let registry = SnapshotPinRegistry::default();
        assert!(registry.register(7, 42, vec!["a.sst".to_string()]));
        std::thread::sleep(Duration::from_millis(1));

        // Act
        let timed_out = registry.warn_timed_out(Duration::from_millis(0));

        // Assert
        assert_eq!(timed_out, 1);
        assert_eq!(registry.active_count(), 1);
        assert_eq!(registry.oldest_sequence(), Some(42));
        let pinned = registry.pinned_sst_names();
        assert!(pinned.contains("a.sst"));
    }
}

#[cfg(test)]
mod validation_pin_tests {
    use super::*;

    #[test]
    fn should_preserve_independent_pin_ownership_when_numeric_ids_match() {
        // Arrange
        let registry = Arc::new(SnapshotPinRegistry::default());
        assert!(registry.register(0, 7, vec!["transaction.sst".into()]));
        let acquisition = registry.begin_acquisition(3);

        // Act
        let internal = registry
            .pin_sources_while_acquiring(
                3,
                Arc::new(HashSet::from(["validation.sst".into()])),
                &acquisition,
            )
            .expect("register internal pin");
        drop(acquisition);

        // Assert
        assert_eq!(registry.oldest_sequence(), Some(3));
        assert_eq!(
            registry.pinned_sst_names(),
            HashSet::from(["transaction.sst".into(), "validation.sst".into()])
        );
        assert!(registry.unregister(0));
        assert_eq!(registry.oldest_sequence(), Some(3));
        assert_eq!(
            registry.pinned_sst_names(),
            HashSet::from(["validation.sst".into()])
        );
        drop(internal);
        assert_eq!(registry.oldest_sequence(), None);
        assert!(registry.pinned_sst_names().is_empty());
    }
}
