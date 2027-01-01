//! Lock-Free Multi-Version Memtable Skiplist
//!
//! - Persistent tables have lock-free inserts and non-blocking readers.
//! - Published key nodes live until the list is dropped.
//! - Supports MVCC-style visibility via sequence numbers (LSM snapshot semantics).
//! - Designed for LSM memtable use: no physical deletion, tombstones only.
//!
//! Snapshot rule (LSM-style):
//!   - A version is visible to a snapshot if `vn.seq <= snapshot_seq`.

use bytes::Bytes;
use parking_lot::{RwLock, RwLockReadGuard};
use std::cmp::Ordering;
use std::ptr;
use std::sync::Arc;
use sync::{AtomicPtr, AtomicUsize, Ordering as AO};
use xxhash_rust::xxh3::xxh3_64_with_seed;

pub(crate) mod cursor;
#[cfg(all(test, midge_loom))]
mod loom_tests;
pub(crate) mod rebuild;

/// The atomics behind every link and counter. Under `cfg(midge_loom)` they come
/// from the model checker, which explores every interleaving of the lock-free
/// protocol (#931); production builds use the standard library's.
mod sync {
    #[cfg(midge_loom)]
    pub(super) use loom::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
    #[cfg(not(midge_loom))]
    pub(super) use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
}

/// Maximum height of the skiplist towers.
///
/// Higher levels give shorter search paths while remaining cheap to maintain.
/// 20 is a common choice in production LSM engines (e.g., similar to Pebble).
const MAX_LEVEL: usize = 20;

/// Sequence numbers at or above this value mark versions created by the
/// memtable leak probe test. Instrumentation is scoped to this range so a
/// probe run stays isolated from other unit tests executing in parallel.
#[cfg(test)]
pub(crate) const PROBE_SEQ_BASE: u64 = 0xF000_0000_0000_0000;

/// Live `VersionNode` count for versions in the probe sequence range. Plain
/// standard-library atomics: they are instrumentation, not part of the
/// protocol a loom model explores.
#[cfg(test)]
pub(crate) static PROBE_LIVE_VERSIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Number of times a probe-range node lost the level-0 splice race and had to
/// reclaim its freshly built node.
#[cfg(test)]
pub(crate) static PROBE_SPLICE_RETRIES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Test-only rendezvous immediately before probe nodes attempt level-0
/// publication.
#[cfg(test)]
pub(crate) static PROBE_SPLICE_BARRIER: std::sync::OnceLock<Arc<std::sync::Barrier>> =
    std::sync::OnceLock::new();

/// Extended entry metadata including optional expiration (Unix millis) and op type.
pub type SkipListEntryWithExp = (Bytes, Option<Bytes>, u64, bool, Option<u64>, OpType);

/// Operation type for a skiplist version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpType {
    Put,
    Delete,
}

/// Visible skiplist entry metadata at a snapshot sequence.
pub struct SkipListVisibleEntry {
    pub value: Option<Bytes>,
    pub seq: u64,
    pub is_tombstone: bool,
    pub expiration: Option<u64>,
    pub op: OpType,
}

/// A version node in the lock-free version chain (newest-first).
#[derive(Debug)]
pub(crate) struct VersionNode {
    seq: u64,
    val: Option<Bytes>,
    exp: Option<u64>,
    op: OpType,
    next: AtomicPtr<VersionNode>,
}

impl VersionNode {
    pub(super) fn value_len(&self) -> usize {
        self.val.as_ref().map_or(0, Bytes::len)
    }

    fn new(seq: u64, val: Option<Bytes>, exp: Option<u64>, op: OpType) -> Self {
        Self::with_next(seq, val, exp, op, ptr::null_mut())
    }

    fn with_next(
        seq: u64,
        val: Option<Bytes>,
        exp: Option<u64>,
        op: OpType,
        next: *mut VersionNode,
    ) -> Self {
        #[cfg(test)]
        if seq >= PROBE_SEQ_BASE {
            PROBE_LIVE_VERSIONS.fetch_add(1, AO::Relaxed);
        }

        VersionNode {
            seq,
            val,
            exp,
            op,
            next: AtomicPtr::new(next),
        }
    }
}

#[cfg(test)]
impl Drop for VersionNode {
    fn drop(&mut self) {
        if self.seq >= PROBE_SEQ_BASE {
            PROBE_LIVE_VERSIONS.fetch_sub(1, AO::Relaxed);
        }
    }
}

/// A node in the lock-free skiplist.
///
/// Each node holds a key and a newest-first version chain. Forward pointers
/// form the skiplist tower at each level.
#[derive(Debug)]
struct Node {
    key: Bytes,
    /// Head of newest-first version chain.
    versions_head: AtomicPtr<VersionNode>,
    /// The hot traversal link is inline. It owns the complete node chain at drop.
    next: AtomicPtr<Node>,
    /// Non-owning upper-level links; contains exactly `height - 1` pointers.
    tower: Box<[AtomicPtr<Node>]>,
}

impl Node {
    fn new(key: Bytes, first_version: Box<VersionNode>, level: usize) -> Self {
        debug_assert!((1..=MAX_LEVEL).contains(&level));
        Node {
            key,
            versions_head: AtomicPtr::new(Box::into_raw(first_version)),
            next: AtomicPtr::new(ptr::null_mut()),
            tower: (1..level)
                .map(|_| AtomicPtr::new(ptr::null_mut()))
                .collect(),
        }
    }

    fn sentinel() -> Self {
        Node {
            key: Bytes::new(),
            versions_head: AtomicPtr::new(ptr::null_mut()),
            next: AtomicPtr::new(ptr::null_mut()),
            tower: (1..MAX_LEVEL)
                .map(|_| AtomicPtr::new(ptr::null_mut()))
                .collect(),
        }
    }

    #[inline]
    fn link(&self, level: usize) -> &AtomicPtr<Node> {
        if level == 0 {
            &self.next
        } else {
            &self.tower[level - 1]
        }
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.tower.len() * std::mem::size_of::<AtomicPtr<Node>>())
            .saturating_add(self.key.len())
    }
}

/// Lock-free skiplist with multi-version concurrency control.
///
/// Published key nodes are never removed. Version links in an in-memory table
/// can be pruned under the exclusive reclamation guard. Traversal and insertion
/// hold its shared guard so every version they reach stays allocated.
pub struct SkipList {
    head: Arc<Node>,
    /// Highest level currently in use (1-based).
    top_level: AtomicUsize,
    seed: u64,
    retained_bytes: AtomicUsize,
    reclamation: Option<RwLock<u64>>,
    /// Versions behind a newer one of their key: all that reclamation can
    /// free. Counted only when the list reclaims versions.
    superseded_versions: AtomicUsize,
    /// What the deleted keys hold, and the earliest expiry written: whether a
    /// rebuild can pay. Tracked only when the list reclaims versions.
    tombstone_bytes: AtomicUsize,
    earliest_expiry: std::sync::atomic::AtomicU64,
    expiring_bytes: AtomicUsize,
    /// Nodes visited by range scans and by version reclamation, so tests can
    /// pin their cost (#920, #1359).
    #[cfg(any(test, feature = "internal-testing"))]
    nodes_visited: AtomicUsize,
}

struct UpsertVersion {
    key: Bytes,
    value: Option<Bytes>,
    seq: u64,
    exp: Option<u64>,
    op: OpType,
}

impl SkipList {
    /// Create a new lock-free skiplist.
    #[must_use]
    pub fn new() -> Self {
        Self::with_seed(rand::random())
    }

    /// A list whose tower heights derive from `seed`, so a model can pick
    /// keys of known height.
    fn with_seed(seed: u64) -> Self {
        let head = Arc::new(Node::sentinel());
        SkipList {
            head,
            top_level: AtomicUsize::new(1),
            seed,
            retained_bytes: AtomicUsize::new(0),
            reclamation: None,
            superseded_versions: AtomicUsize::new(0),
            tombstone_bytes: AtomicUsize::new(0),
            earliest_expiry: std::sync::atomic::AtomicU64::new(u64::MAX),
            expiring_bytes: AtomicUsize::new(0),
            #[cfg(any(test, feature = "internal-testing"))]
            nodes_visited: AtomicUsize::new(0),
        }
    }

    pub(super) fn with_version_reclamation(mut self) -> Self {
        self.reclamation = Some(RwLock::new(0));
        self
    }

    fn note_reclaimable(
        &self,
        key_len: usize,
        value: Option<&Bytes>,
        exp: Option<u64>,
        op: OpType,
    ) {
        if self.reclamation.is_none() {
            return;
        }
        let bytes = std::mem::size_of::<Node>()
            .saturating_add(Self::version_retained_bytes(value))
            .saturating_add(key_len);
        if op == OpType::Delete {
            self.tombstone_bytes.fetch_add(bytes, AO::Relaxed);
        }
        if let Some(expiry) = exp {
            self.earliest_expiry
                .fetch_min(expiry, std::sync::atomic::Ordering::Relaxed);
            self.expiring_bytes.fetch_add(bytes, AO::Relaxed);
        }
    }

    pub(super) fn expiring_bytes(&self) -> usize {
        self.expiring_bytes.load(AO::Relaxed)
    }

    pub(super) fn tombstone_bytes(&self) -> usize {
        self.tombstone_bytes.load(AO::Relaxed)
    }

    pub(super) fn earliest_expiry(&self) -> u64 {
        self.earliest_expiry
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn protect_versions(&self) -> Option<RwLockReadGuard<'_, u64>> {
        self.reclamation.as_ref().map(RwLock::read)
    }

    pub(super) fn reclaim_versions(&self, horizon: u64) -> usize {
        let Some(mut previous) = self.reclamation.as_ref().and_then(RwLock::try_write) else {
            return 0;
        };
        // Without a superseded version the walk would visit every key and free
        // nothing, on every commit that only adds keys.
        if horizon <= *previous || self.superseded_versions.load(AO::Relaxed) == 0 {
            return 0;
        }
        let mut freed = 0;
        let mut freed_versions = 0;
        let mut current = self.head.next.load(AO::Acquire);
        // SAFETY: key nodes remain published until list drop. The exclusive
        // guard prevents version traversal and insertion during reclamation.
        while let Some(node) = unsafe { current.as_ref() } {
            #[cfg(any(test, feature = "internal-testing"))]
            self.note_node_visited();
            if let Some(anchor) = Self::visible_version(&node.versions_head, horizon) {
                let mut obsolete = anchor.next.swap(ptr::null_mut(), AO::Relaxed);
                // Only the detached chain is ours to free. The anchor remains
                // visible to the oldest snapshot, even for deletes and TTLs.
                while let Some(version) = unsafe { obsolete.as_ref() } {
                    let next = version.next.load(AO::Relaxed);
                    freed += Self::version_retained_bytes(version.val.as_ref());
                    freed_versions += 1;
                    unsafe { drop(Box::from_raw(obsolete)) };
                    obsolete = next;
                }
            }
            current = node.next.load(AO::Acquire);
        }
        self.retained_bytes.fetch_sub(freed, AO::Relaxed);
        self.superseded_versions
            .fetch_sub(freed_versions, AO::Relaxed);
        *previous = horizon;
        freed
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub(crate) fn nodes_visited(&self) -> usize {
        self.nodes_visited.load(AO::Relaxed)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn note_node_visited(&self) {
        self.nodes_visited.fetch_add(1, AO::Relaxed);
    }

    /// Derive a stable per-list height with promotion probability 1/4.
    #[inline]
    fn level_for(&self, key: &[u8]) -> usize {
        let hash = xxh3_64_with_seed(key, self.seed);
        1 + (hash.trailing_zeros() as usize / 2).min(MAX_LEVEL - 1)
    }

    #[inline]
    fn cmp_key(a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }

    /// Find predecessors and successors at all levels for the given key.
    ///
    /// Fills `preds` and `succs` arrays such that, at each level `l`,
    ///   preds[l].key < key <= succs[l].key   (when they exist).
    fn find<'list>(
        &'list self,
        key: &[u8],
        preds: &mut [&'list Node; MAX_LEVEL],
        succs: &mut [*mut Node; MAX_LEVEL],
    ) {
        let mut pred = self.head.as_ref();

        // Approximate top level is enough for search.
        let mut level = self.top_level.load(AO::Relaxed);

        while level > 0 {
            let l = level - 1;

            let mut curr = pred.link(l).load(AO::Acquire);

            // Advance while current.key < target.
            // SAFETY: `curr` was loaded with Acquire ordering,
            // so if non-null it points to a published node that lives until
            // exclusive list drop.
            while let Some(curr_ref) = unsafe { curr.as_ref() } {
                match Self::cmp_key(&curr_ref.key, key) {
                    Ordering::Less => {
                        pred = curr_ref;
                        curr = curr_ref.link(l).load(AO::Acquire);
                    }
                    _ => break,
                }
            }

            preds[l] = pred;
            succs[l] = curr;
            level -= 1;
        }
    }

    /// Point search: find node for key, or null if absent.
    #[inline]
    fn find_node(&self, key: &[u8]) -> *mut Node {
        let mut pred = ptr::from_ref(self.head.as_ref()).cast_mut();
        let mut level = self.top_level.load(AO::Relaxed);

        while level > 0 {
            let l = level - 1;
            // SAFETY: `pred` is the sentinel or a node reached through an
            // Acquire load; published nodes live until exclusive list drop.
            let pred_ref = unsafe { &*pred };
            let mut curr = pred_ref.link(l).load(AO::Acquire);

            // SAFETY: curr was loaded with Acquire.
            while let Some(curr_ref) = unsafe { curr.as_ref() } {
                match Self::cmp_key(&curr_ref.key, key) {
                    Ordering::Less => {
                        pred = curr;
                        curr = curr_ref.link(l).load(AO::Acquire);
                    }
                    Ordering::Equal => return curr,
                    Ordering::Greater => break,
                }
            }

            if l == 0 {
                return curr;
            }
            level -= 1;
        }

        ptr::null_mut()
    }

    /// Internal helper: find first visible version at or before `snapshot_seq`.
    ///
    /// LSM snapshot semantics:
    ///   - visible if vn.seq <= `snapshot_seq`.
    #[inline]
    fn visible_version(
        versions_head: &AtomicPtr<VersionNode>,
        snapshot_seq: u64,
    ) -> Option<&VersionNode> {
        let mut v = versions_head.load(AO::Acquire);
        // SAFETY: the guard held by the caller excludes physical reclamation
        // for a reclaimable list. Other lists retain all published versions.
        while let Some(vn) = unsafe { v.as_ref() } {
            if vn.seq <= snapshot_seq {
                return Some(vn);
            }
            // Mid-chain insertion publishes through this link, so every hop
            // must acquire the newly linked node's initialized fields.
            v = vn.next.load(AO::Acquire);
        }
        None
    }

    /// Get the visible value at or before `snapshot_seq`.
    ///
    /// Returns `Some(value)` if a visible non-tombstone version exists,
    /// otherwise `None`.
    #[inline]
    #[cfg(test)]
    #[must_use]
    pub fn get(&self, key: &[u8], snapshot_seq: u64) -> Option<Bytes> {
        let _versions = self.protect_versions();
        let node_ptr = self.find_node(key);

        // SAFETY: node_ptr was returned by find_node.
        if let Some(node) = unsafe { node_ptr.as_ref() } {
            if node.key.as_ref() == key {
                if let Some(vn) = Self::visible_version(&node.versions_head, snapshot_seq) {
                    return vn.val.clone();
                }
            }
        }

        None
    }

    /// Get visible value with expiration at or before `snapshot_seq`.
    ///
    /// Returns:
    ///   - None           → key not visible at this snapshot
    ///   - Some(None)     → key visible as a tombstone
    ///   - Some(Some(..)) → key visible with (value, exp)
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn get_visible_with_exp(
        &self,
        key: &[u8],
        snapshot_seq: u64,
    ) -> Option<Option<(Bytes, Option<u64>)>> {
        let _versions = self.protect_versions();
        let node_ptr = self.find_node(key);

        // SAFETY: node_ptr was returned by find_node.
        if let Some(node) = unsafe { node_ptr.as_ref() } {
            if node.key.as_ref() == key {
                if let Some(vn) = Self::visible_version(&node.versions_head, snapshot_seq) {
                    return Some(vn.val.clone().map(|val| (val, vn.exp)));
                }
            }
        }

        None
    }

    /// Get visible value metadata at or before `snapshot_seq`.
    ///
    /// Returns `(value, seq, is_tombstone, expiration, op_type)` for the
    /// newest visible version of `key`.
    #[inline]
    #[must_use]
    pub fn get_visible_entry_with_exp(
        &self,
        key: &[u8],
        snapshot_seq: u64,
    ) -> Option<SkipListVisibleEntry> {
        let _versions = self.protect_versions();
        let node_ptr = self.find_node(key);

        // SAFETY: node_ptr was returned by find_node.
        if let Some(node) = unsafe { node_ptr.as_ref() } {
            if node.key.as_ref() == key {
                if let Some(vn) = Self::visible_version(&node.versions_head, snapshot_seq) {
                    return Some(SkipListVisibleEntry {
                        value: vn.val.clone(),
                        seq: vn.seq,
                        is_tombstone: vn.val.is_none(),
                        expiration: vn.exp,
                        op: vn.op,
                    });
                }
            }
        }

        None
    }

    /// Return whether `key` already has a version with exactly `sequence`.
    #[must_use]
    pub fn contains_sequence(&self, key: &[u8], sequence: u64) -> bool {
        let _versions = self.protect_versions();
        let node_ptr = self.find_node(key);
        let Some(node) = (unsafe { node_ptr.as_ref() }) else {
            return false;
        };
        if node.key.as_ref() != key {
            return false;
        }
        let mut version = node.versions_head.load(AO::Acquire);
        while let Some(current) = unsafe { version.as_ref() } {
            if current.seq == sequence {
                return true;
            }
            if current.seq < sequence {
                return false;
            }
            version = current.next.load(AO::Acquire);
        }
        false
    }

    /// Upsert with optional expiration and `OpType` (lock-free, linearizable).
    pub fn upsert_exp(
        &self,
        key: Bytes,
        value: Option<Bytes>,
        seq: u64,
        exp: Option<u64>,
        op: OpType,
    ) -> bool {
        debug_assert_eq!(value.is_some(), op == OpType::Put);
        self.upsert_exp_internal(UpsertVersion {
            key,
            value,
            seq,
            exp,
            op,
        })
    }

    /// Internal upsert implementation.
    ///
    /// - If the key exists, insert the version in descending sequence order.
    /// - If the key is absent, insert a new node at its seeded hash-derived level.
    fn upsert_exp_internal(&self, version: UpsertVersion) -> bool {
        let _versions = self.protect_versions();
        let UpsertVersion {
            key,
            value,
            seq,
            exp,
            op,
        } = version;
        let mut preds = [self.head.as_ref(); MAX_LEVEL];
        let mut succs: [*mut Node; MAX_LEVEL] = [ptr::null_mut(); MAX_LEVEL];

        // Initial search.
        self.find(&key, &mut preds, &mut succs);

        // Case 1: Key exists – insert into its ordered version chain.
        // SAFETY: succs[0] was populated by find().
        if let Some(curr) = unsafe { succs[0].as_ref() } {
            if curr.key == key {
                return self.try_append_version(curr, seq, value.as_ref(), exp, op);
            }
        }

        // Case 2: Key absent – insert a node at its stable per-list level.
        let node_level = self.level_for(&key);

        // Raise top_level if needed so future searches can use this height.
        let _ = self.top_level.fetch_max(node_level, AO::AcqRel);

        // Stage 1: insert at level 0 (linearization point).
        let new_ptr = loop {
            // Refresh the window at level 0 to minimize CAS failures.
            self.find(&key, &mut preds, &mut succs);

            // Re-check if the key was inserted by another thread while we were preparing.
            // If so, append to the existing node's version chain instead of inserting a new node.
            // SAFETY: succs[0] was refreshed by find(); published nodes remain live.
            if let Some(curr) = unsafe { succs[0].as_ref() } {
                if curr.key == key {
                    return self.try_append_version(curr, seq, value.as_ref(), exp, op);
                }
            }

            let level0_pred = preds[0];
            let level0_succ = succs[0];

            // Build new node with first version.
            let first_ver = Box::new(VersionNode::new(seq, value.clone(), exp, op));
            let new_ptr = Box::into_raw(Box::new(Node::new(key.clone(), first_ver, node_level)));
            let charge = unsafe { &*new_ptr }
                .retained_bytes()
                .saturating_add(Self::version_retained_bytes(value.as_ref()));
            self.retained_bytes.fetch_add(charge, AO::Relaxed);

            // SAFETY: `new_ptr` came from `Box::into_raw`; it remains exclusively
            // owned until the level-zero CAS publishes it.
            unsafe { &*new_ptr }.next.store(level0_succ, AO::Relaxed);

            #[cfg(test)]
            if seq >= PROBE_SEQ_BASE {
                if let Some(barrier) = PROBE_SPLICE_BARRIER.get() {
                    barrier.wait();
                }
            }

            // Validate window and splice at level 0.
            let pred_next0 = level0_pred.next.load(AO::Acquire);
            if pred_next0 != level0_succ {
                // SAFETY: new_ptr is not yet published, so we are the sole owner
                // and may reclaim it (and its version chain) immediately.
                unsafe { Self::reclaim_unpublished_node(new_ptr) };
                self.retained_bytes.fetch_sub(charge, AO::Relaxed);
                continue;
            }

            if level0_pred
                .next
                .compare_exchange(level0_succ, new_ptr, AO::AcqRel, AO::Acquire)
                .is_ok()
            {
                break new_ptr;
            }
            // SAFETY: CAS failed so new_ptr was never published.
            unsafe { Self::reclaim_unpublished_node(new_ptr) };
            self.retained_bytes.fetch_sub(charge, AO::Relaxed);
        };

        self.note_reclaimable(key.len(), value.as_ref(), exp, op);

        // Stage 2: best-effort link higher levels (1..node_level-1).
        for l in 1..node_level {
            loop {
                let pred = preds[l];
                let succ = succs[l];

                // SAFETY: new_ptr was successfully published at level zero and
                // remains valid until exclusive list drop.
                unsafe { &*new_ptr }.link(l).store(succ, AO::Relaxed);
                let pred_next = pred.link(l).load(AO::Acquire);
                if pred_next != succ {
                    self.find(&key, &mut preds, &mut succs);
                    continue; // window changed, retry
                }

                if pred
                    .link(l)
                    .compare_exchange(succ, new_ptr, AO::AcqRel, AO::Acquire)
                    .is_ok()
                {
                    break; // linked this level
                }
                self.find(&key, &mut preds, &mut succs);
            }
        }
        true
    }

    /// Reclaim a node that lost the level-0 splice race and was therefore
    /// never published.
    ///
    /// `Node` owns its version chain through a raw `Atomic`, which does not
    /// free the chain when the node itself is dropped. The chain must be
    /// released explicitly or every lost splice race leaks a `VersionNode`
    /// along with the value payload it holds.
    ///
    /// # Safety
    /// `node` must never have been made reachable by another thread, so the
    /// caller is its sole owner.
    unsafe fn reclaim_unpublished_node(node: *mut Node) {
        #[cfg(test)]
        {
            let seq = (&*node)
                .versions_head
                .load(AO::Relaxed)
                .as_ref()
                .map_or(0, |version| version.seq);
            if seq >= PROBE_SEQ_BASE {
                PROBE_SPLICE_RETRIES.fetch_add(1, AO::Relaxed);
            }
        }

        // SAFETY: the node was never published, so no other thread can observe
        // it or its version chain; we hold exclusive ownership of both.
        let owned = Box::from_raw(node);
        Self::drop_version_chain(&owned.versions_head);
        drop(owned);
    }

    fn try_append_version(
        &self,
        node: &Node,
        seq: u64,
        value: Option<&Bytes>,
        exp: Option<u64>,
        op: OpType,
    ) -> bool {
        loop {
            // Keep the version chain ordered by descending sequence number.
            // Writers may reserve sequences before they reach this CAS, so
            // arrival order is not a safe proxy for MVCC recency.
            let mut predecessor = None;
            let mut current = node.versions_head.load(AO::Acquire);
            while let Some(current_ref) = unsafe { current.as_ref() } {
                if current_ref.seq == seq {
                    return false;
                }
                if current_ref.seq < seq {
                    break;
                }
                predecessor = Some(current);
                current = current_ref.next.load(AO::Acquire);
            }

            let new_ver = Box::into_raw(Box::new(VersionNode::with_next(
                seq,
                value.cloned(),
                exp,
                op,
                current,
            )));
            let charge = Self::version_retained_bytes(value);
            self.retained_bytes.fetch_add(charge, AO::Relaxed);

            let result = match predecessor {
                Some(predecessor) => {
                    // SAFETY: predecessor was reached through an Acquire
                    // load.
                    unsafe { &*predecessor }.next.compare_exchange(
                        current,
                        new_ver,
                        AO::AcqRel,
                        AO::Acquire,
                    )
                }
                None => {
                    node.versions_head
                        .compare_exchange(current, new_ver, AO::AcqRel, AO::Acquire)
                }
            };

            if result.is_ok() {
                // The caller holds the shared reclamation guard, so no walk
                // runs between the link above and this count.
                if self.reclamation.is_some() {
                    self.superseded_versions.fetch_add(1, AO::Relaxed);
                }
                self.note_reclaimable(node.key.len(), value, exp, op);
                return true;
            }
            // The insertion window changed; retry from a fresh chain snapshot
            // and reclaim the unpublished node.
            unsafe { drop(Box::from_raw(new_ver)) };
            self.retained_bytes.fetch_sub(charge, AO::Relaxed);
        }
    }

    fn version_retained_bytes(value: Option<&Bytes>) -> usize {
        std::mem::size_of::<VersionNode>().saturating_add(value.map_or(0, Bytes::len))
    }

    pub(super) fn point_growth_bound(key_len: usize, value_len: usize) -> usize {
        std::mem::size_of::<Node>()
            .saturating_add((MAX_LEVEL - 1) * std::mem::size_of::<AtomicPtr<Node>>())
            .saturating_add(std::mem::size_of::<VersionNode>())
            .saturating_add(key_len)
            .saturating_add(value_len)
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes.load(AO::Relaxed)
    }

    /// Insert or update with sequence number (Put).
    #[inline]
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn upsert(&self, key: Bytes, value: Option<Bytes>, seq: u64) -> bool {
        self.upsert_exp(key, value, seq, None, OpType::Put)
    }

    /// Delete a key (insert tombstone).
    #[inline]
    pub fn delete(&self, key: Bytes, seq: u64) -> bool {
        self.upsert_exp(key, None, seq, None, OpType::Delete)
    }

    /// Range scan returning visible entries at `snapshot_seq`.
    ///
    /// Returns newest visible non-tombstone value for each key in [start, end).
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn range_visible(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
    ) -> Vec<(Bytes, Bytes)> {
        let _versions = self.protect_versions();
        // Find starting point.
        let start_key = start.unwrap_or(&[]);
        let mut preds = [self.head.as_ref(); MAX_LEVEL];
        let mut succs: [*mut Node; MAX_LEVEL] = [ptr::null_mut(); MAX_LEVEL];
        self.find(start_key, &mut preds, &mut succs);

        let mut out = Vec::with_capacity(128);
        let mut curr = if start.is_none() {
            self.head.next.load(AO::Acquire)
        } else {
            succs[0]
        };

        // SAFETY: curr was loaded with Acquire.
        while let Some(node) = unsafe { curr.as_ref() } {
            // Check end boundary.
            if let Some(end_key) = end {
                if node.key.as_ref() >= end_key {
                    break;
                }
            }

            if let Some(vn) = Self::visible_version(&node.versions_head, snapshot_seq) {
                if let Some(ref val) = vn.val {
                    out.push((node.key.clone(), val.clone()));
                }
            }

            curr = node.next.load(AO::Acquire);
        }

        out
    }

    /// Get all tombstoned keys in range visible at `snapshot_seq`.
    #[cfg(test)]
    #[must_use]
    pub fn tombstones_range_visible(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
    ) -> Vec<Bytes> {
        let _versions = self.protect_versions();
        let start_key = start.unwrap_or(&[]);
        let mut preds = [self.head.as_ref(); MAX_LEVEL];
        let mut succs: [*mut Node; MAX_LEVEL] = [ptr::null_mut(); MAX_LEVEL];
        self.find(start_key, &mut preds, &mut succs);

        let mut out = Vec::with_capacity(32);
        let mut curr = if start.is_none() {
            self.head.next.load(AO::Acquire)
        } else {
            succs[0]
        };

        // SAFETY: curr was loaded with Acquire.
        while let Some(node) = unsafe { curr.as_ref() } {
            if let Some(end_key) = end {
                if node.key.as_ref() >= end_key {
                    break;
                }
            }

            if let Some(vn) = Self::visible_version(&node.versions_head, snapshot_seq) {
                if vn.val.is_none() {
                    out.push(node.key.clone());
                }
            }

            curr = node.next.load(AO::Acquire);
        }

        out
    }

    /// Visit a frozen table one key at a time. The stable raw successor is
    /// carried across the callback but is not dereferenced until it returns.
    pub(crate) fn visit_versions(
        &self,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
        mut visit: impl FnMut(
            &Bytes,
            Option<&Bytes>,
            u64,
            Option<u64>,
            OpType,
        ) -> cntryl_midge_core::common::MidgeResult<()>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // One buffer serves every key; it grows only for a longer version chain.
        let mut entries = Vec::new();
        let mut charge = budget.reserve(0, "flush version references")?;
        let mut current = self.head.next.load(AO::Acquire);
        while let Some(node) = unsafe { current.as_ref() } {
            let following = {
                let _versions = self.protect_versions();
                // SAFETY: All nodes and versions are acquired through Acquire loads;
                // only owned Bytes references cross the callback boundary.
                let mut count = 0_usize;
                let mut version = node.versions_head.load(AO::Acquire);
                // SAFETY: reclamation is excluded by the shared guard.
                while let Some(value) = unsafe { version.as_ref() } {
                    count = count.saturating_add(1);
                    version = value.next.load(AO::Acquire);
                }
                if count > entries.capacity() {
                    charge.resize(
                        count.saturating_mul(std::mem::size_of::<SkipListEntryWithExp>()),
                        "flush version references",
                    )?;
                    entries = Vec::with_capacity(count);
                }
                version = node.versions_head.load(AO::Acquire);
                // SAFETY: As above; the frozen table cannot gain new versions.
                while let Some(value) = unsafe { version.as_ref() } {
                    if entries.len() == count {
                        return Err(cntryl_midge_core::common::MidgeError::Internal(
                            "flush table changed while frozen".into(),
                        ));
                    }
                    entries.push((
                        node.key.clone(),
                        value.val.clone(),
                        value.seq,
                        value.val.is_none(),
                        value.exp,
                        value.op,
                    ));
                    version = value.next.load(AO::Acquire);
                }
                // SAFETY: Published nodes live until exclusive list drop, so
                // retaining this pointer across the callback is valid.
                node.next.load(AO::Acquire)
            };
            for (key, value, sequence, _, expiration, operation) in entries.drain(..) {
                visit(&key, value.as_ref(), sequence, expiration, operation)?;
            }
            current = following;
        }
        Ok(())
    }

    /// Drain all entries with metadata and expiration (logical snapshot).
    ///
    /// This does *not* physically clear the skiplist; instead it walks all
    /// nodes and returns all versions newest-first for each key.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn drain_with_meta_with_exp(&self) -> Vec<SkipListEntryWithExp> {
        let _versions = self.protect_versions();
        let mut out = Vec::with_capacity(256);

        let mut curr = self.head.next.load(AO::Acquire);

        // SAFETY: Nodes reached through Acquire loads remain valid while the
        // list is shared because reclamation requires exclusive list drop.
        while let Some(node) = unsafe { curr.as_ref() } {
            let mut vn_ptr = node.versions_head.load(AO::Acquire);
            // SAFETY: vn_ptr was loaded with Acquire through an Acquire load.
            while let Some(vn) = unsafe { vn_ptr.as_ref() } {
                let is_tomb = vn.val.is_none();
                out.push((
                    node.key.clone(),
                    vn.val.clone(),
                    vn.seq,
                    is_tomb,
                    vn.exp,
                    vn.op,
                ));
                vn_ptr = vn.next.load(AO::Acquire);
            }

            curr = node.next.load(AO::Acquire);
        }

        out
    }

    /// Get all keys currently in the skiplist (no snapshot filtering).
    #[cfg(test)]
    #[must_use]
    pub fn get_all_keys(&self) -> Vec<Bytes> {
        let mut keys = Vec::with_capacity(128);

        let mut curr = self.head.next.load(AO::Acquire);
        // SAFETY: curr was loaded with Acquire.
        while let Some(node) = unsafe { curr.as_ref() } {
            keys.push(node.key.clone());
            curr = node.next.load(AO::Acquire);
        }

        keys
    }

    /// Range scan returning latest visible non-tombstone entries (no snapshot filtering).
    ///
    /// This is used by the memtable for "current state" queries.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<(Bytes, Bytes)> {
        self.range_visible(start, end, u64::MAX)
    }

    /// Get all tombstoned keys in range (no snapshot filtering).
    #[cfg(test)]
    #[must_use]
    pub fn tombstones_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<Bytes> {
        self.tombstones_range_visible(start, end, u64::MAX)
    }
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SkipList {
    fn drop(&mut self) {
        // SAFETY: `Drop` starts only after the last owner is gone, so no reader
        // or writer can retain a pointer. Level zero owns every published node;
        // upper links are aliases and must never be freed independently.
        unsafe {
            let mut curr = self.head.next.load(AO::Relaxed);
            while !curr.is_null() {
                let next = (&*curr).next.load(AO::Relaxed);
                let node = Box::from_raw(curr);
                Self::drop_version_chain(&node.versions_head);
                drop(node);
                curr = next;
            }
        }
    }
}

impl SkipList {
    /// Free all `VersionNode`s in a version chain starting from `head`.
    ///
    /// # Safety
    /// Caller must ensure exclusive access (no concurrent readers).
    unsafe fn drop_version_chain(head: &AtomicPtr<VersionNode>) {
        let mut v = head.load(AO::Relaxed);
        while !v.is_null() {
            let next = (&*v).next.load(AO::Relaxed);
            drop(Box::from_raw(v));
            v = next;
        }
    }
}

// SAFETY: `SkipList` is Send + Sync because payload fields are initialized
// before Release publication and never mutated afterward; all mutable links
// and counters are atomic. Key nodes remain allocated until list drop.
// Version reclamation requires exclusive access to the reclamation guard.
unsafe impl Send for SkipList {}
unsafe impl Sync for SkipList {}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::{Arc, Barrier};
    use std::thread;

    #[test]
    fn should_preserve_version_metadata_when_visiting_a_frozen_table() {
        // Arrange
        let list = SkipList::new();
        list.upsert_exp(
            Bytes::from_static(b"a"),
            Some(Bytes::from_static(b"old")),
            1,
            Some(99),
            OpType::Put,
        );
        list.upsert_exp(Bytes::from_static(b"a"), None, 2, None, OpType::Delete);
        list.upsert_exp(
            Bytes::from_static(b"b"),
            Some(Bytes::from_static(b"new")),
            3,
            Some(100),
            OpType::Put,
        );
        let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(4096);
        let mut actual = Vec::new();

        // Act
        list.visit_versions(&budget, |key, value, seq, exp, op| {
            actual.push((
                key.to_vec(),
                value.map(|value| value.to_vec()),
                seq,
                exp,
                op,
            ));
            Ok(())
        })
        .unwrap();
        let failed = list.visit_versions(&budget, |_, _, _, _, _| {
            Err(cntryl_midge_core::common::MidgeError::Internal(
                "cancel visitor".into(),
            ))
        });
        let exhausted =
            cntryl_midge_core::common::resource_budget::ResourceBudget::new(std::mem::size_of::<
                SkipListEntryWithExp,
            >());
        let rejected = list.visit_versions(&exhausted, |_, _, _, _, _| {
            panic!("hot-key references exceed allowance")
        });

        // Assert
        assert_eq!(
            actual,
            vec![
                (b"a".to_vec(), None, 2, None, OpType::Delete),
                (
                    b"a".to_vec(),
                    Some(b"old".to_vec()),
                    1,
                    Some(99),
                    OpType::Put
                ),
                (
                    b"b".to_vec(),
                    Some(b"new".to_vec()),
                    3,
                    Some(100),
                    OpType::Put
                ),
            ]
        );
        assert!(failed.is_err());
        assert!(matches!(
            rejected,
            Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
        ));
        assert_eq!(budget.used(), 0);
        assert_eq!(exhausted.used(), 0);
    }

    #[test]
    fn should_allocate_only_actual_tower_height_for_ordinary_nodes() {
        // Arrange
        let list = SkipList::new();
        let key = Bytes::from_static(b"ordinary");
        let expected_height = list.level_for(&key);

        // Act
        assert!(list.upsert(key.clone(), Some(Bytes::from_static(b"value")), 1));
        let node = list.find_node(&key);

        // Assert
        // SAFETY: Any non-null result is a published node held by the list.
        let node = unsafe { node.as_ref() }.expect("the inserted node is present");
        assert_eq!(node.tower.len(), expected_height - 1);
        assert!(node.tower.len() < MAX_LEVEL - 1 || expected_height == MAX_LEVEL);
    }

    #[test]
    fn should_seed_independent_lists_with_different_tower_sequences() {
        // Arrange
        let first = SkipList::new();
        let second = SkipList::new();
        let keys: Vec<_> = (0..128).map(|index| format!("key-{index:03}")).collect();

        // Act
        let first_heights: Vec<_> = keys
            .iter()
            .map(|key| first.level_for(key.as_bytes()))
            .collect();
        let second_heights: Vec<_> = keys
            .iter()
            .map(|key| second.level_for(key.as_bytes()))
            .collect();

        // Assert
        assert_ne!(first_heights, second_heights);
    }

    #[test]
    fn should_reclaim_version_chain_when_node_loses_level_zero_splice_race() {
        // Arrange
        let list = Arc::new(SkipList::new());
        let start_barrier = Arc::new(Barrier::new(2));
        assert!(
            PROBE_SPLICE_BARRIER.set(Arc::new(Barrier::new(2))).is_ok(),
            "probe splice barrier must be initialized only once"
        );
        let payload = Bytes::from(vec![b'v'; 4096]);

        PROBE_LIVE_VERSIONS.store(0, AO::SeqCst);
        PROBE_SPLICE_RETRIES.store(0, AO::SeqCst);

        // Act
        // Both writers enter the absent-key path together. The test-only
        // splice barrier holds them after constructing their private nodes,
        // guaranteeing that exactly one CAS wins and the other node is
        // reclaimed before either writer can observe the published key.
        let handles: Vec<_> = [1_u64, 2]
            .into_iter()
            .map(|seq| {
                let list = Arc::clone(&list);
                let start_barrier = Arc::clone(&start_barrier);
                let payload = payload.clone();
                thread::spawn(move || {
                    start_barrier.wait();
                    list.upsert(
                        Bytes::from_static(b"race"),
                        Some(payload),
                        PROBE_SEQ_BASE + seq,
                    );
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("probe writer thread should not panic");
        }

        let Ok(list) = Arc::try_unwrap(list) else {
            panic!("probe holds the only reference to the skiplist");
        };
        drop(list);

        // Assert
        assert!(
            PROBE_SPLICE_RETRIES.load(AO::SeqCst) > 0,
            "probe never observed a lost splice race, so the leak path was not exercised"
        );
        assert_eq!(
            PROBE_LIVE_VERSIONS.load(AO::SeqCst),
            0,
            "every version node allocated by the probe must be reclaimed, \
             including those attached to nodes that lost the splice race"
        );
    }

    #[test]
    fn should_insert_value() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 1);

        // Assert: the inserted value is readable back via get()
        assert_eq!(sl.get(b"k", u64::MAX), Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn should_get_value() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 1);

        // Act
        let got = sl.get(b"k", u64::MAX);

        // Assert
        assert_eq!(got, Some(Bytes::from_static(b"v")));
    }

    #[test]
    fn should_get_visible_by_snapshot_seq() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v1")),
            10,
        );
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v2")),
            20,
        );

        // Act
        let v_at_15 = sl.get(b"k", 15);
        let v_at_25 = sl.get(b"k", 25);

        // Assert
        assert_eq!(v_at_15, Some(Bytes::from_static(b"v1")));
        assert_eq!(v_at_25, Some(Bytes::from_static(b"v2")));
    }

    #[test]
    fn should_return_range_visible() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.upsert(Bytes::from_static(b"b"), Some(Bytes::from_static(b"2")), 2);
        sl.delete(Bytes::from_static(b"c"), 3); // tombstone

        // Act
        let rows = sl.range_visible(Some(b"a"), Some(b"z"), u64::MAX);

        // Assert
        assert_eq!(
            rows,
            vec![
                (Bytes::from_static(b"a"), Bytes::from_static(b"1")),
                (Bytes::from_static(b"b"), Bytes::from_static(b"2"))
            ]
        );
    }

    #[test]
    fn should_collect_tombstones_visible() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.delete(Bytes::from_static(b"b"), 2);
        sl.delete(Bytes::from_static(b"c"), 3);

        // Act
        let t = sl.tombstones_range_visible(Some(b"a"), Some(b"z"), u64::MAX);

        // Assert
        assert_eq!(t, vec![Bytes::from_static(b"b"), Bytes::from_static(b"c")]);
    }

    #[test]
    fn should_handle_concurrent_writes() {
        // Arrange
        let sl = Arc::new(SkipList::new());
        let mut handles = vec![];

        // Act
        for i in 0..4 {
            let sl_clone = Arc::clone(&sl);
            let handle = thread::spawn(move || {
                for j in 0..100 {
                    let key = format!("key_{}", i * 100 + j);
                    let val = format!("val_{}", i * 100 + j);
                    sl_clone.upsert(
                        Bytes::from(key),
                        Some(Bytes::from(val)),
                        u64::try_from(i * 100 + j).expect("concurrent writer sequence fits u64"),
                    );
                }
            });
            handles.push(handle);
        }
        for h in handles {
            h.join().unwrap();
        }

        // Assert
        let keys = sl.get_all_keys();
        assert_eq!(keys.len(), 400);
    }

    #[test]
    fn should_support_concurrent_operations() {
        // Arrange
        let sl = Arc::new(SkipList::new());
        for i in 0..100 {
            sl.upsert(
                Bytes::from(format!("key_{i}")),
                Some(Bytes::from(format!("val_{i}"))),
                u64::try_from(i).expect("sequence key fits u64"),
            );
        }

        // Act
        let mut handles = vec![];
        for i in 0..2 {
            let sl_clone = Arc::clone(&sl);
            let handle = thread::spawn(move || {
                for j in 0..50 {
                    let key = format!("key_{}", i * 50 + j);
                    let val = format!("updated_{}", i * 50 + j);
                    sl_clone.upsert(
                        Bytes::from(key),
                        Some(Bytes::from(val)),
                        u64::try_from(100 + i * 50 + j).expect("updated sequence fits u64"),
                    );
                }
            });
            handles.push(handle);
        }
        for _ in 0..2 {
            let sl_clone = Arc::clone(&sl);
            let handle = thread::spawn(move || {
                for i in 0..100 {
                    let key = format!("key_{i}");
                    let _ = sl_clone.get(key.as_bytes(), u64::MAX);
                }
            });
            handles.push(handle);
        }
        for h in handles {
            h.join().unwrap();
        }

        // Assert: every key was updated exactly once (by whichever thread
        // owned it) and is readable with its updated value post-join.
        for i in 0..100 {
            let key = format!("key_{i}");
            let expected = Bytes::from(format!("updated_{i}"));
            assert_eq!(
                sl.get(key.as_bytes(), u64::MAX),
                Some(expected),
                "key_{i} should reflect the concurrent update"
            );
        }
        assert_eq!(sl.get_all_keys().len(), 100);
    }

    #[test]
    fn should_drain_with_metadata() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.delete(Bytes::from_static(b"b"), 2);
        sl.upsert_exp(
            Bytes::from_static(b"c"),
            Some(Bytes::from_static(b"3")),
            3,
            Some(12345),
            OpType::Put,
        );

        // Act
        let entries = sl.drain_with_meta_with_exp();

        // Assert
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].0, Bytes::from_static(b"a"));
        assert!(!entries[0].3); // not tombstone
        assert_eq!(entries[1].0, Bytes::from_static(b"b"));
        assert!(entries[1].3); // tombstone
        assert_eq!(entries[2].4, Some(12345)); // has expiration
    }

    // ========================================================================
    // SkipList creation and initialization tests
    // ========================================================================

    #[test]
    fn should_create_new_skiplist() {
        // Arrange
        // (no setup)

        // Act
        let sl = SkipList::new();

        // Assert: creation succeeds
        let keys = sl.get_all_keys();
        assert_eq!(keys.len(), 0);
    }

    // ========================================================================
    // Basic upsert tests
    // ========================================================================

    #[test]
    fn should_upsert_new_key() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert(
            Bytes::from_static(b"key"),
            Some(Bytes::from_static(b"value")),
            1,
        );

        // Assert
        assert_eq!(sl.get(b"key", u64::MAX), Some(Bytes::from_static(b"value")));
    }

    #[test]
    fn should_update_existing_key() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v1")), 1);

        // Act
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v2")), 2);

        // Assert: latest version returned
        assert_eq!(sl.get(b"k", u64::MAX), Some(Bytes::from_static(b"v2")));
    }

    #[test]
    fn should_support_empty_key() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert(Bytes::new(), Some(Bytes::from_static(b"value")), 1);

        // Assert
        assert_eq!(sl.get(b"", u64::MAX), Some(Bytes::from_static(b"value")));
    }

    #[test]
    fn should_support_empty_value() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert(Bytes::from_static(b"key"), Some(Bytes::new()), 1);

        // Assert
        assert_eq!(sl.get(b"key", u64::MAX), Some(Bytes::new()));
    }

    #[test]
    fn should_support_binary_keys() {
        // Arrange
        let sl = SkipList::new();
        let binary_key = Bytes::from(vec![0u8, 1u8, 255u8, 127u8]);

        // Act
        sl.upsert(binary_key.clone(), Some(Bytes::from_static(b"val")), 1);

        // Assert
        assert_eq!(
            sl.get(binary_key.as_ref(), u64::MAX),
            Some(Bytes::from_static(b"val"))
        );
    }

    #[test]
    fn should_support_binary_values() {
        // Arrange
        let sl = SkipList::new();
        let binary_val = Bytes::from(vec![0u8, 127u8, 255u8]);

        // Act
        sl.upsert(Bytes::from_static(b"key"), Some(binary_val.clone()), 1);

        // Assert
        assert_eq!(sl.get(b"key", u64::MAX), Some(binary_val));
    }

    #[test]
    fn should_handle_large_keys() {
        // Arrange
        let sl = SkipList::new();
        let large_key = Bytes::from(vec![42u8; 10000]);

        // Act
        sl.upsert(large_key.clone(), Some(Bytes::from_static(b"val")), 1);

        // Assert
        assert_eq!(
            sl.get(large_key.as_ref(), u64::MAX),
            Some(Bytes::from_static(b"val"))
        );
    }

    #[test]
    fn should_handle_large_values() {
        // Arrange
        let sl = SkipList::new();
        let large_val = Bytes::from(vec![99u8; 10 * 1024 * 1024]); // 10MB

        // Act
        sl.upsert(Bytes::from_static(b"key"), Some(large_val.clone()), 1);

        // Assert
        assert_eq!(sl.get(b"key", u64::MAX), Some(large_val));
    }

    // ========================================================================
    // Delete and tombstone tests
    // ========================================================================

    #[test]
    fn should_delete_key() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 1);

        // Act
        sl.delete(Bytes::from_static(b"k"), 2);

        // Assert: deleted key returns None
        assert_eq!(sl.get(b"k", u64::MAX), None);
    }

    #[test]
    fn should_resurrect_deleted_key() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v1")), 1);
        sl.delete(Bytes::from_static(b"k"), 2);

        // Act: insert new value at higher sequence
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v2")), 3);

        // Assert
        assert_eq!(sl.get(b"k", u64::MAX), Some(Bytes::from_static(b"v2")));
    }

    #[test]
    fn should_mark_deleted_key_as_tombstone() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 1);
        sl.delete(Bytes::from_static(b"k"), 2);

        // Act
        let tombstones = sl.tombstones_range(None, None);

        // Assert
        assert_eq!(tombstones, vec![Bytes::from_static(b"k")]);
    }

    // ========================================================================
    // Snapshot visibility tests
    // ========================================================================

    #[test]
    fn should_hide_future_versions() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v1")),
            10,
        );
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v2")),
            20,
        );

        // Act: query at sequence 15 (between 10 and 20)
        let result = sl.get(b"k", 15);

        // Assert: should see v1 (seq 10), not v2 (seq 20)
        assert_eq!(result, Some(Bytes::from_static(b"v1")));
    }

    #[test]
    fn should_see_oldest_visible_version() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v1")), 5);
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v2")),
            10,
        );
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v3")),
            15,
        );

        // Act
        let v_at_7 = sl.get(b"k", 7);
        let v_at_12 = sl.get(b"k", 12);
        let v_at_20 = sl.get(b"k", 20);

        // Assert: LSM visibility rule - oldest visible version
        assert_eq!(v_at_7, Some(Bytes::from_static(b"v1")));
        assert_eq!(v_at_12, Some(Bytes::from_static(b"v2")));
        assert_eq!(v_at_20, Some(Bytes::from_static(b"v3")));
    }

    #[test]
    fn should_order_versions_by_sequence_when_writes_arrive_out_of_order() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v20")),
            20,
        );
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v10")),
            10,
        );
        sl.upsert(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v30")),
            30,
        );

        // Act
        let at_15 = sl.get(b"k", 15);
        let at_25 = sl.get(b"k", 25);
        let at_40 = sl.get(b"k", 40);

        // Assert
        assert_eq!(at_15, Some(Bytes::from_static(b"v10")));
        assert_eq!(at_25, Some(Bytes::from_static(b"v20")));
        assert_eq!(at_40, Some(Bytes::from_static(b"v30")));
    }

    #[test]
    fn should_return_none_at_empty_sequence() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 10);

        // Act: query at sequence less than any version
        let result = sl.get(b"k", 5);

        // Assert: no visible version
        assert!(result.is_none());
    }

    #[test]
    fn should_hide_tombstone_from_future() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"k"), Some(Bytes::from_static(b"v")), 5);
        sl.delete(Bytes::from_static(b"k"), 10);

        // Act: query between write and delete
        let result = sl.get(b"k", 7);

        // Assert: should see the value before deletion
        assert_eq!(result, Some(Bytes::from_static(b"v")));
    }

    // ========================================================================
    // Range scan tests
    // ========================================================================

    #[test]
    fn should_scan_full_range() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.upsert(Bytes::from_static(b"b"), Some(Bytes::from_static(b"2")), 1);
        sl.upsert(Bytes::from_static(b"c"), Some(Bytes::from_static(b"3")), 1);

        // Act
        let results = sl.range(None, None);

        // Assert
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, Bytes::from_static(b"a"));
        assert_eq!(results[1].0, Bytes::from_static(b"b"));
        assert_eq!(results[2].0, Bytes::from_static(b"c"));
    }

    #[test]
    fn should_scan_with_start_bound() {
        // Arrange
        let sl = SkipList::new();
        for i in 0..10 {
            sl.upsert(
                Bytes::from(format!("key_{i}")),
                Some(Bytes::from(format!("val_{i}"))),
                1,
            );
        }

        // Act
        let results = sl.range(Some(b"key_5"), None);

        // Assert: starts at key_5
        assert!(results[0].0.starts_with(b"key_5"));
    }

    #[test]
    fn should_scan_with_end_bound() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.upsert(Bytes::from_static(b"b"), Some(Bytes::from_static(b"2")), 1);
        sl.upsert(Bytes::from_static(b"c"), Some(Bytes::from_static(b"3")), 1);

        // Act: [a, c) should give a and b
        let results = sl.range(Some(b"a"), Some(b"c"));

        // Assert
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, Bytes::from_static(b"a"));
        assert_eq!(results[1].0, Bytes::from_static(b"b"));
    }

    #[test]
    fn should_skip_tombstones_in_range() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.delete(Bytes::from_static(b"b"), 2); // tombstone
        sl.upsert(Bytes::from_static(b"c"), Some(Bytes::from_static(b"3")), 3);

        // Act
        let results = sl.range(None, None);

        // Assert: only non-tombstones
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, Bytes::from_static(b"a"));
        assert_eq!(results[1].0, Bytes::from_static(b"c"));
    }

    #[test]
    fn should_return_empty_range_for_non_overlapping_bounds() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);

        // Act: [z, zz) has no keys
        let results = sl.range(Some(b"z"), Some(b"zz"));

        // Assert
        assert_eq!(results.len(), 0);
    }

    // ========================================================================
    // Expiration tests
    // ========================================================================

    #[test]
    fn should_store_expiration_time() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert_exp(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            1,
            Some(123_456),
            OpType::Put,
        );

        // Assert
        let result = sl.get_visible_with_exp(b"k", u64::MAX);
        assert_eq!(
            result,
            Some(Some((Bytes::from_static(b"v"), Some(123_456))))
        );
    }

    #[test]
    fn should_support_upsert_without_expiration() {
        // Arrange
        let sl = SkipList::new();

        // Act
        sl.upsert_exp(
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            1,
            None,
            OpType::Put,
        );

        // Assert
        let result = sl.get_visible_with_exp(b"k", u64::MAX);
        assert_eq!(result, Some(Some((Bytes::from_static(b"v"), None))));
    }

    // ========================================================================
    // get_all_keys tests
    // ========================================================================

    #[test]
    fn should_return_all_keys_in_insertion_order() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"z"), Some(Bytes::from_static(b"1")), 1);
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"2")), 1);
        sl.upsert(Bytes::from_static(b"m"), Some(Bytes::from_static(b"3")), 1);

        // Act
        let keys = sl.get_all_keys();

        // Assert: sorted order (skiplist property)
        assert_eq!(keys[0], Bytes::from_static(b"a"));
        assert_eq!(keys[1], Bytes::from_static(b"m"));
        assert_eq!(keys[2], Bytes::from_static(b"z"));
    }

    #[test]
    fn should_return_empty_keys_for_empty_skiplist() {
        // Arrange
        let sl = SkipList::new();

        // Act
        let keys = sl.get_all_keys();

        // Assert
        assert_eq!(keys.len(), 0);
    }

    #[test]
    fn should_return_deleted_keys_in_all_keys() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.upsert(Bytes::from_static(b"b"), Some(Bytes::from_static(b"2")), 1);
        sl.delete(Bytes::from_static(b"a"), 2); // deleted, but still in skiplist

        // Act
        let keys = sl.get_all_keys();

        // Assert: deleted keys still present in skiplist structure
        assert_eq!(keys.len(), 2);
    }

    // ========================================================================
    // Range visibility tests
    // ========================================================================

    #[test]
    fn should_filter_by_snapshot_in_range() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"v1")), 5);
        sl.upsert(
            Bytes::from_static(b"a"),
            Some(Bytes::from_static(b"v2")),
            15,
        );
        sl.upsert(Bytes::from_static(b"b"), Some(Bytes::from_static(b"v")), 10);

        // Act: snapshot at seq 12
        let results = sl.range_visible(None, None, 12);

        // Assert: a shows v1 (seq 5), b shows v (seq 10)
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].1, Bytes::from_static(b"v1"));
        assert_eq!(results[1].1, Bytes::from_static(b"v"));
    }

    #[test]
    fn should_respect_tombstone_visibility() {
        // Arrange
        let sl = SkipList::new();
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")), 1);
        sl.delete(Bytes::from_static(b"a"), 5);
        sl.upsert(Bytes::from_static(b"a"), Some(Bytes::from_static(b"2")), 10);

        // Act: query at different snapshots
        let at_3 = sl.range_visible(None, None, 3); // Before delete
        let at_7 = sl.range_visible(None, None, 7); // After delete
        let at_15 = sl.range_visible(None, None, 15); // After resurrection

        // Assert
        assert_eq!(at_3.len(), 1);
        assert_eq!(at_7.len(), 0);
        assert_eq!(at_15.len(), 1);
    }

    proptest! {
        #[test]
        fn should_match_latest_visible_version_for_single_key(
            versions in proptest::collection::btree_map(
                0u64..4096,
                proptest::option::of(proptest::collection::vec(any::<u8>(), 0..32)),
                1..32
            ),
            snapshot_seq in 0u64..4096
        ) {
            // Arrange
            let sl = SkipList::new();
            let key = Bytes::from_static(b"prop_key");

            for (seq, value) in &versions {
                match value {
                    Some(bytes) => sl.upsert(key.clone(), Some(Bytes::from(bytes.clone())), *seq),
                    None => sl.delete(key.clone(), *seq),
                };
            }

            // Act
            let expected = versions
                .range(..=snapshot_seq)
                .next_back()
                .and_then(|(_, value)| value.clone())
                .map(Bytes::from);

            // Assert
            prop_assert_eq!(sl.get(key.as_ref(), snapshot_seq), expected);
        }
    }

    #[test]
    fn should_reject_one_writer_given_two_writers_appending_same_key_and_sequence() {
        // Arrange
        let list = Arc::new(SkipList::new());
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut handles = Vec::new();
        for value in [Bytes::from_static(b"first"), Bytes::from_static(b"second")] {
            let list = Arc::clone(&list);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                list.upsert(Bytes::from_static(b"key"), Some(value), 41)
            }));
        }

        // Act
        barrier.wait();
        let inserted = handles
            .into_iter()
            .map(|handle| handle.join().expect("join writer"))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(inserted.iter().filter(|inserted| **inserted).count(), 1);
        assert!(list.contains_sequence(b"key", 41));
    }
}
