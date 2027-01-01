//! Copy a list without the versions no reader can need.
//!
//! Published nodes are never unlinked, so a deleted key gives its memory back
//! only when the live rows move to a new list (#1588).

use super::{sync::Ordering as AO, Node, OpType, SkipList, VersionNode, MAX_LEVEL};
use std::ptr;

/// What decides whether a key's newest version at or below the horizon is
/// still needed.
pub(crate) struct DeadRows<'a> {
    pub(crate) horizon: u64,
    pub(crate) now_millis: u64,
    /// The newest range tombstone at or below the horizon that covers a key.
    pub(crate) covering: &'a dyn Fn(&[u8]) -> Option<u64>,
}

impl DeadRows<'_> {
    fn is_dead(&self, key: &[u8], version: &VersionNode) -> bool {
        version.op == OpType::Delete
            || cntryl_midge_core::common::time::is_expired_at(version.exp, self.now_millis)
            || (self.covering)(key).is_some_and(|sequence| sequence >= version.seq)
    }

    /// The versions of one key that a copy keeps, newest first: all above the
    /// horizon, then the newest at or below it unless that one is dead.
    fn keep<'list>(
        &'list self,
        node: &'list Node,
    ) -> impl Iterator<Item = &'list VersionNode> + 'list {
        let mut current = node.versions_head.load(AO::Acquire);
        std::iter::from_fn(move || {
            // SAFETY: the caller holds the shared reclamation guard.
            let version = unsafe { current.as_ref() }?;
            if version.seq > self.horizon {
                current = version.next.load(AO::Acquire);
                return Some(version);
            }
            current = ptr::null_mut();
            (!self.is_dead(&node.key, version)).then_some(version)
        })
    }
}

/// The size of a copy, and of what it would leave behind.
#[derive(Default)]
pub(crate) struct Survey {
    pub(crate) live_bytes: usize,
    /// Keys dead above the horizon, which a later copy can drop.
    pub(crate) pending_bytes: usize,
    /// When the next retained row expires.
    pub(crate) next_expiry: Option<u64>,
}

impl SkipList {
    /// Visit every published node in key order.
    fn for_each_node(&self, mut visit: impl FnMut(&Node)) {
        let mut current = self.head.next.load(AO::Acquire);
        // SAFETY: key nodes remain published until list drop.
        while let Some(node) = unsafe { current.as_ref() } {
            #[cfg(any(test, feature = "internal-testing"))]
            self.note_node_visited();
            visit(node);
            current = node.next.load(AO::Acquire);
        }
    }

    pub(crate) fn survey(&self, dead: &DeadRows<'_>) -> Survey {
        let _versions = self.protect_versions();
        let mut survey = Survey::default();
        self.for_each_node(|node| {
            let mut kept = 0_usize;
            for version in dead.keep(node) {
                kept += Self::version_retained_bytes(version.val.as_ref());
                let expiry = version.exp.filter(|expiry| *expiry > dead.now_millis);
                survey.next_expiry = survey.next_expiry.into_iter().chain(expiry).min();
            }
            if kept == 0 {
                return;
            }
            let bytes = node.retained_bytes().saturating_add(kept);
            survey.live_bytes = survey.live_bytes.saturating_add(bytes);
            // SAFETY: as in `DeadRows::keep`.
            let newest = unsafe { node.versions_head.load(AO::Acquire).as_ref() };
            if newest.is_some_and(|v| v.seq > dead.horizon && dead.is_dead(&node.key, v)) {
                survey.pending_bytes = survey.pending_bytes.saturating_add(bytes);
            }
        });
        survey
    }

    /// A private copy of the versions that `dead` keeps. Keys arrive in order,
    /// so each node is appended behind the last one of its height.
    /// `visit` sees every copied version.
    pub(crate) fn rebuilt(
        &self,
        dead: &DeadRows<'_>,
        mut visit: impl FnMut(&[u8], &VersionNode),
    ) -> SkipList {
        let _versions = self.protect_versions();
        // The same seed gives each key the height, and so the size, it had.
        let copy = SkipList::with_seed(self.seed).with_version_reclamation();
        let mut tails: [&Node; MAX_LEVEL] = [copy.head.as_ref(); MAX_LEVEL];
        self.for_each_node(|node| {
            let mut head: *mut VersionNode = ptr::null_mut();
            let mut tail: *mut VersionNode = ptr::null_mut();
            let mut count = 0_usize;
            for version in dead.keep(node) {
                visit(&node.key, version);
                copy.note_reclaimable(
                    node.key.len(),
                    version.val.as_ref(),
                    version.exp,
                    version.op,
                );
                copy.retained_bytes.fetch_add(
                    Self::version_retained_bytes(version.val.as_ref()),
                    AO::Relaxed,
                );
                let next = Box::into_raw(Box::new(VersionNode::new(
                    version.seq,
                    version.val.clone(),
                    version.exp,
                    version.op,
                )));
                // SAFETY: the chain is private until its node is linked.
                match unsafe { tail.as_ref() } {
                    Some(last) => last.next.store(next, AO::Relaxed),
                    None => head = next,
                }
                tail = next;
                count += 1;
            }
            if head.is_null() {
                return;
            }
            let level = copy.level_for(&node.key);
            let appended = Box::into_raw(Box::new(Node {
                key: node.key.clone(),
                versions_head: super::AtomicPtr::new(head),
                next: super::AtomicPtr::new(ptr::null_mut()),
                tower: (1..level)
                    .map(|_| super::AtomicPtr::new(ptr::null_mut()))
                    .collect(),
            }));
            // SAFETY: `copy` owns the node through level zero until it drops,
            // and nothing else can reach `copy` yet.
            let appended_ref: &Node = unsafe { &*appended };
            for (height, slot) in tails.iter_mut().enumerate().take(level) {
                slot.link(height).store(appended, AO::Release);
                *slot = appended_ref;
            }
            copy.top_level.fetch_max(level, AO::Relaxed);
            copy.retained_bytes
                .fetch_add(appended_ref.retained_bytes(), AO::Relaxed);
            copy.superseded_versions.fetch_add(count - 1, AO::Relaxed);
        });
        copy
    }
}
