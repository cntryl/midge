//! Shared bounded-resource accounting used by internal streaming pipelines.

use super::{MidgeError, MidgeResult};
use crate::common::error::PoolContention;
use crate::common::{ResourceLimit, ResourceLimitReason};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

mod owners;
mod speculative;
use owners::Owners;
#[doc(hidden)]
pub use owners::ReservationOwner;
#[doc(hidden)]
pub use speculative::IdleReadAhead;

/// Source of pool identities. A pool id is never reused within a process, so a
/// failure cannot be attributed to a different pool after the original is
/// dropped.
static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

const CAPACITY_MARKER: &str = " [admission-over-capacity]";

#[derive(Debug)]
struct ResourceBudgetInner {
    id: u64,
    limit: usize,
    current: AtomicUsize,
    peak: AtomicUsize,
    /// Upward-only link to the enclosing pool. A child's admission also
    /// occupies every ancestor, so a sub-budget can cap one operation without
    /// escaping the total it was carved from. Never cyclic: a child is only
    /// ever created from an existing parent.
    parent: Option<ResourceBudget>,
    parent_headroom: usize,
    owners: OnceLock<Arc<Owners>>,
    read_ahead: OnceLock<speculative::ReadAhead>,
}

/// Measure serialized output without allocating a staging buffer.
#[derive(Default)]
pub struct ByteCounter(pub usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("serialized length overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Cloneable byte budget with RAII reservations.
#[derive(Debug, Clone)]
pub struct ResourceBudget {
    inner: Arc<ResourceBudgetInner>,
    report_contention: bool,
    committed: bool,
    read_ahead_scope: speculative::Scope,
    owner: Option<u8>,
}

impl ResourceBudget {
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Arc::new(ResourceBudgetInner {
                id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
                limit,
                current: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                parent: None,
                parent_headroom: 0,
                owners: OnceLock::new(),
                read_ahead: OnceLock::new(),
            }),
            report_contention: false,
            committed: false,
            read_ahead_scope: speculative::Scope::Own,
            owner: None,
        }
    }

    /// Carve a caller-scoped sub-budget out of this pool.
    ///
    /// Every admission against the child also charges this pool, so a child
    /// bounds one operation without escaping the shared total. `limit` may
    /// exceed the parent's; the parent still governs.
    ///
    /// Contention reporting is deliberately not inherited — it lives outside
    /// the shared `Arc` because it is a per-holder error contract, and
    /// propagating it would change the errors unrelated callers observe.
    #[must_use]
    pub fn child(&self, limit: usize) -> Self {
        self.child_with_parent_headroom(limit, 0)
    }

    /// Allow borrowing inside the parent while keeping room for its other
    /// children. Every charge from this child leaves `headroom` unused at
    /// the parent at its admission point.
    #[must_use]
    pub fn child_with_parent_headroom(&self, limit: usize, headroom: usize) -> Self {
        Self {
            inner: Arc::new(ResourceBudgetInner {
                id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
                limit,
                current: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                parent: Some(Self {
                    committed: false,
                    ..self.clone()
                }),
                parent_headroom: headroom,
                owners: self.inner.owners.clone(),
                read_ahead: OnceLock::new(),
            }),
            report_contention: false,
            committed: false,
            read_ahead_scope: speculative::Scope::Own,
            owner: self.owner,
        }
    }

    fn is_within_pool(&self, pool_id: u64) -> bool {
        let mut cursor = self.inner.as_ref();
        loop {
            if cursor.id == pool_id {
                return true;
            }
            let Some(parent) = &cursor.parent else {
                return false;
            };
            cursor = parent.inner.as_ref();
        }
    }

    /// Preserve the cause of admission failure for an internal retrying caller.
    /// Ordinary consumers retain the public `ResourceLimit` error contract.
    #[must_use]
    pub fn with_contention_errors(mut self) -> Self {
        self.report_contention = true;
        self
    }

    /// A handle that counts every charge but refuses none, for the few
    /// kilobytes that describe work which is already durable. Refusing those
    /// could not undo the work: it would only leave the engine unable to
    /// show it. Never use it for data whose size a caller chooses.
    #[must_use]
    pub fn committed(&self) -> Self {
        Self {
            committed: true,
            ..self.clone()
        }
    }

    /// Whether this is a [`Self::committed`] handle.
    #[must_use]
    pub fn is_committed(&self) -> bool {
        self.committed
    }

    pub fn reserve(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        let result = self.try_reserve(bytes, resource);
        if result.is_err() && self.reclaim_read_ahead() {
            return self.try_reserve(bytes, resource);
        }
        result
    }

    fn try_reserve(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        self.charge(bytes, resource, 0)?;
        self.attribute(bytes);
        Ok(ResourceReservation {
            budget: self.clone(),
            bytes,
            shared_credit: None,
            credit_claimed: AtomicBool::new(false),
        })
    }

    /// The largest reservation that fits while every pool above is idle.
    #[doc(hidden)]
    #[must_use]
    pub fn capacity(&self) -> usize {
        let mut pool = self;
        let mut capacity = pool.limit();
        while let Some(parent) = &pool.inner.parent {
            capacity = capacity.min(parent.limit().saturating_sub(pool.inner.parent_headroom));
            pool = parent;
        }
        capacity
    }

    /// Classify indivisible requests independently of occupancy. Even an
    /// occupied child may hide a tighter idle limit further up the hierarchy.
    #[doc(hidden)]
    pub fn reserve_with_capacity_check(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        let capacity = self.capacity();
        if bytes > capacity {
            return Err(Self::capacity_refusal(resource, bytes, capacity));
        }
        self.reserve(bytes, resource)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn capacity_refusal(resource: &str, bytes: usize, capacity: usize) -> MidgeError {
        ResourceLimit::new(
            ResourceLimitReason::OverCapacity,
            format!(
                "{resource} requires {bytes} bytes with effective capacity {capacity}{CAPACITY_MARKER}"
            ),
        )
        .as_indivisible()
        .into()
    }

    /// Carries the admission result across the worker boundary on this error
    /// only, using the same convention as `ResourceContention`.
    #[doc(hidden)]
    #[must_use]
    pub fn is_capacity_refusal(error: &MidgeError) -> bool {
        matches!(error, MidgeError::ResourceLimit(limit) if limit.is_indivisible())
    }

    fn charge(&self, bytes: usize, resource: &'static str, headroom: usize) -> MidgeResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        if self.committed {
            self.charge_committed(bytes);
            return Ok(());
        }
        let limit = self.inner.limit.saturating_sub(headroom);
        let mut current = self.inner.current.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return Err(MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    format!("{resource} reservation overflowed the byte counter"),
                ));
            };
            if next > limit {
                let message = format!(
                    "{resource} requires {bytes} bytes with {current} of {limit} bytes already reserved"
                );
                if bytes <= limit && self.report_contention {
                    // Provenance is part of this attempt's own error. There is
                    // no shared slot for a sibling reservation to clear.
                    let contention = PoolContention {
                        pool_id: self.inner.id,
                        required_release: next - limit,
                    };
                    return Err(ResourceLimit::new(
                        ResourceLimitReason::Memory,
                        format!(
                            "{message} [admission-contention pool={} release={}]",
                            contention.pool_id, contention.required_release
                        ),
                    )
                    .with_contention(contention)
                    .into());
                }
                return Err(MidgeError::resource_limit(
                    if bytes > limit {
                        ResourceLimitReason::OverCapacity
                    } else {
                        ResourceLimitReason::Memory
                    },
                    message,
                ));
            }
            match self.inner.current.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // Each recursive attempt rolls back its own level if
                    // an ancestor refuses the reservation.
                    if let Some(parent) = &self.inner.parent {
                        if let Err(error) =
                            parent.charge(bytes, resource, self.inner.parent_headroom)
                        {
                            self.inner.current.fetch_sub(bytes, Ordering::AcqRel);
                            return Err(error);
                        }
                    }
                    self.inner.peak.fetch_max(next, Ordering::AcqRel);
                    return Ok(());
                }
                Err(observed) => current = observed,
            }
        }
    }

    fn charge_committed(&self, bytes: usize) {
        let before = self.inner.current.fetch_add(bytes, Ordering::AcqRel);
        self.inner
            .peak
            .fetch_max(before.saturating_add(bytes), Ordering::AcqRel);
        if let Some(parent) = &self.inner.parent {
            parent.charge_committed(bytes);
        }
    }

    fn release(&self, bytes: usize) {
        self.unattribute(bytes);
        self.release_hierarchy(bytes);
    }

    fn release_hierarchy(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.inner.current.fetch_sub(bytes, Ordering::AcqRel);
        if let Some(parent) = &self.inner.parent {
            parent.release_hierarchy(bytes);
        }
    }

    /// Include one already charged shared workspace in this reservation.
    /// The credit is exclusive and follows the reservation's final physical
    /// owner, so concurrent callback clones cannot spend the same bytes twice.
    /// `bytes` must include the actual shared workspace; this cannot discount
    /// a separate new allocation. The result's `bytes`, `resize` and `split`
    /// describe its independently charged part, with credit retained separately.
    pub fn reserve_with_shared_credit(
        &self,
        bytes: usize,
        credit: &Arc<ResourceReservation>,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        let reused = credit.bytes.min(bytes / 2);
        if !Arc::ptr_eq(&self.inner, &credit.budget.inner)
            || credit.shared_credit.is_some()
            || reused == 0
            || credit
                .credit_claimed
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return self.reserve(bytes, resource);
        }
        let credit_guard = SharedReservationCredit {
            reservation: Arc::clone(credit),
        };
        // Keep at least half of the new operation's workspace independently
        // charged, including space it may split into a new compact witness.
        let mut reservation = self.reserve(bytes - reused, resource)?;
        reservation.shared_credit = Some(credit_guard);
        Ok(reservation)
    }

    #[must_use]
    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    #[must_use]
    pub fn used(&self) -> usize {
        self.inner.current.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn peak(&self) -> usize {
        self.inner.peak.load(Ordering::Acquire)
    }
}

/// An admission rejected by existing reservations in a specific shared pool.
/// Decoded from the failed attempt's own error; oversized requests remain a
/// plain `MidgeError::ResourceLimit`.
#[derive(Debug, Clone)]
pub struct ResourceContention {
    pool_id: u64,
    required_release: usize,
    message: String,
}

impl ResourceContention {
    /// Match this failed attempt's originating pool even if the owner that
    /// caused contention has already released its charge.
    #[must_use]
    pub fn is_for_pool(&self, budget: &ResourceBudget) -> bool {
        budget.is_within_pool(self.pool_id)
    }
    /// Recover the contention that produced `error`, if it was produced by a
    /// contention-reporting budget. Pure: nothing is consumed, so the same
    /// error can be inspected any number of times and no other attempt can
    /// affect the answer.
    #[must_use]
    pub fn from_error(error: &MidgeError) -> Option<Self> {
        let MidgeError::ResourceLimit(limit) = error else {
            return None;
        };
        let contention = limit.contention()?;
        Some(Self {
            pool_id: contention.pool_id,
            required_release: contention.required_release,
            message: limit.message().to_owned(),
        })
    }

    #[must_use]
    pub fn is_blocked_by(&self, budget: &ResourceBudget) -> bool {
        // Temporary allocations have unwound before the caller decides to retry.
        // The remaining reservations must cover the shortfall; otherwise the
        // operation's own working set cannot fit even if those owners finish.
        //
        // `budget` qualifies when it is the contended pool or sits inside it:
        // draining a descendant decrements the contended level by exactly that
        // amount. A strict ancestor does not qualify — releasing work in some
        // sibling subtree leaves the contended level untouched.
        budget.is_within_pool(self.pool_id) && budget.used() >= self.required_release
    }

    #[cfg(test)]
    #[must_use]
    pub fn with_context(mut self, context: &str) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}

impl std::fmt::Display for ResourceContention {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Reservation released automatically when its retained buffer is dropped.
#[derive(Debug)]
pub struct ResourceReservation {
    budget: ResourceBudget,
    bytes: usize,
    shared_credit: Option<SharedReservationCredit>,
    credit_claimed: AtomicBool,
}

#[derive(Debug)]
struct SharedReservationCredit {
    reservation: Arc<ResourceReservation>,
}

impl Drop for SharedReservationCredit {
    fn drop(&mut self) {
        self.reservation
            .credit_claimed
            .store(false, Ordering::Release);
    }
}

impl ResourceReservation {
    /// Whether this attempt was refused by a reservation in this same pool
    /// hierarchy, even if that owner finished before error classification.
    pub fn admission_retryable(&self, error: &MidgeError) -> bool {
        ResourceContention::from_error(error)
            .is_some_and(|contention| contention.is_for_pool(&self.budget))
    }

    /// Transfer an existing charge without releasing or increasing any level
    /// of its pool hierarchy. The two resulting owners release independently.
    /// Borrowed credit stays with this source; it is never copied to the split.
    pub fn split(&mut self, bytes: usize) -> MidgeResult<Self> {
        if bytes > self.bytes || self.credit_claimed.load(Ordering::Acquire) {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::Other,
                "resource reservation cannot split its owned charge".into(),
            ));
        }
        self.bytes -= bytes;
        Ok(Self {
            budget: self.budget.clone(),
            bytes,
            shared_credit: None,
            credit_claimed: AtomicBool::new(false),
        })
    }
    pub fn reserve_related(&self, bytes: usize, resource: &'static str) -> MidgeResult<Self> {
        self.budget.reserve_related(bytes, resource)
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether this reservation was admitted by `budget` itself, not by a
    /// child or a parent of it.
    #[must_use]
    pub fn is_charged_to(&self, budget: &ResourceBudget) -> bool {
        Arc::ptr_eq(&self.budget.inner, &budget.inner)
    }

    /// Transfer another owned reservation in this pool into this one.
    pub fn merge(&mut self, mut other: Self) -> MidgeResult<()> {
        if !Arc::ptr_eq(&self.budget.inner, &other.budget.inner)
            || self.credit_claimed.load(Ordering::Acquire)
            || other.credit_claimed.load(Ordering::Acquire)
            || other.shared_credit.is_some()
        {
            return Err(MidgeError::InvalidArgument(
                "resource reservations cannot merge across pools or move lent credit".into(),
            ));
        }
        self.absorb(&mut other);
        Ok(())
    }

    pub fn limit(&self) -> usize {
        self.budget.limit()
    }

    /// Payload retained by this reservation.
    /// The caller accounts for its outer Arc header separately. Shared pool
    /// objects and borrowed-credit allocations already have separate owners.
    pub fn allocation_bytes(&self) -> usize {
        std::mem::size_of_val(self)
    }

    /// Hold `bytes` of independent charge. Growth is admitted like a new
    /// reservation and a refusal leaves the charge unchanged; a smaller total
    /// releases the rest. Any borrowed credit remains separately owned.
    pub fn resize(&mut self, bytes: usize, resource: &'static str) -> MidgeResult<()> {
        if self.credit_claimed.load(Ordering::Acquire) {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::Other,
                "resource reservation cannot resize its lent charge".into(),
            ));
        }
        if bytes > self.bytes {
            let mut growth = self.budget.reserve(bytes - self.bytes, resource)?;
            self.absorb(&mut growth);
        } else {
            self.release_to(bytes);
        }
        Ok(())
    }

    // Both charges come from one budget, so their parent chains match level
    // for level. The emptied reservation then releases nothing on drop.
    fn absorb(&mut self, other: &mut Self) {
        if self.budget.owner != other.budget.owner {
            other.budget.unattribute(other.bytes);
            self.budget.attribute(other.bytes);
        }
        self.bytes += std::mem::take(&mut other.bytes);
    }

    fn release_to(&mut self, bytes: usize) {
        self.budget.release(self.bytes - bytes);
        self.bytes = bytes;
    }
}

impl Drop for ResourceReservation {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

#[cfg(test)]
mod hierarchy_tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn should_keep_wal_headroom_when_a_flush_uses_idle_foreground_capacity() {
        // Arrange
        let engine = ResourceBudget::new(100);
        let work = engine.child(75);
        let foreground = work.child(60);
        let flush = engine.child_with_parent_headroom(85, 15);
        let wal = work.child(32);
        let _ordinary = foreground.reserve(30, "foreground").unwrap();

        // Act
        let _borrowed = flush.reserve(55, "flush publication").unwrap();
        let rejected = flush.reserve(1, "extra flush publication");
        let _progress = wal.reserve(15, "WAL progress").unwrap();

        // Assert
        assert!(matches!(rejected, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(engine.used(), engine.limit());
    }

    #[test]
    fn should_charge_parent_when_child_reservation_is_admitted() {
        // Arrange
        let root = ResourceBudget::new(100);
        let child = root.child(40);

        // Act
        let _held = child.reserve(30, "child work").expect("admit child work");

        // Assert
        assert_eq!(child.used(), 30);
        assert_eq!(
            root.used(),
            30,
            "a child charge must also occupy its parent"
        );
    }

    #[test]
    fn should_release_parent_charge_when_child_reservation_is_dropped() {
        // Arrange
        let root = ResourceBudget::new(100);
        let child = root.child(40);
        let held = child.reserve(30, "child work").expect("admit child work");

        // Act
        drop(held);

        // Assert
        assert_eq!(child.used(), 0);
        assert_eq!(root.used(), 0, "parent must not retain a released charge");
    }

    #[test]
    fn should_reject_child_reservation_when_parent_is_exhausted() {
        // Arrange: both children fit individually, but not together.
        let root = ResourceBudget::new(100);
        let first = root.child(80);
        let second = root.child(80);
        let _held = first.reserve(80, "first owner").expect("admit first owner");

        // Act
        let result = second.reserve(40, "second owner");

        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(
            root.used(),
            80,
            "a rejected child admission must not leak a parent charge"
        );
        assert_eq!(
            second.used(),
            0,
            "the rejecting child must unwind its own charge"
        );
    }

    #[test]
    fn should_unwind_concurrent_sibling_admission_before_retrying() {
        // Arrange
        let root = ResourceBudget::new(100);
        let first = root.child(100);
        let second = root.child(100);
        let barrier = Arc::new(Barrier::new(3));
        let first_worker = {
            let budget = first.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                budget.reserve(70, "first sibling")
            })
        };
        let second_worker = {
            let budget = second.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                budget.reserve(70, "second sibling")
            })
        };

        // Act
        barrier.wait();
        let first_result = first_worker.join().expect("first worker must finish");
        let second_result = second_worker.join().expect("second worker must finish");

        // Assert
        let (winner, losing_child) = match (first_result, second_result) {
            (Ok(winner), Err(_)) => (winner, &second),
            (Err(_), Ok(winner)) => (winner, &first),
            _ => panic!("exactly one concurrent child reservation must succeed"),
        };
        assert_eq!(root.used(), 70);
        assert!(root.peak() <= root.limit());
        assert!(matches!((first.used(), second.used()), (70, 0) | (0, 70)));
        drop(winner);
        assert_eq!((first.used(), second.used(), root.used()), (0, 0, 0));

        let retry = losing_child
            .reserve(70, "retry after sibling release")
            .expect("the losing child must be reusable after capacity is released");
        assert_eq!((losing_child.used(), root.used()), (70, 70));
        drop(retry);
        assert_eq!((first.used(), second.used(), root.used()), (0, 0, 0));
    }

    #[test]
    fn should_reject_oversized_request_when_child_limit_is_smaller_than_the_root() {
        // Arrange: this is the prune-guard shape — a caller-scoped cap below the
        // shared pool must still reject work that can never fit inside it, as a
        // hard limit rather than as retryable contention.
        let root = ResourceBudget::new(64 * 1024).with_contention_errors();
        let scoped = root.child(128);

        // Act
        let result = scoped.reserve(4096, "wal retirement proof");

        // Assert
        assert!(
            matches!(result, Err(MidgeError::ResourceLimit(_))),
            "{result:?}"
        );
    }

    #[test]
    fn should_block_retry_on_descendant_pool_when_ancestor_admission_failed() {
        // Arrange: the root rejects, so the contention names the root while the
        // bytes that must drain are held through a child.
        let root = ResourceBudget::new(100).with_contention_errors();
        let holder = root.child(100);
        let requester = root.child(100).with_contention_errors();
        let _held = holder.reserve(100, "holder").expect("admit holder");
        let error = requester
            .reserve(1, "request")
            .expect_err("root must reject the request");
        let contention = ResourceContention::from_error(&error)
            .expect("root admission failure must retain internal contention metadata");

        // Act
        let descendant_blocks = contention.is_blocked_by(&holder);
        let root_blocks = contention.is_blocked_by(&root);
        let unrelated_blocks = contention.is_blocked_by(&ResourceBudget::new(100));

        // Assert
        assert!(
            descendant_blocks,
            "a descendant carrying the charge can unblock the retry"
        );
        assert!(root_blocks, "the contended pool itself qualifies");
        assert!(
            !unrelated_blocks,
            "an unrelated pool must never unblock the retry"
        );
    }

    #[test]
    fn should_not_inherit_contention_reporting_when_child_pool_is_derived() {
        // Arrange: `report_contention` is per-clone by design. Propagating it
        // would silently change the error contract for unrelated callers.
        let root = ResourceBudget::new(100).with_contention_errors();
        let child = root.child(10);
        let _held = child.reserve(10, "holder").expect("admit holder");

        // Act
        let result = child.reserve(1, "request");

        // Assert
        assert!(
            matches!(result, Err(MidgeError::ResourceLimit(_))),
            "{result:?}"
        );
    }
}

#[cfg(test)]
mod shared_credit_tests {
    use super::*;

    #[test]
    fn should_leave_credit_available_when_workspace_has_no_reusable_bytes() {
        for bytes in [0, 1] {
            // Arrange
            let budget = ResourceBudget::new(128 + bytes);
            let credit = Arc::new(budget.reserve(64, "selected witness").unwrap());

            // Act: neither tiny reservation can reuse a half-workspace byte.
            let small = budget
                .reserve_with_shared_credit(bytes, &credit, "small body")
                .unwrap();
            let body = budget.reserve_with_shared_credit(128, &credit, "next body");

            // Assert: retaining the tiny owner must not consume the claim.
            assert!(body.is_ok(), "workspace={bytes}: {body:?}");
            assert_eq!(budget.used(), 128 + bytes);
            drop(body);
            drop(small);
            drop(credit);
            assert_eq!(budget.used(), 0);
        }
    }

    #[test]
    fn should_restore_shared_credit_when_parent_refuses_admission() {
        // Arrange: child fits, but another subtree fills the shared parent.
        let root = ResourceBudget::new(100);
        let child = root.child(80);
        let credit = Arc::new(child.reserve(40, "selected witness").unwrap());
        let other = root.reserve(60, "other subtree").unwrap();

        // Act
        let refused = child.reserve_with_shared_credit(80, &credit, "selected body");
        let after_refusal = (child.used(), root.used());
        drop(other);
        let admitted = child
            .reserve_with_shared_credit(80, &credit, "retry body")
            .unwrap();

        // Assert: retry could not fit if the failed claim remained borrowed.
        assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(after_refusal, (40, 100));
        assert_eq!((admitted.bytes(), child.used(), root.used()), (40, 80, 80));
        drop(admitted);
        drop(credit);
        assert_eq!((child.used(), root.used()), (0, 0));
    }

    #[test]
    fn should_keep_credit_exclusive_until_last_physical_callback_drops() {
        // Arrange: double reuse would fit192; a second full body cannot fit.
        let root = ResourceBudget::new(192);
        let child = root.child(192);
        let credit = Arc::new(child.reserve(64, "selected witness").unwrap());
        let caller = Arc::new(
            child
                .reserve_with_shared_credit(128, &credit, "first body")
                .unwrap(),
        );
        let callback = Arc::clone(&caller);
        drop(caller);
        let overlapping_budget = child.clone();
        let overlapping_credit = Arc::clone(&credit);

        // Act: the first caller is gone, but its actual callback still owns work.
        let overlapping = std::thread::spawn(move || {
            overlapping_budget.reserve_with_shared_credit(128, &overlapping_credit, "overlap body")
        })
        .join()
        .unwrap();
        let while_callback_owned = (child.used(), root.used());
        drop(callback);
        let next = child
            .reserve_with_shared_credit(128, &credit, "next body")
            .unwrap();

        // Assert
        assert!(matches!(overlapping, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(while_callback_owned, (128, 128));
        assert_eq!((next.bytes(), child.used(), root.used()), (64, 128, 128));
        drop(next);
        drop(credit);
        assert_eq!((child.used(), root.used()), (0, 0));
        assert!(root.peak() <= root.limit());
    }

    #[test]
    fn should_conserve_every_parent_charge_when_owned_reservation_is_split() {
        // Arrange
        let root = ResourceBudget::new(100);
        let child = root.child(90);
        let leaf = child.child(80);
        let mut source = leaf.reserve(60, "source").unwrap();

        // Act
        let invalid = source.split(61);
        let witness = source.split(20).unwrap();
        let after_split = (leaf.used(), child.used(), root.used());
        source.resize(50, "growth").unwrap();
        source.resize(25, "shrink").unwrap();
        drop(source);

        // Assert: split transfers charge, never re-admits or releases it.
        assert!(matches!(invalid, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(after_split, (60, 60, 60));
        assert_eq!(
            (witness.bytes(), leaf.used(), child.used(), root.used()),
            (20, 20, 20, 20)
        );
        assert_eq!((leaf.peak(), child.peak(), root.peak()), (70, 70, 70));
        drop(witness);
        assert_eq!((leaf.used(), child.used(), root.used()), (0, 0, 0));
    }

    #[test]
    fn should_preserve_borrowed_credit_when_own_charge_resize_fails() {
        // Arrange
        let root = ResourceBudget::new(160);
        let child = root.child(160);
        let credit = Arc::new(child.reserve(40, "selected witness").unwrap());
        let mut body = child
            .reserve_with_shared_credit(120, &credit, "body")
            .unwrap();
        let other = root.reserve(40, "other owner").unwrap();

        // Act: growing fits this child but not the parent.
        let refused = body.resize(81, "growth");
        let after_refusal = (body.bytes(), child.used(), root.used());
        drop(other);
        body.resize(40, "retained body").unwrap();
        let witness = body.split(20).unwrap();
        drop(body);

        // Assert: resizing releases only the independently charged part.
        assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(after_refusal, (80, 120, 160));
        assert_eq!((witness.bytes(), child.used(), root.used()), (20, 60, 60));
        let retry = child
            .reserve_with_shared_credit(80, &credit, "retry")
            .unwrap();
        assert_eq!((retry.bytes(), child.used(), root.used()), (40, 100, 100));
        drop(retry);
        drop(witness);
        drop(credit);
        assert_eq!((child.used(), root.used()), (0, 0));
    }

    #[test]
    fn should_charge_full_workspace_when_credit_belongs_to_another_pool() {
        // Arrange: sharing a parent does not make sibling pools identical.
        let root = ResourceBudget::new(200);
        let first = root.child(100);
        let second = root.child(100);
        let credit = Arc::new(first.reserve(40, "selected witness").unwrap());

        // Act
        let foreign = second
            .reserve_with_shared_credit(80, &credit, "foreign body")
            .unwrap();
        let local = first
            .reserve_with_shared_credit(80, &credit, "local body")
            .unwrap();

        // Assert: fallback neither discounts nor claims the foreign witness.
        assert_eq!((foreign.bytes(), local.bytes()), (80, 40));
        assert_eq!((first.used(), second.used(), root.used()), (80, 80, 160));
        drop(foreign);
        drop(local);
        drop(credit);
        assert_eq!((first.used(), second.used(), root.used()), (0, 0, 0));
    }

    #[test]
    fn should_keep_half_workspace_independently_charged_when_credit_is_larger() {
        // Arrange: using all80 witness bytes would incorrectly admit100.
        let budget = ResourceBudget::new(100);
        let credit = Arc::new(budget.reserve(80, "selected witness").unwrap());

        // Act
        let oversized = budget.reserve_with_shared_credit(100, &credit, "large body");
        let mut admitted = budget
            .reserve_with_shared_credit(40, &credit, "small body")
            .unwrap();
        let witness = admitted.split(20).unwrap();
        drop(admitted);

        // Assert: the fresh half remains transferable without pool expansion.
        assert!(matches!(oversized, Err(MidgeError::ResourceLimit(_))));
        assert_eq!((witness.bytes(), budget.used()), (20, 100));
        assert!(budget.reserve(1, "over capacity").is_err());
        drop(witness);
        drop(credit);
        assert_eq!(budget.used(), 0);
        assert!(budget.peak() <= budget.limit());
    }

    #[test]
    fn should_keep_split_witness_ownership_independent_of_borrowed_credit() {
        // Arrange
        let root = ResourceBudget::new(160);
        let child = root.child(160);
        let old_witness = Arc::new(child.reserve(40, "old witness").unwrap());
        let mut source = child
            .reserve_with_shared_credit(120, &old_witness, "source body")
            .unwrap();
        let new_witness = Arc::new(source.split(16).unwrap());

        // Act: the next handoff borrows only the independently owned split.
        let next = child
            .reserve_with_shared_credit(32, &new_witness, "next body")
            .unwrap();
        let combined = (child.used(), root.used());
        drop(source);
        let after_source = (child.used(), root.used());
        drop(next);
        drop(new_witness);

        // Assert: no cycle or second use of the old witness's credit.
        assert_eq!(combined, (136, 136));
        assert_eq!(after_source, (72, 72));
        assert_eq!((child.used(), root.used()), (40, 40));
        drop(old_witness);
        assert_eq!((child.used(), root.used()), (0, 0));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_count_a_committed_charge_when_every_pool_is_full() {
        // Arrange
        let root = ResourceBudget::new(10);
        let child = root.child(10);
        let held = child.reserve(10, "everything").unwrap();

        // Act
        let mut charge = child.committed().reserve(3, "committed view").unwrap();
        charge.resize(5, "committed view").unwrap();
        let counted = (child.used(), root.used(), root.peak());
        let ordinary = child.reserve(1, "ordinary work");
        let nested = child.committed().child(10).reserve(1, "ordinary work");
        drop(charge);

        // Assert
        assert_eq!(counted, (15, 15, 15));
        assert!(matches!(ordinary, Err(MidgeError::ResourceLimit(_))));
        assert!(matches!(nested, Err(MidgeError::ResourceLimit(_))));
        assert_eq!((child.used(), root.used()), (10, 10));
        drop(held);
        assert_eq!((child.used(), root.used()), (0, 0));
    }

    #[test]
    fn should_keep_contention_when_sibling_reservation_succeeds_after_failure() {
        // Arrange
        let budget = ResourceBudget::new(10).with_contention_errors();
        let _held = budget.reserve(7, "retained memory").unwrap();
        let error = budget.reserve(4, "first request").unwrap_err();
        let _sibling = budget.reserve(1, "sibling request").unwrap();

        // Act
        let contention = ResourceContention::from_error(&error);

        // Assert
        assert!(contention.is_some_and(|contention| contention.is_blocked_by(&budget)));
    }

    #[test]
    fn should_attribute_each_error_to_its_own_attempt_when_failures_interleave() {
        // Arrange
        let first_pool = ResourceBudget::new(10).with_contention_errors();
        let second_pool = ResourceBudget::new(10).with_contention_errors();
        let _first_held = first_pool.reserve(9, "first holder").unwrap();
        let _second_held = second_pool.reserve(9, "second holder").unwrap();
        let first_error = first_pool.reserve(5, "first request").unwrap_err();
        let second_error = second_pool.reserve(5, "second request").unwrap_err();

        // Act
        let first = ResourceContention::from_error(&first_error).unwrap();
        let second = ResourceContention::from_error(&second_error).unwrap();

        // Assert
        assert!(first.is_blocked_by(&first_pool) && !first.is_blocked_by(&second_pool));
        assert!(second.is_blocked_by(&second_pool) && !second.is_blocked_by(&first_pool));
    }

    #[test]
    fn should_keep_contention_when_error_message_is_wrapped_with_context() {
        // Arrange
        let budget = ResourceBudget::new(10).with_contention_errors();
        let _held = budget.reserve(7, "retained memory").unwrap();
        let MidgeError::ResourceLimit(limit) = budget.reserve(4, "request").unwrap_err() else {
            panic!("expected resource limit");
        };
        let wrapped = MidgeError::from(limit.with_context("catalog readback"));

        // Act
        let contention = ResourceContention::from_error(&wrapped);

        // Assert
        assert!(contention.is_some_and(|contention| contention.is_blocked_by(&budget)));
    }

    #[test]
    fn should_keep_contention_when_nested_parent_rejects_after_sibling_success() {
        // Arrange
        let root = ResourceBudget::new(100).with_contention_errors();
        let requester = root.child(100);
        let sibling = root.child(100);
        let holder = root.child(100);
        let _held = holder.reserve(95, "holder").unwrap();
        let error = requester.reserve(10, "request").unwrap_err();
        let _sibling_held = sibling.reserve(1, "sibling").unwrap();

        // Act
        let contention = ResourceContention::from_error(&error);

        // Assert
        let contention = contention.expect("parent rejection must carry contention");
        assert!(contention.is_blocked_by(&holder));
        assert!(contention.is_blocked_by(&root));
    }

    #[test]
    fn should_not_report_contention_when_error_has_no_admission_marker() {
        // Arrange
        let error = MidgeError::resource_limit(
            ResourceLimitReason::Other,
            "identity space exhausted".into(),
        );

        // Act
        let contention = ResourceContention::from_error(&error);

        // Assert
        assert!(contention.is_none());
    }

    #[test]
    fn should_report_current_charge_until_the_last_shared_reservation_is_released() {
        // Arrange
        let budget = ResourceBudget::new(10);
        let first = Arc::new(budget.reserve(7, "shared proof").unwrap());
        let second = Arc::clone(&first);
        assert_eq!(budget.used(), 7);

        // Act
        drop(first);
        let shared_charge = budget.used();
        drop(second);

        // Assert
        assert_eq!(shared_charge, 7);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn should_reject_reservation_when_resource_budget_would_be_exceeded() {
        // Arrange
        let budget = ResourceBudget::new(10);
        let held = budget.reserve(7, "test buffer").expect("reserve bytes");

        // Act
        let result = budget.reserve(4, "test buffer");

        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(budget.peak(), 7);
        drop(held);
        assert!(budget.reserve(10, "test buffer").is_ok());
    }

    #[test]
    fn should_preserve_budget_identity_when_contention_is_contextualized_and_replayed() {
        // Arrange
        let budget = ResourceBudget::new(10).with_contention_errors();
        let _held = budget.reserve(7, "retained memory").unwrap();
        let error = budget.reserve(4, "request").unwrap_err();
        let contention = ResourceContention::from_error(&error).expect("expected contention");

        // Act
        let contention = contention.with_context("catalog readback");

        // Assert
        assert!(contention.is_blocked_by(&budget));
        assert!(!contention.is_blocked_by(&ResourceBudget::new(10)));
        assert!(contention.to_string().contains("catalog readback"));
    }

    #[test]
    fn should_reject_retry_when_remaining_reservations_cannot_cover_shortfall() {
        // Arrange
        let budget = ResourceBudget::new(10).with_contention_errors();
        let _external = budget.reserve(1, "other owner").unwrap();
        let temporary = budget.reserve(8, "own workspace").unwrap();
        let error = budget.reserve(4, "next workspace").unwrap_err();
        let contention = ResourceContention::from_error(&error).expect("expected contention");

        // Act
        drop(temporary);

        // Assert
        assert!(!contention.is_blocked_by(&budget));
    }

    #[test]
    fn should_keep_permanent_admission_errors_when_contention_reporting_is_enabled() {
        // Arrange
        let budget = ResourceBudget::new(10).with_contention_errors();
        let _held = budget.reserve(1, "retained memory").unwrap();

        // Act
        let oversized = budget.reserve(11, "oversized request");
        let overflow = budget.reserve(usize::MAX, "overflowing request");

        // Assert
        assert!(matches!(oversized, Err(MidgeError::ResourceLimit(_))));
        assert!(matches!(overflow, Err(MidgeError::ResourceLimit(_))));
    }

    #[test]
    fn should_charge_every_level_when_reservation_grows_and_shrinks() {
        // Arrange
        let root = ResourceBudget::new(100);
        let child = root.child(60);
        let mut held = child.reserve(10, "catalog").unwrap();

        // Act
        held.resize(50, "catalog growth").unwrap();
        let grown = (child.used(), root.used());
        held.resize(20, "catalog retained").unwrap();

        // Assert
        assert_eq!(grown, (50, 50));
        assert_eq!((held.bytes(), child.used(), root.used()), (20, 20, 20));
        drop(held);
        assert_eq!((child.used(), root.used()), (0, 0));
    }

    #[test]
    fn should_keep_charge_when_reservation_growth_is_refused() {
        // Arrange
        let budget = ResourceBudget::new(100);
        let mut held = budget.reserve(30, "catalog").unwrap();
        let _other = budget.reserve(61, "compaction").unwrap();

        // Act
        let result = held.resize(40, "catalog growth");

        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert_eq!((held.bytes(), budget.used()), (30, 91));
    }
}
