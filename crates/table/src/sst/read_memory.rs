//! Memory admission for SST reads.
//!
//! One rule covers file metadata, data blocks and scan state. A read charges
//! every byte before it allocates it, and looks for room in this order:
//!
//! 1. its own share of the read pool, after dropping idle memory of the same
//!    kind: cached blocks for data, unused open readers for metadata;
//! 2. the rest of the read pool, after dropping idle memory of either kind;
//! 3. idle working memory of the engine, which stays charged to the engine
//!    budget and leaves headroom for writers.
//!
//! Only then does it fail with `ResourceLimit`. It never waits, because reads
//! also run on the runtime thread, so it cannot hang when nothing can free
//! memory. The third step is what makes a value or a file readable whose
//! single block is larger than the read pool. Memory borrowed there belongs to
//! the read that needs it: such a block is not cached, and such a reader is
//! not kept open for later reads.

use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::{Arc, Weak};

/// Read memory that nobody uses and that can be dropped at once: open readers
/// that no read holds for [`ReadShare::Metadata`], cached blocks for
/// [`ReadShare::Data`].
pub trait IdleReadMemory: Send + Sync {
    /// Bytes that evicting everything of one kind would give up.
    fn idle_bytes(&self, kind: ReadShare) -> usize;
    /// Drop one piece and return its bytes, or `None` when nothing of that
    /// kind is left. Losing a race for one candidate must not end the search.
    fn evict(&self, kind: ReadShare) -> Option<usize>;
}

/// What a share of the read pool holds, and so what it gives up first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadShare {
    Metadata,
    Data,
}

impl ReadShare {
    fn other(self) -> Self {
        match self {
            Self::Metadata => Self::Data,
            Self::Data => Self::Metadata,
        }
    }
}

/// A share of the read pool and the places it may borrow from.
#[derive(Clone)]
pub struct ReadMemory {
    share: ResourceBudget,
    relief: Option<Arc<Relief>>,
}

struct Relief {
    kind: ReadShare,
    /// Weak, because the idle readers themselves hold this admission.
    idle: Weak<dyn IdleReadMemory>,
    pool: ResourceBudget,
    engine: Option<ResourceBudget>,
}

/// A plain budget: nothing to drop and nowhere to borrow. Compaction reads
/// use this form; its own pool bounds them.
impl From<ResourceBudget> for ReadMemory {
    fn from(share: ResourceBudget) -> Self {
        Self {
            share,
            relief: None,
        }
    }
}

impl ReadMemory {
    /// `share` is a child of `pool`, the whole read pool. `engine` lends idle
    /// working memory of the engine that `pool` belongs to.
    #[must_use]
    pub fn new(
        kind: ReadShare,
        share: ResourceBudget,
        pool: ResourceBudget,
        engine: Option<ResourceBudget>,
        idle: Weak<dyn IdleReadMemory>,
    ) -> Self {
        Self {
            share,
            relief: Some(Arc::new(Relief {
                kind,
                idle,
                pool,
                engine,
            })),
        }
    }

    /// The share itself, for callers that account for it.
    #[must_use]
    pub fn share(&self) -> &ResourceBudget {
        &self.share
    }

    /// Charge memory that the read cannot do without.
    ///
    /// # Errors
    /// Returns `ResourceLimit` when the bytes fit nowhere, even after all idle
    /// read memory is gone.
    pub fn reserve(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        self.admit(bytes, |budget| budget.reserve(bytes, resource))
    }

    /// Charge memory for something that only makes reads faster. It may
    /// replace idle memory of its own kind but never borrows.
    ///
    /// # Errors
    /// Returns `ResourceLimit` when the share has no room; the caller then
    /// reads without it.
    pub fn reserve_optional(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        self.admit_in_share(bytes, &mut |budget| budget.reserve(bytes, resource))
    }

    /// Charge memory for a guess that the caller can do without: nothing is
    /// dropped for it.
    ///
    /// # Errors
    /// Returns `ResourceLimit` when the share has no room right now.
    pub fn reserve_spare(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        self.share.reserve(bytes, resource)
    }

    /// Run an admission of `bytes` against each pool in the order described
    /// above until one accepts it. `attempt` must charge the budget it is
    /// given. No lock of the caller is held while idle memory is dropped.
    ///
    /// # Errors
    /// Returns the last refusal, or the first error that is not one.
    pub fn admit<T>(
        &self,
        bytes: usize,
        mut attempt: impl FnMut(&ResourceBudget) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut outcome = self.admit_in_share(bytes, &mut attempt);
        let Some(relief) = &self.relief else {
            return outcome;
        };
        for pool in std::iter::once(&relief.pool).chain(&relief.engine) {
            if !is_refusal(&outcome) {
                break;
            }
            outcome = relief.admit(pool, bytes, |_| false, &mut attempt);
        }
        outcome
    }

    fn admit_in_share<T>(
        &self,
        bytes: usize,
        attempt: &mut impl FnMut(&ResourceBudget) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        match &self.relief {
            // A share that is full by itself gains nothing when the other
            // kind of idle memory goes; a full pool above it does.
            Some(relief) => relief.admit(
                &self.share,
                bytes,
                |share| share.used().saturating_add(bytes) > share.limit(),
                attempt,
            ),
            None => attempt(&self.share),
        }
    }

    /// Whether `charge` is borrowed from the engine and so must end with the
    /// read that made it.
    #[must_use]
    pub fn is_borrowed(&self, charge: &ResourceReservation) -> bool {
        self.relief
            .as_ref()
            .and_then(|relief| relief.engine.as_ref())
            .is_some_and(|engine| charge.is_charged_to(engine))
    }

    /// Move a borrowed charge back into the read pool if it fits there now,
    /// after the temporary buffers beside it are gone.
    #[must_use]
    pub fn settle(&self, charge: ResourceReservation) -> ResourceReservation {
        if !self.is_borrowed(&charge) {
            return charge;
        }
        let pool = self.relief.as_ref().map(|relief| &relief.pool);
        std::iter::once(&self.share)
            .chain(pool)
            .find_map(|budget| budget.reserve(charge.bytes(), "settled read memory").ok())
            .unwrap_or(charge)
    }
}

fn is_refusal<T>(outcome: &MidgeResult<T>) -> bool {
    matches!(outcome, Err(MidgeError::ResourceLimit(_)))
}

impl Relief {
    /// Try `budget`, dropping idle memory one piece at a time while it
    /// refuses.
    fn admit<T>(
        &self,
        budget: &ResourceBudget,
        bytes: usize,
        own_kind_only: impl Fn(&ResourceBudget) -> bool,
        attempt: &mut impl FnMut(&ResourceBudget) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut outcome = attempt(budget);
        if !is_refusal(&outcome) {
            return outcome;
        }
        let Some(idle) = self.idle.upgrade() else {
            return outcome;
        };
        // Keep the idle memory if the bytes would not fit without it either.
        let mut droppable = idle.idle_bytes(self.kind);
        if !own_kind_only(budget) {
            droppable = droppable.saturating_add(idle.idle_bytes(self.kind.other()));
        }
        let in_use = budget.used().saturating_sub(droppable);
        if in_use.saturating_add(bytes) > budget.limit() {
            return outcome;
        }
        // Other reads can refill what this one drops. Having dropped the
        // whole budget once is enough effort; do not chase them forever.
        let enough = budget.limit().saturating_add(bytes);
        let mut dropped = 0_usize;
        while is_refusal(&outcome) && dropped <= enough {
            let own = idle.evict(self.kind);
            let freed = if own.is_none() && !own_kind_only(budget) {
                idle.evict(self.kind.other())
            } else {
                own
            };
            let Some(freed) = freed else {
                break;
            };
            dropped = dropped.saturating_add(freed.max(1));
            outcome = attempt(budget);
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    const ENGINE: usize = 1000;
    const POOL: usize = 400;
    const SHARE: usize = 300;

    /// Idle entries of both kinds, each holding its real charge.
    #[derive(Default)]
    struct Idle {
        blocks: Mutex<Vec<ResourceReservation>>,
        readers: Mutex<Vec<ResourceReservation>>,
    }

    impl Idle {
        fn of(&self, kind: ReadShare) -> &Mutex<Vec<ResourceReservation>> {
            match kind {
                ReadShare::Metadata => &self.readers,
                ReadShare::Data => &self.blocks,
            }
        }
    }

    impl IdleReadMemory for Idle {
        fn idle_bytes(&self, kind: ReadShare) -> usize {
            let entries = self.of(kind).lock();
            entries.iter().map(ResourceReservation::bytes).sum()
        }

        fn evict(&self, kind: ReadShare) -> Option<usize> {
            let entry = self.of(kind).lock().pop()?;
            Some(entry.bytes())
        }
    }

    struct Fixture {
        engine: ResourceBudget,
        pool: ResourceBudget,
        data: ReadMemory,
        idle: Arc<Idle>,
    }

    fn fixture() -> Fixture {
        let engine = ResourceBudget::new(ENGINE);
        let pool = engine.child(POOL);
        let idle = Arc::new(Idle::default());
        let lender: Arc<dyn IdleReadMemory> = idle.clone();
        let data = ReadMemory::new(
            ReadShare::Data,
            pool.child(SHARE),
            pool.clone(),
            Some(engine.child_with_parent_headroom(ENGINE, 100)),
            Arc::downgrade(&lender),
        );
        Fixture {
            engine,
            pool,
            data,
            idle,
        }
    }

    impl Fixture {
        fn cache_blocks(&self, count: usize, bytes: usize) {
            for _ in 0..count {
                let block = self.data.share().reserve(bytes, "cached block").unwrap();
                self.idle.blocks.lock().push(block);
            }
        }
    }

    #[test]
    fn should_drop_only_the_needed_blocks_when_the_cache_fills_the_share() {
        // Arrange
        let fixture = fixture();
        fixture.cache_blocks(6, 50);

        // Act
        let read = fixture.data.reserve(120, "read").unwrap();

        // Assert
        assert!(read.is_charged_to(fixture.data.share()));
        assert_eq!(fixture.idle.blocks.lock().len(), 3);
        assert!(fixture.pool.peak() <= POOL);
    }

    #[test]
    fn should_keep_the_cache_when_dropping_it_cannot_make_room_in_the_share() {
        // Arrange: 200 bytes are in use, so 150 more never fit into 300.
        let fixture = fixture();
        let in_use = fixture.data.reserve(200, "frame").unwrap();
        fixture.cache_blocks(1, 50);

        // Act: the rest of the read pool has room for them.
        let read = fixture.data.reserve(150, "read").unwrap();

        // Assert
        assert!(read.is_charged_to(&fixture.pool));
        assert!(!fixture.data.is_borrowed(&read));
        assert_eq!(fixture.idle.blocks.lock().len(), 1);
        drop(in_use);
    }

    #[test]
    fn should_borrow_charged_engine_memory_when_a_read_exceeds_the_read_pool() {
        // Arrange
        let fixture = fixture();

        // Act
        let read = fixture.data.reserve(POOL + 1, "read").unwrap();
        let above_headroom = fixture.data.reserve(ENGINE - POOL - 50, "second read");

        // Assert
        assert!(fixture.data.is_borrowed(&read));
        assert_eq!(fixture.engine.used(), POOL + 1);
        assert!(matches!(above_headroom, Err(MidgeError::ResourceLimit(_))));
        drop(read);
        assert_eq!(fixture.engine.used(), 0);
    }

    #[test]
    fn should_drop_idle_readers_when_other_engine_work_fills_the_memory() {
        // Arrange: writers hold everything but one idle reader's bytes.
        let fixture = fixture();
        let reader = fixture.pool.reserve(80, "idle reader").unwrap();
        fixture.idle.readers.lock().push(reader);
        let writers = fixture.engine.reserve(ENGINE - 80, "writers").unwrap();

        // Act
        let read = fixture.data.reserve(60, "read");
        let refused = fixture.data.reserve(60, "read");

        // Assert
        assert!(read.is_ok());
        assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
        assert!(fixture.idle.readers.lock().is_empty());
        drop(writers);
    }

    #[test]
    fn should_not_borrow_when_the_memory_is_optional() {
        // Arrange
        let fixture = fixture();
        fixture.cache_blocks(2, 100);

        // Act
        let fits = fixture.data.reserve_optional(250, "filter");
        let too_large = fixture.data.reserve_optional(SHARE + 1, "filter");

        // Assert
        assert!(fits.is_ok_and(|charge| charge.is_charged_to(fixture.data.share())));
        assert!(matches!(too_large, Err(MidgeError::ResourceLimit(_))));
    }

    #[test]
    fn should_return_a_borrowed_charge_when_the_read_pool_has_room_again() {
        // Arrange
        let fixture = fixture();
        let frame = fixture.data.reserve(350, "frame").unwrap();
        let block = fixture.data.reserve(250, "block").unwrap();
        assert!(fixture.data.is_borrowed(&block));

        // Act
        let still_borrowed = fixture.data.settle(block);
        let kept = fixture.data.is_borrowed(&still_borrowed);
        drop(frame);
        let settled = fixture.data.settle(still_borrowed);

        // Assert
        assert!(kept);
        assert!(settled.is_charged_to(fixture.data.share()));
        assert_eq!(fixture.engine.used(), 250);
    }
}
