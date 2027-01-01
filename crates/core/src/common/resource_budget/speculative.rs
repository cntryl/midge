//! Share speculative read memory between all readers using the same pool.

use super::{MidgeResult, ResourceBudget, ResourceBudgetInner, ResourceReservation};
use parking_lot::Mutex;
use std::sync::{Arc, Weak};

/// A cursor's idle window. Discarding it must only drop bytes and their charge.
pub trait IdleReadAhead: Send + Sync {
    fn discard(&self);
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Scope {
    Own,
    Parent,
    Window,
}

#[derive(Debug, Default)]
pub(super) struct ReadAhead(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    /// Active reservations own the child. A strong reference here would
    /// keep the parent alive through the child's parent pointer.
    pool: Weak<ResourceBudgetInner>,
    windows: Vec<Weak<dyn IdleReadAhead>>,
}

impl ResourceBudget {
    /// Keep normal charges in the child and share read-ahead at the parent.
    #[doc(hidden)]
    #[must_use]
    pub fn child_with_shared_read_ahead(&self, limit: usize) -> Self {
        let mut child = self.child(limit);
        child.read_ahead_scope = Scope::Parent;
        child
    }

    /// The pool that owns the cursor's speculative windows.
    #[doc(hidden)]
    #[must_use]
    pub fn read_ahead_budget(&self) -> &Self {
        match self.read_ahead_scope {
            Scope::Parent | Scope::Window => {
                self.inner.parent.as_ref().expect("child read-ahead scope")
            }
            Scope::Own => self,
        }
    }

    #[doc(hidden)]
    pub fn register_read_ahead(&self, window: Weak<dyn IdleReadAhead>) {
        let mut state = self
            .inner
            .read_ahead
            .get_or_init(ReadAhead::default)
            .0
            .lock();
        state.windows.retain(|window| window.strong_count() > 0);
        state.windows.push(window);
    }

    /// Charge a speculative window to a single shared eighth of this pool.
    /// Transport may keep the charge after the caller has abandoned the read.
    #[doc(hidden)]
    pub fn reserve_read_ahead(&self, bytes: usize) -> MidgeResult<ResourceReservation> {
        let mut state = self
            .inner
            .read_ahead
            .get_or_init(ReadAhead::default)
            .0
            .lock();
        let pool = if let Some(inner) = state.pool.upgrade() {
            ResourceBudget {
                inner,
                committed: false,
                report_contention: false,
                read_ahead_scope: Scope::Window,
                owner: self.owner,
            }
        } else {
            let mut pool = self.child(self.limit() / 8);
            pool.read_ahead_scope = Scope::Window;
            state.pool = Arc::downgrade(&pool.inner);
            pool
        };
        pool.try_reserve(bytes, "speculative read-ahead")
    }

    #[cold]
    pub(super) fn reclaim_read_ahead(&self) -> bool {
        let mut retry = false;
        let mut pool = Some(self);
        while let Some(budget) = pool {
            if let Some(read_ahead) = budget.inner.read_ahead.get() {
                let mut state = read_ahead.0.lock();
                state.windows.retain(|weak| {
                    let Some(window) = weak.upgrade() else {
                        return false;
                    };
                    window.discard();
                    true
                });
                // A peer may have released its own window just before we got
                // the lock. Retry once even when there is nothing left to drop.
                retry = true;
            }
            pool = budget.inner.parent.as_ref();
        }
        retry
    }

    pub(super) fn reserve_related(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        if matches!(self.read_ahead_scope, Scope::Window) {
            // A completion adapter's workspace is mandatory once a request
            // is in flight. The window cap applies to the payload alone.
            return Self {
                owner: self.owner,
                ..self.read_ahead_budget().clone()
            }
            .reserve(bytes, resource);
        }
        self.reserve(bytes, resource)
    }
}
