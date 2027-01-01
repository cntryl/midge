//! Which accepted commits are still open, and who waits for them to settle.
//!
//! A commit is open from the moment this thread takes it from the request
//! queue until it is answered. It is noted there, before any gate or queue can
//! hold it, so a queue added later needs nothing here. The answer comes after
//! the commit was applied and published, or refused.
//!
//! A new place that takes commits from the request queue, or answers one
//! without [`EventLoop::respond`], must note or finish it here.

use super::EventLoop;
use crate::runtime::{RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

/// The column families one commit writes or asserts on.
pub(super) enum Families {
    One(u32),
    /// Several, or not known: every settle of any family waits for it.
    Several(Vec<u32>),
    Unknown,
}

impl Families {
    pub(super) fn of(families: impl Iterator<Item = u32>) -> Self {
        let mut first = None;
        let mut several = Vec::new();
        for family in families {
            match first {
                None => first = Some(family),
                Some(first) if first != family && !several.contains(&family) => {
                    several.push(family);
                }
                Some(_) => {}
            }
        }
        match first {
            Some(first) if several.is_empty() => Self::One(first),
            Some(first) => {
                several.push(first);
                Self::Several(several)
            }
            None => Self::Unknown,
        }
    }

    /// The families that are known. Empty for [`Self::Unknown`].
    pub(super) fn known(&self) -> &[u32] {
        match self {
            Self::One(family) => std::slice::from_ref(family),
            Self::Several(families) => families,
            Self::Unknown => &[],
        }
    }

    pub(super) fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Unknown, _) | (_, Self::Unknown) => true,
            _ => other.known().iter().any(|family| self.contains(*family)),
        }
    }

    pub(super) fn of_message(message: &RuntimeMsg) -> Self {
        match message {
            RuntimeMsg::ApplyTransaction {
                ops, assertions, ..
            } => {
                let written = ops.iter().map(crate::runtime::transaction_spill::op_cf_id);
                let asserted = assertions.iter().map(|assertion| assertion.cf_id);
                Self::of(written.chain(asserted))
            }
            // Reading the spilled runs for it would block this thread.
            RuntimeMsg::ApplySpilledTransaction { source, .. } => {
                source.family().map_or(Self::Unknown, Self::One)
            }
            _ => Self::Unknown,
        }
    }

    fn contains(&self, cf_id: u32) -> bool {
        match self {
            Self::One(family) => *family == cf_id,
            Self::Several(families) => families.contains(&cf_id),
            Self::Unknown => true,
        }
    }
}

struct Waiter {
    request_id: u64,
    cf_id: u32,
    /// The commits that were open when the request arrived.
    open: HashSet<u64>,
}

#[derive(Default)]
struct Commits {
    open: HashMap<u64, Families>,
    waiters: Vec<Waiter>,
}

/// Interior mutability because every response goes through `&EventLoop`.
#[derive(Default)]
pub(super) struct OpenCommits(RefCell<Commits>);

impl OpenCommits {
    /// Forget an answered request and return the waiters it was the last for.
    fn finish(&self, request_id: u64) -> Vec<(u64, u32)> {
        let mut commits = self.0.borrow_mut();
        if commits.open.remove(&request_id).is_none() {
            return Vec::new();
        }
        let mut settled = Vec::new();
        commits.waiters.retain_mut(|waiter| {
            waiter.open.remove(&request_id);
            if waiter.open.is_empty() {
                settled.push((waiter.request_id, waiter.cf_id));
            }
            !waiter.open.is_empty()
        });
        settled
    }

    /// Remove the waiters whose family `take` picks, as request and family.
    fn take_waiters(&self, mut take: impl FnMut(u32) -> bool) -> Vec<(u64, u32)> {
        let mut taken = Vec::new();
        self.0.borrow_mut().waiters.retain(|waiter| {
            let matches = take(waiter.cf_id);
            if matches {
                taken.push((waiter.request_id, waiter.cf_id));
            }
            !matches
        });
        taken
    }

    pub(super) fn has_waiters(&self) -> bool {
        !self.0.borrow().waiters.is_empty()
    }

    /// End every wait, for shutdown.
    pub(super) fn drain_waiters(&self) -> Vec<u64> {
        let waiters = self.take_waiters(|_| true);
        waiters
            .into_iter()
            .map(|(request_id, _)| request_id)
            .collect()
    }
}

impl EventLoop {
    /// Note a commit taken from the request queue. Noting one again, when it
    /// leaves a queue of this thread, changes nothing.
    pub(super) fn note_commit_received(&self, message: &RuntimeMsg) {
        let (RuntimeMsg::ApplyTransaction { request_id, .. }
        | RuntimeMsg::ApplySpilledTransaction { request_id, .. }) = message
        else {
            return;
        };
        let (request_id, families) = (*request_id, Families::of_message(message));
        self.settle.0.borrow_mut().open.insert(request_id, families);
    }

    /// The commit passed admission, so later ones no longer wait behind it.
    pub(super) fn commit_admitted(&self, request_id: u64) {
        self.parked.admitted(request_id);
        self.submission_order.end(request_id);
    }

    /// Call after a commit was answered by any route.
    pub(super) fn finish_commit(&self, request_id: u64) {
        self.parked.forget(request_id);
        self.submission_order.end(request_id);
        for (waiter, cf_id) in self.settle.finish(request_id) {
            self.answer_settle(waiter, cf_id);
        }
    }

    pub(super) fn handle_settle_commits(&mut self, request_id: u64, cf_id: u32) {
        // The one commit that can have left the queue and not been noted.
        if let Some(pending) = &self.routing.pending_msg {
            self.note_commit_received(pending);
        }
        // Drop waiters whose caller gave up and whose cancel was lost.
        let router = &self.routing.router;
        let mut commits = self.settle.0.borrow_mut();
        commits
            .waiters
            .retain(|waiter| router.registered_at(waiter.request_id).is_some());
        let open = commits
            .open
            .iter()
            .filter(|(_, families)| families.contains(cf_id))
            .map(|(commit, _)| *commit)
            .collect::<HashSet<_>>();
        let waits =
            !open.is_empty() && !self.shutdown.shutting_down && self.settle_allowed(cf_id).is_ok();
        if waits {
            commits.waiters.push(Waiter {
                request_id,
                cf_id,
                open,
            });
            return;
        }
        drop(commits);
        self.answer_settle(request_id, cf_id);
    }

    pub(super) fn handle_cancel_settle_commits(&mut self, wait_request_id: u64) {
        self.settle
            .0
            .borrow_mut()
            .waiters
            .retain(|waiter| waiter.request_id != wait_request_id);
    }

    /// Whether a caller may trust a new transaction's reads of `cf_id`, and
    /// whether a commit of it can still be applied.
    pub(super) fn settle_allowed(&self, cf_id: u32) -> MidgeResult<()> {
        if !self.state.column_families.contains_key(&cf_id) {
            return Err(MidgeError::InvalidArgument(format!(
                "column family {cf_id} does not exist"
            )));
        }
        self.check_lease_health()?;
        // A transition in progress also fails `ensure_ready`, and passes.
        if self.pipeline.wal_transition.is_fenced() {
            self.pipeline.wal_transition.ensure_ready()?;
        }
        if self.actors.wal_actor.is_fenced() {
            return Err(MidgeError::Fenced(
                "the WAL is fenced; reopen to learn the outcome of earlier commits".into(),
            ));
        }
        Ok(())
    }

    fn answer_settle(&self, request_id: u64, cf_id: u32) {
        let result = if self.shutdown.shutting_down {
            Err(MidgeError::Busy("runtime is shutting down".into()))
        } else {
            self.settle_allowed(cf_id)
        };
        let response = match result {
            Ok(()) => {
                // A new transaction must see what settled.
                self.publish_snapshots_for(&[cf_id]);
                RuntimeResponse::Ok { request_id }
            }
            Err(error) => RuntimeResponse::Error { request_id, error },
        };
        self.respond(request_id, response);
    }

    /// A fenced writer answers its waiters at once; their commits may never be.
    pub(super) fn wake_settle_waiters_for_terminal_fencing(&self) {
        if !self.settle.has_waiters() {
            return;
        }
        let refused = self
            .settle
            .take_waiters(|cf_id| self.settle_allowed(cf_id).is_err());
        for (request_id, cf_id) in refused {
            self.answer_settle(request_id, cf_id);
        }
    }

    pub(super) fn fail_settle_waiters_for_dropped_family(&self, cf_id: u32) {
        for (request_id, _) in self.settle.take_waiters(|waiting| waiting == cf_id) {
            let error = MidgeError::InvalidArgument(format!("column family {cf_id} was dropped"));
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
        }
    }
}
