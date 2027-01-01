//! Commits that wait for room.
//!
//! A commit with an admission timeout that write pressure refuses is kept here
//! whole, and takes a new dispatch turn when there may be room again. It holds
//! its transaction charge and reserves nothing else: no memtable or WAL memory,
//! no sequence and no family. Validation runs again on every turn.
//!
//! - Only a refusal made before anything was appended comes here. So a commit
//!   that is refused from here never applies later.
//! - Commits that share a family are admitted in request order, which is the
//!   order their callers made them. A commit without a timeout neither waits
//!   behind them nor is delayed by them.
//! - A turn is taken when admission conditions look open, and never more often
//!   than [`RETRY_INTERVAL`] for one commit, so a refusal that the conditions
//!   do not show cannot spin the loop.

use super::settle::Families;
use super::wal_pipeline::MAX_DEFERRED_CALLERS;
use super::EventLoop;
use crate::runtime::RuntimeMsg;
use cntryl_midge_core::common::{MidgeError, OperationDeadline, WriteStall, WriteStallReason};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Most commits that wait at once. Their payloads are bounded by the
/// transaction memory pool, which each keeps its charge in.
const MAX_PARKED_COMMITS: usize = 1024;
/// Most turns queued at once, so that commits coming out of here leave room in
/// the ordered WAL queue for the ones that did not wait.
const MAX_QUEUED_TURNS: usize = MAX_DEFERRED_CALLERS / 2;
/// Shortest time between two turns of one commit.
const RETRY_INTERVAL: Duration = Duration::from_millis(20);

enum State {
    /// Refused, and waiting for its next turn.
    Waiting {
        message: Box<RuntimeMsg>,
        retry_at: Instant,
    },
    /// Queued for its turn.
    Released,
    /// Its check is reading outside the loop.
    Checking,
    /// Past admission. Later commits no longer wait behind it.
    Admitted,
}

struct Parked {
    families: Families,
    state: State,
    /// The answer once `deadline` passes.
    refusal: MidgeError,
    deadline: OperationDeadline,
}

impl Parked {
    fn is_waiting(&self) -> bool {
        matches!(self.state, State::Waiting { .. })
    }
}

#[derive(Default)]
struct Commits {
    /// By request ID, which orders them.
    entries: BTreeMap<u64, Parked>,
    /// The engine is shutting down, so nothing waits any more.
    closed: bool,
}

/// Interior mutability because every response goes through `&EventLoop`.
#[derive(Default)]
pub(super) struct ParkedCommits(RefCell<Commits>);

impl ParkedCommits {
    pub(super) fn is_empty(&self) -> bool {
        self.0.borrow().entries.is_empty()
    }

    /// Forget an answered commit.
    pub(super) fn forget(&self, request_id: u64) {
        self.0.borrow_mut().entries.remove(&request_id);
    }

    fn set_state(&self, request_id: u64, state: State) {
        if let Some(parked) = self.0.borrow_mut().entries.get_mut(&request_id) {
            parked.state = state;
        }
    }

    /// Its check left the loop, so later commits stay behind it.
    pub(super) fn checking(&self, request_id: u64) {
        self.set_state(request_id, State::Checking);
    }

    /// It passed admission.
    pub(super) fn admitted(&self, request_id: u64) {
        self.set_state(request_id, State::Admitted);
    }

    /// The refusal of an earlier commit of `families` that still has to be
    /// admitted.
    fn earlier_refusal(&self, request_id: u64, families: &Families) -> Option<MidgeError> {
        self.0
            .borrow()
            .entries
            .range(..request_id)
            .map(|(_, parked)| parked)
            .find(|parked| {
                !matches!(parked.state, State::Admitted) && parked.families.overlaps(families)
            })
            .map(|parked| parked.refusal.replay())
    }
}

/// Whether the same commit can be admitted later without any change.
fn waits_for_room(error: &MidgeError) -> bool {
    match error {
        MidgeError::WriteStall(stall) => stall.reason().can_clear(),
        MidgeError::ResourceLimit(limit) => limit.reason().can_clear(),
        _ => false,
    }
}

fn shutting_down() -> MidgeError {
    MidgeError::WriteStall(WriteStall::new(
        WriteStallReason::ShuttingDown,
        "the engine shut down while the commit waited for room".into(),
    ))
}

impl EventLoop {
    /// Until when a commit refused with `error` may wait for room. None if it
    /// did not ask to wait, or waiting cannot help.
    pub(super) fn waits_until(
        &self,
        request_id: u64,
        error: &MidgeError,
    ) -> Option<OperationDeadline> {
        let admission = self.routing.router.admission_deadline(request_id);
        let commits = self.parked.0.borrow();
        let known = commits.entries.get(&request_id);
        let room = known.is_some() || commits.entries.len() < MAX_PARKED_COMMITS;
        admission
            .or_else(|| known.map(|parked| parked.deadline))
            .filter(|deadline| {
                !deadline.is_expired()
                    && waits_for_room(error)
                    && !commits.closed
                    && !self.shutdown.shutting_down
                    && room
            })
    }

    /// Keep a refused commit until there may be room, or answer it with
    /// `error` if it cannot wait.
    pub(super) fn park_or_refuse(&mut self, message: RuntimeMsg, error: MidgeError) {
        let request_id = message.request_id().unwrap_or_default();
        // The durability step of an applied commit shares its request ID.
        let commit = matches!(
            message,
            RuntimeMsg::ApplyTransaction { .. } | RuntimeMsg::ApplySpilledTransaction { .. }
        );
        let deadline = commit
            .then(|| self.waits_until(request_id, &error))
            .flatten();
        let Some(deadline) = deadline else {
            self.reject_pipeline_message(message, error);
            return;
        };
        self.keep_submission_place(request_id, &message);
        let mut commits = self.parked.0.borrow_mut();
        let retried = commits.entries.contains_key(&request_id);
        let retry_at = Instant::now()
            + if retried {
                RETRY_INTERVAL
            } else {
                Duration::ZERO
            };
        commits.entries.insert(
            request_id,
            Parked {
                families: Families::of_message(&message),
                state: State::Waiting {
                    message: Box::new(message),
                    retry_at,
                },
                refusal: error,
                deadline,
            },
        );
    }

    /// The refusal to park with, when `request_id` asked to wait and an earlier
    /// commit of one of `families` is still waiting.
    pub(super) fn waits_behind_parked(
        &self,
        request_id: u64,
        families: impl Iterator<Item = u32>,
    ) -> Option<MidgeError> {
        if self.parked.is_empty() {
            return None;
        }
        let asked = self.routing.router.admission_deadline(request_id).is_some();
        asked
            .then(|| {
                self.parked
                    .earlier_refusal(request_id, &Families::of(families))
            })
            .flatten()
    }

    /// Why `request_id` was never admitted: the refusal of the first commit of
    /// its `families` that still waits ahead of it, or else of any family, since
    /// commits between them can pass the wait on.
    pub(super) fn refusal_of_any_earlier(
        &self,
        request_id: u64,
        families: &Families,
    ) -> MidgeError {
        self.parked
            .earlier_refusal(request_id, families)
            .or_else(|| self.parked.earlier_refusal(request_id, &Families::Unknown))
            .unwrap_or_else(|| {
                MidgeError::write_stall(
                    WriteStallReason::Deferred,
                    "an earlier submitted commit was not admitted in time".into(),
                )
            })
    }

    /// Whether the conditions that admission checks look open for `families`.
    fn room_may_have_appeared(&self, families: &Families) -> bool {
        if self.check_cloud_wal_admission().is_err()
            || self.state.write_pressure.admission.hard_pending_limit()
            || self.validation_queue_is_full()
            || (self.state.retired_memtables.used() != 0
                && self.state.is_total_memtable_hard_limit_exceeded())
        {
            return false;
        }
        let cloud = self.cloud_flush_staging_window().is_some();
        let full = |cf_id| {
            self.state.l0_write_slot_unavailable(cf_id)
                || (cloud && self.state.is_immutable_memtable_queue_full(cf_id))
        };
        !families.known().iter().any(|&cf_id| full(cf_id))
    }

    /// Visit the waiting commits in order with how long until each is due:
    /// its deadline, or sooner when it may take a turn.
    fn for_each_waiting(&self, mut visit: impl FnMut(u64, Duration)) {
        let commits = self.parked.0.borrow();
        let may_release = !self.publication.verification_barrier.is_active()
            && self.queued_wal_messages() < MAX_QUEUED_TURNS;
        let mut ahead: Vec<&Families> = Vec::new();
        for (&request_id, parked) in &commits.entries {
            let State::Waiting { retry_at, .. } = &parked.state else {
                if matches!(parked.state, State::Checking) {
                    ahead.push(&parked.families);
                }
                continue;
            };
            let mut due = parked.deadline.remaining();
            if may_release
                && !ahead.iter().any(|ahead| ahead.overlaps(&parked.families))
                && self.room_may_have_appeared(&parked.families)
            {
                due = due.min(retry_at.saturating_duration_since(Instant::now()));
            }
            // A commit that takes its turn now is no longer in the way: the
            // ones behind it queue behind it.
            if !due.is_zero() {
                ahead.push(&parked.families);
            }
            visit(request_id, due);
        }
    }

    /// How long the loop may sleep before a commit that waits for room, or for
    /// its turn, needs it.
    pub(super) fn parked_commit_timeout(&self) -> Option<Duration> {
        let mut timeout = self.submission_turn_timeout();
        self.for_each_waiting(|_, due| {
            timeout = Some(timeout.map_or(due, |timeout: Duration| timeout.min(due)));
        });
        timeout
    }

    /// How long until the first commit that is not admitted yet runs out of time.
    pub(super) fn admission_expiry_timeout(&self) -> Option<Duration> {
        let commits = self.parked.0.borrow();
        let waiting = commits.entries.values().filter(|it| it.is_waiting());
        waiting
            .map(|parked| parked.deadline.remaining())
            .chain(self.submission_turn_timeout())
            .min()
    }

    /// Answer the commits that ran out of time before they were admitted. This
    /// starts no work, so it is allowed while a WAL group is being written.
    pub(super) fn refuse_expired_admissions(&mut self) {
        self.refuse_late_submissions();
        self.fail_parked_commits(|_, parked| {
            let expired = parked.deadline.is_expired();
            expired.then(|| parked.refusal.replay())
        });
    }

    /// Queue the parked commits that may be admitted now, and answer the ones
    /// that ran out of time or can no longer be applied.
    pub(super) fn progress_parked_commits(&mut self) {
        self.refuse_expired_admissions();
        if self.parked.is_empty() {
            return;
        }
        self.fail_parked_commits_of_terminal_families();
        let mut due = Vec::new();
        self.for_each_waiting(|request_id, wait| {
            if wait.is_zero() {
                due.push(request_id);
            }
        });
        // An in-memory database has no flush to make room, only a rebuild,
        // and nothing else may be asking for one.
        if !due.is_empty() && self.state.is_memory_mode() {
            self.reclaim_in_memory_versions();
        }
        let mut released = Vec::new();
        let turns = MAX_QUEUED_TURNS.saturating_sub(self.queued_wal_messages());
        for request_id in due {
            let mut commits = self.parked.0.borrow_mut();
            let Some(parked) = commits.entries.get_mut(&request_id) else {
                continue;
            };
            if released.len() >= turns {
                break;
            }
            let state = std::mem::replace(&mut parked.state, State::Released);
            if let State::Waiting { message, .. } = state {
                released.push(*message);
            }
        }
        self.queue_released_writes(released.into_iter());
    }

    /// Answer the waiting commits `refusal` names, without another turn.
    fn fail_parked_commits(&mut self, refusal: impl Fn(&Self, &Parked) -> Option<MidgeError>) {
        let refused = self
            .parked
            .0
            .borrow()
            .entries
            .iter()
            .filter(|(_, parked)| parked.is_waiting())
            .filter_map(|(&id, parked)| refusal(self, parked).map(|error| (id, error)))
            .collect::<Vec<_>>();
        for (request_id, error) in refused {
            let parked = self.parked.0.borrow_mut().entries.remove(&request_id);
            if let Some(State::Waiting { message, .. }) = parked.map(|parked| parked.state) {
                self.reject_pipeline_message(*message, error);
            }
        }
    }

    /// A fenced writer or a missing family can never admit a commit.
    fn fail_parked_commits_of_terminal_families(&mut self) {
        self.fail_parked_commits(|event_loop, parked| {
            let default = [0];
            let known = parked.families.known();
            let checked = if known.is_empty() { &default } else { known };
            checked
                .iter()
                .find_map(|&cf_id| event_loop.settle_allowed(cf_id).err())
        });
    }

    pub(super) fn fail_parked_commits_of_dropped_family(&mut self, cf_id: u32) {
        self.fail_parked_commits(|_, parked| {
            parked
                .families
                .known()
                .contains(&cf_id)
                .then(|| MidgeError::InvalidArgument(format!("column family {cf_id} was dropped")))
        });
    }

    /// Answer every parked commit, and let none wait from now on.
    pub(super) fn refuse_parked_commits_for_shutdown(&mut self) {
        self.parked.0.borrow_mut().closed = true;
        self.fail_parked_commits(|_, _| Some(shutting_down()));
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests;
