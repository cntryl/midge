//! Submitted commits of one column family are admitted in the order they
//! arrived.
//!
//! A submitted commit has an entry until it is admitted or answered, also
//! while it waits for room elsewhere. One that arrives while an earlier entry
//! shares a family waits, until its own admission deadline if it has one.
//! Commits only ever wait for earlier ones, so waiting cannot go in a circle.

use super::settle::Families;
use super::EventLoop;
use crate::runtime::RuntimeMsg;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::Duration;

enum Turn {
    /// No earlier commit was in its way. It is never held again.
    Taken,
    /// It was parked before its turn came, and asks again when it returns.
    Parked,
    /// The request itself, which waits here for an earlier one.
    Waiting(Box<RuntimeMsg>),
}

struct Entry {
    families: Families,
    turn: Turn,
}

#[derive(Default)]
struct Order {
    /// By request ID, which orders them.
    entries: BTreeMap<u64, Entry>,
    /// An entry ended since the waiting ones were last looked at.
    changed: bool,
}

/// Interior mutability because every response goes through `&EventLoop`.
#[derive(Default)]
pub(super) struct SubmissionOrder(RefCell<Order>);

impl SubmissionOrder {
    /// The commit was admitted or answered.
    pub(super) fn end(&self, request_id: u64) {
        let mut order = self.0.borrow_mut();
        if order.entries.remove(&request_id).is_some() {
            order.changed = true;
        }
    }

    /// Whether an earlier commit of `families` still has to be admitted. If
    /// none does, `request_id` takes its turn.
    fn must_wait(&self, request_id: u64, families: Families) -> bool {
        let mut order = self.0.borrow_mut();
        match order.entries.get(&request_id).map(|entry| &entry.turn) {
            Some(Turn::Taken) => return false,
            Some(Turn::Waiting(_)) => return true,
            Some(Turn::Parked) | None => {}
        }
        let behind = order
            .entries
            .range(..request_id)
            .any(|(_, earlier)| earlier.families.overlaps(&families));
        if !behind {
            let entry = Entry {
                families,
                turn: Turn::Taken,
            };
            order.entries.insert(request_id, entry);
        }
        behind
    }

    /// Keep the place of a commit that waits for room elsewhere.
    fn park(&self, request_id: u64, families: Families) {
        let mut order = self.0.borrow_mut();
        order.entries.entry(request_id).or_insert(Entry {
            families,
            turn: Turn::Parked,
        });
    }

    /// Visit the commits that wait here.
    fn for_each_waiting(&self, mut visit: impl FnMut(u64)) {
        for (&request_id, entry) in &self.0.borrow().entries {
            if matches!(entry.turn, Turn::Waiting(_)) {
                visit(request_id);
            }
        }
    }

    /// Take a waiting commit out to answer it. Its place ends with the answer.
    fn take_waiting(&self, request_id: u64) -> Option<RuntimeMsg> {
        let mut order = self.0.borrow_mut();
        let entry = order.entries.get_mut(&request_id)?;
        match std::mem::replace(&mut entry.turn, Turn::Parked) {
            Turn::Waiting(message) => Some(*message),
            turn => {
                entry.turn = turn;
                None
            }
        }
    }

    fn keep(&self, request_id: u64, families: Families, message: RuntimeMsg) {
        let entry = Entry {
            families,
            turn: Turn::Waiting(Box::new(message)),
        };
        self.0.borrow_mut().entries.insert(request_id, entry);
    }

    /// The waiting commits that no earlier entry holds back any more.
    fn take_turns(&self) -> Vec<RuntimeMsg> {
        let mut order = self.0.borrow_mut();
        if !std::mem::take(&mut order.changed) {
            return Vec::new();
        }
        let mut earlier: Vec<&Families> = Vec::new();
        let mut turns = Vec::new();
        for entry in order.entries.values_mut() {
            if !earlier.iter().any(|other| other.overlaps(&entry.families)) {
                if let Turn::Waiting(_) = entry.turn {
                    let turn = std::mem::replace(&mut entry.turn, Turn::Taken);
                    if let Turn::Waiting(message) = turn {
                        turns.push(*message);
                    }
                }
            }
            earlier.push(&entry.families);
        }
        turns
    }
}

impl EventLoop {
    /// Whether a submitted commit has to wait for an earlier one of its
    /// families. Commits that were not submitted never do.
    pub(super) fn waits_for_earlier_submission(
        &self,
        request_id: u64,
        families: impl Iterator<Item = u32>,
    ) -> bool {
        self.routing.router.is_submitted(request_id)
            && self
                .submission_order
                .must_wait(request_id, Families::of(families))
    }

    pub(super) fn wait_for_submission_turn(&self, message: RuntimeMsg) {
        let request_id = message.request_id().unwrap_or_default();
        let families = Families::of_message(&message);
        self.submission_order.keep(request_id, families, message);
    }

    /// A parked commit that was submitted keeps its place in the order.
    pub(super) fn keep_submission_place(&self, request_id: u64, message: &RuntimeMsg) {
        if self.routing.router.is_submitted(request_id) {
            self.submission_order
                .park(request_id, Families::of_message(message));
        }
    }

    /// How long until the first commit that waits for its turn runs out of time
    /// to be admitted.
    pub(super) fn submission_turn_timeout(&self) -> Option<Duration> {
        let mut timeout = None;
        self.submission_order.for_each_waiting(|request_id| {
            let deadline = self.routing.router.admission_deadline(request_id);
            if let Some(due) = deadline.map(|deadline| deadline.remaining()) {
                timeout = Some(timeout.map_or(due, |timeout: Duration| timeout.min(due)));
            }
        });
        timeout
    }

    /// Answer the commits that ran out of time while waiting for their turn.
    pub(super) fn refuse_late_submissions(&mut self) {
        let mut late = Vec::new();
        self.submission_order.for_each_waiting(|request_id| {
            let deadline = self.routing.router.admission_deadline(request_id);
            if deadline.is_some_and(|deadline| deadline.is_expired()) {
                late.push(request_id);
            }
        });
        for request_id in late {
            if let Some(message) = self.submission_order.take_waiting(request_id) {
                let families = Families::of_message(&message);
                let refusal = self.refusal_of_any_earlier(request_id, &families);
                self.reject_pipeline_message(message, refusal);
            }
        }
    }

    /// Queue the commits whose turn has come.
    pub(super) fn release_submission_turns(&mut self) {
        let turns = self.submission_order.take_turns();
        if turns.is_empty() {
            return;
        }
        self.queue_released_writes(turns.into_iter());
        // The loop may sleep next, and a queued write does not wake it.
        self.restore_wal_pipeline_message();
    }
}
