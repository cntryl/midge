//! Submitted commits of one column family are admitted in the order they
//! arrived.
//!
//! A submitted commit has an entry until it is admitted or answered. One that
//! arrives while an earlier entry shares a family waits here. A commit that
//! passed is never held again, so waiting cannot go in a circle.

use super::settle::Families;
use super::EventLoop;
use crate::runtime::RuntimeMsg;
use std::cell::RefCell;
use std::collections::BTreeMap;

struct Entry {
    families: Families,
    /// The request itself, while it waits for an earlier one.
    waiting: Option<Box<RuntimeMsg>>,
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
        if let Some(entry) = order.entries.get(&request_id) {
            return entry.waiting.is_some();
        }
        let behind = order
            .entries
            .range(..request_id)
            .any(|(_, earlier)| earlier.families.overlaps(&families));
        if !behind {
            let entry = Entry {
                families,
                waiting: None,
            };
            order.entries.insert(request_id, entry);
        }
        behind
    }

    fn keep(&self, request_id: u64, families: Families, message: RuntimeMsg) {
        let entry = Entry {
            families,
            waiting: Some(Box::new(message)),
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
                turns.extend(entry.waiting.take().map(|message| *message));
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

    /// Queue the commits whose turn has come.
    pub(super) fn release_submission_turns(&mut self) {
        let turns = self.submission_order.take_turns();
        self.queue_released_writes(turns.into_iter());
    }
}
