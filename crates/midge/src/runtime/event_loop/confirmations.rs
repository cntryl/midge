//! The durability step of an applied commit, started by the loop itself.
//!
//! It runs under the commit's own request ID, and the response router turns
//! its answer into the commit's.

use super::wal_pipeline::MAX_DEFERRED_CALLERS;
use super::EventLoop;
use crate::runtime::RuntimeMsg;
use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};

/// Most confirmations of submitted commits running at once, below what the
/// queues they can wait in take.
const MAX_RUNNING: usize = MAX_DEFERRED_CALLERS / 2;

#[derive(Default)]
struct Queue {
    due: VecDeque<RuntimeMsg>,
    /// Submitted commits only: their callers do not bound how many there are.
    running: HashSet<u64>,
}

/// Interior mutability because every response goes through `&EventLoop`.
#[derive(Default)]
pub(super) struct Confirmations(RefCell<Queue>);

impl Confirmations {
    pub(super) fn push(&self, message: RuntimeMsg) {
        self.0.borrow_mut().due.push_back(message);
    }

    /// The request was answered.
    pub(super) fn answered(&self, request_id: u64) {
        self.0.borrow_mut().running.remove(&request_id);
    }
}

impl EventLoop {
    /// The next confirmation to start now.
    pub(super) fn next_due_confirmation(&mut self) -> Option<RuntimeMsg> {
        let mut queue = self.confirmations.0.borrow_mut();
        let request_id = queue.due.front()?.request_id()?;
        if self.routing.router.is_submitted(request_id) {
            if queue.running.len() >= MAX_RUNNING {
                return None;
            }
            queue.running.insert(request_id);
        }
        queue.due.pop_front()
    }
}
