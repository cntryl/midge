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
    /// Of commits whose callers wait, which bounds how many there are. They
    /// never stand behind the submitted ones.
    due: VecDeque<RuntimeMsg>,
    /// Of submitted commits, which `MAX_RUNNING` limits.
    submitted: VecDeque<RuntimeMsg>,
    running: HashSet<u64>,
}

/// Interior mutability because every response goes through `&EventLoop`.
#[derive(Default)]
pub(super) struct Confirmations(RefCell<Queue>);

impl Confirmations {
    /// The request was answered.
    pub(super) fn answered(&self, request_id: u64) {
        self.0.borrow_mut().running.remove(&request_id);
    }
}

impl EventLoop {
    pub(super) fn push_confirmation(&self, message: RuntimeMsg) {
        let submitted = message
            .request_id()
            .is_some_and(|request_id| self.routing.router.is_submitted(request_id));
        let mut queue = self.confirmations.0.borrow_mut();
        if submitted {
            queue.submitted.push_back(message);
        } else {
            queue.due.push_back(message);
        }
    }

    /// The next confirmation to start now.
    pub(super) fn next_due_confirmation(&mut self) -> Option<RuntimeMsg> {
        let mut queue = self.confirmations.0.borrow_mut();
        if let Some(message) = queue.due.pop_front() {
            return Some(message);
        }
        if queue.running.len() >= MAX_RUNNING {
            return None;
        }
        let message = queue.submitted.pop_front()?;
        queue.running.extend(message.request_id());
        Some(message)
    }
}
