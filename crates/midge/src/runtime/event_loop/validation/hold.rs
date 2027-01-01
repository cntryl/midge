//! Progress for a commit check that other writers keep invalidating.
//!
//! A check reads its sources outside the event loop, so a write to one of its
//! families makes it start again. After `MAX_FREE_PASSES` passes the commit
//! holds those families: new writes to them wait here until it has settled.
//!
//! - The holder never waits for a held write, and a request takes all its
//!   families at once or none, so holds cannot deadlock.
//! - The holder's check stops at its deadline, and that ends its holds.
//! - Writes that need no check go first when a hold ends, before the next
//!   commit can hold the same family. Other families are not affected.

use crate::runtime::event_loop::wal::{ApplyTransactionRequest, SpilledTransactionRequest};
use crate::runtime::event_loop::EventLoop;
use crate::runtime::transaction_spill::op_cf_id;
use crate::runtime::{RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::common::WriteStallReason;
use std::collections::{HashMap, HashSet};

/// Passes a check may lose to other writers before it holds its families.
const MAX_FREE_PASSES: u32 = 3;
/// Same bound as for callers queued behind a WAL group.
const MAX_HELD_WRITES: usize = 128;

#[derive(Default)]
pub(super) struct FamilyHolds {
    /// Passes started per request, kept while its caller waits.
    passes: HashMap<u64, u32>,
    /// The request that holds each held family.
    holders: HashMap<u32, u64>,
    waiting: Vec<HeldWrite>,
}

struct HeldWrite {
    families: Vec<u32>,
    checked: bool,
    message: RuntimeMsg,
}

impl FamilyHolds {
    fn blocks(&self, request_id: u64, mut families: impl Iterator<Item = u32>) -> bool {
        !self.holders.is_empty()
            && families.any(|family| {
                self.holders
                    .get(&family)
                    .is_some_and(|holder| *holder != request_id)
            })
    }

    /// End every hold and return the callers of the writes that waited.
    pub(super) fn abandon(&mut self) -> Vec<u64> {
        self.holders.clear();
        self.passes.clear();
        std::mem::take(&mut self.waiting)
            .iter()
            .filter_map(|write| write.message.request_id())
            .collect()
    }

    #[cfg(all(test, feature = "failpoints"))]
    pub(super) fn waiting(&self) -> usize {
        self.waiting.len()
    }

    #[cfg(all(test, feature = "failpoints"))]
    pub(super) fn is_holding(&self) -> bool {
        !self.holders.is_empty()
    }
}

impl EventLoop {
    /// Count a pass that was just submitted. One pass too many holds the
    /// families it reads, unless another check already holds one of them.
    pub(super) fn note_validation_pass(
        &mut self,
        request_id: u64,
        families: impl Iterator<Item = u32> + Clone,
    ) {
        let router = &self.routing.router;
        let holds = &mut self.pipeline.validation.holds;
        holds
            .passes
            .retain(|request, _| router.registered_at(*request).is_some());
        let passes = holds.passes.entry(request_id).or_default();
        *passes += 1;
        if *passes > MAX_FREE_PASSES && !holds.blocks(request_id, families.clone()) {
            holds
                .holders
                .extend(families.map(|family| (family, request_id)));
        }
    }

    /// Whether another commit's check holds a family this commit writes.
    pub(super) fn write_waits_for_hold(&self, request: &ApplyTransactionRequest) -> bool {
        self.pipeline
            .validation
            .holds
            .blocks(request.request_id, request.ops.iter().map(op_cf_id))
    }

    /// Keep a write to a held family back, or return it if none is held.
    pub(super) fn wait_for_family_hold(
        &mut self,
        request: ApplyTransactionRequest,
    ) -> Option<ApplyTransactionRequest> {
        if !self.write_waits_for_hold(&request) {
            return Some(request);
        }
        let families = request
            .ops
            .iter()
            .map(op_cf_id)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let write = HeldWrite {
            families,
            checked: self.needs_detached_validation(&request),
            message: RuntimeMsg::ApplyTransaction {
                request_id: request.request_id,
                ops: request.ops,
                charge: request.charge,
                assertions: request.assertions,
                durability_policy: request.durability_policy,
                start_sequence: request.start_sequence,
                conflict_policy: request.conflict_policy,
                response_tx: None,
                caller_span: request.caller,
            },
        };
        self.keep_held_write(request.request_id, write);
        None
    }

    /// [`Self::wait_for_family_hold`] for a spilled commit.
    pub(in crate::runtime::event_loop) fn wait_for_spilled_family_hold(
        &mut self,
        request: SpilledTransactionRequest,
        touched_cfs: &[u32],
    ) -> Option<SpilledTransactionRequest> {
        let request_id = request.request_id;
        if !self
            .pipeline
            .validation
            .holds
            .blocks(request_id, touched_cfs.iter().copied())
        {
            return Some(request);
        }
        let write = HeldWrite {
            families: touched_cfs.to_vec(),
            checked: request.needs_check(),
            message: RuntimeMsg::ApplySpilledTransaction {
                request_id,
                source: request.source,
                assertions: request.assertions,
                durability_policy: request.durability_policy,
                start_sequence: request.start_sequence,
                conflict_policy: request.conflict_policy,
                response_tx: None,
                caller_span: request.caller,
            },
        };
        self.keep_held_write(request_id, write);
        None
    }

    fn keep_held_write(&mut self, request_id: u64, write: HeldWrite) {
        let waiting = &mut self.pipeline.validation.holds.waiting;
        if waiting.len() < MAX_HELD_WRITES {
            waiting.push(write);
            return;
        }
        self.respond(
            request_id,
            RuntimeResponse::Error {
                request_id,
                error: MidgeError::write_stall(
                    WriteStallReason::QueueFull,
                    "too many writes wait for a commit check of their column family".into(),
                ),
            },
        );
    }

    /// End the holds of a request whose check is not running any more, and
    /// queue the writes that waited for it.
    pub(super) fn release_family_holds(&mut self, request_id: u64) {
        let validation = &mut self.pipeline.validation;
        if validation.callers.contains(&request_id) {
            return;
        }
        let holds = &mut validation.holds;
        let held = holds.holders.len();
        holds.holders.retain(|_, holder| *holder != request_id);
        if holds.holders.len() == held {
            return;
        }
        let (mut released, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut holds.waiting)
            .into_iter()
            .partition(|write| {
                !write
                    .families
                    .iter()
                    .any(|family| holds.holders.contains_key(family))
            });
        holds.waiting = waiting;
        released.sort_by_key(|write| write.checked);
        self.queue_released_writes(released.into_iter().map(|write| write.message));
    }
}
