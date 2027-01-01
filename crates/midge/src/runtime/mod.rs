//! Runtime - Actor-based background task execution
//!
//! Deterministic actor framework for compaction, flushing and the WAL.
//! All engine state mutations flow through actors via message passing.
//!
//! # Architecture
//!
//! - **`EventLoop`**: Receives messages and dispatches to actors
//! - **State**: Centralized mutable state owned by runtime
//! - **Actors**: Stateless handlers that process messages and return state updates

pub mod actors;
pub(crate) mod ddl;
pub mod durability;
pub mod event_loop;
pub mod frontiers;
pub(crate) mod keyed_group_commit;
pub(crate) mod memory;
pub(crate) mod range_cover;
pub mod read_snapshot;
#[cfg(any(test, feature = "internal-testing"))]
pub(crate) mod recovery_progress_fixture;
pub(crate) mod retry_schedule;
pub mod snapshot_cache;
pub(crate) mod snapshot_pins;
pub(crate) mod sst_read_view;
pub mod state;
pub(crate) mod storage_residue;
pub(crate) mod transaction_spill;
pub(crate) mod wal_transition;
pub(crate) mod wal_transition_boundary;

mod config;
mod handle;
mod lifecycle;
mod pending_commit;
mod protocol;
mod router;
#[path = "runtime.rs"]
mod runtime_worker;
mod startup_gate;
mod startup_observer;
pub(crate) mod write_admission;

pub use event_loop::EventLoop;
pub use read_snapshot::ReadSnapshot;

pub use cntryl_midge_core::types::ConflictPolicy;
pub use state::RuntimeState;

pub use config::RuntimeConfig;
pub(crate) use config::{CloudRuntimePolicy, CloudWalSealPolicy, RuntimeRetryPolicy};
pub use handle::RuntimeHandle;
pub(crate) use handle::{ingest_stall_error, SentCommit};
pub(crate) use lifecycle::{
    RuntimeLifecycle, RuntimeLifecycleState, RuntimeTransactionGuard, WriterFreezeGate,
};
#[cfg(test)]
pub(crate) use pending_commit::post_apply_durability_error;
pub(crate) use pending_commit::{AnswerNotice, CommitObserver, Confirmation, PendingCommit};
pub(crate) use protocol::next_request_id;
#[cfg(test)]
pub use protocol::CompactionPlan;
pub(crate) use protocol::{
    CloudHandoff, LocalCapture, SpilledTransactionSubmission, TransactionSubmission,
    VerificationBarrierAction,
};
pub use protocol::{
    CloudWaitScope, KeyAssertion, RuntimeMsg, RuntimeResponse, TestRuntimeMsg, TransactionOp,
};
pub(crate) use router::ResponseRouter;
pub use runtime_worker::Runtime;
#[cfg(test)]
pub(crate) use runtime_worker::RUNTIME_QUEUE_CAPACITY;
pub(crate) use startup_gate::StartupAdmission;
pub use startup_observer::{StartupEvent, StartupObserver};

#[cfg(test)]
mod cardinality_proof_tests;
#[cfg(all(test, feature = "internal-testing"))]
mod recovery_progress_tests;
#[cfg(test)]
mod storage_boundary_tests;
#[cfg(test)]
mod tests;
