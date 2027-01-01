//! The caller owns the spill source. A bounded handoff keeps at most the
//! worker's current row and the caller's next row resident. Disconnect is
//! an interrupted transaction, even if the final row reached the worker.
use super::{
    append_completion::{AppendResult, WalAppendCompletion, WalAppendPrefix},
    encoding::TxnBatchRecord,
    traits::WalAppendError,
};
use crate::lease::WriterEffectGroup;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    MidgeError, MidgeResult,
};
use crossbeam::channel::{bounded, Receiver, Sender};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct SpillGroup {
    pub prefix: WalAppendPrefix,
    pub txn_id: u64,
    pub family: u32,
}

pub(crate) struct Chunk {
    rows: [TxnBatchRecord; 1],
    _charge: Option<ResourceReservation>,
}

impl AsRef<[TxnBatchRecord]> for Chunk {
    fn as_ref(&self) -> &[TxnBatchRecord] {
        &self.rows
    }
}

pub(crate) struct Chunks {
    source: Receiver<Option<Chunk>>,
    timeout: Duration,
    // Retain the workspace even if the caller times out while the worker
    // still holds the encoded frame or its last decoded row.
    _workspace: Option<Arc<ResourceReservation>>,
}

impl Iterator for Chunks {
    type Item = MidgeResult<Chunk>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.source.recv_timeout(self.timeout) {
            Ok(chunk) => chunk.map(Ok),
            Err(error) => Some(Err(MidgeError::OutcomeUnknown(format!(
                "spill ended before confirmation: {error}"
            )))),
        }
    }
}

pub struct PendingSpill {
    sender: Sender<Option<Chunk>>,
    response: Receiver<AppendResult>,
    memory: ResourceBudget,
    workspace: Option<Arc<ResourceReservation>>,
    timeout: Duration,
    _root: Option<WriterEffectGroup>,
}

impl PendingSpill {
    pub(crate) fn channel(
        memory: ResourceBudget,
        timeout: Duration,
        root: Option<WriterEffectGroup>,
        workspace: Option<ResourceReservation>,
    ) -> (Self, Chunks, Sender<AppendResult>) {
        let (sender, source) = bounded(0);
        let (reply, response) = bounded(1);
        let workspace = workspace.map(Arc::new);
        (
            Self {
                sender,
                response,
                memory,
                workspace: workspace.clone(),
                timeout,
                _root: root,
            },
            Chunks {
                source,
                timeout,
                _workspace: workspace,
            },
            reply,
        )
    }

    /// # Errors
    /// A failed row transfer leaves the append outcome uncertain.
    pub fn push(&self, row: TxnBatchRecord) -> MidgeResult<()> {
        let bytes = row
            .key
            .len()
            .saturating_add(row.value.as_ref().map_or(0, bytes::Bytes::len))
            .saturating_add(row.range_end.as_ref().map_or(0, bytes::Bytes::len));
        let frame = bytes.saturating_add(128);
        let charge = if let Some(workspace) = &self.workspace {
            if workspace.bytes() < frame.saturating_mul(2) {
                return Err(MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "spill row exceeds admitted workspace".into(),
                ));
            }
            None
        } else {
            Some(
                self.memory
                    .reserve(frame.saturating_mul(3), "WAL spill row")?,
            )
        };
        self.sender
            .send_timeout(
                Some(Chunk {
                    rows: [row],
                    _charge: charge,
                }),
                self.timeout,
            )
            .map_err(|err| MidgeError::OutcomeUnknown(format!("WAL spill transfer failed: {err}")))
    }

    /// # Errors
    /// A failed handoff or unavailable receipt cannot prove an unchanged file.
    pub fn finish(self) -> Result<WalAppendCompletion, WalAppendError> {
        self.sender
            .send_timeout(None, self.timeout)
            .map_err(|err| {
                WalAppendError::unknown(MidgeError::OutcomeUnknown(format!(
                    "WAL spill completion failed: {err}"
                )))
            })?;
        self.response.recv_timeout(self.timeout).map_err(|err| {
            WalAppendError::unknown(MidgeError::OutcomeUnknown(format!(
                "WAL spill receipt unavailable: {err}"
            )))
        })?
    }
}
