//! Directed changes of writer ownership and their compare-and-swap mailbox.

use super::{LeaderRecord, LeaseError};
use std::time::Duration;

pub(crate) const RECORD_KEY: &str = ".midge_writer_handoff.v1";

/// Witness for the exact mailbox version read by a protocol participant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Revision {
    Local(Vec<u8>),
    Cloud(Vec<(String, String)>),
}

pub struct MailboxEntry {
    pub body: Vec<u8>,
    pub revision: Revision,
}

/// Capabilities provided by writable, shared stores. Mailbox writes compare
/// the complete preceding record. Every attempt has a fresh instance UUID.
pub trait HandoffStore: Send + Sync {
    fn read(&self, timeout: Duration) -> Result<Option<MailboxEntry>, LeaseError>;
    fn replace(
        &self,
        expected: Option<&Revision>,
        next: &[u8],
        timeout: Duration,
    ) -> Result<bool, LeaseError>;
    fn assign(
        &self,
        holder: &str,
        epoch: u64,
        successor: &str,
        timeout: Duration,
        submitting: &mut dyn FnMut() -> Result<(), LeaseError>,
    ) -> Result<(), LeaseError>;
    fn accept(
        &self,
        holder: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<LeaderRecord, LeaseError>;
}

#[must_use]
pub fn writer_generation(holder: &str) -> Option<u64> {
    writer_identity(holder).map(|(generation, _)| generation)
}

#[must_use]
pub(crate) fn writer_identity(holder: &str) -> Option<(u64, [u8; 16])> {
    let (generation, instance) = holder.strip_prefix("midge-handoff-v1/")?.split_once('/')?;
    Some((
        generation.parse().ok()?,
        *uuid::Uuid::parse_str(instance).ok()?.as_bytes(),
    ))
}

pub(super) fn validate_assignment(holder: &str, successor: &str) -> Result<(), LeaseError> {
    match (writer_generation(holder), writer_generation(successor)) {
        (Some(old), Some(new)) if new > old => Ok(()),
        _ => Err(LeaseError::AcquisitionFailed(
            "directed transfer requires a higher deployment generation".into(),
        )),
    }
}

pub(super) fn validate_generation(previous: &str, next: &str) -> Result<(), LeaseError> {
    if let (Some(previous), Some(next)) = (writer_generation(previous), writer_generation(next)) {
        if next < previous {
            return Err(LeaseError::AcquisitionFailed(
                "stale deployment generation".into(),
            ));
        }
    }
    Ok(())
}
