use super::{
    mutation_precondition_headers, provider_read_doc_with_metadata,
    provider_read_event_with_timeout, provider_write_doc_with_timeout, CloudError, CloudEvent,
    CloudOutcome, Duration, Instant, LeaderRecord, LeaseDocument, LeaseError, ObjectMetadata,
    ProviderLeaderStore,
};
use crate::lease::handoff::{HandoffStore, MailboxEntry, Revision, RECORD_KEY};
use cntryl_midge_core::common::time::calendar::rfc3339;

impl ProviderLeaderStore {
    fn read_mailbox(
        &self,
        timeout: Duration,
    ) -> Result<Option<(Vec<u8>, ObjectMetadata)>, LeaseError> {
        match provider_read_event_with_timeout(timeout, |budget, response| {
            self.cloud
                .submit_get_with_metadata_within(RECORD_KEY, budget, response);
        }) {
            Ok(CloudEvent::GetWithMetadata {
                result: CloudOutcome::Ok(value),
                ..
            }) => Ok(Some(value)),
            Ok(CloudEvent::GetWithMetadata {
                result: CloudOutcome::Err(error),
                ..
            }) if error.is_not_found() => Ok(None),
            other => Err(LeaseError::IoError(format!(
                "handoff mailbox read: {other:?}"
            ))),
        }
    }
}

impl HandoffStore for ProviderLeaderStore {
    fn read(&self, timeout: Duration) -> Result<Option<MailboxEntry>, LeaseError> {
        self.read_mailbox(timeout)?
            .map(|(body, metadata)| {
                let token = mutation_precondition_headers(&metadata).ok_or_else(|| {
                    LeaseError::Indeterminate("missing handoff mailbox CAS token".into())
                })?;
                Ok(MailboxEntry {
                    body,
                    revision: Revision::Cloud(token),
                })
            })
            .transpose()
    }

    fn replace(
        &self,
        expected: Option<&Revision>,
        next: &[u8],
        timeout: Duration,
    ) -> Result<bool, LeaseError> {
        let mut headers = match expected {
            None => vec![("If-None-Match".into(), "*".into())],
            Some(Revision::Cloud(token)) => token.clone(),
            Some(Revision::Local(_)) => {
                return Err(LeaseError::Internal("invalid mailbox revision".into()))
            }
        };
        match provider_read_event_with_timeout(timeout, |budget, response| {
            cntryl_midge_storage::cloud::set_request_timeout_header(&mut headers, budget);
            self.cloud
                .submit_put(RECORD_KEY, next.to_vec(), headers, response);
        }) {
            Ok(CloudEvent::Put {
                result: CloudOutcome::Ok(()),
                ..
            }) => Ok(true),
            Ok(CloudEvent::Put {
                result:
                    CloudOutcome::Err(
                        CloudError::PreconditionFailed(_) | CloudError::ConditionalConflict(_),
                    ),
                ..
            }) => Ok(false),
            other => Err(LeaseError::Indeterminate(format!(
                "handoff mailbox update: {other:?}"
            ))),
        }
    }

    fn assign(
        &self,
        holder: &str,
        epoch: u64,
        successor: &str,
        timeout: Duration,
        submitting: &mut dyn FnMut() -> Result<(), LeaseError>,
    ) -> Result<(), LeaseError> {
        crate::lease::handoff::validate_assignment(holder, successor)?;
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
        loop {
            let (current, metadata) = self.read_migration_lease(holder, epoch, &deadline)?;
            let times = self.lease_deadlines()?;
            let replacement = LeaseDocument {
                holder_id: successor.into(),
                owner_token: Some(successor.into()), // The named candidate claims this reservation exactly once.
                epoch: Some(epoch.checked_add(1).ok_or(LeaseError::EpochExhausted)?),
                acquired_at: rfc3339(times.now),
                expires_at: rfc3339(times.expires_at),
                ..current
            };
            let headers = mutation_precondition_headers(&metadata)
                .ok_or_else(|| LeaseError::Indeterminate("lease CAS token missing".into()))?;
            submitting()?;
            match provider_write_doc_with_timeout(
                &self.cloud,
                &replacement,
                headers,
                deadline.remaining().min(self.validity.remaining(epoch)?),
            ) {
                Err(LeaseError::AcquisitionFailed(_)) if !deadline.remaining().is_zero() => {}
                result => return result,
            }
        }
    }

    fn accept(
        &self,
        holder: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<LeaderRecord, LeaseError> {
        let deadline =
            cntryl_midge_core::common::OperationDeadline::from_start(Instant::now(), timeout);
        let scope = cntryl_midge_core::common::DeadlineScope::new(deadline);
        let cloud = self.cloud.with_startup_scope(scope.clone());
        let (current, metadata) = provider_read_doc_with_metadata(&cloud, deadline.remaining())?
            .filter(|(r, _)| {
                r.holder_id == holder
                    && r.epoch == Some(epoch)
                    && r.owner_token.as_deref() == Some(holder)
            })
            .ok_or_else(|| {
                LeaseError::AcquisitionFailed("named cloud lease reservation changed".into())
            })?;
        if current.is_expired_with_tolerance(self.clock_skew_tolerance(), self.clock.now())? {
            return Err(LeaseError::AcquisitionFailed(
                "cloud lease reservation expired".into(),
            ));
        }
        let times = self.lease_deadlines()?;
        let claimed = LeaseDocument {
            owner_token: Some(self.owner_token.clone()),
            expires_at: rfc3339(times.expires_at),
            ..current
        };
        let headers = mutation_precondition_headers(&metadata)
            .ok_or_else(|| LeaseError::Indeterminate("lease CAS token missing".into()))?;
        provider_write_doc_with_timeout(&cloud, &claimed, headers, deadline.remaining())?;
        self.finish_acquisition(&cloud, &claimed, epoch, times.valid_until, Some(&scope))?;
        Ok(LeaderRecord {
            epoch,
            holder_id: holder.into(),
            acquired_at: claimed.acquired_at,
        })
    }
}
