//! Provider-backed leadership and format migration.

#[cfg(test)]
use super::parse_lease_document;
use super::{
    format_lease_document, mutation_precondition_headers, owns_document, provider_read_doc,
    provider_read_doc_with_metadata, provider_read_doc_with_timeout,
    provider_write_doc_with_timeout, spawn_ambiguous_renewal_reconciler, validate_migration_gate,
    Arc, CloudFormatMigrationGate, CloudFormatMigrationPending, CloudMetadataGeneration,
    CloudMetadataGenerationIdentity, CloudMetadataHead, Duration, Instant, LeaderAcquisition,
    LeaderRecord, LeaderStore, LeaseDeadlines, LeaseDocument, LeaseDocumentVersion, LeaseError,
    ObjectMetadata, ProviderLeaderStore, MAX_LEASE_DOCUMENT_BYTES, RENEWAL_WRITE_DEADLINE_MARGIN,
};
use super::{release_expiry, rfc3339};

impl ProviderLeaderStore {
    pub(super) fn read_migration_lease(
        &self,
        holder_id: &str,
        epoch: u64,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> Result<(LeaseDocument, ObjectMetadata), LeaseError> {
        let remaining = deadline
            .remaining()
            .min(self.validity.remaining(epoch)?)
            .min(self.cloud.callback_timeout());
        let (document, metadata) = provider_read_doc_with_metadata(&self.cloud, remaining)?
            .ok_or_else(|| LeaseError::RenewalFailed("cloud lease document disappeared".into()))?;
        if !owns_document(&document, holder_id, &self.owner_token, epoch) {
            return Err(LeaseError::RenewalFailed(
                "cloud lease owner changed during FORMAT migration".into(),
            ));
        }
        if document.is_expired_with_tolerance(self.clock_skew_tolerance(), self.clock.now())? {
            return Err(LeaseError::RenewalFailed(
                "cloud lease expired during FORMAT migration".into(),
            ));
        }
        self.validity.remaining(epoch)?;
        Ok((document, metadata))
    }

    fn write_migration_gate(
        &self,
        expected: &LeaseDocument,
        metadata: &ObjectMetadata,
        replacement: &LeaseDocument,
        holder_id: &str,
        epoch: u64,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> Result<(), LeaseError> {
        let encoded = format_lease_document(replacement);
        if encoded.len() > MAX_LEASE_DOCUMENT_BYTES {
            return Err(LeaseError::Indeterminate(
                "cloud FORMAT migration gate exceeds the 4096-byte lease limit".into(),
            ));
        }
        let headers = mutation_precondition_headers(metadata).ok_or_else(|| {
            LeaseError::Indeterminate(
                "cloud lease migration transition has no conditional token".into(),
            )
        })?;
        self.invalidate_migration_gate();
        let write_timeout = deadline
            .remaining()
            .min(self.validity.remaining(epoch)?)
            .min(self.cloud.callback_timeout());
        if write_timeout.is_zero() {
            return Err(LeaseError::Timeout(
                "cloud lease migration transition has no remaining budget".into(),
            ));
        }
        let write_result =
            provider_write_doc_with_timeout(&self.cloud, replacement, headers, write_timeout);
        if matches!(&write_result, Err(LeaseError::AcquisitionFailed(_))) {
            return write_result;
        }
        let readback_timeout = deadline
            .remaining()
            .min(self.validity.remaining(epoch).unwrap_or(Duration::ZERO))
            .min(self.cloud.callback_timeout());
        let readback = provider_read_doc_with_timeout(&self.cloud, readback_timeout);
        if let Ok(Some(actual)) = &readback {
            let gate_matches = actual.version == replacement.version
                && actual.migration_gate == replacement.migration_gate;
            if gate_matches
                && owns_document(actual, holder_id, &self.owner_token, epoch)
                && actual.committed_metadata == replacement.committed_metadata
            {
                self.validity.remaining(epoch)?;
                self.cache_migration_gate(holder_id, epoch, replacement.migration_gate.clone());
                return Ok(());
            }
        }
        match write_result {
            Ok(()) => Err(LeaseError::Indeterminate(
                "cloud lease migration transition changed before exact owner/gate readback".into(),
            )),
            Err(write_error) => Err(LeaseError::Indeterminate(format!(
                "cloud lease migration transition outcome is unknown (expected prior {:?}, current owner {:?}): {write_error}; readback: {}",
                expected.epoch,
                readback.as_ref().ok().and_then(|value| value.as_ref()).and_then(|doc| doc.epoch),
                readback.err().map_or_else(|| "state did not match".into(), |error| error.to_string())
            ))),
        }
    }

    fn read_format_migration_gate_inner(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<Option<CloudFormatMigrationGate>, LeaseError> {
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
        let (document, _) = self.read_migration_lease(holder_id, epoch, &deadline)?;
        match document.version {
            LeaseDocumentVersion::V4 if document.migration_gate.is_none() => {
                self.cache_migration_gate(holder_id, epoch, None);
                Ok(None)
            }
            LeaseDocumentVersion::V5 => {
                self.cache_migration_gate(holder_id, epoch, document.migration_gate.clone());
                Ok(document.migration_gate)
            }
            _ => Err(LeaseError::Indeterminate(
                "cloud lease protocol does not support FORMAT migration gates".into(),
            )),
        }
    }

    fn install_format_10_pending_inner(
        &self,
        holder_id: &str,
        epoch: u64,
        pending: CloudFormatMigrationPending,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        validate_migration_gate(&CloudFormatMigrationGate::Pending(pending.clone()))?;
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
        let (current, metadata) = self.read_migration_lease(holder_id, epoch, &deadline)?;
        if current.version != LeaseDocumentVersion::V4
            || current.committed_metadata.is_some()
            || current.migration_gate.is_some()
        {
            return Err(LeaseError::RenewalFailed(
                "pending FORMAT migration can only be installed over an ungated v4 lease".into(),
            ));
        }
        let selected = self.migration_selected_generation(holder_id, epoch, &deadline)?;
        let expected_source = selected
            .as_ref()
            .map(CloudMetadataGenerationIdentity::from_generation)
            .ok_or_else(|| {
                LeaseError::Indeterminate(
                    "pending FORMAT migration requires a selected v9 predecessor".into(),
                )
            })?;
        if expected_source != pending.source {
            return Err(LeaseError::AcquisitionFailed(
                "selected cloud metadata is not the exact FORMAT migration predecessor".into(),
            ));
        }
        let replacement = LeaseDocument {
            version: LeaseDocumentVersion::V5,
            migration_gate: Some(CloudFormatMigrationGate::Pending(pending)),
            ..current.clone()
        };
        self.write_migration_gate(
            &current,
            &metadata,
            &replacement,
            holder_id,
            epoch,
            &deadline,
        )?;
        let selected_after = match self.migration_selected_generation(holder_id, epoch, &deadline) {
            Ok(selected) => selected,
            Err(error) => {
                self.invalidate_migration_gate();
                return Err(error);
            }
        };
        if selected_after.as_ref() != selected.as_ref() {
            self.invalidate_migration_gate();
            return Err(LeaseError::Indeterminate(
                "cloud pointer changed while installing the pending FORMAT migration gate".into(),
            ));
        }
        Ok(())
    }

    fn activate_format_10_gate_inner(
        &self,
        holder_id: &str,
        epoch: u64,
        migration_id: &str,
        candidate: &CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
        let (current, metadata) = self.read_migration_lease(holder_id, epoch, &deadline)?;
        let Some(CloudFormatMigrationGate::Pending(pending)) = current.migration_gate.as_ref()
        else {
            return Err(LeaseError::RenewalFailed(
                "FORMAT 10 gate finalization requires a pending lease state".into(),
            ));
        };
        if current.version != LeaseDocumentVersion::V5 || pending.migration_id != migration_id {
            return Err(LeaseError::RenewalFailed(
                "pending FORMAT migration identity changed before finalization".into(),
            ));
        }
        let candidate_identity = CloudMetadataGenerationIdentity::from_generation(candidate);
        if candidate_identity != pending.candidate.generation {
            return Err(LeaseError::AcquisitionFailed(
                "candidate descriptor differs from the exact pending FORMAT migration".into(),
            ));
        }
        let selected = self.migration_selected_generation(holder_id, epoch, &deadline)?;
        if selected.as_ref() != Some(candidate) {
            return Err(LeaseError::AcquisitionFailed(
                "cloud pointer does not select the exact pending FORMAT 10 candidate".into(),
            ));
        }
        let replacement = LeaseDocument {
            migration_gate: Some(CloudFormatMigrationGate::Active { target_format: 10 }),
            ..current.clone()
        };
        self.write_migration_gate(
            &current,
            &metadata,
            &replacement,
            holder_id,
            epoch,
            &deadline,
        )?;
        let selected_after = match self.migration_selected_generation(holder_id, epoch, &deadline) {
            Ok(selected) => selected,
            Err(error) => {
                self.invalidate_migration_gate();
                return Err(error);
            }
        };
        if selected_after.as_ref() != Some(candidate) {
            self.invalidate_migration_gate();
            return Err(LeaseError::Indeterminate(
                "cloud pointer changed while finalizing the FORMAT 10 gate".into(),
            ));
        }
        Ok(())
    }
}

impl LeaderStore for ProviderLeaderStore {
    fn handoff(&self) -> Option<&dyn crate::lease::handoff::HandoffStore> {
        Some(self)
    }

    fn acquire_leadership(&self, holder_id: &str) -> Result<LeaderRecord, LeaseError> {
        self.acquire_leadership_with_minimum_epoch(holder_id, 0)
    }

    fn acquire_leadership_with_minimum_epoch(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
    ) -> Result<LeaderRecord, LeaseError> {
        self.acquire_with_cloud(holder_id, minimum_epoch, &self.cloud, None)
    }

    fn acquire_leadership_with_context(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
        acquisition: &mut LeaderAcquisition<'_>,
    ) -> Result<LeaderRecord, LeaseError> {
        acquisition.check()?;
        let cloud = self.cloud.with_startup_scope(acquisition.scope().clone());
        self.acquire_with_cloud(holder_id, minimum_epoch, &cloud, Some(acquisition))
    }

    fn read_current_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<Option<LeaderRecord>, LeaseError> {
        Ok(
            provider_read_doc_with_timeout(&self.cloud, timeout)?.map(|document| LeaderRecord {
                epoch: document.epoch.unwrap_or(0),
                holder_id: document.holder_id,
                acquired_at: document.acquired_at,
            }),
        )
    }

    fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
        Ok(
            provider_read_doc(&self.cloud)?.map(|document| LeaderRecord {
                epoch: document.epoch.unwrap_or(0),
                holder_id: document.holder_id,
                acquired_at: document.acquired_at,
            }),
        )
    }

    fn read_format_migration_gate(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<Option<CloudFormatMigrationGate>, LeaseError> {
        self.read_format_migration_gate_inner(holder_id, epoch, timeout)
    }

    fn install_format_10_pending(
        &self,
        holder_id: &str,
        epoch: u64,
        pending: CloudFormatMigrationPending,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.install_format_10_pending_inner(holder_id, epoch, pending, timeout)
    }

    fn activate_format_10_gate(
        &self,
        holder_id: &str,
        epoch: u64,
        migration_id: &str,
        candidate: &CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.activate_format_10_gate_inner(holder_id, epoch, migration_id, candidate, timeout)
    }

    fn read_committed_metadata(&self, timeout: Duration) -> Result<CloudMetadataHead, LeaseError> {
        self.read_separate_metadata_head(timeout)
    }

    fn read_committed_metadata_for_writer(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<CloudMetadataHead, LeaseError> {
        self.cached_metadata_head(holder_id, epoch, timeout)
    }

    fn validate_metadata_epoch_with_timeout(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.cached_metadata_head(holder_id, epoch, timeout)
            .map(|_| ())
    }

    fn publish_committed_metadata(
        &self,
        holder_id: &str,
        expected_epoch: u64,
        expected_previous: Option<&CloudMetadataGeneration>,
        generation: CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.publish_separate_metadata(
            holder_id,
            expected_epoch,
            expected_previous,
            generation,
            timeout,
        )
    }

    fn validate_epoch_with_timeout(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        let read_timeout = timeout.min(self.validity.remaining(expected_epoch)?);
        match provider_read_doc_with_timeout(&self.cloud, read_timeout)? {
            Some(document)
                if matches!(document.version, LeaseDocumentVersion::V4 | LeaseDocumentVersion::V5)
                    && owns_document(
                        &document,
                        expected_holder_id,
                        &self.owner_token,
                        expected_epoch,
                    ) =>
            {
                if document.is_expired_with_tolerance(self.clock_skew_tolerance(), self.clock.now())? {
                    return Err(LeaseError::RenewalFailed(
                        "cloud lease expired before epoch validation".to_string(),
                    ));
                }
                self.cache_migration_gate(
                    expected_holder_id,
                    expected_epoch,
                    document.migration_gate.clone(),
                );
                self.validity.remaining(expected_epoch).map(|_| ())
            }
            Some(document) => Err(LeaseError::RenewalFailed(format!(
                "epoch/holder mismatch: expected holder={expected_holder_id} epoch={expected_epoch}, found holder={} epoch={}",
                document.holder_id,
                document.epoch.unwrap_or(0)
            ))),
            None => Err(LeaseError::RenewalFailed(
                "leader record missing".to_string(),
            )),
        }
    }

    fn with_writer_epoch(
        &self,
        _expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
        operation: &mut dyn FnMut(),
    ) -> Result<(), LeaseError> {
        if timeout.is_zero() {
            return Err(LeaseError::Timeout(
                "cloud WAL storage effect deadline exhausted".into(),
            ));
        }

        // Provider-backed leases already hold a conservative monotonic
        // validity window. Checking that local deadline around a local-cache
        // effect avoids a remote lease-object read for every WAL write and
        // fsync. Shared cloud publications still use their conditional CAS.
        self.validity.remaining(expected_epoch)?;
        operation();
        self.validity.remaining(expected_epoch).map(|_| ())
    }

    fn validate_epoch(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
    ) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(
            expected_holder_id,
            expected_epoch,
            self.cloud.callback_timeout(),
        )
    }

    fn renew_leadership(&self, holder_id: &str, expected_epoch: u64) -> Result<(), LeaseError> {
        let renewal_window = self
            .validity
            .remaining(expected_epoch)?
            .checked_sub(RENEWAL_WRITE_DEADLINE_MARGIN)
            .filter(|window| !window.is_zero())
            .ok_or_else(|| {
                LeaseError::RenewalFailed(
                    "insufficient monotonic validity remains for bounded provider renewal"
                        .to_string(),
                )
            })?;
        let deadline = Instant::now().checked_add(renewal_window).ok_or_else(|| {
            LeaseError::Internal("cloud lease renewal deadline is out of range".to_string())
        })?;
        loop {
            // A read may time out without mutating authority. Leave room for
            // the heartbeat retry pause and a fresh read/CAS attempt.
            let read_timeout = (deadline.saturating_duration_since(Instant::now()) / 2)
                .min(self.cloud.callback_timeout())
                .min(self.validity.remaining(expected_epoch)?);
            if read_timeout.is_zero() {
                return Err(LeaseError::RenewalFailed(
                    "cloud lease renewal crossed its bounded provider deadline".to_string(),
                ));
            }
            let (existing, metadata) = provider_read_doc_with_metadata(&self.cloud, read_timeout)?
                .ok_or_else(|| {
                    LeaseError::RenewalFailed("cloud lease document disappeared".to_string())
                })?;
            if !matches!(
                existing.version,
                LeaseDocumentVersion::V4 | LeaseDocumentVersion::V5
            ) || !owns_document(&existing, holder_id, &self.owner_token, expected_epoch)
            {
                return Err(LeaseError::RenewalFailed(format!(
                    "cloud lease ownership changed (holder: {}, epoch: {:?})",
                    existing.holder_id, existing.epoch
                )));
            }
            // A malformed expiry cannot be taken over by another conforming
            // writer; the current locally valid owner may repair it. A valid
            // expiry that has passed is an actual loss of authority.
            match existing.is_expired_with_tolerance(self.clock_skew_tolerance(), self.clock.now())
            {
                Ok(true) => {
                    return Err(LeaseError::RenewalFailed(
                        "cloud lease expired before renewal".to_string(),
                    ));
                }
                Ok(false) | Err(LeaseError::Indeterminate(_)) => {}
                Err(error) => return Err(error),
            }
            let headers = mutation_precondition_headers(&metadata).ok_or_else(|| {
                LeaseError::RenewalFailed(
                    "cloud lease has no token for conditional renewal".to_string(),
                )
            })?;
            let LeaseDeadlines {
                valid_until,
                expires_at,
                ..
            } = self.lease_deadlines()?;
            let document = LeaseDocument {
                expires_at: rfc3339(expires_at),
                ..existing
            };
            let write_timeout = deadline
                .saturating_duration_since(Instant::now())
                .min(self.cloud.callback_timeout());
            if write_timeout.is_zero() {
                return Err(LeaseError::RenewalFailed(
                    "cloud lease renewal crossed its bounded provider deadline".to_string(),
                ));
            }
            match provider_write_doc_with_timeout(&self.cloud, &document, headers, write_timeout) {
                Ok(()) => {
                    // Renewal preserves the gate. An older renewal response
                    // cannot overwrite a concurrently confirmed transition.
                    if let Err(error) = self.validity.advance(expected_epoch, valid_until) {
                        let _ = self.release_leadership(holder_id, expected_epoch);
                        return Err(error);
                    }
                    return Ok(());
                }
                Err(LeaseError::AcquisitionFailed(_)) => {
                    // This PUT was definitely rejected. Retry only after
                    // rereading the same holder, token, epoch and live expiry.
                }
                Err(error) => {
                    if matches!(
                        error,
                        LeaseError::IoError(_)
                            | LeaseError::Indeterminate(_)
                            | LeaseError::Timeout(_)
                    ) {
                        // A delayed PUT may still land. Fence before the
                        // reconciler can conditionally expire its result.
                        self.validity.fence(expected_epoch);
                        spawn_ambiguous_renewal_reconciler(
                            Arc::clone(&self.cloud),
                            document,
                            self.clock_skew_tolerance(),
                            self.clock.clone(),
                        );
                    }
                    return Err(error);
                }
            }
        }
    }

    fn release_leadership(&self, holder_id: &str, expected_epoch: u64) -> Result<(), LeaseError> {
        self.release_leadership_within(holder_id, expected_epoch, self.cloud.callback_timeout())
    }

    fn release_leadership_within(
        &self,
        holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        let deadline = Instant::now()
            .checked_add(timeout.min(self.cloud.callback_timeout()))
            .ok_or_else(|| {
                LeaseError::Internal("cloud lease release deadline is out of range".to_string())
            })?;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(LeaseError::Timeout(
                    "cloud lease release crossed its provider deadline".to_string(),
                ));
            }
            let Some((current, metadata)) =
                provider_read_doc_with_metadata(&self.cloud, remaining)?
            else {
                return Ok(());
            };
            if !matches!(
                current.version,
                LeaseDocumentVersion::V4 | LeaseDocumentVersion::V5
            ) {
                tracing::warn!(%holder_id, "skipping cloud lease release after legacy document replacement");
                return Ok(());
            }
            if !owns_document(&current, holder_id, &self.owner_token, expected_epoch) {
                tracing::warn!(%holder_id, expected_epoch, "skipping stale cloud lease release");
                return Ok(());
            }
            let headers = mutation_precondition_headers(&metadata).ok_or_else(|| {
                LeaseError::IoError("cloud lease release lacks a conditional token".to_string())
            })?;
            let expiry =
                release_expiry(self.clock.now(), self.clock_skew_tolerance()).ok_or_else(|| {
                    LeaseError::Internal("cloud lease release expiry is out of range".into())
                })?;
            let released = LeaseDocument {
                expires_at: rfc3339(expiry),
                ..current
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(LeaseError::Timeout(
                    "cloud lease release crossed its provider deadline".to_string(),
                ));
            }
            match provider_write_doc_with_timeout(&self.cloud, &released, headers, remaining) {
                Ok(()) => {
                    self.invalidate_migration_gate();
                    return Ok(());
                }
                Err(LeaseError::AcquisitionFailed(_)) => {
                    // This PUT was definitely rejected. Re-read the current
                    // epoch and preserve its committed pointer.
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn set_clock_skew_tolerance(&self, tolerance: Duration) -> Result<(), LeaseError> {
        *self.clock_skew_tolerance.lock().map_err(|_| {
            LeaseError::Internal("cloud lease tolerance lock poisoned".to_string())
        })? = tolerance;
        Ok(())
    }

    #[cfg(test)]
    fn read_test_coordination_document(&self) -> Result<Option<String>, LeaseError> {
        provider_read_doc_with_timeout(&self.cloud, self.cloud.callback_timeout())
            .map(|document| document.map(|document| format_lease_document(&document)))
    }

    #[cfg(test)]
    fn write_test_coordination_document(&self, content: &str) -> Result<(), LeaseError> {
        let document = parse_lease_document(content).ok_or_else(|| {
            LeaseError::Internal("test lease coordination document is malformed".into())
        })?;
        provider_write_doc_with_timeout(
            &self.cloud,
            &document,
            Vec::new(),
            self.cloud.callback_timeout(),
        )
    }
}
