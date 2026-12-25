//! Admission of concrete typed metadata work before its allocating decode.

use super::{MetadataPublicationLock, SelectedTerminalWitnesses};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::metadata::files;
use cntryl_midge_durability::metadata::intent_persistence::IntentPersistence;
use cntryl_midge_durability::metadata::local_authority::{LocalMetadataAuthority, Stream};
use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(test)]
mod tests;

impl MetadataPublicationLock {
    pub(crate) fn reserve_selected_decode_workspace(
        &self,
        memory: &Arc<ResourceReservation>,
        bodies: &BTreeMap<String, Vec<u8>>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<ResourceReservation>> {
        self.prune_released_cut_receipts();
        let encoded = bodies.values().try_fold(0_usize, |sum, body| {
            sum.checked_add(body.len()).ok_or_else(overflow)
        })?;
        if bodies
            .get(files::FORMAT)
            .is_some_and(|format| format == b"midge-format-version=10\n")
        {
            let stream = LocalMetadataAuthority::read_cloud_stream(bodies, Stream::Manifest)?;
            let manifest = cntryl_midge_durability::metadata::codec::manifest_workspace::decoded_format_10_workspace_bound(
                stream.base,
                stream.segments,
                deadline,
            )?;
            let required = encoded
                .checked_mul(super::RAW_CAPTURE_BYTES_PER_ENCODED_BYTE)
                .and_then(|bytes| bytes.checked_add(manifest.bytes))
                .and_then(|v| v.checked_add(4096))
                .ok_or_else(overflow)?;
            return grow_reservation(
                memory,
                required,
                "selected FORMAT 10 typed decode workspace",
            );
        }
        let snapshot = bodies.get(files::MANIFEST_SNAPSHOT).ok_or_else(|| {
            MidgeError::Corruption("selected metadata lacks manifest snapshot".into())
        })?;
        let journal = bodies.get(files::JOURNAL).map_or(&[][..], Vec::as_slice);
        let manifest =
            cntryl_midge_durability::metadata::codec::manifest_workspace::decoded_workspace_bound(
                snapshot, journal, deadline,
            )?;
        let required = encoded
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(manifest.bytes))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(overflow)?;
        let limit = memory.limit();
        if required > limit {
            return Err(MidgeError::ResourceLimit(format!(
                "selected metadata typed workspace requires {required} bytes beyond its configured maintenance pool of {limit} bytes"
            )));
        }
        if required <= memory.bytes() {
            return Ok(None);
        }
        memory
            .reserve_related(
                required - memory.bytes(),
                "selected metadata typed decode workspace",
            )
            .map(Some)
    }

    pub(super) fn ensure_capture_workspace(
        &self,
        memory: &mut Arc<ResourceReservation>,
        bodies: &BTreeMap<String, Vec<u8>>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if bodies
            .get(files::FORMAT)
            .is_some_and(|format| format == b"midge-format-version=10\n")
        {
            let encoded = bodies.values().try_fold(0_usize, |sum, body| {
                sum.checked_add(body.len()).ok_or_else(overflow)
            })?;
            let manifest_stream =
                LocalMetadataAuthority::read_cloud_stream(bodies, Stream::Manifest)?;
            let manifest = cntryl_midge_durability::metadata::codec::manifest_workspace::decoded_format_10_workspace_bound(
                manifest_stream.base,
                manifest_stream.segments,
                deadline,
            )?;
            let intent_stream = LocalMetadataAuthority::read_cloud_stream(bodies, Stream::Intent)?;
            let intents = IntentPersistence::decoded_format_10_workspace_bound(
                intent_stream.base,
                intent_stream
                    .segments
                    .into_iter()
                    .map(|(_, _, payload)| payload),
                deadline,
            )?;
            let compact =
                SelectedTerminalWitnesses::allocation_bytes(memory, intents.publication_entries)?;
            let required = required_private_workspace(encoded, &manifest, &intents)?
                .checked_add(compact)
                .ok_or_else(overflow)?;
            let limit = self
                .capture_memory
                .get()
                .expect("capture pool admitted source")
                .limit();
            if required > limit {
                return Err(MidgeError::ResourceLimit(format!(
                    "FORMAT 10 metadata typed workspace requires {required} bytes beyond its configured maintenance pool of {limit} bytes"
                )));
            }
            if required > memory.bytes() {
                Arc::get_mut(memory)
                    .ok_or_else(|| {
                        MidgeError::Internal(
                            "metadata preflight workspace was already shared".into(),
                        )
                    })?
                    .resize(
                        required,
                        "typed FORMAT 10 metadata decode and publication workspace",
                    )?;
            }
            self.warn_near_capacity(encoded, memory.bytes(), limit);
            return Ok(());
        }
        let snapshot = bodies
            .get(files::MANIFEST_SNAPSHOT)
            .ok_or_else(|| MidgeError::Corruption("metadata cut lacks manifest snapshot".into()))?;
        let journal = bodies.get(files::JOURNAL).map_or(&[][..], Vec::as_slice);
        let intents = bodies.get(files::INTENT_LOG).map_or(&[][..], Vec::as_slice);
        let manifest =
            cntryl_midge_durability::metadata::codec::manifest_workspace::decoded_workspace_bound(
                snapshot, journal, deadline,
            )?;
        let intents = IntentPersistence::decoded_workspace_bound(intents, deadline)?;
        let encoded = bodies.values().try_fold(0_usize, |sum, body| {
            sum.checked_add(body.len()).ok_or_else(overflow)
        })?;
        let compact =
            SelectedTerminalWitnesses::allocation_bytes(memory, intents.publication_entries)?;
        let typed = required_private_workspace(encoded, &manifest, &intents)?
            .checked_add(compact)
            .ok_or_else(overflow)?;
        let limit = self
            .capture_memory
            .get()
            .expect("capture pool admitted source")
            .limit();
        if typed > limit {
            return Err(MidgeError::ResourceLimit(format!(
                "metadata typed workspace requires {typed} bytes beyond its configured maintenance pool of {limit} bytes (encoded={encoded}, manifest={}, authority={}, intent={}, entries={}, publications={})",
                manifest.bytes, manifest.authority, intents.bytes, intents.entries, intents.publication_entries
            )));
        }
        if typed > memory.bytes() {
            Arc::get_mut(memory)
                .ok_or_else(|| {
                    MidgeError::Internal("metadata preflight workspace was already shared".into())
                })?
                .resize(typed, "typed metadata decode and publication workspace")?;
        }
        self.warn_near_capacity(encoded, memory.bytes(), limit);
        Ok(())
    }

    /// A publication that needs more than the whole pool is refused, and then
    /// nothing can make the metadata smaller: flushes and compactions publish
    /// too. Warn while the metadata can still double (#1356). One warning
    /// covers the time until the need falls below half of the pool again.
    fn warn_near_capacity(&self, encoded: usize, required: usize, limit: usize) {
        let near = required > limit / 2;
        let warned = self
            .near_capacity
            .swap(near, std::sync::atomic::Ordering::Relaxed);
        if near && !warned {
            tracing::warn!(
                encoded_bytes = encoded,
                required_bytes = required,
                pool_bytes = limit,
                "metadata publication needs more than half of its memory pool and fails when it needs all of it; raise the memory budget or use larger SSTs"
            );
        }
    }
}

fn grow_reservation(
    memory: &Arc<ResourceReservation>,
    required: usize,
    purpose: &'static str,
) -> MidgeResult<Option<ResourceReservation>> {
    let limit = memory.limit();
    if required > limit {
        return Err(MidgeError::ResourceLimit(format!(
            "{purpose} requires {required} bytes beyond its configured maintenance pool of {limit} bytes"
        )));
    }
    if required <= memory.bytes() {
        return Ok(None);
    }
    memory
        .reserve_related(required - memory.bytes(), purpose)
        .map(Some)
}

fn required_private_workspace(
    encoded: usize,
    manifest: &cntryl_midge_durability::metadata::codec::manifest_workspace::ManifestDecodeWorkspace,
    intents: &cntryl_midge_durability::metadata::intent_persistence::IntentDecodeWorkspace,
) -> MidgeResult<usize> {
    // The immutable cut and the local body map coexist with manifest replay.
    // The other raw-copy allowance is already covered by admission and only
    // becomes a separate publication copy later. Typed expansion is measured.
    let manifest_peak = encoded
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(manifest.bytes))
        .ok_or_else(overflow)?;
    // Decoding and normalization are separate phases. The append Vec has
    // already dropped when normalization owns the retained state and encodes
    // one publication at a time; legacy entries create no publication guards.
    let guards = intents
        .publication_entries
        .checked_mul(384)
        .ok_or_else(overflow)?;
    let intent_decode_peak = encoded
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(manifest.authority))
        .and_then(|bytes| bytes.checked_add(intents.bytes))
        .ok_or_else(overflow)?;
    let normalization_peak = encoded
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(manifest.authority))
        .and_then(|bytes| bytes.checked_add(intents.retained_state_bytes))
        .and_then(|bytes| bytes.checked_add(intents.max_single_normalization_scratch))
        .and_then(|bytes| bytes.checked_add(guards))
        .ok_or_else(overflow)?;
    // The captured FS body, local body map, change bytes, immutable encoded
    // frame and provider request copy can coexist. Candidate and staged/cache
    // authority clones are charged separately below.
    let publication_peak = encoded
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(manifest.authority.checked_mul(4)?))
        .and_then(|bytes| bytes.checked_add(guards))
        .ok_or_else(overflow)?;
    manifest_peak
        .max(intent_decode_peak)
        .max(normalization_peak)
        .max(publication_peak)
        .checked_add(4096)
        .ok_or_else(overflow)
}

fn overflow() -> MidgeError {
    MidgeError::ResourceLimit("typed metadata workspace overflow".into())
}
