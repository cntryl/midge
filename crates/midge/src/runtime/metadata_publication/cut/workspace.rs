//! Admission of concrete typed metadata work before its allocating decode.

use super::{MetadataPublicationLock, SelectedTerminalWitnesses};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::metadata::files;
use cntryl_midge_durability::metadata::intent_persistence::IntentPersistence;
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
            // FORMAT 10 replays the HEAD-selected full stream snapshots. The
            // v9 journal shape estimator does not describe those JSON bodies;
            // reserve a conservative multiple of every validated selected
            // byte before stream decoding.
            let required = encoded
                .checked_mul(16)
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
            let required = encoded
                .checked_mul(32)
                .and_then(|v| v.checked_add(4096))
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
                        "FORMAT 10 stream decode and publication workspace",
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
    // Raw control copies and journal payload reads coexist with manifest
    // replay. Their typed enum/collection expansion is measured separately.
    let manifest_peak = encoded
        .checked_mul(4)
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
        .checked_mul(3)
        .and_then(|bytes| bytes.checked_add(manifest.authority))
        .and_then(|bytes| bytes.checked_add(intents.bytes))
        .ok_or_else(overflow)?;
    let normalization_peak = encoded
        .checked_mul(3)
        .and_then(|bytes| bytes.checked_add(manifest.authority))
        .and_then(|bytes| bytes.checked_add(intents.retained_state_bytes))
        .and_then(|bytes| bytes.checked_add(intents.max_single_normalization_scratch))
        .and_then(|bytes| bytes.checked_add(guards))
        .ok_or_else(overflow)?;
    // Capture, candidate, staged/cache authority clones and the immutable
    // frame serializer may coexist during physical publication.
    let publication_peak = encoded
        .checked_mul(6)
        .and_then(|bytes| bytes.checked_add(manifest.authority.checked_mul(6)?))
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
