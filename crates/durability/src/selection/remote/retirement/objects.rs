//! Last check before conditional deletion. A provider generation is never
//! inferred from a listing or replaced by a fresh HEAD of the same name.
use super::{Candidate, Expected};
use crate::selection::{invalid, Fingerprint};
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    MidgeError, MidgeResult,
};
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const WINDOW_MAX: usize = 1024 * 1024;
const WINDOW_MIN: usize = 16 * 1024;
// Allow for the provider and reader copies, as for cloud WAL read windows.
const READ_COPIES: usize = 4;

pub(super) fn window_budget(edits: &ResourceBudget) -> ResourceBudget {
    // Keep most of the shared edit pool available for foreground publication.
    // A small pool can still provide one former 64 KiB charge for reclamation.
    edits.child((edits.limit() / 8).max(WINDOW_MIN * READ_COPIES))
}

pub(super) fn window_size(memory: &ResourceBudget, workers: usize) -> usize {
    (memory.limit() / READ_COPIES / workers).clamp(WINDOW_MIN, WINDOW_MAX)
}

#[derive(Default)]
pub(super) struct Verification {
    offset: u64,
    hash: Sha256,
}

pub(super) fn verify_and_delete(
    io: &BlockingCloud<'_>,
    candidate: &mut Candidate,
    memory: &ResourceBudget,
    mut window: usize,
    is_live: impl Fn() -> bool,
) -> MidgeResult<()> {
    let Candidate {
        key,
        expected,
        digest,
        verification,
        ..
    } = candidate;
    check_live(&is_live)?;
    let metadata = &observe(io, key, expected)?;
    while verification.offset < metadata.size {
        check_live(&is_live)?;
        let remaining = usize::try_from(metadata.size - verification.offset).unwrap_or(usize::MAX);
        window = window.min(remaining);
        let charge = reserve_window(memory, &mut window)?;
        // A timed-out provider request can still hold buffers. Retain its
        // charge in the callback, separately from the next request's charge.
        let read = io.clone().with_reservation(Arc::new(charge));
        let end = verification.offset + window as u64;
        let part = read
            .get_identity_slice(key, verification.offset..end, metadata.clone())?
            .ok_or_else(|| invalid("missing retired object"))?;
        if part.len() != window {
            return Err(invalid("short retired object range"));
        }
        verification.hash.update(&part);
        verification.offset = end;
    }
    if Fingerprint::from(verification.hash.clone().finalize()) != *digest {
        return Err(invalid("retired object digest changed"));
    }
    delete_verified(io, key, metadata, &is_live)
}

/// The object must still be the exact one retired. A recorded identity is
/// observed once, and later attempts require that observation.
fn observe(
    io: &BlockingCloud<'_>,
    key: &str,
    expected: &mut Expected,
) -> MidgeResult<ObjectMetadata> {
    let head = io.range_identity(key)?.filter(|head| match expected {
        Expected::Observed(metadata) => head == metadata,
        Expected::Recorded(reference) => {
            head.size == reference.length
                && crate::selection::objects::version(head).ok() == reference.version
        }
    });
    match head {
        Some(head) if head.size > 0 => {
            *expected = Expected::Observed(head.clone());
            Ok(head)
        }
        _ => Err(invalid("changed generation before cloud retirement")),
    }
}

fn reserve_window(memory: &ResourceBudget, bytes: &mut usize) -> MidgeResult<ResourceReservation> {
    loop {
        match memory.reserve(*bytes * READ_COPIES, "retired object digest") {
            Err(MidgeError::ResourceLimit(_)) if *bytes > WINDOW_MIN => {
                *bytes = (*bytes / 2).max(WINDOW_MIN);
            }
            result => return result,
        }
    }
}

fn check_live(is_live: &impl Fn() -> bool) -> MidgeResult<()> {
    if is_live() {
        Ok(())
    } else {
        Err(MidgeError::Timeout("cloud retirement pass ended".into()))
    }
}

fn delete_verified(
    io: &BlockingCloud<'_>,
    key: &str,
    metadata: &ObjectMetadata,
    is_live: &impl Fn() -> bool,
) -> MidgeResult<()> {
    if key.starts_with("sst/") {
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::before_retired_table_delete");
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::inject_fail_sst_delete",
            |_| Err(cntryl_midge_core::common::MidgeError::Io(
                std::io::Error::other("retired table deletion unavailable")
            ))
        );
    } else if key.starts_with(cntryl_midge_core::CloudObjectLayout::MANIFEST_PREFIX) {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::before_metadata_retention_delete"
        );
    }
    // Every retired key holds a random ID, a digest of a unique root or a WAL
    // segment ID that is never reused, so no later root can select it again.
    check_live(is_live)?;
    io.delete_matching(key, metadata.clone())
}
