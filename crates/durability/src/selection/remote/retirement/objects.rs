//! Last check before conditional deletion. A provider generation is never
//! inferred from a listing or replaced by a fresh HEAD of the same name.
use crate::selection::{invalid, Fingerprint};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult};
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use sha2::{Digest, Sha256};

const WINDOW: u64 = 64 * 1024;

pub(in crate::selection::remote) fn verify_and_delete(
    io: &BlockingCloud<'_>,
    key: &str,
    metadata: &ObjectMetadata,
    digest: Fingerprint,
    memory: &ResourceBudget,
) -> MidgeResult<()> {
    if metadata.size == 0 || io.range_identity(key)?.as_ref() != Some(metadata) {
        return Err(invalid("changed generation before cloud retirement"));
    }
    let capacity = usize::try_from(metadata.size.min(WINDOW))
        .map_err(|_| invalid("retired object read window"))?;
    let _window = memory.reserve(capacity, "retired object digest")?;
    let mut hash = Sha256::new();
    let mut offset = 0;
    while offset < metadata.size {
        let end = offset.saturating_add(WINDOW).min(metadata.size);
        let part = io
            .get_identity_slice(key, offset..end, metadata.clone())?
            .ok_or_else(|| invalid("missing retired object"))?;
        if part.len() as u64 != end - offset {
            return Err(invalid("short retired object range"));
        }
        hash.update(&part);
        offset = end;
    }
    if Fingerprint::from(hash.finalize()) != digest {
        return Err(invalid("retired object digest changed"));
    }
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
    io.delete_matching(key, metadata.clone())
}
