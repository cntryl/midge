//! Callback-based cloud storage abstractions.
//!
//! Aligns with the actor runtime model: synchronous submission + async completion.
//! - Operation capabilities define reads, writes, deletes, listings and metadata lookups.
//! - Backends send results via `CloudCallback` channels (no futures in the engine).
//! - `CloudStorage` is a namespace-aware dispatcher that shields the rest of the engine.
//! - `MockCloudBackend` keeps deterministic testing without async runtimes.
//!
//! ## Architecture
//!
//! ```text
//! CloudStorage (namespace-aware dispatcher)
//!     ↓
//! Focused cloud operation capabilities (composed by CloudBackend)
//!     ↓
//! [Real backends via CloudExecutor]  [MockCloudBackend for testing]
//! ```
//!
//! ## Async Model
//!
//! - `submit_*()` methods return immediately (non-blocking)
//! - Results are sent back via `CloudCallback` channels (`mpsc::Sender<CloudEvent>`)
//! - Events are received asynchronously but callback processing is synchronous
//! - No futures in the engine: all async work happens in `CloudExecutor` embedded tokio runtime

mod blocking;
mod config;
mod list_page;
pub(crate) mod redact;
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub use list_page::MAX_LIST_PAGE_BYTES;
pub use list_page::{
    CloudListPage, CloudListPageCallback, CloudListPageRequest, MAX_LIST_PAGE_KEYS,
};
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) mod multipart;
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) mod range;
#[cfg(any(test, feature = "internal-testing"))]
pub mod test_support;
#[cfg(all(any(test, feature = "internal-testing"), feature = "cloud-all"))]
pub use test_support::native_http;
#[cfg(any(test, feature = "internal-testing"))]
pub use test_support::UnsupportedCloudBackend;
#[cfg(any(test, feature = "internal-testing"))]
pub use test_support::{forward_cloud_backend, unsupported_cloud_backend};
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub mod executor;
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
mod list_budget;

pub use blocking::BlockingCloud;
pub use config::CloudWritePolicyConfig;
pub use config::{CloudRetryPolicy, CloudWritePolicy, WalUploadRetryPolicy};

use super::{StorageBackend, StorageCallback, StorageEvent, StorageObjectMetadata, StorageOutcome};
#[cfg(test)]
use cntryl_midge_core::MidgeError;
use std::sync::Arc;

pub const REQUEST_TIMEOUT_HEADER: &str = "x-midge-internal-request-timeout-ms";

pub fn parse_request_timeout(value: &str) -> Result<std::time::Duration, String> {
    value
        .parse::<u64>()
        .map(std::time::Duration::from_millis)
        .map_err(|error| format!("invalid internal request timeout: {error}"))
}

/// Bound the provider request by the same budget the storage adapter waits
/// on, replacing any timeout the caller already supplied. Without it the
/// provider falls back to the executor default and a mutation can commit
/// remotely after the caller has already reported a timeout.
pub fn set_request_timeout_header(
    headers: &mut Vec<(String, String)>,
    timeout: std::time::Duration,
) {
    headers.retain(|(name, _)| !name.eq_ignore_ascii_case(REQUEST_TIMEOUT_HEADER));
    headers.push((
        REQUEST_TIMEOUT_HEADER.into(),
        timeout
            .as_millis()
            .saturating_add(u128::from(
                !timeout.subsec_nanos().is_multiple_of(1_000_000),
            ))
            .max(1)
            .to_string(),
    ));
}

/// Request workers a provider backend starts unless told otherwise. It lives here
/// because backend construction exists with `cloud-common` alone, without the
/// executor that only provider features compile.
#[cfg(feature = "cloud-common")]
pub(crate) const DEFAULT_EXECUTOR_WORKERS: usize = 4;

/// Wire headers plus the provider request timeout split out of them.
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) type SplitRequestHeaders = (Vec<(String, String)>, Option<std::time::Duration>);

/// Split the internal timeout pseudo-header from the headers a provider
/// sends on the wire.
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) fn split_request_timeout_header(
    headers: Vec<(String, String)>,
) -> Result<SplitRequestHeaders, String> {
    let mut timeout = None;
    let mut wire_headers = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        if name.eq_ignore_ascii_case(REQUEST_TIMEOUT_HEADER) {
            timeout = Some(parse_request_timeout(&value)?);
        } else {
            wire_headers.push((name, value));
        }
    }
    Ok((wire_headers, timeout))
}

#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub use executor::{CloudExecutor, CloudRequest, CloudResponse, CloudSigner};
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) use list_budget::CloudListBudget;

mod error;
pub use error::contextualize_operation_error;
pub use error::{CloudError, CloudOutcome};

mod event;
pub use event::object_match_precondition_headers;
pub use event::{CloudCallback, CloudEvent, ObjectMetadata};

mod backend;
#[cfg(any(
    feature = "cloud-aws",
    feature = "cloud-azure",
    feature = "cloud-gcp",
    feature = "cloud-oci"
))]
pub(crate) use backend::reject_exhausted_receipt;
pub use backend::{
    CloudBackend, CloudDeleteCapability, CloudHeadCapability, CloudListCapability,
    CloudReadCapability, CloudReadOptions, CloudRequestOptions, CloudWriteCapability,
};

#[cfg(any(test, feature = "internal-testing"))]
mod mock;
#[cfg(any(test, feature = "internal-testing"))]
pub use mock::MockCloudBackend;

mod dispatcher;
mod object_store_backend;
pub use dispatcher::CloudStorage;

mod proof;
#[cfg(test)]
pub(crate) use proof::blocking_cloud_object_proof;
#[cfg(test)]
pub(crate) use proof::validate_object_proof;
pub use proof::{blocking_cloud_object_proof_within, CloudObjectProof};

pub(crate) fn is_not_found_error(error: &CloudError) -> bool {
    error.is_not_found()
}

mod adapter;
use adapter::{cloud_to_storage_outcome, storage_error_from_cloud};

mod admitted;

#[cfg(test)]
mod retained_tests;

#[cfg(test)]
mod tests;
