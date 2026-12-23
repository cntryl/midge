use super::*;
use cntryl_midge_storage::cloud::native_http::{NativeHttpServer, Response};
use cntryl_midge_storage::cloud::CloudRetryPolicy;
use cntryl_midge_storage::config::{AzureBlobConfig, AzureCredentialSource, CloudProviderConfig};
use std::collections::HashMap;

/// An Azure Blob endpoint that stores whole blobs and ignores conditions. It
/// drops every connection while `offline` is set.
fn blob_endpoint(offline: Arc<AtomicBool>) -> NativeHttpServer {
    let mut blobs = HashMap::<String, Vec<u8>>::new();
    NativeHttpServer::start(move |_, request| {
        if offline.load(Ordering::Acquire) {
            return None;
        }
        let key = request.path.split('?').next().unwrap().to_string();
        Some(match request.method.as_str() {
            "PUT" => {
                blobs.insert(key, request.body);
                Response::new(201, Vec::new()).with_etag(1)
            }
            "GET" => blobs.get(&key).map_or_else(
                || Response::new(404, b"<Error><Code>BlobNotFound</Code></Error>".to_vec()),
                |body| Response::new(200, body.clone()).with_etag(1),
            ),
            other => panic!("unexpected lease method {other}"),
        })
    })
}

#[test]
fn should_keep_sas_signature_out_of_lease_error_when_renewal_cannot_connect() {
    // Arrange: a lease held through a SAS token, whose endpoint then goes away.
    let offline = Arc::new(AtomicBool::new(false));
    let server = blob_endpoint(Arc::clone(&offline));
    let provider = CloudProviderConfig::from(
        AzureBlobConfig::new("account", "container")
            .with_endpoint(&server.endpoint)
            .with_credentials(AzureCredentialSource::sas_token(
                "sv=2024-11-04&sp=rcwdl&sig=MADEUPSIGNATURE",
            )),
    );
    let cloud = cntryl_midge_storage::providers::build_cloud_storage_with_timeout(
        &provider,
        "lease",
        Duration::from_secs(5),
    )
    .expect("Azure lease backend");
    cloud.set_retry_policy(CloudRetryPolicy {
        max_retries: 0,
        base_delay: Duration::ZERO,
    });
    let lease = Arc::new(CloudStorageLease::new_provider_backed(
        test_config(),
        temp_cache_path(),
        cloud,
    ));
    let _guard = Arc::clone(&lease).try_acquire().expect("acquire lease");
    offline.store(true, Ordering::Release);

    // Act: the heartbeat logs this error and retries while the lease is valid.
    let error = lease.renew().expect_err("renewal cannot reach the store");

    // Assert
    let text = format!("{error} {error:?}");
    assert!(matches!(error, LeaseError::IoError(_)), "{text}");
    assert!(
        !text.contains("MADEUPSIGNATURE") && !text.contains("sig="),
        "{text}"
    );
    assert!(text.contains("/account/container/lease/"), "{text}");
}
