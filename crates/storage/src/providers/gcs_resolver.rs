use std::sync::Arc;

use super::{CloudProviderConfig, GcsApiStyle, GcsCredentialSource};
use crate::cloud::CloudBackend;
use cntryl_midge_core::{MidgeError, MidgeResult};

pub(super) fn try_resolve_with_workers(
    provider: &CloudProviderConfig,
    workers: usize,
) -> MidgeResult<Option<Arc<dyn CloudBackend>>> {
    let CloudProviderConfig::Gcs(_) = provider else {
        return Ok(None);
    };

    Ok(Some(resolve_gcs(provider, workers)?))
}

fn resolve_gcs(
    provider: &CloudProviderConfig,
    workers: usize,
) -> MidgeResult<Arc<dyn CloudBackend>> {
    let CloudProviderConfig::Gcs(config) = provider else {
        return Err(MidgeError::InvalidArgument(
            "expected a GCS provider".to_string(),
        ));
    };

    let provider = match &config.credential {
        GcsCredentialSource::BearerToken { token } => {
            super::gcs::GcsProvider::with_bearer_token_workers(
                config.bucket.clone(),
                config.project_id.clone(),
                token.clone(),
                config.endpoint.clone(),
                workers,
            )?
        }
        GcsCredentialSource::HmacKey { access_id, secret } => match config.api_style() {
            GcsApiStyle::Xml => super::gcs::GcsProvider::with_hmac_key_xml_workers(
                config.bucket.clone(),
                config.project_id.clone(),
                access_id.clone(),
                secret.clone(),
                config.endpoint.clone(),
                workers,
            )?,
            GcsApiStyle::Json => {
                return Err(MidgeError::InvalidArgument(
                    "GCS HMAC credentials currently require XML API mode".to_string(),
                ))
            }
        },
        GcsCredentialSource::ApplicationDefault
        | GcsCredentialSource::ServiceAccountJsonFile { .. }
        | GcsCredentialSource::AuthorizedUserJsonFile { .. }
        | GcsCredentialSource::MetadataServer => {
            if config.api_style() == GcsApiStyle::Xml {
                return Err(MidgeError::InvalidArgument(
                    "GCS ADC/bearer credentials require JSON API mode".to_string(),
                ));
            }
            super::gcs::GcsProvider::with_bearer_credential_workers(
                config.bucket.clone(),
                config.project_id.clone(),
                &config.credential,
                config.endpoint.clone(),
                workers,
            )?
        }
    };

    Ok(provider.backend())
}
