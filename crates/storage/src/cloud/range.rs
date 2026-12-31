//! Validation shared by native conditional SST range adapters.

use super::{CloudError, CloudOutcome, CloudResponse};
use crate::{ObjectGeneration, StorageObjectMetadata};

#[derive(Clone, Copy)]
pub(crate) struct VersionHeader {
    pub provider: &'static str,
    header: &'static str,
    parse: fn(String) -> ObjectGeneration,
}

impl VersionHeader {
    #[cfg(any(feature = "cloud-aws", feature = "cloud-oci", test))]
    pub(crate) const S3: Self = Self {
        provider: "S3",
        header: "x-amz-version-id",
        parse: ObjectGeneration::S3,
    };
    #[cfg(feature = "cloud-azure")]
    pub(crate) const AZURE: Self = Self {
        provider: "Azure",
        header: "x-ms-version-id",
        parse: ObjectGeneration::Azure,
    };
    #[cfg(feature = "cloud-gcp")]
    pub(crate) const GCS: Self = Self {
        provider: "GCS",
        header: "x-goog-generation",
        parse: ObjectGeneration::Gcs,
    };

    pub(crate) fn read(self, response: &CloudResponse) -> CloudOutcome<Option<ObjectGeneration>> {
        let mut values = response
            .headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(self.header));
        let Some((_, value)) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() || value.contains(',') {
            return Err(CloudError::Protocol(format!(
                "ambiguous {} version",
                self.provider
            )));
        }
        let value = value.trim();
        // A bucket with versioning suspended can replace its null version.
        if self.header == "x-amz-version-id" && value == "null" {
            return Ok(None);
        }
        let id = (self.parse)(value.to_owned());
        if !id.is_immutable() {
            return Err(CloudError::Protocol(format!(
                "invalid {} version",
                self.provider
            )));
        }
        Ok(Some(id))
    }
}

pub(crate) fn validate_range_response(
    provider: VersionHeader,
    response: &CloudResponse,
    start: u64,
    end: u64,
    expected: &StorageObjectMetadata,
) -> CloudOutcome<()> {
    if response.status != 206 {
        return Err(CloudError::Protocol(format!(
            "SST range requires HTTP 206, received {}",
            response.status
        )));
    }
    let actual = super::executor::validate_get_response_length(response)?;
    if start >= end || end > expected.size || actual != end - start {
        return Err(CloudError::Protocol(
            "SST range body length differs from request".into(),
        ));
    }
    let header = |name: &str| {
        response
            .headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    };
    let content_range = format!("bytes {start}-{}/{}", end - 1, expected.size);
    if header("content-range") != Some(content_range.as_str()) {
        return Err(CloudError::Protocol(
            "SST range Content-Range differs from requested object slice".into(),
        ));
    }
    let actual = StorageObjectMetadata {
        size: expected.size,
        etag: header("etag").unwrap_or_default().to_string(),
        generation: provider.read(response)?,
    };
    if !expected.same_version(&actual) {
        return Err(CloudError::PreconditionFailed(
            "remote SST object version changed".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_reject_ambiguous_version_headers_before_exposing_range_bytes() {
        // Arrange
        let expected = StorageObjectMetadata {
            size: 3,
            etag: "reused".into(),
            generation: Some(ObjectGeneration::S3("a".into())),
        };
        let mut response = CloudResponse {
            status: 206,
            headers: vec![
                ("Content-Range".into(), "bytes 0-2/3".into()),
                ("ETag".into(), "reused".into()),
                ("X-Amz-Version-Id".into(), "a".into()),
            ],
            body: vec![1, 2, 3],
        };

        // Act
        let original = validate_range_response(VersionHeader::S3, &response, 0, 3, &expected);
        response
            .headers
            .push(("x-amz-version-id".into(), "b".into()));
        let conflicting = validate_range_response(VersionHeader::S3, &response, 0, 3, &expected);
        response.headers.pop();
        response.headers[2].1 = "a,b".into();
        let combined = validate_range_response(VersionHeader::S3, &response, 0, 3, &expected);

        // Assert
        assert!(original.is_ok());
        assert!(conflicting.is_err());
        assert!(combined.is_err());
    }

    #[test]
    fn should_reject_wrong_identity_or_range_when_body_has_valid_length() {
        // Arrange
        let expected = StorageObjectMetadata {
            size: 100,
            etag: "v1".into(),
            generation: None,
        };
        let mut response = CloudResponse {
            status: 206,
            headers: vec![
                ("Content-Range".into(), "bytes 10-12/100".into()),
                ("ETag".into(), "v1".into()),
            ],
            body: vec![1, 2, 3],
        };
        // Act
        // Assert
        assert!(validate_range_response(VersionHeader::S3, &response, 10, 13, &expected).is_ok());
        response.status = 200;
        assert!(validate_range_response(VersionHeader::S3, &response, 10, 13, &expected).is_err());
        response.status = 206;
        response.headers[0].1 = "bytes 11-13/100".into();
        assert!(validate_range_response(VersionHeader::S3, &response, 10, 13, &expected).is_err());
        response.headers[0].1 = "bytes 10-12/100".into();
        response.headers[1].1 = "v2".into();
        assert!(validate_range_response(VersionHeader::S3, &response, 10, 13, &expected).is_err());
    }
}
