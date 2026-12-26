//! Canonical cloud manifest version names shared by authority and recovery.

use cntryl_midge_core::common::{MidgeError, MidgeResult};

pub const CHAIN_FILE_NAME: &str = "manifest-chain";
pub const MAX_CHAIN_OBJECTS: usize = 16;
pub const MAX_CHAIN_BYTES: u64 = 64 * 1024 * 1024;

pub fn validate_key(key: &str, ordinal: u64) -> MidgeResult<()> {
    let prefix = format!("manifest/{ordinal:020}/");
    let operation = key
        .strip_prefix(&prefix)
        .ok_or_else(|| MidgeError::Corruption("invalid cloud manifest version key".into()))?;
    if !uuid::Uuid::parse_str(operation).is_ok_and(|id| id.to_string() == operation) {
        return Err(MidgeError::Corruption(
            "invalid cloud manifest operation identity".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_key;
    use cntryl_midge_core::common::MidgeError;

    const ORDINAL: u64 = 41;
    const UUID: &str = "f47ac10b-58cc-4372-a567-0e02b2c3d479";
    const CANONICAL_KEY: &str =
        "manifest/00000000000000000041/f47ac10b-58cc-4372-a567-0e02b2c3d479";

    #[test]
    fn should_accept_canonical_key_for_matching_ordinal() {
        // Arrange
        let key = CANONICAL_KEY;

        // Act
        let result = validate_key(key, ORDINAL);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn should_accept_canonical_keys_at_ordinal_range_endpoints() {
        // Arrange
        let cases = [
            (
                0,
                "manifest/00000000000000000000/f47ac10b-58cc-4372-a567-0e02b2c3d479",
            ),
            (
                u64::MAX,
                "manifest/18446744073709551615/f47ac10b-58cc-4372-a567-0e02b2c3d479",
            ),
        ];

        // Act
        let results = cases.map(|(ordinal, key)| (ordinal, validate_key(key, ordinal)));

        // Assert
        assert!(results.iter().all(|(_, result)| result.is_ok()));
    }

    #[test]
    fn should_reject_canonical_key_when_requested_ordinal_differs() {
        // Arrange
        let key = CANONICAL_KEY;

        // Act
        let result = validate_key(key, ORDINAL + 1);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    #[test]
    fn should_reject_malformed_ordinal_prefixes() {
        // Arrange
        let keys = [
            format!("manifest/{ORDINAL}/{UUID}"),
            format!("manifest/0000000000000000004x/{UUID}"),
            format!("prefix/00000000000000000041/{UUID}"),
        ];

        // Act
        let results = keys
            .iter()
            .map(|key| validate_key(key, ORDINAL))
            .collect::<Vec<_>>();

        // Assert
        assert!(results
            .iter()
            .all(|result| matches!(result, Err(MidgeError::Corruption(_)))));
    }

    #[test]
    fn should_reject_parseable_noncanonical_uuid_spelling() {
        // Arrange
        let key = format!("manifest/00000000000000000041/{}", UUID.to_uppercase());

        // Act
        let result = validate_key(&key, ORDINAL);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    #[test]
    fn should_reject_empty_or_nested_operation_identity() {
        // Arrange
        let keys = [
            "manifest/00000000000000000041/".to_string(),
            format!("{CANONICAL_KEY}/extra"),
        ];

        // Act
        let results = keys
            .iter()
            .map(|key| validate_key(key, ORDINAL))
            .collect::<Vec<_>>();

        // Assert
        assert!(results
            .iter()
            .all(|result| matches!(result, Err(MidgeError::Corruption(_)))));
    }
}
