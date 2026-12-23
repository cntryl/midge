//! The documented entry size limit through the public API.

use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode};

/// `docs/user-guides/api-guide.md`, "Entry size admission": the largest value
/// for a three-byte key.
const DOCUMENTED_LARGEST_VALUE: usize = 67_108_830;

#[test]
fn should_admit_exactly_the_documented_largest_value_when_the_key_has_three_bytes(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;

    // Act
    let largest = tx.put(b"key".to_vec(), vec![0; DOCUMENTED_LARGEST_VALUE], None);
    let larger = tx.put(b"key".to_vec(), vec![0; DOCUMENTED_LARGEST_VALUE + 1], None);

    // Assert
    assert!(largest.is_ok(), "{largest:?}");
    assert!(
        matches!(larger, Err(MidgeError::ResourceLimit(_))),
        "{larger:?}"
    );
    Ok(())
}
