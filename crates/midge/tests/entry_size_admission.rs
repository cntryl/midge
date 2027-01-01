//! The documented entry size limit through the public API.

use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};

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

#[test]
fn should_reject_oversized_value_before_transaction_stages_it() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(OpenOptions::local(dir.path()).build().unwrap()).unwrap();
    let cf = engine.create_column_family("probe").unwrap();
    for insert in [false, true] {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        let value = vec![b'v'; 64 * 1024 * 1024];
        // Act
        let result = if insert {
            tx.insert(b"key".to_vec(), value, Some(60))
        } else {
            tx.put(b"key".to_vec(), value, None)
        };
        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        tx.put(b"valid".to_vec(), b"value".to_vec(), None).unwrap();
        tx.commit(WriteOptions::strict()).unwrap();
        assert!(engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(b"key")
            .unwrap()
            .is_none());
    }
    engine.flush_cf(&cf).unwrap();
    assert!(engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .unwrap()
        .get(b"valid")
        .unwrap()
        .is_some());
}

#[test]
fn should_preserve_transaction_when_oversized_range_delete_is_rejected() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(OpenOptions::local(dir.path()).build().unwrap()).unwrap();
    let cf = engine.create_column_family("range-admission").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"middle".to_vec(), b"value".to_vec(), None).unwrap();
    // Act
    let result = tx.delete_range(b"a".to_vec(), vec![b'z'; 64 * 1024 * 1024]);
    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(
        tx.get(b"middle").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
    tx.commit(WriteOptions::strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    assert_eq!(
        engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(b"middle")
            .unwrap()
            .as_deref(),
        Some(b"value".as_slice())
    );
}
