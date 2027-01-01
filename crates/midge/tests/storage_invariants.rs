use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

#[test]
fn should_preserve_published_sst_bytes_given_later_flush_then_restart(
) -> cntryl_midge::MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(dir.path()).build()?)?;
    let cf = engine
        .get_column_family("default")
        .expect("default column family");
    let mut first = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    first.put(b"first".to_vec(), b"one".to_vec(), None)?;
    first.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let layout = engine.metrics().get_storage_layout()?;
    let first_file = layout
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .find(|file| file.cf_id == cf.id())
        .expect("published first SST");
    let first_path = dir.path().join(&first_file.name);
    let published_bytes = std::fs::read(&first_path)?;
    assert_eq!(published_bytes.len() as u64, first_file.size_bytes);

    // Act
    let mut second = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    second.put(b"second".to_vec(), b"two".to_vec(), None)?;
    second.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let after_flush = std::fs::read(&first_path)?;
    engine.shutdown(Duration::from_secs(5))?;
    let reopened = Engine::open(OpenOptions::local(dir.path()).build()?)?;
    let after_restart = std::fs::read(&first_path)?;
    let read = reopened.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

    // Assert
    assert_eq!(published_bytes, after_flush);
    assert_eq!(published_bytes, after_restart);
    assert_eq!(read.get(b"first")?.as_deref(), Some(b"one".as_slice()));
    assert_eq!(read.get(b"second")?.as_deref(), Some(b"two".as_slice()));
    Ok(())
}

#[test]
fn should_refuse_reopen_given_a_same_length_in_place_edit_of_a_selected_sst(
) -> cntryl_midge::MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(dir.path()).build()?)?;
    let cf = engine
        .get_column_family("default")
        .expect("default column family");
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    engine.flush_cf(&cf)?;
    let layout = engine.metrics().get_storage_layout()?;
    let table = layout
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .find(|file| file.cf_id == cf.id())
        .expect("published SST");
    let path = dir.path().join(&table.name);
    engine.shutdown(Duration::from_secs(5))?;
    let mut bytes = std::fs::read(&path)?;
    let length = bytes.len();
    bytes[length / 2] ^= 1;
    std::fs::write(&path, &bytes)?;

    // Act
    let reopened = Engine::open(OpenOptions::local(dir.path()).build()?);

    // Assert
    assert_eq!(std::fs::metadata(&path)?.len(), length as u64);
    assert!(reopened.is_err(), "reopen served an edited table");
    Ok(())
}
