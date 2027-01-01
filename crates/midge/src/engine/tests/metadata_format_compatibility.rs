use super::*;
use cntryl_midge_durability::selection::{local, table::VerifiedTable};

fn selected_table(engine: &Engine) -> MidgeResult<VerifiedTable> {
    let view = default_view(engine);
    let mut files = view.files();
    let file = files.next().expect("populated table");
    assert_eq!(files.count(), 0);
    let id = selected_table_id(&file.name, 0);
    let root = local::read(engine.root.as_ref(), id.database)?;
    let catalog = local::Catalog::read(engine.root.as_ref(), &root)?;
    let (level, table) = catalog.tables().next().expect("selected table");
    assert_eq!(level, file.level);
    assert_eq!(table.id(), id);
    assert_eq!(table.length(), file.size_bytes);
    Ok(table.clone())
}

#[test]
fn should_keep_the_same_verified_table_when_reopening_populated_format_eleven() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine.get_column_family("default").unwrap();
    let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    let structured = b"account=0042|region=east|state=stable|".repeat(128);
    for (key, value) in [
        (b"fixture/alpha".as_slice(), b"value-alpha".as_slice()),
        (b"fixture/empty", b"".as_slice()),
        (b"fixture/structured", structured.as_slice()),
    ] {
        transaction.put(key.to_vec(), value.to_vec(), None)?;
    }
    transaction.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let original = selected_table(&engine)?;
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);

    // Act
    let report = StorageVerifier::verify_path(directory.path())?;
    let mut reopened = Engine::open(options)?;
    let verified = selected_table(&reopened)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;

    // Assert
    assert_eq!(report.sst_files_verified, 1);
    assert_eq!(verified, original);
    assert_eq!(
        read.get(b"fixture/alpha")?.as_deref(),
        Some(b"value-alpha".as_slice())
    );
    assert_eq!(read.get(b"fixture/empty")?.as_deref(), Some(b"".as_slice()));
    assert_eq!(
        read.get(b"fixture/structured")?.as_deref(),
        Some(structured.as_slice())
    );
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}
