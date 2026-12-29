use cntryl_midge::{
    Engine, MidgeError, MidgeResult, OpenOptions, OrderedScratchLimits, TransactionMode,
    WriteOptions,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const LIMITS: OrderedScratchLimits = OrderedScratchLimits {
    memory_bytes: 14 * 1024,
    disk_bytes: 512 * 1024,
};
const SCRATCH: &str = "txn/ordered-scratch";
const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn should_preserve_bytewise_order_when_scratch_fits_in_memory() -> MidgeResult<()> {
    // Arrange
    let root = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(root.path()).build()?)?;
    let mut writer = engine.open_ordered_scratch(OrderedScratchLimits {
        disk_bytes: 0,
        ..LIMITS
    })?;

    // Act
    for (key, value) in [
        (b"b".as_slice(), b"last".as_slice()),
        (b"a", b"first"),
        (b"", b""),
        (b"a", b"second"),
        (b"a\0", b"tie"),
    ] {
        writer.push(key, value)?;
    }
    let mut reader = writer.finish()?;

    // Assert
    for (key, value) in [
        (b"".as_slice(), b"".as_slice()),
        (b"a", b"first"),
        (b"a", b"second"),
        (b"a\0", b"tie"),
        (b"b", b"last"),
    ] {
        let row = reader.next_record()?.expect("record");
        assert_eq!(row.key(), key);
        assert_eq!(row.value(), value);
    }
    assert!(reader.next_record()?.is_none());
    assert!(!root.path().join(SCRATCH).exists());
    Ok(())
}

#[test]
fn should_isolate_the_owner_when_scratch_disk_quota_is_refused() -> MidgeResult<()> {
    // Arrange
    let root = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(root.path()).build()?)?;
    let mut healthy = engine.open_ordered_scratch(LIMITS)?;
    let mut refused = engine.open_ordered_scratch(OrderedScratchLimits {
        disk_bytes: 18 * 1024,
        ..LIMITS
    })?;
    for index in (0..256u32).rev() {
        healthy.push(&index.to_be_bytes(), &[0xaf; 128])?;
    }

    // Act
    let failure =
        (0..2048u32).try_for_each(|index| refused.push(&index.to_be_bytes(), &[0xbc; 128]));
    let retry = refused.push(b"retry", b"closed");

    // Assert
    assert!(
        matches!(failure, Err(MidgeError::NoSpace(_))),
        "{failure:?}"
    );
    assert!(matches!(retry, Err(MidgeError::Aborted(_))), "{retry:?}");
    assert_eq!(std::fs::read_dir(root.path().join(SCRATCH))?.count(), 1);
    let mut reader = healthy.finish()?;
    for index in 0..256u32 {
        let row = reader
            .next_record()?
            .expect("other owner retains every record");
        assert_eq!(row.key(), index.to_be_bytes());
        assert_eq!(row.value(), &[0xaf; 128]);
    }
    assert!(reader.next_record()?.is_none());
    assert_eq!(std::fs::read_dir(root.path().join(SCRATCH))?.count(), 0);
    Ok(())
}

fn seed(engine: &Engine, cloud: bool) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(b"durable".to_vec(), b"survives scratch".to_vec(), None)?;
    tx.commit(if cloud {
        WriteOptions::cloud_strict()
    } else {
        WriteOptions::sync()
    })
}

fn assert_readback(engine: &Engine) -> MidgeResult<()> {
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(
        tx.get(b"durable")?.as_deref(),
        Some(b"survives scratch".as_slice())
    );
    assert!(tx.get(b"scratch only")?.is_none());
    Ok(())
}

fn write_scratch(engine: &Engine) -> MidgeResult<cntryl_midge::OrderedScratchWriter> {
    let mut writer = engine.open_ordered_scratch(LIMITS)?;
    for _ in 0..256 {
        writer.push(b"scratch only", &[0x4a; 128])?;
    }
    Ok(writer)
}

fn durable_files(path: &Path) -> std::io::Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut directories = vec![path.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for file in std::fs::read_dir(directory)? {
            let file = file?;
            let file_type = file.file_type()?;
            let absolute = file.path();
            let name = file.file_name();
            let name = name.to_string_lossy();
            if name == "txn"
                || name.contains("lease")
                || name.contains("leader")
                || name.ends_with(".lock")
                || name.contains(".tmp.")
            {
                continue;
            }
            if file_type.is_dir() {
                directories.push(absolute);
            } else if file_type.is_file() {
                entries.insert(
                    absolute
                        .strip_prefix(path)
                        .expect("database file")
                        .to_path_buf(),
                    std::fs::read(absolute)?,
                );
            }
        }
    }
    Ok(entries)
}

fn assert_scratch_output(writer: cntryl_midge::OrderedScratchWriter) -> MidgeResult<()> {
    let mut reader = writer.finish()?;
    for _ in 0..256 {
        let record = reader.next_record()?.expect("scratch record");
        assert_eq!(record.key(), b"scratch only");
        assert_eq!(record.value(), &[0x4a; 128]);
    }
    assert!(reader.next_record()?.is_none());
    Ok(())
}

#[test]
fn should_sort_locally_without_changing_durable_wal_manifest_or_cloud_objects() -> MidgeResult<()> {
    for cloud in [false, true] {
        // Arrange
        let root = tempfile::tempdir()?;
        let builder = if cloud {
            OpenOptions::cloud_simulated(root.path(), "scratch", "public")
        } else {
            OpenOptions::local(root.path())
        };
        let engine = Engine::open(builder.background_compaction(false).build()?)?;
        let deadline = std::time::Instant::now() + TIMEOUT;

        let local = if cloud {
            root.path().join("cache")
        } else {
            root.path().to_path_buf()
        };
        assert!(local.join("ROOT").is_file());

        // Act
        // Allow independent startup work to settle. Compare the entire
        // database, including remote objects and the private WAL, each round.
        let changed = loop {
            let before = durable_files(root.path())?;
            let writer = write_scratch(&engine)?;
            assert!(std::fs::read_dir(local.join(SCRATCH))?.count() > 0);
            assert_scratch_output(writer)?;
            let after = durable_files(root.path())?;
            let changed: Vec<_> = before
                .keys()
                .chain(after.keys())
                .filter(|path| before.get(*path) != after.get(*path))
                .cloned()
                .collect();
            if changed.is_empty() || std::time::Instant::now() >= deadline {
                break changed;
            }
        };

        // Assert
        assert!(
            changed.is_empty(),
            "scratch changed durable files in cloud={cloud}: {changed:?}"
        );
    }
    Ok(())
}

#[test]
fn should_recover_existing_cloud_data_after_using_ordered_scratch() -> MidgeResult<()> {
    // Arrange
    let root = tempfile::tempdir()?;
    let options = OpenOptions::cloud_simulated(root.path(), "scratch", "durable").build()?;
    let mut engine = Engine::open(options.clone())?;
    seed(&engine, true)?;

    // Act
    assert_scratch_output(write_scratch(&engine)?)?;
    engine.shutdown(TIMEOUT)?;
    let reopened = Engine::open(options)?;

    // Assert
    assert_readback(&reopened)?;
    assert!(!root.path().join("cache").join(SCRATCH).exists());
    Ok(())
}

fn crash_options(path: &Path) -> MidgeResult<OpenOptions> {
    OpenOptions::local(path)
        .lease_ttl(Duration::from_secs(1))
        .lease_clock_skew_tolerance(Duration::ZERO)
        .build()
}

fn reopen_after_interruption(path: &Path) -> MidgeResult<Engine> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match Engine::open(crash_options(path)?) {
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            result => return result,
        }
    }
}

#[test]
fn should_remove_interrupted_scratch_when_fenced_reopen_recovers_data() -> MidgeResult<()> {
    const CHILD_ROOT: &str = "MIDGE_ORDERED_SCRATCH_INTERRUPTED_ROOT";
    if let Some(path) = std::env::var_os(CHILD_ROOT) {
        let engine = Engine::open(crash_options(Path::new(&path))?)?;
        seed(&engine, false)?;
        let _writer = write_scratch(&engine)?;
        std::process::exit(0);
    }

    // Arrange
    let root = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "should_remove_interrupted_scratch_when_fenced_reopen_recovers_data",
        ])
        .env(CHILD_ROOT, root.path())
        .status()?;
    assert!(
        status.success(),
        "child should exit after writing scratch runs"
    );
    assert!(std::fs::read_dir(root.path().join(SCRATCH))?.count() > 0);

    // Act
    let engine = reopen_after_interruption(root.path())?;

    // Assert
    assert!(!root.path().join(SCRATCH).exists());
    assert_readback(&engine)?;
    Ok(())
}

#[test]
fn should_reclaim_the_shared_local_spill_budget_when_scratch_is_cancelled() -> MidgeResult<()> {
    // Arrange
    let root = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(root.path())
            .transaction_memory_pool_size(1024)
            .local_storage_budget(64 * 1024)
            .build()?,
    )?;
    let scratch = write_scratch(&engine)?;
    let payload = vec![0xb6; 50 * 1024];
    let mut first_attempt = engine.begin_tx(0, TransactionMode::ReadWrite)?;

    // Act
    let blocked = first_attempt.put(b"shared budget".to_vec(), payload.clone(), None);
    drop(first_attempt);
    scratch.cancellation_handle().cancel();
    let mut retry = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    retry.put(b"shared budget".to_vec(), payload.clone(), None)?;
    retry.commit(WriteOptions::sync())?;

    // Assert
    assert!(
        matches!(blocked, Err(MidgeError::NoSpace(_))),
        "{blocked:?}"
    );
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(
        read.get(b"shared budget")?.as_deref(),
        Some(payload.as_slice())
    );
    assert_eq!(std::fs::read_dir(root.path().join(SCRATCH))?.count(), 0);
    Ok(())
}
