use super::*;
use cntryl_midge_core::common::time::calendar::rfc3339;
use cntryl_midge_core::io::{staging, Fs, FsPath};
use std::sync::atomic::{AtomicBool, Ordering};
use time::UtcDateTime;

const RECORD: &str = ".midge_leader";
const AFTER_LENGTH: &str = "midge::fs_lease::after_leader_record_len";

fn open_with_manual_refresh() -> MidgeResult<Engine> {
    let engine = Engine::open(
        OpenOptions::in_memory()
            .lease_ttl(Duration::from_mins(2))
            .build()?,
    )?;
    engine
        .lease_state
        .heartbeat
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .stop();
    Ok(engine)
}

fn replace_record(root: &Arc<dyn Fs>, content: &str) -> MidgeResult<()> {
    staging::stage_bytes(
        root,
        &FsPath::new(".midge_leader.test-replacement"),
        &FsPath::new(RECORD),
        content.as_bytes(),
        |error| MidgeError::Io(std::io::Error::other(error)),
    )
}

fn checked_record(holder: &str, epoch: u64, timestamp: &str) -> String {
    let body = format!("epoch: {epoch}\nholder_id: {holder}\nacquired_at: {timestamp}\n");
    let checksum = crc32c::crc32c(body.as_bytes());
    format!("{body}checksum: {checksum}\n")
}

fn commit(engine: &Engine) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(b"row".to_vec(), b"committed".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    Ok(())
}

#[test]
fn should_commit_when_a_shorter_lease_refresh_replaces_the_record_during_admission(
) -> MidgeResult<()> {
    // Arrange: both encodings have valid checksums and identify the same live lease.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let engine = open_with_manual_refresh()?;
    let lease = engine.lease_state.lease.as_ref().unwrap();
    let timestamp = UtcDateTime::now();
    let old = checked_record(
        &lease.holder_id(),
        lease.epoch(),
        &rfc3339(timestamp.replace_nanosecond(123_456_789).unwrap()),
    );
    let refreshed = checked_record(
        &lease.holder_id(),
        lease.epoch(),
        &rfc3339(
            (timestamp + Duration::from_secs(1))
                .replace_nanosecond(0)
                .unwrap(),
        ),
    );
    assert!(
        refreshed.len() < old.len(),
        "fractional digits exceed the checksum's maximum length change"
    );
    replace_record(&engine.root, &old)?;
    let root = Arc::clone(&engine.root);
    let replaced = Arc::new(AtomicBool::new(false));
    let replacement_seen = Arc::clone(&replaced);
    fail::cfg_callback(AFTER_LENGTH, move || {
        if !replacement_seen.swap(true, Ordering::AcqRel) {
            replace_record(&root, &refreshed).expect("publish same-holder refreshed lease");
        }
    })
    .unwrap();

    // Act: actual memory-mode writer admission reads across the rename.
    let result = commit(&engine);
    fail::remove(AFTER_LENGTH);

    // Assert
    assert!(replaced.load(Ordering::Acquire));
    result?;
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"row")?.as_deref(), Some(b"committed".as_slice()));
    Ok(())
}

#[test]
fn should_refuse_an_indeterminate_memory_writer_lease_record() -> MidgeResult<()> {
    // Arrange
    let engine = open_with_manual_refresh()?;
    let lease = engine.lease_state.lease.as_ref().unwrap();
    let corrupt = format!(
        "epoch: {}\nholder_id: {}\nacquired_at: {}\nchecksum: invalid\n",
        lease.epoch(),
        lease.holder_id(),
        rfc3339(UtcDateTime::now())
    );
    replace_record(&engine.root, &corrupt)?;

    // Act
    let result = commit(&engine);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Busy(ref message)) if message.contains("authority is unavailable")),
        "{result:?}"
    );
    assert_eq!(
        engine.metrics().get_runtime_metrics()?.total_memtable_bytes,
        0
    );
    Ok(())
}

#[test]
fn should_fence_superseded_memory_writer_after_a_valid_lease_replacement() -> MidgeResult<()> {
    // Arrange
    let engine = open_with_manual_refresh()?;
    let lease = engine.lease_state.lease.as_ref().unwrap();
    let rival = checked_record(
        "replacement-writer",
        lease.epoch() + 1,
        &rfc3339(UtcDateTime::now()),
    );
    replace_record(&engine.root, &rival)?;

    // Act
    let result = commit(&engine);

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert_eq!(
        engine.metrics().get_runtime_metrics()?.total_memtable_bytes,
        0
    );
    Ok(())
}
