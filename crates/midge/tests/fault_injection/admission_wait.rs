//! A commit that waits for room holds up no other column family.

use cntryl_midge::{
    ColumnFamilyHandle, Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode,
    WriteOptions, WriteStallReason,
};
use std::time::Duration;

/// Only ends a hung test.
const HANG_LIMIT: Duration = Duration::from_mins(1);
/// A settle that finds nothing open answers well within this.
const SETTLE_PROBE: Duration = Duration::from_millis(500);
const HOOK: &str = "midge::compaction::after_private_output_verified";

fn put(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    key: &[u8],
    opts: WriteOptions,
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"value".to_vec(), None)?;
    // Overlapping tables have to be merged; a move would free slots at once.
    tx.put(b"anchor".to_vec(), key.to_vec(), None)?;
    tx.commit(opts).map(drop)
}

#[test]
fn should_keep_other_families_writable_when_one_family_has_parked_commits() -> MidgeResult<()> {
    // Arrange: a held compaction keeps one family without a free L0 slot.
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .compaction_concurrency_for_testing(1)
            .build()?,
    )?;
    let family = engine.create_column_family("pressure")?;
    let other = engine.create_column_family("other")?;
    let (release, resume) = crossbeam::channel::bounded::<()>(1);
    fail::cfg_callback(HOOK, move || {
        let _ = resume.recv_timeout(HANG_LIMIT);
    })
    .expect("hold compaction");
    let mut stalled = false;
    for ordinal in 0..64_u32 {
        match put(
            &engine,
            &family,
            &ordinal.to_be_bytes(),
            WriteOptions::strict(),
        ) {
            Ok(()) => engine.flush_cf(&family)?,
            Err(MidgeError::WriteStall(stall)) => {
                assert_eq!(stall.reason(), WriteStallReason::L0Slots);
                stalled = true;
                break;
            }
            Err(error) => return Err(error),
        }
    }
    assert!(stalled, "the family never stalled");
    let waiting = WriteOptions::strict().with_admission_timeout(HANG_LIMIT);

    // Act
    let (plain, other_waiting, committed) = std::thread::scope(|scope| {
        let commit = scope.spawn(|| put(&engine, &family, b"late", waiting));
        while engine
            .settle_commits(family.id(), SETTLE_PROBE)
            .expect("settle")
        {
            assert!(!commit.is_finished(), "the commit did not wait for room");
        }
        let plain = put(&engine, &other, b"plain", WriteOptions::strict());
        let other_waiting = put(&engine, &other, b"waiting", waiting);
        assert!(!commit.is_finished(), "still stalled");
        drop(release);
        (plain, other_waiting, commit.join().expect("commit thread"))
    });
    fail::remove(HOOK);

    // Assert
    plain?;
    other_waiting?;
    committed?;
    engine.shutdown(HANG_LIMIT)
}
