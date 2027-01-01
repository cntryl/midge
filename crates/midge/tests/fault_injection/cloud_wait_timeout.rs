//! `Engine::wait_cloud_durable` asks whether a commit is durable yet. A wait
//! that expires while the WAL segment is being sealed must not stop the writer
//! (#1280).
use cntryl_midge::{CloudWritePolicy, Engine, OpenOptions, TransactionMode, WriteOptions};
use std::time::{Duration, Instant};

const HOLD: &str = "midge::wal::before_physical_sync";
const PATIENCE: Duration = Duration::from_secs(20);

fn commit(engine: &Engine, key: &[u8]) -> cntryl_midge::MidgeResult<u64> {
    let family = engine.get_column_family("default").expect("family").id();
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"value".to_vec(), None)?;
    tx.commit_with_sequence(WriteOptions::buffered())
}

#[test]
fn should_keep_accepting_writes_when_a_durability_wait_expires_during_the_seal() {
    // Arrange: only a wait seals the segment, and its sync is held.
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "wait")
        .cloud_write_policy_for_testing(CloudWritePolicy {
            wal_seal_min_segment_bytes: usize::MAX,
            wal_seal_max_flush_delay: Duration::from_secs(3600),
            wal_seal_max_pending_writes: usize::MAX,
            ..CloudWritePolicy::default()
        })
        .build()
        .expect("options");
    let mut engine = Engine::open(options).expect("open");
    let sequence = commit(&engine, b"first").expect("first commit");
    let (entered, held) = std::sync::mpsc::sync_channel(1);
    let (release, released) = crossbeam::channel::bounded::<()>(0);
    fail::cfg_callback(HOLD, move || {
        let _ = entered.try_send(());
        // Dropping the sender releases this sync and every later one.
        let _ = released.recv_timeout(PATIENCE);
    })
    .expect("hold the sync");

    // Act: the first wait may expire before its seal reaches the sync, so
    // wait again until one has expired with the sync held.
    let deadline = Instant::now() + PATIENCE;
    let mut waits = Vec::new();
    let mut syncing = false;
    while !syncing && Instant::now() < deadline {
        syncing = held.try_recv().is_ok();
        waits.push(engine.wait_cloud_durable(sequence, Duration::from_millis(50)));
    }
    drop(release);
    let next = commit(&engine, b"second");

    // Assert: an expired wait means "not yet", and the segment still uploads.
    assert!(syncing, "no wait reached the sync: {waits:?}");
    let next = next.unwrap_or_else(|error| panic!("commit after {waits:?}: {error:?}"));
    assert!(
        waits.iter().all(|wait| matches!(wait, Ok(false))),
        "{waits:?}"
    );
    for sequence in [sequence, next] {
        assert!(engine
            .wait_cloud_durable(sequence, PATIENCE)
            .expect("a later wait"));
    }
    engine.shutdown(PATIENCE).expect("shutdown");
}
