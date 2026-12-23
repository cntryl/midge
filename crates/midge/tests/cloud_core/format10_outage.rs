//! A FORMAT 10 database must recover from any number of failed metadata
//! uploads (#1306). Uploads that arrive after all must not disturb it.
use cntryl_midge::__internal::simulation::{
    Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, OpenOptions, TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(20);
/// One more than the number of upload slots.
const FAILURES: usize = 4;

fn options(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> OpenOptions {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "format10-outage/",
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .lease_ttl(Duration::from_secs(60))
    .background_compaction(false)
    .build()
    .expect("provider options")
}

/// Metadata uploads get no reply, and arrive only when the test lands them.
fn late_metadata_uploads() -> Schedule {
    Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::Late],
        scope: vec!["format10-outage/metadata/generations/".to_string()],
        operations: vec![Operation::Put],
    }
}

fn write_and_flush(engine: &Engine, key: &[u8]) -> cntryl_midge::MidgeResult<()> {
    let family = engine.get_column_family("kept").expect("family");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::best_effort())?;
    engine.flush_cf(&family)
}

fn assert_kept(engine: &Engine, keys: &[&[u8]]) {
    let family = engine.get_column_family("kept").expect("family");
    let tx = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in keys {
        assert_eq!(
            tx.get(key).expect("get").as_deref(),
            Some(b"value".as_slice())
        );
    }
}

fn seed_format_9(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) {
    let mut engine = Engine::open(options(cache, store, clock)).expect("open FORMAT 9");
    engine.create_column_family("kept").expect("create family");
    write_and_flush(&engine, b"seed").expect("flush seed");
    engine.shutdown(TIMEOUT).expect("shut down seed");
}

#[test]
fn should_upgrade_to_format_10_when_earlier_upgrades_lost_their_uploads() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    seed_format_9(cache.path(), &store, &clock);
    store.set_schedule(late_metadata_uploads());
    for _ in 0..FAILURES {
        Engine::upgrade_format_9(&options(cache.path(), &store, &clock), TIMEOUT)
            .expect_err("the upgrade lost its uploads");
    }
    store.set_schedule(Schedule::Eager);

    // Act
    let upgraded = Engine::upgrade_format_9(&options(cache.path(), &store, &clock), TIMEOUT);

    // Assert
    assert!(upgraded.is_ok(), "{upgraded:?}");
    assert!(store.land_late_effects() > 0, "no upload was late");
    let mut engine =
        Engine::open(options(cache.path(), &store, &clock)).expect("open the upgraded database");
    assert_kept(&engine, &[b"seed"]);
    write_and_flush(&engine, b"later").expect("flush after the upgrade");
    engine.shutdown(TIMEOUT).expect("shut down");
}

#[test]
fn should_flush_to_format_10_again_when_an_outage_lost_metadata_uploads() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    seed_format_9(cache.path(), &store, &clock);
    Engine::upgrade_format_9(&options(cache.path(), &store, &clock), TIMEOUT).expect("upgrade");
    let mut engine = Engine::open(options(cache.path(), &store, &clock)).expect("open FORMAT 10");
    store.set_schedule(late_metadata_uploads());
    for attempt in 0..FAILURES {
        write_and_flush(&engine, format!("outage-{attempt}").as_bytes())
            .expect_err("the flush lost its metadata uploads");
    }
    store.set_schedule(Schedule::Eager);

    // Act
    let flushed = write_and_flush(&engine, b"later");

    // Assert
    assert!(flushed.is_ok(), "{flushed:?}");
    assert!(store.land_late_effects() > 0, "no upload was late");
    engine.shutdown(TIMEOUT).expect("shut down");
    let other_cache = tempfile::tempdir().expect("another cache");
    let mut reopened = Engine::open(options(other_cache.path(), &store, &clock))
        .expect("open from the store alone");
    assert_kept(&reopened, &[b"seed", b"outage-0", b"outage-3", b"later"]);
    reopened.shutdown(TIMEOUT).expect("shut down again");
}
