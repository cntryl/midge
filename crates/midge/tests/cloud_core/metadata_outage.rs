//! A new-format database must recover from any number of failed metadata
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
/// Repeated failures must not leak the prior staging reservations.
const FAILURES: usize = 4;

fn options(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> OpenOptions {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "metadata-outage/",
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .lease_ttl(Duration::from_secs(60))
    .background_compaction_for_testing(false)
    .build()
    .expect("provider options")
}

/// Metadata uploads get no reply, and arrive only when the test lands them.
fn late_metadata_uploads() -> Schedule {
    late_uploads("MANIFEST-")
}

fn late_uploads(prefix: &str) -> Schedule {
    Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::Late],
        scope: vec![format!("metadata-outage/{prefix}")],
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

fn seed_active_format(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) {
    let mut engine = Engine::open(options(cache, store, clock)).expect("open new-format database");
    engine.create_column_family("kept").expect("create family");
    write_and_flush(&engine, b"seed").expect("flush seed");
    engine.shutdown(TIMEOUT).expect("shut down seed");
}

#[test]
fn should_retry_a_flush_when_a_staged_object_lands_after_its_replacement() {
    for prefix in ["sst/", "INTENTS-", "roots/"] {
        // Arrange
        let cache = tempfile::tempdir().unwrap();
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        seed_active_format(cache.path(), &store, &clock);
        let mut engine = Engine::open(options(cache.path(), &store, &clock)).unwrap();
        let control = || {
            store
                .object("metadata-outage/midge_primary_lease.json")
                .unwrap()
        };
        let original = control();
        store.set_schedule(late_uploads(prefix));
        let failure = write_and_flush(&engine, b"pending").unwrap_err();
        let after_failure = control();
        store.set_schedule(Schedule::Eager);

        // Act
        let retry = write_and_flush(&engine, b"next");
        let selected = control();
        let landed = store.land_late_effects();

        // Assert
        assert_eq!(after_failure, original);
        assert!(retry.is_ok(), "{prefix}: {failure:?} then {retry:?}");
        assert_ne!(selected, original);
        assert!(landed > 0);
        assert_eq!(control(), selected);
        engine.shutdown(TIMEOUT).unwrap();
        let other = tempfile::tempdir().unwrap();
        let mut recovered = Engine::open(options(other.path(), &store, &clock)).unwrap();
        assert_kept(&recovered, &[b"seed", b"pending", b"next"]);
        recovered.shutdown(TIMEOUT).unwrap();
    }
}

#[test]
fn should_recover_after_repeated_metadata_upload_failures() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    seed_active_format(cache.path(), &store, &clock);
    let mut engine = Engine::open(options(cache.path(), &store, &clock)).expect("open database");
    store.set_schedule(late_metadata_uploads());
    for _ in 0..FAILURES {
        write_and_flush(&engine, b"retry").expect_err("the flush lost its metadata uploads");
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
        .expect("recover from provider metadata");
    assert_kept(&reopened, &[b"seed", b"retry", b"later"]);
    reopened.shutdown(TIMEOUT).expect("shut down again");
}

#[test]
fn should_recover_from_a_fresh_cache_when_the_metadata_flush_is_retried() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    seed_active_format(cache.path(), &store, &clock);
    let mut engine = Engine::open(options(cache.path(), &store, &clock)).expect("open database");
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
