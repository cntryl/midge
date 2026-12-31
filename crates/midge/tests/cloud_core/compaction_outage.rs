//! Default settings: an outage that hits a compaction must not outlast itself.

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const KEYS: usize = 40;
const SHUTDOWN: Duration = Duration::from_secs(20);

fn open(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> Engine {
    Engine::open(
        OpenOptions::cloud(
            cache,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "outage/",
            ),
        )
        .object_store_for_testing(Arc::new(store.process()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .lease_ttl(Duration::from_mins(1))
        .build()
        .expect("build simulated cloud options"),
    )
    .expect("open simulated cloud engine")
}

fn write_and_flush(engine: &Engine, round: usize) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    for key in 0..KEYS {
        write.put(
            format!("key-{key:03}").into_bytes(),
            format!("round-{round:03}-{key:03}").into_bytes(),
            None,
        )?;
    }
    write.commit(WriteOptions::best_effort())?;
    engine.flush_cf(&family)
}

#[test]
fn should_keep_accepting_writes_when_an_outage_interrupted_a_compaction() {
    // Arrange: a compaction has failed because the store refused metadata.
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    for round in 0..3 {
        write_and_flush(&engine, round).expect("flush before the outage");
    }
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["outage/MANIFEST-".into(), "outage/INTENTS-".into()],
        operations: vec![Operation::Put],
    });
    let interrupted = engine.compact_all();

    // Act: the store recovers, and the same engine keeps writing.
    store.set_schedule(Schedule::Eager);
    let deadline = Instant::now() + Duration::from_mins(1);
    let mut round = 3;
    let mut stopped = None;
    while round < 60 {
        match write_and_flush(&engine, round) {
            Ok(()) => round += 1,
            // Ordinary backpressure ends by itself once compaction catches up.
            Err(MidgeError::WriteStall(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => {
                stopped = Some((round, error));
                break;
            }
        }
    }
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(interrupted.is_err(), "the outage must hit the compaction");
    assert!(stopped.is_none(), "writes never resumed: {stopped:?}");
    shutdown.expect("shut down after the outage");
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);
    let family = reopened
        .get_column_family("default")
        .expect("default family");
    let read = reopened
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in 0..KEYS {
        assert_eq!(
            read.get(format!("key-{key:03}").as_bytes())
                .expect("read acknowledged key")
                .as_deref(),
            Some(format!("round-059-{key:03}").as_bytes())
        );
    }
    drop(read);
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down recovered engine");
}

/// Flush disjoint tables, so that the next compaction only changes levels.
fn flush_disjoint(engine: &Engine, keys: &[&[u8]]) {
    let family = engine.get_column_family("default").expect("default family");
    for key in keys {
        let mut write = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        write.put(key.to_vec(), key.to_vec(), None).expect("put");
        write.commit(WriteOptions::best_effort()).expect("commit");
        engine.flush_cf(&family).expect("flush disjoint table");
    }
}

fn assert_keys(engine: &Engine, keys: &[&[u8]]) {
    let family = engine.get_column_family("default").expect("default family");
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in keys {
        assert_eq!(read.get(key).expect("read key").as_deref(), Some(*key));
    }
}

#[test]
fn should_compact_again_when_an_outage_interrupted_a_promotion() {
    // Arrange: the store definitely refuses the metadata of a level change.
    let keys: [&[u8]; 3] = [b"a", b"b", b"c"];
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    flush_disjoint(&engine, &keys);
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["outage/MANIFEST-".into(), "outage/INTENTS-".into()],
        operations: vec![Operation::Put],
    });
    let interrupted = engine.compact_all();

    // Act
    store.set_schedule(Schedule::Eager);
    let resumed = engine.compact_all();
    engine
        .shutdown(SHUTDOWN)
        .expect("shut down after the outage");

    // Assert
    assert!(interrupted.is_err(), "the outage must hit the promotion");
    resumed.expect("compact after the store recovered");
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);
    assert_keys(&reopened, &keys);
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down reopened engine");
}

#[test]
fn should_keep_the_writer_when_one_table_read_fails_after_a_flush_commits() {
    // Arrange: record which table HEADs one flush sends.
    let keys: [&[u8]; 2] = [b"a", b"b"];
    let table_heads = |store: &SimulatedObjectStore, from: usize| -> Vec<_> {
        store.trace()[from..]
            .iter()
            .map(|(request, _)| request.clone())
            .filter(|request| {
                request.operation == Operation::Head && request.key.starts_with("outage/sst/")
            })
            .collect()
    };
    let plain = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &plain, &clock);
    flush_disjoint(&engine, &keys[..1]);
    engine
        .shutdown(SHUTDOWN)
        .expect("shut down recording engine");
    let requests = table_heads(&plain, 0);
    assert_ne!(requests.len(), 0, "a flush must check its table");

    for request in requests {
        // Act: fail each of them once, in a new database.
        let store = SimulatedObjectStore::versioned(Schedule::Scripted(
            [(request.clone(), Fate::FailBefore(Failure::Server))].into(),
        ));
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = open(cache.path(), &store, &clock);
        let family = engine.get_column_family("default").expect("default family");
        let mut write = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        write
            .put(keys[0].to_vec(), keys[0].to_vec(), None)
            .expect("put");
        write.commit(WriteOptions::best_effort()).expect("commit");
        let flushed = engine.flush_cf(&family);

        // Assert: a definite failure may be retried, but none may fence.
        assert!(store.trace().iter().any(|(_, fate)| *fate != Fate::Normal));
        assert!(
            !matches!(
                flushed,
                Err(MidgeError::OutcomeUnknown(_) | MidgeError::Fenced(_))
            ),
            "{request:?}: {flushed:?}"
        );
        flush_disjoint(&engine, &keys);
        engine
            .shutdown(SHUTDOWN)
            .expect("shut down after the fault");
        let empty = tempfile::tempdir().expect("create empty cache");
        let mut reopened = open(empty.path(), &store, &clock);
        assert_keys(&reopened, &keys);
        reopened
            .shutdown(SHUTDOWN)
            .expect("shut down reopened engine");
    }
}

#[test]
fn should_keep_the_writer_when_one_upload_fails_while_a_family_is_dropped() {
    // Arrange: the drop retires the family's WAL segment and keeps the later
    // one, so it stages a new WAL history as well as a new catalog.
    let clock = SimulatedClock::new();
    let drop_one = |schedule: Schedule| {
        let store = SimulatedObjectStore::versioned(schedule);
        let cache = tempfile::tempdir().expect("create cache");
        let engine = open(cache.path(), &store, &clock);
        let family = engine
            .create_column_family("doomed")
            .expect("create family");
        let kept = engine.get_column_family("default").expect("default family");
        for (id, key) in [(family.id(), b"gone"), (kept.id(), b"kept")] {
            let mut write = engine
                .begin_tx(id, TransactionMode::ReadWrite)
                .expect("begin write");
            write.put(key.to_vec(), key.to_vec(), None).expect("put");
            write.commit(WriteOptions::cloud_strict()).expect("commit");
        }
        let before = store.trace().len();
        let dropped = engine.drop_column_family_discarding_unflushed(family.id());
        let uploads: Vec<_> = store.trace()[before..]
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::Put
                    && ["HISTORY-", "MANIFEST-", "INTENTS-", "roots/"]
                        .iter()
                        .any(|kind| request.key.starts_with(&format!("outage/{kind}")))
            })
            .cloned()
            .collect();
        (store, cache, engine, family.id(), dropped, uploads)
    };
    let (_, _control_cache, mut control, _, dropped, uploads) = drop_one(Schedule::Eager);
    dropped.expect("drop without a fault");
    control.shutdown(SHUTDOWN).expect("shut down control");
    assert!(uploads.iter().any(|(id, _)| id.key.contains("HISTORY-")));

    for (request, _) in uploads {
        for fate in [
            Fate::FailBefore(Failure::Server),
            Fate::FailAfter(Failure::Timeout),
        ] {
            // Act
            let (store, _cache, mut engine, doomed, dropped, uploads) =
                drop_one(Schedule::Scripted([(request.clone(), fate)].into()));

            // Assert: nothing was selected, so the drop can be repeated.
            assert!(uploads.iter().any(|(_, applied)| *applied == fate));
            assert!(
                !matches!(
                    dropped,
                    Err(MidgeError::OutcomeUnknown(_) | MidgeError::Fenced(_))
                ),
                "{request:?} {fate:?}: {dropped:?}"
            );
            if dropped.is_err() {
                engine
                    .drop_column_family_discarding_unflushed(doomed)
                    .expect("repeat the drop");
            }
            flush_disjoint(&engine, &[b"later"]);
            engine
                .shutdown(SHUTDOWN)
                .expect("shut down after the fault");
            let empty = tempfile::tempdir().expect("create empty cache");
            let mut reopened = open(empty.path(), &store, &clock);
            assert!(reopened.get_column_family("doomed").is_none());
            assert_keys(&reopened, &[b"kept", b"later"]);
            reopened
                .shutdown(SHUTDOWN)
                .expect("shut down reopened engine");
        }
    }
}
