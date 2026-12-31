//! The cloud-durable frontier API (#936): `Transaction::commit_with_sequence`,
//! `Engine::cloud_durable_sequence`, and `Engine::wait_cloud_durable`.
//!
//! The crash matrix in `docs/user-guides/transaction-durability-contract.md`
//! is exercised with the in-memory object-store simulator: a `cloud_async()`
//! write is visible at once, becomes cloud durable only when its upload lands,
//! and survives loss of the local cache only after that.
use cntryl_midge::__internal::simulation::{
    Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, CloudWritePolicy, Engine, MidgeError, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const LEASE_TTL: Duration = Duration::from_secs(18);

fn provider_options(
    cache: &Path,
    store: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> OpenOptions {
    provider_builder(cache, store, clock)
        .build()
        .expect("provider options")
}

fn provider_builder(
    cache: &Path,
    store: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> cntryl_midge::OpenOptionsBuilder {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "durable-wait/",
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .lease_ttl(LEASE_TTL)
    .background_compaction(false)
}

/// Every WAL object write lands only when the test lands it; everything else
/// is eager, so the engine opens and reads normally while uploads hang.
fn late_wal_uploads() -> Schedule {
    Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::Late],
        scope: vec!["durable-wait/wal/".to_string()],
        operations: vec![Operation::Put],
    }
}

fn commit_one(engine: &Engine, cf_id: u32, key: &[u8], value: &[u8]) -> u64 {
    commit_one_with(engine, cf_id, key, value, WriteOptions::cloud_async())
}

fn commit_one_with(
    engine: &Engine,
    cf_id: u32,
    key: &[u8],
    value: &[u8],
    options: WriteOptions,
) -> u64 {
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(key.to_vec(), value.to_vec(), None).expect("put");
    tx.commit_with_sequence(options).expect("cloud commit")
}

fn read_one(engine: &Engine, cf_id: u32, key: &[u8]) -> Option<bytes::Bytes> {
    engine
        .begin_tx(cf_id, TransactionMode::ReadOnly)
        .expect("begin read")
        .get(key)
        .expect("get")
}

#[test]
fn should_fsync_async_writes_when_remote_publication_is_delayed() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let options = provider_builder(cache.path(), &store, &clock)
        .transaction_memory_pool_size(8 * 1024)
        .build()
        .expect("provider options");
    let engine = Engine::open(options).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    store.set_schedule(late_wal_uploads());

    for bytes in [1, 8 * 1024] {
        // Act
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin");
        for index in 0..4 {
            tx.put(vec![index], vec![b'x'; bytes], None).expect("put");
        }
        let sequence = tx
            .commit_with_sequence(WriteOptions::cloud_async())
            .expect("commit");
        let metrics = engine.metrics().get_runtime_metrics().expect("metrics");

        // Assert
        assert!(metrics.wal_last_synced_seq >= sequence);
        assert!(metrics.wal_local_durable_seq >= sequence);
        assert!(engine.cloud_durable_sequence().unwrap() < sequence);
        assert_eq!(read_one(&engine, cf_id, &[3]).unwrap().len(), bytes);
    }
    store.set_schedule(Schedule::Eager);
    drop(engine);
}

#[test]
fn should_keep_caller_chosen_acknowledgment_boundaries_when_cloud_transactions_mix() {
    // Arrange: keep the automatic seal out of the foreground assertions.
    let cache = tempfile::tempdir().expect("cache");
    let fresh_cache = tempfile::tempdir().expect("fresh cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let options = provider_builder(cache.path(), &store, &clock)
        .cloud_write_policy(CloudWritePolicy {
            wal_seal_max_flush_delay: Duration::from_mins(10),
            ..CloudWritePolicy::default()
        })
        .build()
        .expect("provider options");
    let engine = Engine::open(options).expect("open");
    let buffered_cf = engine.create_column_family("replayable").unwrap();
    let async_cf = engine.create_column_family("local-ack").unwrap();
    let strict_cf = engine.create_column_family("remote-ack").unwrap();
    let before = engine.metrics().get_runtime_metrics().unwrap().latency;

    // Act and check the frontier at each caller's boundary.
    let buffered = commit_one_with(
        &engine,
        buffered_cf.id(),
        b"buffered",
        b"v",
        WriteOptions::cloud_buffered(),
    );
    assert_eq!(
        read_one(&engine, buffered_cf.id(), b"buffered"),
        Some(bytes::Bytes::from_static(b"v"))
    );
    let buffered_metrics = engine.metrics().get_runtime_metrics().unwrap();
    assert!(buffered_metrics.wal_last_synced_seq < buffered);
    assert!(buffered_metrics.wal_local_durable_seq < buffered);
    assert_eq!(
        buffered_metrics.latency.commit_buffered.count,
        before.commit_buffered.count + 1
    );
    assert!(engine.cloud_durable_sequence().unwrap() < buffered);

    let local = commit_one(&engine, async_cf.id(), b"local-durable", b"v");
    assert!(
        engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .wal_local_durable_seq
            >= local
    );
    assert!(engine.cloud_durable_sequence().unwrap() < buffered);

    let remote = commit_one_with(
        &engine,
        strict_cf.id(),
        b"cloud-durable",
        b"v",
        WriteOptions::cloud_strict(),
    );
    assert!(engine.cloud_durable_sequence().unwrap() >= remote);
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    drop(engine);
    drop(cache);
    clock.advance(LEASE_TTL * 2);
    let mut successor = Engine::open(provider_options(fresh_cache.path(), &published, &clock))
        .expect("reopen without the old cache");

    // Assert: the published WAL covers the full mixed sequence, including
    // the buffered transaction whose own acknowledgment never waited for it.
    for (family, key) in [
        ("replayable", b"buffered".as_slice()),
        ("local-ack", b"local-durable"),
        ("remote-ack", b"cloud-durable"),
    ] {
        let cf_id = successor.get_column_family(family).unwrap().id();
        assert_eq!(
            read_one(&successor, cf_id, key),
            Some(bytes::Bytes::from_static(b"v"))
        );
    }
    successor
        .shutdown(Duration::from_secs(10))
        .expect("shutdown");
}

#[test]
fn should_publish_cloud_buffered_spilled_writes_when_the_background_seal_is_due() {
    // Arrange: force the write to spill before commit and let the normal
    // pending-write threshold wake the cloud publisher.
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let options = provider_builder(cache.path(), &store, &clock)
        .transaction_memory_pool_size(8 * 1024)
        .cloud_write_policy(CloudWritePolicy {
            wal_seal_max_pending_writes: 1,
            ..CloudWritePolicy::default()
        })
        .build()
        .expect("provider options");
    let mut engine = Engine::open(options).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin");
    for key in 0..4_u8 {
        tx.put(vec![key], vec![key; 8 * 1024], None).expect("put");
    }

    // Act: observe the frontier without asking the engine to force a seal.
    let sequence = tx
        .commit_with_sequence(WriteOptions::cloud_buffered())
        .expect("commit");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while engine.cloud_durable_sequence().unwrap() < sequence {
        assert!(
            std::time::Instant::now() < deadline,
            "background WAL publication did not reach {sequence}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // Assert
    assert!(
        engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .wal_local_durable_seq
            >= sequence
    );
    for key in 0..4_u8 {
        assert_eq!(
            read_one(&engine, cf_id, &[key]).unwrap().as_ref(),
            &[key; 8 * 1024]
        );
    }
    engine.shutdown(Duration::from_secs(10)).expect("shutdown");
}

#[test]
fn should_cover_commit_sequence_given_cloud_async_write_when_its_upload_lands() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();

    // Act
    let sequence = commit_one(&engine, cf_id, b"k", b"v");
    let covered = engine
        .wait_cloud_durable(sequence, Duration::from_secs(10))
        .expect("wait");

    // Assert: the wait returns once the frontier covers the commit, the
    // frontier query agrees, and the write was visible all along.
    assert!(covered, "eager uploads must cover sequence {sequence}");
    let frontier = engine.cloud_durable_sequence().expect("frontier");
    assert!(
        frontier >= sequence,
        "frontier {frontier} must cover the committed sequence {sequence}"
    );
    assert_eq!(
        read_one(&engine, cf_id, b"k"),
        Some(bytes::Bytes::from_static(b"v"))
    );
    engine.shutdown(Duration::from_secs(10)).expect("shutdown");
}

#[test]
fn should_report_not_covered_given_late_wal_uploads_when_wait_times_out() {
    // Arrange: open eagerly (startup publishes the WAL catalog), then hang
    // every later WAL object write.
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    store.set_schedule(late_wal_uploads());

    // Act
    let sequence = commit_one(&engine, cf_id, b"k", b"v");
    let visible = read_one(&engine, cf_id, b"k");
    let covered = engine
        .wait_cloud_durable(sequence, Duration::from_millis(500))
        .expect("wait");
    let frontier = engine.cloud_durable_sequence().expect("frontier");

    // Assert: visible at once, not cloud durable while the upload hangs, and
    // the wait says so instead of pretending.
    assert_eq!(visible, Some(bytes::Bytes::from_static(b"v")));
    assert!(!covered, "a hung upload must not report cloud durability");
    assert!(
        frontier < sequence,
        "frontier {frontier} must stay below the unacknowledged sequence {sequence}"
    );
    drop(engine);
}

#[test]
fn should_release_read_only_snapshot_when_strict_commit_observes_a_late_upload() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    store.set_schedule(late_wal_uploads());
    let sequence = commit_one(&engine, cf_id, b"k", b"v");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.late_requests().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "WAL upload never started"
        );
        assert!(!engine
            .wait_cloud_durable(sequence, Duration::from_millis(100))
            .expect("wait for upload attempt"));
    }
    let reader = engine
        .begin_tx(cf_id, TransactionMode::ReadOnly)
        .expect("begin");
    assert_eq!(
        reader.get(b"k").unwrap(),
        Some(bytes::Bytes::from_static(b"v"))
    );

    // Act
    let snapshot = reader.commit_with_sequence(WriteOptions::cloud_strict());

    // Assert
    assert_eq!(snapshot.expect("read-only commit"), sequence);
    let metrics = engine.metrics().get_runtime_metrics().expect("metrics");
    assert_eq!(metrics.active_snapshots, 0);
    assert!(metrics.wal_cloud_durable_seq < sequence);
    store.set_schedule(Schedule::Eager);
    assert!(store.land_late_effects() > 0);
    assert!(engine
        .wait_cloud_durable(sequence, Duration::from_secs(10))
        .expect("wait for coverage"));
    engine.shutdown(Duration::from_secs(10)).expect("shutdown");
}

#[test]
fn should_lose_unacknowledged_cloud_async_write_given_cache_loss_when_successor_opens() {
    assert_successor_recovers_only_the_published_prefix(WriteOptions::cloud_async());
}

#[test]
fn should_replay_only_published_cloud_buffered_writes_when_the_old_cache_is_lost() {
    assert_successor_recovers_only_the_published_prefix(WriteOptions::cloud_buffered());
}

fn assert_successor_recovers_only_the_published_prefix(options: WriteOptions) {
    // Arrange: hold the upload after the write is visible.
    let cache = tempfile::tempdir().expect("cache");
    let fresh_cache = tempfile::tempdir().expect("fresh cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    // A covered sentinel proves the successor really opens the predecessor's
    // published state, not an empty store.
    let sentinel = commit_one(&engine, cf_id, b"sentinel", b"published");
    assert!(engine
        .wait_cloud_durable(sentinel, Duration::from_secs(10))
        .expect("sentinel wait"));
    store.set_schedule(late_wal_uploads());
    let sequence = commit_one_with(&engine, cf_id, b"k", b"v", options);
    assert_eq!(
        read_one(&engine, cf_id, b"k"),
        Some(bytes::Bytes::from_static(b"v"))
    );
    assert!(!engine
        .wait_cloud_durable(sequence, Duration::from_millis(500))
        .expect("wait"));

    // Act: the writer's cache is lost; a successor opens from what the cloud
    // actually holds, after the predecessor's lease could have lapsed.
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    drop(engine);
    drop(cache);
    clock.advance(LEASE_TTL * 2);
    let mut successor = Engine::open(provider_options(fresh_cache.path(), &published, &clock))
        .expect("successor opens from the published cloud state");

    // Assert: the successor recovers the published prefix of the WAL.
    let cf_id = successor
        .get_column_family("default")
        .expect("default")
        .id();
    assert_eq!(
        read_one(&successor, cf_id, b"sentinel"),
        Some(bytes::Bytes::from_static(b"published")),
        "the successor must see the predecessor's covered write"
    );
    assert_eq!(read_one(&successor, cf_id, b"k"), None);
    let successor_frontier = successor.cloud_durable_sequence().expect("frontier");
    assert!(
        (sentinel..sequence).contains(&successor_frontier),
        "successor frontier {successor_frontier} must cover the sentinel {sentinel} but not the unacknowledged sequence {sequence}"
    );
    successor
        .shutdown(Duration::from_secs(10))
        .expect("shutdown successor");
}

#[test]
fn should_keep_acknowledged_cloud_async_write_given_cache_loss_when_wait_returned_covered() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let fresh_cache = tempfile::tempdir().expect("fresh cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    let sequence = commit_one(&engine, cf_id, b"k", b"v");
    assert!(engine
        .wait_cloud_durable(sequence, Duration::from_secs(10))
        .expect("wait"));

    // Act
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    drop(engine);
    drop(cache);
    clock.advance(LEASE_TTL * 2);
    let mut successor = Engine::open(provider_options(fresh_cache.path(), &published, &clock))
        .expect("successor opens from the published cloud state");

    // Assert: a covered sequence survives the cache.
    let cf_id = successor
        .get_column_family("default")
        .expect("default")
        .id();
    assert_eq!(
        read_one(&successor, cf_id, b"k"),
        Some(bytes::Bytes::from_static(b"v"))
    );
    successor
        .shutdown(Duration::from_secs(10))
        .expect("shutdown successor");
}

#[test]
fn should_reject_cloud_frontier_queries_given_local_storage_when_called() {
    // Arrange
    let dir = tempfile::tempdir().expect("dir");
    let engine = Engine::open(
        OpenOptions::local(dir.path())
            .background_compaction(false)
            .build()
            .expect("options"),
    )
    .expect("open");

    // Act
    let frontier = engine.cloud_durable_sequence();
    let wait = engine.wait_cloud_durable(1, Duration::from_millis(10));

    // Assert
    assert!(
        matches!(frontier, Err(MidgeError::InvalidArgument(_))),
        "{frontier:?}"
    );
    assert!(
        matches!(wait, Err(MidgeError::InvalidArgument(_))),
        "{wait:?}"
    );
}

#[test]
fn should_return_increasing_assigned_sequences_given_local_writes_when_committed() {
    // Arrange
    let dir = tempfile::tempdir().expect("dir");
    let engine = Engine::open(
        OpenOptions::local(dir.path())
            .background_compaction(false)
            .build()
            .expect("options"),
    )
    .expect("open");
    let cf_id = engine.create_column_family("seq").expect("cf").id();

    // Act
    let mut sequences = Vec::new();
    for i in 0_u32..5 {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(i.to_be_bytes().to_vec(), b"v".to_vec(), None)
            .expect("put");
        sequences.push(
            tx.commit_with_sequence(WriteOptions::sync())
                .expect("sync commit"),
        );
    }
    let read_only = engine
        .begin_tx(cf_id, TransactionMode::ReadOnly)
        .expect("begin read-only")
        .commit_with_sequence(WriteOptions::sync())
        .expect("read-only commit");

    // Assert: each write got a later sequence, none exceeds the committed
    // sequence, and a commit without writes reports a sequence at or below it.
    let committed = engine
        .metrics()
        .get_runtime_metrics()
        .expect("metrics")
        .current_sequence;
    for pair in sequences.windows(2) {
        assert!(pair[0] < pair[1], "sequences must increase: {sequences:?}");
    }
    assert!(sequences[4] <= committed);
    assert!(read_only <= committed);
}

#[test]
fn should_accept_an_assertion_only_strict_commit_when_a_flushed_best_effort_load_came_last() {
    // Arrange: a bulk load that skipped the WAL and is durable in an SST.
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let family = engine.get_column_family("default").expect("default");
    let cf_id = family.id();
    let mut load = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin load");
    load.put(b"k".to_vec(), b"v".to_vec(), None).expect("put");
    let loaded = load
        .commit_with_sequence(WriteOptions::best_effort())
        .expect("best_effort commit");
    engine.flush_cf(&family).expect("flush the load");

    // Act
    let mut outcomes = Vec::new();
    for _ in 0..3 {
        let mut check = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin check");
        check
            .assert_value(b"k".to_vec(), Some(b"v".to_vec()))
            .expect("assert");
        outcomes.push(check.commit(WriteOptions::cloud_strict()));
    }
    let wait = engine.wait_cloud_durable(loaded, Duration::from_secs(10));

    // Assert
    assert!(
        outcomes.iter().all(Result::is_ok),
        "the asserted value is unchanged, but the commits returned {outcomes:?}; \
         wait_cloud_durable({loaded}) = {wait:?}"
    );
    assert!(
        matches!(wait, Ok(true)),
        "the published flush covers the load: {wait:?}"
    );
}

#[test]
fn should_not_report_a_best_effort_commit_as_cloud_durable_when_a_later_logged_commit_is_published()
{
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let fresh_cache = tempfile::tempdir().expect("fresh cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(b"unlogged".to_vec(), b"v".to_vec(), None)
        .expect("put");
    let unlogged = tx
        .commit_with_sequence(WriteOptions::best_effort())
        .expect("best_effort commit");
    let logged = commit_one(&engine, cf_id, b"logged", b"v");
    assert!(engine
        .wait_cloud_durable(logged, Duration::from_secs(10))
        .expect("wait for the logged commit"));

    // Act: ask about the commit that skipped the WAL, then lose the cache.
    let answer = engine.wait_cloud_durable(unlogged, Duration::from_secs(1));
    let frontier = engine.cloud_durable_sequence().expect("frontier");
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    drop(engine);
    drop(cache);
    clock.advance(LEASE_TTL * 2);
    let successor = Engine::open(provider_options(fresh_cache.path(), &published, &clock))
        .expect("successor opens");
    let cf_id = successor
        .get_column_family("default")
        .expect("default")
        .id();
    let survived = read_one(&successor, cf_id, b"unlogged");

    // Assert
    assert!(
        survived.is_some() || !matches!(answer, Ok(true)),
        "wait_cloud_durable({unlogged}) = {answer:?} with frontier {frontier}, \
         but the commit did not survive cache loss"
    );
}

fn load_one(engine: &Engine, cf_id: u32, key: &[u8]) -> u64 {
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin load");
    tx.put(key.to_vec(), b"v".to_vec(), None).expect("put");
    tx.commit_with_sequence(WriteOptions::best_effort())
        .expect("best_effort commit")
}

#[test]
fn should_keep_a_logged_commit_durable_when_other_families_alternate_unlogged_writes() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let a = engine.create_column_family("a").expect("family A");
    let b = engine.create_column_family("b").expect("family B");
    load_one(&engine, a.id(), b"first");
    let durable = commit_one(&engine, 0, b"logged", b"v");
    assert!(engine
        .wait_cloud_durable(durable, Duration::from_secs(10))
        .expect("first wait"));

    // Act
    for i in 0_u32..4096 {
        load_one(&engine, a.id(), &i.to_be_bytes());
        load_one(&engine, b.id(), &i.to_be_bytes());
    }
    let frontier = engine.cloud_durable_sequence().expect("frontier");
    let second = engine
        .wait_cloud_durable(durable, Duration::from_secs(1))
        .expect("second wait");
    engine.shutdown(Duration::from_secs(10)).expect("shutdown");

    // Assert
    assert!(frontier >= durable);
    assert!(second, "commit {durable} already covered at {frontier}");
}

#[test]
fn should_recover_a_compressible_entry_at_the_size_limit_when_the_cache_is_lost() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let fresh = tempfile::tempdir().expect("fresh cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let options = |dir: &Path, store: &SimulatedObjectStore| {
        provider_builder(dir, store, &clock)
            .memory_budget(cntryl_midge::MemoryBudget::Bytes(2 * 1024 * 1024 * 1024))
            .build()
            .expect("options")
    };
    let engine = Engine::open(options(cache.path(), &store)).expect("open");
    let mut tx = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("begin");
    // The largest entry admitted for a three-byte key fits the WAL only after compression.
    let len = 64 * 1024 * 1024 - 31 - 3;
    tx.put(b"one".to_vec(), vec![7; len], None).expect("put");

    // Act
    tx.commit(WriteOptions::cloud_strict())
        .expect("commit compressed value");
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    drop(engine);
    clock.advance(LEASE_TTL * 2);
    let mut successor = Engine::open(options(fresh.path(), &published)).expect("recover");

    // Assert
    let recovered = read_one(&successor, 0, b"one").expect("committed key");
    assert_eq!(recovered.len(), len);
    assert!(recovered.iter().all(|&byte| byte == 7));
    successor
        .shutdown(Duration::from_secs(10))
        .expect("shutdown");
}

/// `cloud_strict()` commit that only asserts that `key` still has its value.
fn assert_one(engine: &Engine, cf_id: u32, key: &[u8]) -> Result<(), MidgeError> {
    let mut check = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin check");
    check
        .assert_value(key.to_vec(), Some(b"v".to_vec()))
        .expect("assert");
    check.commit(WriteOptions::cloud_strict())
}

#[test]
fn should_finish_a_wait_for_a_best_effort_commit_when_its_flush_is_published() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let family = engine.get_column_family("default").expect("default");
    let loaded = load_one(&engine, family.id(), b"k");
    let early = engine.wait_cloud_durable(loaded, Duration::from_millis(200));

    // Act: some callers wait while another one flushes.
    let waited = std::thread::scope(|scope| {
        let waiters = [(); 4]
            .map(|()| scope.spawn(|| engine.wait_cloud_durable(loaded, Duration::from_secs(60))));
        while engine
            .cloud_durable_sequence()
            .is_ok_and(|frontier| frontier < loaded)
        {
            // Later logged commits move the frontier past the load.
            commit_one(&engine, family.id(), b"logged", b"v");
            std::thread::sleep(Duration::from_millis(20));
        }
        let still_waiting = waiters.iter().all(|waiter| !waiter.is_finished());
        engine.flush_cf(&family).expect("flush the load");
        let answers = waiters.map(|waiter| waiter.join().expect("waiter"));
        (still_waiting, answers)
    });

    // Assert
    assert!(matches!(early, Ok(false)), "{early:?}");
    let (still_waiting, answers) = waited;
    assert!(still_waiting, "the frontier alone does not end the wait");
    assert!(
        answers.iter().all(|answer| matches!(answer, Ok(true))),
        "{answers:?}"
    );
}

#[test]
fn should_ask_for_a_flush_when_an_assertion_only_strict_commit_follows_an_unflushed_load() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let family = engine.get_column_family("default").expect("default");
    let other = engine.create_column_family("other").expect("other family");
    commit_one(&engine, other.id(), b"k", b"v");
    load_one(&engine, family.id(), b"k");

    // Act
    let unflushed = assert_one(&engine, family.id(), b"k");
    let other_family = assert_one(&engine, other.id(), b"k");
    engine.flush_cf(&family).expect("flush the load");
    let flushed = assert_one(&engine, family.id(), b"k");

    // Assert
    assert!(
        matches!(&unflushed, Err(MidgeError::Busy(message)) if message.contains("flush")),
        "a retryable error that names the flush: {unflushed:?}"
    );
    assert!(
        other_family.is_ok(),
        "the load is in another family: {other_family:?}"
    );
    assert!(flushed.is_ok(), "{flushed:?}");
}

#[test]
fn should_report_not_covered_when_a_logged_commit_before_a_flushed_load_is_not_uploaded() {
    // Arrange: the newest commit is a flushed load. The logged commit before
    // it cannot reach the cloud.
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let loads = engine.create_column_family("loads").expect("loads");
    let cf_id = engine.get_column_family("default").expect("default").id();
    store.set_schedule(late_wal_uploads());
    let logged = commit_one(&engine, cf_id, b"k", b"v");
    let loaded = load_one(&engine, loads.id(), b"k");
    engine.flush_cf(&loads).expect("flush the load");

    // Act
    let answer = engine.wait_cloud_durable(loaded, Duration::from_millis(500));

    // Assert
    assert!(
        matches!(answer, Ok(false)),
        "commit {logged} is not in the cloud: {answer:?}"
    );
    store.set_schedule(Schedule::Eager);
    for sequence in [logged, loaded] {
        assert!(engine
            .wait_cloud_durable(sequence, Duration::from_secs(20))
            .unwrap());
    }
    assert!(store.land_late_effects() > 0);
    engine.shutdown(Duration::from_secs(20)).expect("shutdown");
    let empty = tempfile::tempdir().expect("fresh cache");
    let reopened = Engine::open(provider_options(empty.path(), &store, &clock)).expect("reopen");
    for id in [cf_id, loads.id()] {
        assert_eq!(read_one(&reopened, id, b"k").as_deref(), Some(&b"v"[..]));
    }
}

#[test]
fn should_report_not_covered_when_no_commit_has_the_sequence() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let cf_id = engine.get_column_family("default").expect("default").id();
    let sequence = commit_one(&engine, cf_id, b"k", b"v");

    // Act
    let answer = engine.wait_cloud_durable(sequence + 1000, Duration::from_secs(10));

    // Assert
    assert!(matches!(answer, Ok(false)), "{answer:?}");
}

#[test]
fn should_stop_waiting_for_a_best_effort_commit_when_its_family_is_dropped() {
    // Arrange
    let cache = tempfile::tempdir().expect("cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(provider_options(cache.path(), &store, &clock)).expect("open");
    let loads = engine.create_column_family("loads").expect("loads");
    let loaded = load_one(&engine, loads.id(), b"k");
    let before = engine.wait_cloud_durable(loaded, Duration::from_millis(200));

    // Act: the drop is in the cloud, and with it the end of the commit.
    engine
        .drop_column_family_discarding_unflushed(loads.id())
        .expect("drop the family");
    let after = engine.wait_cloud_durable(loaded, Duration::from_secs(10));

    // Assert
    assert!(matches!(before, Ok(false)), "{before:?}");
    assert!(matches!(after, Ok(true)), "{after:?}");
}
