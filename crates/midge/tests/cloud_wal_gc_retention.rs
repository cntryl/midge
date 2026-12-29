mod common;
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_durability::selection::Root;
use common::selected_cloud_root;
use std::time::{Duration, Instant};

fn put(engine: &Engine, cf: u32, key: &[u8], value: &[u8]) {
    let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite).unwrap();
    tx.put(key.to_vec(), value.to_vec(), None).unwrap();
    tx.commit(WriteOptions::cloud_strict()).unwrap();
}

#[test]
fn should_retire_cloud_wal_after_compaction_collects_tombstones_before_idle_family_flush() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "gc-retention")
        .background_compaction(false)
        .with_memtable_size_limit(1024 * 1024)
        .build()
        .unwrap();
    let mut engine = Engine::open(options).unwrap();
    let idle = engine.create_column_family("idle").unwrap();
    let data = engine.create_column_family("data").unwrap();
    put(&engine, idle.id(), b"idle", b"unflushed");
    for value in [b"one".as_slice(), b"two", b"three"] {
        put(&engine, data.id(), b"deleted", value);
        engine.flush_cf(&data).unwrap();
    }
    let mut tx = engine
        .begin_tx(data.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.delete(b"deleted".to_vec()).unwrap();
    let deleted = tx
        .commit_with_sequence(WriteOptions::cloud_strict())
        .unwrap();
    engine.flush_cf(&data).unwrap();
    engine.compact_all().unwrap();
    assert!(
        engine
            .metrics()
            .get_storage_layout()
            .unwrap()
            .levels
            .iter()
            .flat_map(|level| &level.files)
            .all(|file| file.cf_id != data.id()),
        "a fully deleted family must have no selected tables after compaction"
    );
    let read = engine
        .begin_tx(data.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert!(read.get(b"deleted").unwrap().is_none());
    drop(read);
    let original = selected_cloud_root(directory.path());
    assert!(original.wal.is_some());
    assert_eq!(original.retired, 0, "the idle family pins the whole chain");
    assert!(wal_objects(directory.path()).len() >= 4);

    // Act
    engine.flush_cf(&idle).unwrap();
    let retired = wait_for_retirement(directory.path(), &original, deleted);
    engine.shutdown(Duration::from_secs(30)).unwrap();

    // Assert
    assert!(retired.wal.is_none());
    assert_ne!(retired.anchor, original.anchor);
}

fn options(root: &std::path::Path) -> cntryl_midge::OpenOptions {
    OpenOptions::cloud_simulated(root, "bucket", "gc-retention")
        .background_compaction(false)
        .with_memtable_size_limit(1024 * 1024)
        .build()
        .unwrap()
}

fn wal_objects(root: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    std::fs::read_dir(root.join("cloud_store/wal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .map(|path| {
            let bytes = std::fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

fn wait_for_retirement(root: &std::path::Path, original: &Root, through: u64) -> Root {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let selected = selected_cloud_root(root);
        if selected.wal.is_none()
            && selected.retired > original.retired
            && selected.anchor_sequence >= through
        {
            assert_ne!(selected.anchor, original.anchor);
            return selected;
        }
        assert!(
            Instant::now() < deadline,
            "pinned history remains selected: {selected:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn should_retire_owned_wal_when_only_its_dropped_family_needed_replay() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let mut writer = Engine::open(options(root)).unwrap();
    let family = writer.create_column_family("discard").unwrap();
    put(&writer, family.id(), b"published", b"discarded");
    let selected = selected_cloud_root(root);
    let files = wal_objects(root);
    assert_eq!(files.len(), 1);
    let through = writer
        .metrics()
        .get_durability_frontiers()
        .wal_cloud_durable_seq;
    assert!(through > 0 && selected.wal.is_some());

    // Act
    writer
        .drop_column_family_discarding_unflushed(family.id())
        .unwrap();
    let dropped = selected_cloud_root(root);
    writer.shutdown(Duration::from_secs(30)).unwrap();
    drop(writer);

    // Assert
    assert!(dropped.wal.is_none(), "drop did not retire covered history");
    assert!(dropped.retired > selected.retired);
    assert!(dropped.anchor_sequence >= through);
    assert!(files.keys().all(|path| !path.exists()));
    clear_caches(root);
    let mut reopened = Engine::open(options(root)).unwrap();
    assert!(reopened.get_column_family("discard").is_none());
    reopened.shutdown(Duration::from_secs(30)).unwrap();
}

#[test]
fn should_remove_exact_unpinned_remote_wal_when_the_writer_retires_its_own_history() {
    // Arrange, Act, Assert
    assert_same_owner_reclamation(true, 1);
}

#[test]
fn should_remove_exact_unpinned_remote_wal_when_shutdown_follows_retirement_immediately() {
    // Arrange, Act, Assert
    assert_same_owner_reclamation(false, 1);
}

#[test]
fn should_reclaim_every_owned_wal_when_one_flush_retires_more_than_64_segments() {
    // Arrange, Act, Assert
    assert_same_owner_reclamation(false, 65);
}

fn assert_same_owner_reclamation(wait_for_idle: bool, segments: u32) {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let mut writer = Engine::open(options(root)).unwrap();
    let cf = writer.get_column_family("default").unwrap();
    for index in 0..segments {
        put(&writer, cf.id(), &index.to_be_bytes(), b"value");
    }
    let selected = selected_cloud_root(root);
    let files = wal_objects(root);
    assert_eq!(files.len(), segments as usize);
    let through = writer
        .metrics()
        .get_durability_frontiers()
        .wal_cloud_durable_seq;
    assert!(through > 0 && selected.wal.is_some());

    // Act
    writer.flush_cf(&cf).unwrap();
    wait_for_retirement(root, &selected, through);
    if wait_for_idle {
        let deadline = Instant::now() + Duration::from_secs(10);
        while files.keys().any(|path| path.exists()) {
            assert!(
                Instant::now() < deadline,
                "same-owner retirement did not reclaim its WAL"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    writer.shutdown(Duration::from_secs(30)).unwrap();
    drop(writer);

    // Assert
    assert!(
        files.keys().all(|path| !path.exists()),
        "an unpinned, retired WAL object remains"
    );
    clear_caches(root);
    let mut reopened = Engine::open(options(root)).unwrap();
    for index in 0..segments {
        assert_value(&reopened, cf.id(), &index.to_be_bytes(), Some(b"value"));
    }
    reopened.shutdown(Duration::from_secs(30)).unwrap();
}

fn assert_value(engine: &Engine, cf: u32, key: &[u8], expected: Option<&[u8]>) {
    let tx = engine.begin_tx(cf, TransactionMode::ReadOnly).unwrap();
    let actual = tx.get(key).unwrap();
    assert_eq!(actual.as_deref(), expected, "key {key:?}");
}

#[test]
fn should_reclaim_only_this_writers_tables_when_a_predecessor_may_still_have_readers() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let flush = |engine: &Engine, name: &str| {
        let cf = engine.create_column_family(name).unwrap();
        put(engine, cf.id(), b"published", name.as_bytes());
        engine.flush_cf(&cf).unwrap();
        let layout = engine.metrics().get_storage_layout().unwrap();
        let mut tables = layout
            .levels
            .iter()
            .flat_map(|level| &level.files)
            .filter(|file| file.cf_id == cf.id());
        let path = root
            .join("cloud_store/sst")
            .join(&tables.next().unwrap().name);
        assert!(tables.next().is_none());
        assert!(path.is_file());
        (cf.id(), path)
    };
    let mut first = Engine::open(options(root)).unwrap();
    let (old, inherited) = flush(&first, "old");
    let original = std::fs::read(&inherited).unwrap();
    first.shutdown(Duration::from_secs(30)).unwrap();
    drop(first);
    clear_caches(root);

    // Act
    let mut second = Engine::open(options(root)).unwrap();
    assert_value(&second, old, b"published", Some(b"old"));
    let (new, owned) = flush(&second, "new");
    second.drop_column_family(old).unwrap();
    second.drop_column_family(new).unwrap();
    second.shutdown(Duration::from_secs(30)).unwrap();
    drop(second);

    // Assert
    assert!(!owned.exists(), "the same-writer table was unpinned");
    assert_eq!(std::fs::read(inherited).unwrap(), original);
    clear_caches(root);
    let mut recovered = Engine::open(options(root)).unwrap();
    assert!(recovered.get_column_family("old").is_none());
    assert!(recovered.get_column_family("new").is_none());
    recovered.shutdown(Duration::from_secs(30)).unwrap();
}

fn clear_caches(root: &std::path::Path) {
    assert!(root.join("cache/ROOT").is_file());
    std::fs::remove_dir_all(root.join("cache")).unwrap();
}

fn retention_control(range: bool) {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let mut engine = Engine::open(options(root)).unwrap();
    let idle = engine.create_column_family("idle").unwrap();
    let data = engine.create_column_family("data").unwrap();
    put(&engine, idle.id(), b"idle", b"unflushed");
    for value in [b"one".as_slice(), b"two", b"three"] {
        put(&engine, data.id(), b"deleted-a", value);
        put(&engine, data.id(), b"deleted-b", value);
        put(&engine, data.id(), value, value);
        engine.flush_cf(&data).unwrap();
    }
    let mut tx = engine
        .begin_tx(data.id(), TransactionMode::ReadWrite)
        .unwrap();
    if range {
        tx.delete_range(b"deleted-".to_vec(), b"deleted-z".to_vec())
            .unwrap();
    } else {
        tx.delete(b"deleted-a".to_vec()).unwrap();
        tx.delete(b"deleted-b".to_vec()).unwrap();
    }
    let deleted = tx
        .commit_with_sequence(WriteOptions::cloud_strict())
        .unwrap();
    engine.flush_cf(&data).unwrap();
    let original = selected_cloud_root(root);
    assert!(original.wal.is_some());
    let pinned = wal_objects(root);
    assert!(pinned.len() >= 4);

    // Act: compact while the unrelated family pins every generation.
    engine.compact_all().unwrap();
    #[cfg(feature = "internal-testing")]
    assert!(
        raw::tombstone_sequences(root, &engine, data.id()).is_empty(),
        "WAL retention must not pin tombstones after a complete compaction"
    );
    assert_value(&engine, data.id(), b"deleted-a", None);
    assert_value(&engine, data.id(), b"deleted-b", None);
    assert_eq!(selected_cloud_root(root).wal, original.wal);
    assert_eq!(
        wal_objects(root),
        pinned,
        "compaction changed pinned WAL objects"
    );
    engine.flush_cf(&idle).unwrap();
    wait_for_retirement(root, &original, deleted);
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    clear_caches(root);
    let mut recovered = Engine::open(options(root)).unwrap();

    // Assert: a cold restart preserves every surviving acknowledged value and deletion.
    let data = recovered.get_column_family("data").unwrap();
    let idle = recovered.get_column_family("idle").unwrap();
    assert_value(&recovered, idle.id(), b"idle", Some(b"unflushed"));
    for value in [b"one".as_slice(), b"two", b"three"] {
        assert_value(&recovered, data.id(), value, Some(value));
    }
    assert_value(&recovered, data.id(), b"deleted-a", None);
    assert_value(&recovered, data.id(), b"deleted-b", None);
    recovered.shutdown(Duration::from_secs(30)).unwrap();
}

#[test]
fn should_preserve_point_deletion_when_compacted_wal_history_is_retired() {
    retention_control(false);
}

#[test]
fn should_preserve_range_deletion_when_compacted_wal_history_is_retired() {
    retention_control(true);
}

fn copy_fixture(source: &std::path::Path, destination: &std::path::Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_fixture(&entry.path(), &target);
        } else if entry.file_name() != "README.txt" {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn should_reject_unsupported_layout_when_opening_historical_pre_fix_gc_history() {
    // Arrange: preserve the original pre-FORMAT9 bytes and their stuck prefix.
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    copy_fixture(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/wal-tombstone-gc-9734fab3"),
        root,
    );
    let original = wal_objects(root);
    assert!(!original.is_empty());
    let lease_path = root.join("cloud_store/midge_primary_lease.json");
    let lease = std::fs::read(&lease_path).unwrap();
    let entries = std::fs::read_dir(root).unwrap().count();

    // Act
    let Err(error) = Engine::open(options(root)) else {
        panic!("historical layout must not be silently migrated");
    };

    // Assert
    assert!(
        matches!(error, cntryl_midge::MidgeError::CompatibilityError(_)),
        "{error:?}"
    );
    assert_eq!(std::fs::read(&lease_path).unwrap(), lease);
    assert_eq!(std::fs::read_dir(root).unwrap().count(), entries);
    assert_eq!(wal_objects(root), original);
}

fn current_proof_options(
    cache: &std::path::Path,
    store: &cntryl_midge::__internal::simulation::SimulatedObjectStore,
    clock: &cntryl_midge::__internal::simulation::SimulatedClock,
) -> OpenOptions {
    OpenOptions::cloud(
        cache,
        cntryl_midge::CloudStorageLocation::new(
            cntryl_midge::CloudProviderConfig::aws_s3_static(
                "bucket",
                "us-east-1",
                "key",
                "secret",
            ),
            "deletion-proof/",
        ),
    )
    .object_store_for_testing(std::sync::Arc::new(store.process()))
    .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
    .lease_ttl(Duration::from_secs(18))
    .background_compaction(false)
    .build()
    .unwrap()
}

fn proof_root(store: &cntryl_midge::__internal::simulation::SimulatedObjectStore) -> Root {
    use cntryl_midge_storage::cloud::CloudStorage;
    use std::sync::Arc;
    common::selected_remote_root(Arc::new(CloudStorage::new_with_timeout(
        Arc::new(store.process()),
        "deletion-proof/".into(),
        Duration::from_secs(20),
    )))
}

#[test]
fn should_keep_cloud_generations_when_disjoint_tables_promote_before_cold_restart() {
    use cntryl_midge::__internal::simulation::{
        Operation, Schedule, SimulatedClock, SimulatedObjectStore,
    };
    use std::collections::BTreeSet;

    // Arrange
    let cache = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(current_proof_options(cache.path(), &store, &clock)).unwrap();
    let family = engine.create_column_family("promote").unwrap();
    let at_level = |engine: &Engine, number| -> BTreeSet<_> {
        engine
            .metrics()
            .get_storage_layout()
            .unwrap()
            .levels
            .into_iter()
            .filter(|level| level.level == number)
            .flat_map(|level| level.files)
            .filter(|table| table.cf_id == family.id())
            .map(|table| table.name)
            .collect()
    };
    for key in [b"a", b"b", b"c"] {
        put(&engine, family.id(), key, key);
        engine.flush_cf(&family).unwrap();
    }
    let original = at_level(&engine, 0);
    assert_eq!(original.len(), 3);
    let start = store.trace().len();

    // Act
    engine.compact_all().unwrap();
    let trace = store.trace();
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    let fresh = tempfile::tempdir().unwrap();
    let mut reopened = Engine::open(current_proof_options(fresh.path(), &store, &clock)).unwrap();

    // Assert
    assert_eq!(at_level(&reopened, 1), original);
    assert!(at_level(&reopened, 0).is_empty());
    let mut checked = BTreeSet::new();
    for (request, _) in &trace[start..] {
        if let Some(name) = request.key.strip_prefix("deletion-proof/sst/") {
            if name != "NAMESPACE" {
                assert_eq!(request.operation, Operation::Head, "{request:?}");
                checked.insert(name.to_owned());
            }
        }
    }
    assert_eq!(checked, original);
    for key in [b"a", b"b", b"c"] {
        assert_value(&reopened, family.id(), key, Some(key));
    }
    reopened.shutdown(Duration::from_secs(30)).unwrap();
}

#[test]
fn should_replay_deletion_when_cold_restart_has_no_sst_proof() {
    use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};

    // Arrange: current-format committed WAL is the only deletion proof. The
    // compacted-history controls separately prove physical tombstone GC;
    // this legal preimage proves startup cannot infer coverage from absence.
    let cache = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = Engine::open(current_proof_options(cache.path(), &store, &clock)).unwrap();
    let idle = engine.create_column_family("idle").unwrap();
    let data = engine.create_column_family("data").unwrap();
    put(&engine, idle.id(), b"idle", b"unflushed");
    put(&engine, data.id(), b"deleted", b"old-value");
    let mut deletion = engine
        .begin_tx(data.id(), TransactionMode::ReadWrite)
        .unwrap();
    deletion.delete(b"deleted".to_vec()).unwrap();
    let deleted = deletion
        .commit_with_sequence(WriteOptions::cloud_strict())
        .unwrap();
    assert!(engine
        .metrics()
        .get_storage_layout()
        .unwrap()
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .all(|file| file.cf_id != data.id()));
    let image = store.image();
    let original = proof_root(&store);
    assert!(original.wal.is_some());
    assert_eq!(original.retired, 0);
    assert!(
        image
            .objects
            .keys()
            .filter(|key| key.starts_with("deletion-proof/wal/"))
            .count()
            >= 3
    );
    let recovered_store = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    drop(engine);
    clock.advance(Duration::from_secs(36));
    let fresh_cache = tempfile::tempdir().unwrap();

    // Act: the independent image excludes every cleanup effect of Drop.
    let mut recovered = Engine::open(current_proof_options(
        fresh_cache.path(),
        &recovered_store,
        &clock,
    ))
    .unwrap();
    assert_value(&recovered, data.id(), b"deleted", None);
    assert_value(&recovered, idle.id(), b"idle", Some(b"unflushed"));
    assert!(
        recovered
            .metrics()
            .get_recovery_metrics()
            .unwrap()
            .wal_recovery_records_replayed
            > 0
    );
    recovered
        .flush_cf(&recovered.get_column_family("data").unwrap())
        .unwrap();
    recovered
        .flush_cf(&recovered.get_column_family("idle").unwrap())
        .unwrap();
    recovered.shutdown(Duration::from_secs(30)).unwrap();
    drop(recovered);
    let cold_cache = tempfile::tempdir().unwrap();
    let mut reopened = Engine::open(current_proof_options(
        cold_cache.path(),
        &recovered_store,
        &clock,
    ))
    .unwrap();

    // Assert: published coverage survives another complete cache loss.
    assert_value(&reopened, data.id(), b"deleted", None);
    assert_value(&reopened, idle.id(), b"idle", Some(b"unflushed"));
    let retired = proof_root(&recovered_store);
    assert!(retired.wal.is_none());
    assert!(retired.retired > original.retired);
    assert!(retired.anchor_sequence >= deleted);
    reopened.shutdown(Duration::from_secs(30)).unwrap();
}

#[cfg(feature = "internal-testing")]
#[path = "cloud_wal_gc_retention/raw.rs"]
mod raw;

#[cfg(feature = "internal-testing")]
#[test]
fn should_collect_tombstones_while_unrelated_family_keeps_wal_pinned() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let mut engine = Engine::open(options(root)).unwrap();
    let idle = engine.create_column_family("idle").unwrap();
    let data = engine.create_column_family("data").unwrap();

    // Act: each cycle retires its WAL, then the next cycle compacts its proof.
    for cycle in 0..4 {
        let point = format!("point-{cycle}");
        let range = format!("range-{cycle}");
        let end = format!("range-{cycle}z");
        put(&engine, idle.id(), b"idle", b"pinned");
        for value in [b"one".as_slice(), b"two", b"three"] {
            put(&engine, data.id(), point.as_bytes(), value);
            put(&engine, data.id(), range.as_bytes(), value);
            // Force overlapping plans and keep an acknowledged survivor per cycle.
            put(&engine, data.id(), b"a-survivor", b"alive");
            put(&engine, data.id(), b"z-survivor", b"alive");
            engine.flush_cf(&data).unwrap();
        }
        let mut tx = engine
            .begin_tx(data.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.delete(point.as_bytes().to_vec()).unwrap();
        tx.delete_range(range.as_bytes().to_vec(), end.as_bytes().to_vec())
            .unwrap();
        let deleted = tx
            .commit_with_sequence(WriteOptions::cloud_strict())
            .unwrap();
        engine.flush_cf(&data).unwrap();
        let original = selected_cloud_root(root);
        assert!(original.wal.is_some());
        engine.compact_all().unwrap();

        // Assert: tombstones are collected while unrelated WAL remains authoritative.
        let recent = raw::tombstone_sequences(root, &engine, data.id());
        assert!(
            recent.is_empty(),
            "WAL still pinned collected tombstones: {recent:?}"
        );
        assert_eq!(selected_cloud_root(root).wal, original.wal);
        for prior in 0..=cycle {
            assert_value(
                &engine,
                data.id(),
                format!("point-{prior}").as_bytes(),
                None,
            );
            assert_value(
                &engine,
                data.id(),
                format!("range-{prior}").as_bytes(),
                None,
            );
        }
        assert_value(&engine, data.id(), b"a-survivor", Some(b"alive"));
        assert_value(&engine, data.id(), b"z-survivor", Some(b"alive"));
        engine.flush_cf(&idle).unwrap();
        wait_for_retirement(root, &original, deleted);
    }
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    clear_caches(root);
    let mut recovered = Engine::open(options(root)).unwrap();
    for cycle in 0..4 {
        assert_value(
            &recovered,
            data.id(),
            format!("point-{cycle}").as_bytes(),
            None,
        );
        assert_value(
            &recovered,
            data.id(),
            format!("range-{cycle}").as_bytes(),
            None,
        );
    }
    assert_value(&recovered, data.id(), b"a-survivor", Some(b"alive"));
    assert_value(&recovered, data.id(), b"z-survivor", Some(b"alive"));
    recovered.shutdown(Duration::from_secs(30)).unwrap();
}
