//! Cloud SST reclamation after compaction and protection of referenced objects.

use crate::cloud_sst_fixture::sst_object_names;
use crate::common::*;
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn should_collect_orphaned_cloud_objects_after_compaction() {
    eprintln!("\n=== Cloud GC: Collect Orphaned Objects ===");

    // Arrange: a real simulated cloud backend (filesystem-backed bucket),
    // not "local" mode standing in for it, so we can observe the actual
    // cloud object store before and after compaction.
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let db_path = temp_dir.path();
    let engine = Engine::open(
        OpenOptions::cloud_simulated(db_path, "test-bucket", "gc-orphan-objects")
            .background_compaction(false)
            .build()
            .expect("build simulated cloud options"),
    )
    .expect("open simulated cloud engine");
    let cf = engine.create_column_family("test").expect("create cf");

    // Write the same overlapping key range across four separate flushes.
    // Use four files so the fixture exceeds the derived default L0 trigger;
    // the overlapping keys make every bounded pass a genuine L0 -> L1 merge.
    for batch in 0..4 {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in 0..200 {
            let key = format!("cloudsst_key_{i:04}");
            tx.put(
                key.into_bytes(),
                format!("cloud_value_{batch}").into_bytes(),
                None,
            )
            .expect("put");
        }
        tx.commit(WriteOptions::cloud_async()).expect("commit");
        engine.flush_cf(&cf).expect("flush batch");
    }

    let cloud_sst_dir = db_path.join("cloud_store").join("sst");
    let before_objects = sst_object_names(&cloud_sst_dir);
    assert!(
        before_objects.len() >= 4,
        "expected all four flushed SSTs to be mirrored to cloud storage, got {before_objects:?}"
    );

    // Act: Compact. Each merge batch stays bounded, while compact_all walks
    // every batch until the logical L0 debt is clear.
    engine.compact_all().expect("compact_all");

    // The cloud delete of orphaned inputs runs on a background worker, so
    // poll until at least one pre-compaction object is gone and at least
    // one new object has appeared (bounded wait).
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut after_objects;
    loop {
        after_objects = sst_object_names(&cloud_sst_dir);
        let removed = before_objects.difference(&after_objects).count();
        let added = after_objects.difference(&before_objects).count();
        if removed > 0 && added > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for orphaned cloud SST objects to be collected; \
             before={before_objects:?} after={after_objects:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // Assert: at least one pre-compaction object is actually gone from cloud
    // storage (a real orphan collection, not a no-op), and the compacted
    // output object is present in its place.
    let removed: Vec<_> = before_objects.difference(&after_objects).collect();
    let added: Vec<_> = after_objects.difference(&before_objects).collect();
    assert!(
        !removed.is_empty(),
        "expected at least one orphaned cloud object to be collected after compaction"
    );
    assert!(
        !added.is_empty(),
        "expected the compacted output SST to be present in cloud storage"
    );

    // Assert: all data survived compaction.
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin_tx");
    for i in 0..200 {
        let key = format!("cloudsst_key_{i:04}");
        let val = tx.get(key.as_bytes()).expect("get");
        assert_eq!(
            val.as_deref(),
            Some(b"cloud_value_3".as_slice()),
            "latest acknowledged version of {key}"
        );
    }

    eprintln!("✓ Cloud GC successfully cleaned up orphaned objects");
}

#[test]
fn should_not_collect_cloud_objects_referenced_by_manifest() {
    for_each_storage_mode(&["cloud"], |mode, opts| {
        eprintln!("\n=== Cloud GC: Preserve Referenced Objects (mode: {mode}) ===");

        // Arrange
        let engine = open_with_mode(&opts, mode);
        let cf = engine.create_column_family("test").expect("create cf");

        // Create active SST
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in 0..100 {
            let key = format!("ref_key_{i:04}");
            tx.put(key.as_bytes().to_vec(), b"value".to_vec(), None)
                .expect("stage referenced value");
        }
        tx.commit(WriteOptions::cloud_strict()).expect("commit");
        engine.flush_cf(&cf).expect("flush");

        // Act: exercise genuine cloud compaction/GC on another family.
        let churn = engine.create_column_family("gc-churn").unwrap();
        for generation in 0..4 {
            let mut write = engine
                .begin_tx(churn.id(), TransactionMode::ReadWrite)
                .unwrap();
            write
                .put(b"churn".to_vec(), vec![generation], None)
                .unwrap();
            write.commit(WriteOptions::cloud_strict()).unwrap();
            engine.flush_cf(&churn).unwrap();
        }
        engine.compact_all().expect("run cloud compaction and GC");
        assert!(
            engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .compactions_run
                > 0
        );
        let StorageMode::CloudBacked { local_cache_path } = &opts.storage_mode else {
            panic!("cloud fixture");
        };
        let layout = engine.metrics().get_storage_layout().unwrap();
        for file in layout.levels.iter().flat_map(|level| &level.files) {
            assert!(
                local_cache_path
                    .join("cloud_store/sst")
                    .join(&file.name)
                    .is_file(),
                "manifest-owned object {} must survive GC",
                file.name
            );
        }
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin_tx");

        // Assert: Check manifest indirectly via data availability
        for i in 0..100 {
            let key = format!("ref_key_{i:04}");
            assert_eq!(
                tx.get(key.as_bytes()).unwrap().as_deref(),
                Some(b"value".as_slice()),
                "referenced member {i}"
            );
        }

        eprintln!("✓ All manifest-referenced cloud objects preserved");
    });
}
