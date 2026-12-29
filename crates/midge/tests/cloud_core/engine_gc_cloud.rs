//! Cloud SST retirement and protection of selected objects.

use crate::cloud_sst_fixture::sst_object_names;
use crate::cloud_wal_fixture::reset_dir;
use crate::common::*;
use crate::selected_sst_names;
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

#[test]
fn should_reopen_compacted_cloud_data_when_retired_inputs_are_missing() {
    // Arrange: produce several overlapping cloud tables.
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let db_path = temp_dir.path();
    let options = OpenOptions::cloud_simulated(db_path, "test-bucket", "gc-orphan-objects")
        .background_compaction(false)
        .build()
        .expect("build simulated cloud options");
    let mut engine = Engine::open(options.clone()).expect("open simulated cloud engine");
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

    assert_eq!(selected_sst_names(&engine), before_objects);
    let snapshot = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("pin the input generations");

    // Act: retire every overlapping input in the selected catalog.
    engine.compact_all().expect("compact_all");
    let compacted = selected_sst_names(&engine);
    assert!(!compacted.is_empty());
    assert!(before_objects.is_disjoint(&compacted));
    let after_objects = sst_object_names(&cloud_sst_dir);
    assert!(compacted.is_subset(&after_objects));
    assert!(
        before_objects.is_subset(&after_objects),
        "the pinned read view still owns every input"
    );
    assert_eq!(
        snapshot.get(b"cloudsst_key_0199").unwrap().as_deref(),
        Some(b"cloud_value_3".as_slice())
    );
    drop(snapshot);
    engine.shutdown(Duration::from_secs(30)).unwrap();
    drop(engine);
    reset_dir(&db_path.join("cache"));
    assert_eq!(
        sst_object_names(&cloud_sst_dir),
        compacted,
        "shutdown must reclaim unpinned inputs from this writer"
    );

    // Assert: a fresh reader requires only the compacted outputs.
    let engine = Engine::open(options).expect("reopen without retired inputs");
    assert_eq!(selected_sst_names(&engine), compacted);
    assert!(sst_object_names(&cloud_sst_dir).is_disjoint(&before_objects));
    let cf = engine.get_column_family("test").expect("recovered family");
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
