//! SST reads, streaming scans, compression, and on-disk format compatibility.

mod common;

#[path = "storage_layer/selected_sst.rs"]
mod selected_sst;

#[path = "storage_layer/storage_verification.rs"]
mod storage_verification;

mod sst_reads_integration {
    use crate::common;
    use crate::selected_sst::{corrupt_point_page, seeded_bytes};
    // Integration test for SST reads with read amplification metrics

    use crate::common::{open_with_mode, opts_for_mode, StorageMode};
    use cntryl_midge::WriteOptions;
    use cntryl_midge::{MidgeResult, Query};

    fn local_db_path(opts: &common::MidgeOptions) -> std::path::PathBuf {
        match &opts.storage_mode {
            StorageMode::LocalDisk { db_path } => db_path.clone(),
            _ => panic!("expected local disk options"),
        }
    }

    fn assert_published_sst(engine: &cntryl_midge::Engine) -> MidgeResult<()> {
        let layout = engine.metrics().get_storage_layout()?;
        assert!(layout.levels.iter().any(|level| level.file_count > 0));
        Ok(())
    }

    #[test]
    fn should_read_from_sst_after_flush() -> MidgeResult<()> {
        // Arrange: Create engine
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("test").expect("create cf");

        // Write keys that will be flushed to SST
        for i in 0..10 {
            let key = format!("key_{i:03}");
            let mut tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
            tx.put(key.as_bytes().to_vec(), b"value_from_sst".to_vec(), None)?;
            tx.commit(WriteOptions::buffered())?;
        }

        // Force flush to SST
        engine.flush_cf(&cf)?;
        assert_published_sst(&engine)?;

        // Act: Read keys that should be in SST now
        let read_tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let value1 = read_tx.get(b"key_000")?;
        let value2 = read_tx.get(b"key_005")?;
        let value3 = read_tx.get(b"missing_key")?;

        // Assert: Verify values
        assert_eq!(value1, Some(b"value_from_sst".to_vec().into()));
        assert_eq!(value2, Some(b"value_from_sst".to_vec().into()));
        assert_eq!(value3, None);

        Ok(())
    }

    #[test]
    fn should_read_boundary_keys_given_flushed_sst() -> MidgeResult<()> {
        // Arrange: Create engine
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("test").expect("create cf");

        // Write sorted keys
        for i in 0..20 {
            let key = format!("key_{i:03}");
            let mut tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
            tx.put(key.as_bytes().to_vec(), b"test_value".to_vec(), None)?;
            tx.commit(WriteOptions::buffered())?;
        }

        engine.flush_cf(&cf)?;
        assert_published_sst(&engine)?;

        // Act: Read various keys
        let read_tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let first = read_tx.get(b"key_000")?;
        let middle = read_tx.get(b"key_010")?;
        let last = read_tx.get(b"key_019")?;
        let missing = read_tx.get(b"key_999")?;

        // Assert
        assert_eq!(first, Some(b"test_value".to_vec().into()));
        assert_eq!(middle, Some(b"test_value".to_vec().into()));
        assert_eq!(last, Some(b"test_value".to_vec().into()));
        assert_eq!(missing, None);

        Ok(())
    }

    #[test]
    fn should_handle_memtable_and_sst_reads() -> MidgeResult<()> {
        // Arrange: Mix of memtable and SST data
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("test").expect("create cf");

        // Write to SST
        let mut tx1 = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
        tx1.put(b"sst_key".to_vec(), b"sst_value".to_vec(), None)?;
        tx1.commit(WriteOptions::buffered())?;
        engine.flush_cf(&cf)?;
        assert_published_sst(&engine)?;

        // Write to memtable
        let mut tx2 = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
        tx2.put(b"mem_key".to_vec(), b"mem_value".to_vec(), None)?;
        tx2.commit(WriteOptions::buffered())?;

        // Act: Read from both
        let read_tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let from_sst = read_tx.get(b"sst_key")?;
        let from_mem = read_tx.get(b"mem_key")?;

        // Assert
        assert_eq!(from_sst, Some(b"sst_value".to_vec().into()));
        assert_eq!(from_mem, Some(b"mem_value".to_vec().into()));

        // Update SST key in memtable (newer version should win)
        let mut tx3 = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
        tx3.put(b"sst_key".to_vec(), b"updated_value".to_vec(), None)?;
        tx3.commit(WriteOptions::buffered())?;
        let read_tx2 = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let updated = read_tx2.get(b"sst_key")?;
        assert_eq!(updated, Some(b"updated_value".to_vec().into()));

        Ok(())
    }

    #[test]
    fn should_error_given_corrupt_sst_when_transaction_get_reads_flushed_key() -> MidgeResult<()> {
        // Arrange
        let opts = opts_for_mode("local");
        let db_path = local_db_path(&opts);
        let engine = open_with_mode(&opts, "local");
        let cf = engine.create_column_family("test").expect("create cf");
        let mut tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
        tx.put(b"corrupt-key".to_vec(), seeded_bytes(96 * 1024, 42), None)?;
        tx.commit(WriteOptions::buffered())?;
        engine.flush_cf(&cf)?;
        corrupt_point_page(&db_path, 0)?;

        // Act
        let read_tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let error = read_tx
            .get(b"corrupt-key")
            .expect_err("corrupt SST point read must surface an error");

        // Assert
        assert!(
            error.to_string().to_ascii_lowercase().contains("corrupt")
                || error.to_string().contains("CRC32C"),
            "expected corruption-oriented error, got {error}"
        );
        Ok(())
    }

    #[test]
    fn should_error_given_corrupt_sst_when_transaction_scan_reads_flushed_range() -> MidgeResult<()>
    {
        // Arrange
        let mut opts = opts_for_mode("local");
        opts.memtable_size = 256 * 1024;
        let db_path = local_db_path(&opts);
        let engine = open_with_mode(&opts, "local");
        let cf = engine.create_column_family("test").expect("create cf");
        for i in 0..3 {
            let mut tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)?;
            tx.put(
                format!("corrupt-range-{i}").into_bytes(),
                seeded_bytes(48 * 1024, i),
                None,
            )?;
            tx.commit(WriteOptions::buffered())?;
        }
        engine.flush_cf(&cf)?;
        corrupt_point_page(&db_path, 0)?;

        // Act
        let read_tx = engine.begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)?;
        let mut scan = read_tx.scan(&Query::new())?;
        let error = scan
            .next()
            .transpose()
            .expect_err("corrupt SST range scan must surface an error while advancing");

        // Assert
        assert!(
            error.to_string().to_ascii_lowercase().contains("corrupt")
                || error.to_string().contains("CRC32C"),
            "expected corruption-oriented error, got {error}"
        );
        Ok(())
    }
}

mod sst_visibility {
    //! Point reads across flushed generations, including empty and overlapping keys.

    use crate::common::{open_with_mode, opts_for_mode};
    use bytes::Bytes;
    use cntryl_midge::{Engine, MidgeResult, OpenOptions, TransactionMode, WriteOptions};

    #[test]
    fn should_preserve_empty_key_through_engine_flush_with_deep_trie() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let mut engine = Engine::open(
            OpenOptions::local(dir.path())
                .background_compaction_for_testing(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let cf = engine.create_column_family("probe").unwrap();
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        let value = vec![b'v'; 32 * 1024];
        tx.put(Vec::new(), value.clone(), None).unwrap();
        for n in (1..=300).rev() {
            let mut key = vec![b'a'; n];
            key.push(b'b');
            tx.put(key, value.clone(), None).unwrap();
        }
        tx.commit(WriteOptions::strict()).unwrap();
        assert!(engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(b"")
            .unwrap()
            .is_some());
        // Act
        engine.flush_cf(&cf).unwrap();
        let result = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(b"")
            .unwrap();
        let verification = engine
            .storage_verifier()
            .verify_storage(std::time::Duration::from_secs(30))
            .unwrap();
        assert!(verification.authoritative);
        engine.shutdown(std::time::Duration::from_secs(30)).unwrap();
        let reopened = Engine::open(
            OpenOptions::local(dir.path())
                .background_compaction_for_testing(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let cf = reopened.get_column_family("probe").unwrap();
        let after_reopen = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(b"")
            .unwrap();

        // Assert
        assert_eq!(after_reopen.as_deref(), Some(value.as_slice()));
        assert_eq!(result.as_deref(), Some(value.as_slice()));
    }

    #[test]
    fn should_return_latest_value_given_overlapping_l0_keys_when_multiple_batches_flushed(
    ) -> MidgeResult<()> {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("test").expect("create cf");

        for batch in 0..3 {
            for i in 0..5 {
                let key = format!("key{i:03}");
                let value = format!("value_batch{batch}");
                let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
                tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)?;
                tx.commit(WriteOptions::best_effort())?;
            }
            engine.flush_cf(&cf)?;
        }

        // Act
        let read_tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Assert
        assert_eq!(
            read_tx.get(b"key000")?,
            Some(Bytes::from_static(b"value_batch2"))
        );
        assert_eq!(
            read_tx.get(b"key004")?,
            Some(Bytes::from_static(b"value_batch2"))
        );
        Ok(())
    }

    #[test]
    fn should_find_keys_given_disjoint_key_ranges_when_flushed() -> MidgeResult<()> {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("test").expect("create cf");

        for i in 0..10 {
            let key = format!("a{i:03}");
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(key.as_bytes().to_vec(), b"value_a".to_vec(), None)?;
            tx.commit(WriteOptions::best_effort())?;
        }
        engine.flush_cf(&cf)?;

        for i in 0..10 {
            let key = format!("b{i:03}");
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(key.as_bytes().to_vec(), b"value_b".to_vec(), None)?;
            tx.commit(WriteOptions::best_effort())?;
        }
        engine.flush_cf(&cf)?;

        for i in 0..10 {
            let key = format!("c{i:03}");
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(key.as_bytes().to_vec(), b"value_c".to_vec(), None)?;
            tx.commit(WriteOptions::best_effort())?;
        }
        engine.flush_cf(&cf)?;

        // Act
        let read_tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Assert
        assert_eq!(read_tx.get(b"b005")?, Some(Bytes::from_static(b"value_b")));
        assert_eq!(read_tx.get(b"a005")?, Some(Bytes::from_static(b"value_a")));
        assert_eq!(read_tx.get(b"c005")?, Some(Bytes::from_static(b"value_c")));
        Ok(())
    }
}

mod streaming_scan_hardening {
    //! Hardening contract for lazy, fallible transaction scans.

    use crate::selected_sst::{corrupt_point_page, seeded_bytes};
    use bytes::Bytes;
    use cntryl_midge::{
        Engine, Goal, IteratorState, MidgeError, MidgeResult, OpenOptions, Query, TransactionMode,
        WriteOptions,
    };
    use std::ops::ControlFlow;
    use std::path::Path;
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn should_stop_prefix_scan_before_neighboring_prefix() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[(b"aa:1", b"one"), (b"aa:2", b"two"), (b"ab:0", b"other")],
        )?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let rows = read
            .scan(&Query::new().prefix(Bytes::from_static(b"aa:")))?
            .try_collect()?;

        // Assert
        assert_eq!(keys(&rows), vec![b"aa:1".to_vec(), b"aa:2".to_vec()]);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_intersect_prefix_with_explicit_end_bound() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[
                (b"scan:1", b"one"),
                (b"scan:2", b"two"),
                (b"scan:3", b"three"),
                (b"scao:0", b"neighbor"),
            ],
        )?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let query = Query::new()
            .prefix(Bytes::from_static(b"scan:"))
            .end_key(Bytes::from_static(b"scan:2"));

        // Act
        let rows = read.scan(&query)?.try_collect()?;

        // Assert
        assert_eq!(keys(&rows), vec![b"scan:1".to_vec()]);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_return_empty_given_valid_bounds_disjoint_from_prefix() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[(b"alpha:1", b"one"), (b"zulu:1", b"two")],
        )?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let query = Query::new()
            .start_key(Bytes::from_static(b"zulu"))
            .end_key(Bytes::from_static(b"zulu;"))
            .prefix(Bytes::from_static(b"alpha:"));

        // Act
        let rows = read.scan(&query)?.try_collect()?;

        // Assert
        assert_eq!(rows, [] as [(bytes::Bytes, bytes::Bytes); 0]);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_scan_binary_prefix_without_finite_successor() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        for key in [
            vec![0xFE, 0xFF],
            vec![0xFF],
            vec![0xFF, 0x00],
            vec![0xFF, 0xFF, 0x01],
        ] {
            write.put(key, b"value".to_vec(), None)?;
        }
        write.commit(WriteOptions::strict())?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let rows = read
            .scan(&Query::new().prefix(Bytes::from_static(&[0xFF])))?
            .try_collect()?;

        // Assert
        assert_eq!(
            keys(&rows),
            vec![vec![0xFF], vec![0xFF, 0x00], vec![0xFF, 0xFF, 0x01]]
        );
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_read_only_one_candidate_block_for_forward_limit() -> MidgeResult<()> {
        // Arrange
        let temp = TempDir::new()?;
        let mut engine = open_local(temp.path())?;
        let cf = default_cf(&engine);
        seed_flushed_blocks(&engine, cf.id(), 24)?;
        let before_construction = engine.read_path_diagnostics_snapshot_for_benchmarks();
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let mut scan = read.scan(&Query::new().limit(1))?;
        let after_construction = engine.read_path_diagnostics_snapshot_for_benchmarks();
        let first = scan.next().transpose()?.expect("first row");
        let after_first = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(first.0, Bytes::from_static(b"block-000"));
        assert_eq!(
            after_construction.data_blocks_read, before_construction.data_blocks_read,
            "iterator construction must not read an SST data block"
        );
        assert!(
            after_first
                .data_blocks_read
                .saturating_sub(after_construction.data_blocks_read)
                <= 2,
            "limit(1) read too many data blocks: before={after_construction:?} after={after_first:?}"
        );
        drop(scan);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_read_only_one_candidate_block_for_reverse_limit() -> MidgeResult<()> {
        // Arrange
        let temp = TempDir::new()?;
        let mut engine = open_local(temp.path())?;
        let cf = default_cf(&engine);
        seed_flushed_blocks(&engine, cf.id(), 24)?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let before = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Act
        let mut scan = read.scan(&Query::new().reverse().limit(1))?;
        let first = scan.next().transpose()?.expect("last row");
        let after = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(first.0, Bytes::from_static(b"block-023"));
        assert!(
            after
                .data_blocks_read
                .saturating_sub(before.data_blocks_read)
                <= 2,
            "reverse limit read too many data blocks: before={before:?} after={after:?}"
        );
        drop(scan);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_surface_corrupt_later_sst_block_from_iterator_item() -> MidgeResult<()> {
        // Arrange
        let temp = TempDir::new()?;
        let mut engine = open_local(temp.path())?;
        let cf = default_cf(&engine);
        seed_flushed_blocks(&engine, cf.id(), 8)?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let mut scan = read.scan(&Query::new())?;
        corrupt_point_page(temp.path(), 1)?;

        // Act
        let first = scan.next().transpose()?.expect("row before corruption");
        let late_error = scan
            .find_map(Result::err)
            .expect("corrupt later block must surface from an iterator item");
        let replayed_once = scan.next().expect("failed scan must replay its error");
        let replayed_twice = scan.next().expect("failed scan must remain failed");

        // Assert
        assert_eq!(first.0, Bytes::from_static(b"block-000"));
        assert!(
            late_error
                .to_string()
                .to_ascii_lowercase()
                .contains("corrupt")
                || late_error.to_string().contains("CRC32C"),
            "expected corruption error, got {late_error}"
        );
        assert!(matches!(replayed_once, Err(MidgeError::Corruption(_))));
        assert!(matches!(replayed_twice, Err(MidgeError::Corruption(_))));
        assert_eq!(scan.state(), IteratorState::Failed);
        assert!(scan.failed());
        assert!(!scan.exhausted());
        drop(scan);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_surface_late_sst_corruption_only_when_scan_reductions_reach_it() -> MidgeResult<()> {
        // Arrange
        let temp = TempDir::new()?;
        let mut engine = open_local(temp.path())?;
        let cf = default_cf(&engine);
        seed_flushed_blocks(&engine, cf.id(), 8)?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let query = Query::new();
        corrupt_point_page(temp.path(), 1)?;

        // Act
        let first = read.try_fold_scan::<_, MidgeError>(&query, Vec::new(), |_, key, _| {
            Ok(ControlFlow::Break(key.to_vec()))
        })?;
        let limited = read.count_scan(&Query::new().limit(1))?;
        let mut visited = 0;
        let folded = read.try_fold_scan::<_, MidgeError>(&query, (), |(), _, _| {
            visited += 1;
            Ok(ControlFlow::Continue(()))
        });
        let counted = read.count_scan(&query);

        // Assert
        assert_eq!(first, b"block-000");
        assert_eq!(limited, 1);
        assert!(visited > 0, "fold must yield rows before the corrupt block");
        assert!(matches!(folded, Err(MidgeError::Corruption(_))));
        assert!(matches!(counted, Err(MidgeError::Corruption(_))));
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_preserve_snapshot_visibility_during_streaming_scan() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(&engine, cf.id(), &[(b"stable", b"old")])?;
        let old_snapshot = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        seed_rows(
            &engine,
            cf.id(),
            &[(b"stable", b"new"), (b"new-key", b"new")],
        )?;

        // Act
        let rows = old_snapshot.scan(&Query::new())?.try_collect()?;

        // Assert
        assert_eq!(
            rows,
            vec![(Bytes::from_static(b"stable"), Bytes::from_static(b"old"))]
        );
        drop(old_snapshot);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    #[test]
    fn should_apply_a_range_only_intent_before_limiting_a_prefix_scan() -> MidgeResult<()> {
        // Arrange
        let engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[
                (b"p:a", b"a"),
                (b"p:b", b"b"),
                (b"p:c", b"c"),
                (b"q:a", b"d"),
            ],
        )?;
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        let query = Query::new().prefix(Bytes::from_static(b"p:")).limit(2);

        // Act
        let before = tx.scan(&query)?.try_collect()?;
        tx.delete_range(b"a".to_vec(), b"p:b".to_vec())?;
        let after = tx.scan(&query)?.try_collect()?;
        let reverse = tx.scan(&query.reverse())?.try_collect()?;

        // Assert
        assert_eq!(keys(&before), [b"p:a".to_vec(), b"p:b".to_vec()]);
        assert_eq!(keys(&after), [b"p:b".to_vec(), b"p:c".to_vec()]);
        assert_eq!(keys(&reverse), [b"p:c".to_vec(), b"p:b".to_vec()]);
        Ok(())
    }

    #[test]
    fn should_match_bounded_reverse_scan_when_reducing_with_a_range_only_intent() -> MidgeResult<()>
    {
        // Arrange
        let engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[
                (b"p:a", b"a"),
                (b"p:b", b"b"),
                (b"p:c", b"c"),
                (b"p:d", b"d"),
                (b"p:e", b"e"),
                (b"p:f", b"f"),
            ],
        )?;
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        tx.delete_range(b"p:c".to_vec(), b"p:e".to_vec())?;
        let query = Query::new()
            .prefix(Bytes::from_static(b"p:"))
            .start_key(Bytes::from_static(b"p:b"))
            .end_key(Bytes::from_static(b"p:f"))
            .reverse()
            .limit(3);

        // Act
        let scanned = tx.scan(&query)?.try_collect()?;
        let folded =
            tx.try_fold_scan::<_, MidgeError>(&query, Vec::new(), |mut rows, key, value| {
                rows.push((Bytes::copy_from_slice(key), Bytes::copy_from_slice(value)));
                Ok(ControlFlow::Continue(rows))
            })?;
        let counted = tx.count_scan(&query)?;

        // Assert
        assert_eq!(keys(&scanned), [b"p:e".to_vec(), b"p:b".to_vec()]);
        assert_eq!(folded, scanned);
        assert_eq!(counted, 2);
        Ok(())
    }

    #[test]
    fn should_apply_range_tombstones_before_streaming_rows() -> MidgeResult<()> {
        // Arrange
        let mut engine = open_memory()?;
        let cf = default_cf(&engine);
        seed_rows(
            &engine,
            cf.id(),
            &[(b"range:a", b"a"), (b"range:b", b"b"), (b"range:c", b"c")],
        )?;
        let mut delete = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        delete.delete_range(b"range:b".to_vec(), b"range:d".to_vec())?;
        delete.commit(WriteOptions::strict())?;
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let rows = read.scan(&Query::new())?.try_collect()?;

        // Assert
        assert_eq!(keys(&rows), vec![b"range:a".to_vec()]);
        drop(read);
        engine.shutdown(Duration::from_secs(2))?;
        Ok(())
    }

    fn open_memory() -> MidgeResult<Engine> {
        Engine::open(OpenOptions::in_memory().build()?)
    }

    fn open_local(path: &Path) -> MidgeResult<Engine> {
        Engine::open(
            OpenOptions::local(path)
                .goal(Goal::Latency)
                .background_compaction_for_testing(false)
                .build()?,
        )
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    fn seed_rows(engine: &Engine, cf_id: u32, rows: &[(&[u8], &[u8])]) -> MidgeResult<()> {
        let mut write = engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
        for (key, value) in rows {
            write.put(key.to_vec(), value.to_vec(), None)?;
        }
        write.commit(WriteOptions::strict())?;
        Ok(())
    }

    fn seed_flushed_blocks(engine: &Engine, cf_id: u32, count: usize) -> MidgeResult<()> {
        let mut write = engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
        for index in 0..count {
            write.put(
                format!("block-{index:03}").into_bytes(),
                seeded_bytes(24 * 1024, u32::try_from(index).unwrap()),
                None,
            )?;
        }
        write.commit(WriteOptions::strict())?;
        let cf = engine
            .get_column_family("default")
            .expect("default column family");
        engine.flush_cf(&cf)
    }

    fn keys(rows: &[(Bytes, Bytes)]) -> Vec<Vec<u8>> {
        rows.iter().map(|(key, _)| key.to_vec()).collect()
    }
}

mod compression_compatibility {
    use crate::selected_sst::{seeded_bytes, single, tables};
    use cntryl_midge::{
        Engine, EngineHealth, Goal, OpenOptions, Query, TransactionMode, WorkloadProfile,
        WriteOptions,
    };
    use cntryl_midge_core::codec::CompressionAlgo;
    use cntryl_midge_table::sst::v12::{Footer, FOOTER_SIZE};
    use std::fs;
    use std::path::Path;
    use std::time::Duration;
    use xxhash_rust::xxh3::xxh3_64;

    fn adaptive_records(prefix: &str, count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..count)
            .map(|index| {
                let pattern = format!(
                    "order={index:04}|region={}|state=committed|class={}|",
                    ["apac", "emea", "amer"][index % 3],
                    ["standard", "priority"][index % 2],
                );
                let value = pattern
                    .as_bytes()
                    .iter()
                    .copied()
                    .cycle()
                    .take(4 * 1024)
                    .collect();
                (format!("{prefix}:{index:04}").into_bytes(), value)
            })
            .collect()
    }

    fn canonical_data_digest<'a>(rows: impl IntoIterator<Item = (&'a [u8], &'a [u8])>) -> u64 {
        let mut canonical = Vec::new();
        for (key, value) in rows {
            canonical.extend_from_slice(
                &u32::try_from(key.len())
                    .expect("test key length fits in u32")
                    .to_le_bytes(),
            );
            canonical.extend_from_slice(key);
            canonical.extend_from_slice(
                &u32::try_from(value.len())
                    .expect("test value length fits in u32")
                    .to_le_bytes(),
            );
            canonical.extend_from_slice(value);
        }
        xxh3_64(&canonical)
    }

    fn local_options(path: &Path, goal: Goal) -> cntryl_midge::OpenOptions {
        OpenOptions::local(path)
            .goal(goal)
            .workload(WorkloadProfile::WriteHeavy)
            .background_compaction_for_testing(false)
            .build()
            .expect("build local throughput options")
    }

    fn write_records_and_flush(
        engine: &Engine,
        column_family: &cntryl_midge::ColumnFamilyHandle,
        records: &[(Vec<u8>, Vec<u8>)],
    ) {
        let mut transaction = engine
            .begin_tx(column_family.id(), TransactionMode::ReadWrite)
            .expect("begin write transaction");
        for (key, value) in records {
            transaction
                .put(key.clone(), value.clone(), None)
                .expect("write compression test record");
        }
        transaction
            .commit(WriteOptions::strict())
            .expect("commit compression test records");
        engine
            .flush_cf(column_family)
            .expect("complete compression test flush");
    }

    fn write_fresh_adaptive_database(path: &Path, records: &[(Vec<u8>, Vec<u8>)]) {
        let mut engine = Engine::open(local_options(path, Goal::Throughput))
            .expect("open adaptive test database");
        let column_family = engine
            .create_column_family("adaptive")
            .expect("create adaptive column family");
        write_records_and_flush(&engine, &column_family, records);
        engine
            .shutdown(Duration::from_secs(10))
            .expect("clean adaptive database shutdown");
    }

    #[test]
    fn should_roundtrip_edge_case_values_when_written_through_full_sst_pipeline() {
        // Arrange
        let temp = tempfile::tempdir().expect("create database");
        let mut engine =
            Engine::open(local_options(temp.path(), Goal::Latency)).expect("open engine");
        let cf = engine
            .create_column_family("payloads")
            .expect("create column family");
        let incompressible = seeded_bytes(16 * 1024, 0x8f21_49da);
        let mut write = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        write
            .put(b"empty".to_vec(), Vec::new(), None)
            .expect("put empty value");
        write
            .put(b"random".to_vec(), incompressible.clone(), None)
            .expect("put incompressible value");
        write.commit(WriteOptions::strict()).expect("commit values");
        engine.flush_cf(&cf).expect("flush values");
        engine
            .shutdown(Duration::from_secs(10))
            .expect("shutdown engine");

        // Act
        let reopened =
            Engine::open(local_options(temp.path(), Goal::Latency)).expect("reopen engine");
        let cf = reopened
            .get_column_family("payloads")
            .expect("reopen column family");
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read");

        // Assert
        assert_eq!(
            read.get(b"empty").expect("read empty"),
            Some(Vec::new().into())
        );
        assert_eq!(
            read.get(b"random").expect("read incompressible").as_deref(),
            Some(incompressible.as_slice())
        );
    }

    #[test]
    fn should_preserve_data_given_deliberate_compression_policy_change_when_reopening_populated_database(
    ) {
        // Arrange
        let temp = tempfile::tempdir().expect("create policy-change database");
        let latency_records = adaptive_records("latency", 48);
        let economy_records = adaptive_records("economy", 48);
        let mut latency =
            Engine::open(local_options(temp.path(), Goal::Latency)).expect("open latency engine");
        let cf = latency
            .create_column_family("policies")
            .expect("create column family");
        write_records_and_flush(&latency, &cf, &latency_records);
        latency
            .shutdown(Duration::from_secs(10))
            .expect("shutdown latency engine");

        // Act
        let mut economy =
            Engine::open(local_options(temp.path(), Goal::Economy)).expect("open economy engine");
        let cf = economy
            .get_column_family("policies")
            .expect("reopen column family");
        write_records_and_flush(&economy, &cf, &economy_records);
        let read = economy
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin cross-policy read");
        let rows = read
            .scan(&Query::new())
            .expect("scan cross-policy rows")
            .try_collect()
            .expect("collect cross-policy rows");

        // Assert
        assert_eq!(rows.len(), latency_records.len() + economy_records.len());
        for (key, value) in latency_records.iter().chain(&economy_records) {
            assert_eq!(
                read.get(key).expect("read cross-policy value").as_deref(),
                Some(value.as_slice())
            );
        }
        drop(read);
        economy
            .shutdown(Duration::from_secs(10))
            .expect("shutdown economy engine");
    }

    #[test]
    fn should_select_current_policy_for_new_blocks_while_preserving_prior_algorithm_when_compacting_after_goal_change(
    ) {
        // Arrange
        let temp = tempfile::tempdir().expect("create policy-change database");
        // Interleave the four runs so their ranges overlap. Disjoint V12
        // tables promote without rewriting a single compression frame.
        let mut batches = [const { Vec::new() }; 4];
        for (index, record) in adaptive_records("policy", 192).into_iter().enumerate() {
            batches[index % 4].push(record);
        }
        let mut latency =
            Engine::open(local_options(temp.path(), Goal::Latency)).expect("open latency engine");
        let cf = latency
            .create_column_family("policies")
            .expect("create column family");
        for batch in &batches[..3] {
            write_records_and_flush(&latency, &cf, batch);
        }
        latency
            .shutdown(Duration::from_secs(10))
            .expect("shutdown latency engine");
        let latency_ssts = tables(temp.path()).unwrap();
        assert!(latency_ssts
            .iter()
            .any(|table| table.uses(CompressionAlgo::Lz4)));

        let mut economy =
            Engine::open(local_options(temp.path(), Goal::Economy)).expect("open economy engine");
        let cf = economy
            .get_column_family("policies")
            .expect("reopen column family");
        write_records_and_flush(&economy, &cf, &batches[3]);
        let mixed = tables(temp.path()).unwrap();
        assert!(mixed.iter().any(|table| table.uses(CompressionAlgo::Zstd9)));
        assert!(latency_ssts.iter().all(|prior| mixed
            .iter()
            .any(|table| { table.path == prior.path && table.bytes == prior.bytes })));

        // Act
        economy.compact_all().expect("compact mixed-policy SSTs");
        economy
            .shutdown(Duration::from_secs(10))
            .expect("shutdown economy engine");
        let report = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect("verify compacted database");
        let compacted_ssts = tables(temp.path()).unwrap();
        let reopened = Engine::open(local_options(temp.path(), Goal::Throughput))
            .expect("reopen compacted engine");
        let cf = reopened
            .get_column_family("policies")
            .expect("reopen compacted column family");
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin compacted read");
        let rows = read
            .scan(&Query::new())
            .expect("scan compacted rows")
            .try_collect()
            .expect("collect compacted rows");

        // Assert
        assert!(report.authoritative);
        assert!(compacted_ssts.iter().any(|table| {
            !mixed.iter().any(|prior| prior.path == table.path)
                && table.uses(CompressionAlgo::Zstd9)
        }));
        assert_eq!(rows.len(), batches.iter().map(Vec::len).sum::<usize>());
        for batch in &batches {
            for (key, value) in batch {
                assert_eq!(
                    read.get(key).expect("read policy-change key").as_deref(),
                    Some(value.as_slice())
                );
            }
        }
    }

    #[test]
    fn should_report_meaningful_error_given_footer_corruption_when_running_explicit_verification() {
        // Arrange
        let temp = tempfile::tempdir().expect("create footer database");
        let records = adaptive_records("footer", 32);
        write_fresh_adaptive_database(temp.path(), &records);
        let mut table = single(temp.path()).unwrap();
        let footer = table.bytes.len() - FOOTER_SIZE;
        // Flip a bit in the point-index root handle, retaining the original CRC.
        table.bytes[footer + 16] ^= 0x01;
        fs::write(&table.path, &table.bytes).expect("corrupt footer");

        // Act
        let error = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect_err("footer corruption must fail verify");
        let footer_error = Footer::decode(
            &table.bytes[footer..],
            table.footer.length,
            table.footer.table,
        )
        .expect_err("the individual footer checksum must also fail");

        // Assert
        assert!(matches!(error, cntryl_midge::MidgeError::Corruption(_)));
        assert!(
            error
                .to_string()
                .contains("local table differs from selected content"),
            "{error}"
        );
        assert!(
            footer_error.to_string().contains("CRC32C mismatch"),
            "{footer_error}"
        );
    }

    #[test]
    fn should_preserve_candidate_adaptive_sst_across_strict_reopen() {
        // Arrange
        let temp = tempfile::tempdir().expect("create candidate database");
        let records = adaptive_records("adaptive:key", 384);
        let expected_digest = canonical_data_digest(
            records
                .iter()
                .map(|(key, value)| (key.as_slice(), value.as_slice())),
        );
        write_fresh_adaptive_database(temp.path(), &records);

        // Act
        let report = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect("verify candidate adaptive database");
        let mut reopened = Engine::open(local_options(temp.path(), Goal::Throughput))
            .expect("strictly reopen candidate");
        let column_family = reopened
            .get_column_family("adaptive")
            .expect("reopen adaptive column family");
        let read = reopened
            .begin_tx(column_family.id(), TransactionMode::ReadOnly)
            .expect("begin candidate read");
        let first = read.get(b"adaptive:key:0000").expect("read first key");
        let middle = read.get(b"adaptive:key:0192").expect("read middle key");
        let last = read.get(b"adaptive:key:0383").expect("read last key");
        let rows = read
            .scan(&Query::new())
            .expect("scan candidate SST")
            .try_collect()
            .expect("collect candidate scan");
        drop(read);

        // Assert
        assert_eq!(report.health, EngineHealth::Healthy);
        assert!(report.authoritative);
        assert!(report.sst_files_verified >= 1);
        assert_eq!(first.as_deref(), Some(records[0].1.as_slice()));
        assert_eq!(middle.as_deref(), Some(records[192].1.as_slice()));
        assert_eq!(last.as_deref(), Some(records[383].1.as_slice()));
        assert_eq!(rows.len(), records.len());
        assert_eq!(
            canonical_data_digest(
                rows.iter()
                    .map(|(key, value)| (key.as_ref(), value.as_ref()))
            ),
            expected_digest
        );
        reopened
            .shutdown(Duration::from_secs(10))
            .expect("shutdown reopened candidate");
    }

    #[test]
    fn should_strictly_reopen_completed_adaptive_compaction() {
        // Arrange
        let temp = tempfile::tempdir().expect("create compacted database");
        let first_batch = adaptive_records("compacted:a", 192);
        let second_batch = adaptive_records("compacted:b", 192);
        let mut expected_records = first_batch.clone();
        expected_records.extend(second_batch.clone());
        expected_records.sort_by(|left, right| left.0.cmp(&right.0));
        let expected_digest = canonical_data_digest(
            expected_records
                .iter()
                .map(|(key, value)| (key.as_slice(), value.as_slice())),
        );

        let mut engine = Engine::open(local_options(temp.path(), Goal::Throughput))
            .expect("open compacted database");
        let column_family = engine
            .create_column_family("adaptive")
            .expect("create compacted column family");
        for start in 0..2 {
            let run: Vec<_> = expected_records
                .iter()
                .skip(start)
                .step_by(2)
                .cloned()
                .collect();
            write_records_and_flush(&engine, &column_family, &run);
        }

        // Act
        engine
            .compact_all()
            .expect("complete adaptive SST compaction");
        engine
            .shutdown(Duration::from_secs(10))
            .expect("cleanly shut down compacted database");
        let report = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect("verify compacted database");
        let mut reopened = Engine::open(local_options(temp.path(), Goal::Throughput))
            .expect("strictly reopen compaction");
        let column_family = reopened
            .get_column_family("adaptive")
            .expect("reopen compacted column family");
        let read = reopened
            .begin_tx(column_family.id(), TransactionMode::ReadOnly)
            .expect("begin compacted read");
        let first = read.get(b"compacted:a:0000").expect("read first key");
        let middle = read.get(b"compacted:a:0191").expect("read middle key");
        let last = read.get(b"compacted:b:0191").expect("read last key");
        let rows = read
            .scan(&Query::new())
            .expect("scan compacted SST")
            .try_collect()
            .expect("collect compacted scan");
        drop(read);

        // Assert
        assert_eq!(report.health, EngineHealth::Healthy);
        assert!(report.authoritative);
        assert!(report.sst_files_verified >= 1);
        assert_eq!(first.as_deref(), Some(first_batch[0].1.as_slice()));
        assert_eq!(middle.as_deref(), Some(first_batch[191].1.as_slice()));
        assert_eq!(last.as_deref(), Some(second_batch[191].1.as_slice()));
        assert_eq!(rows.len(), expected_records.len());
        assert_eq!(
            canonical_data_digest(
                rows.iter()
                    .map(|(key, value)| (key.as_ref(), value.as_ref()))
            ),
            expected_digest
        );
        reopened
            .shutdown(Duration::from_secs(10))
            .expect("shutdown reopened compaction");
    }

    #[test]
    fn should_produce_identical_v12_frames_with_distinct_table_ids_from_identical_adaptive_input() {
        // Arrange
        let first = tempfile::tempdir().expect("create first deterministic database");
        let second = tempfile::tempdir().expect("create second deterministic database");
        let records = adaptive_records("adaptive:key", 384);

        // Act
        write_fresh_adaptive_database(first.path(), &records);
        write_fresh_adaptive_database(second.path(), &records);
        let first = single(first.path()).unwrap();
        let mut second = single(second.path()).unwrap();

        // Assert
        assert_ne!(first.footer.table, second.footer.table);
        // Independent creations require fresh immutable IDs. Re-encode only
        // the footer identity and its CRC, then compare every file byte.
        second.footer.table = first.footer.table;
        let start = second.bytes.len() - FOOTER_SIZE;
        second.bytes[start..].copy_from_slice(&second.footer.encode().unwrap());
        assert_eq!(first.bytes, second.bytes);
    }
}

mod compatibility_fixtures {
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode};
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    fn fixtures_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compatibility")
    }

    #[test]
    fn should_refuse_a_foreign_cloud_namespace_before_creating_the_cache_or_lease() {
        use cntryl_midge::__internal::simulation::{Operation, Schedule, SimulatedObjectStore};
        use cntryl_midge::{CloudProviderConfig, CloudStorageLocation, CloudStorageTopology};
        use std::sync::Arc;

        for prefix in ["control", "wal", "sst"] {
            // Arrange
            let empty = SimulatedObjectStore::versioned(Schedule::Eager);
            let mut image = empty.image();
            image.objects.insert(
                format!("{prefix}/NAMESPACE"),
                b"interrupted creation".to_vec(),
            );
            let store = SimulatedObjectStore::from_image(Schedule::Eager, &image);
            let location = |prefix: &str| {
                CloudStorageLocation::new(
                    CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                    prefix,
                )
            };
            let topology = CloudStorageTopology::new(location("control"))
                .with_wal(location("wal"))
                .with_sst(location("sst"));
            let parent = tempfile::tempdir().unwrap();
            let cache = parent.path().join("absent");
            let options = OpenOptions::cloud_multi(&cache, topology)
                .object_store_for_testing(Arc::new(store.process()))
                .build()
                .unwrap();

            // Act
            let result = Engine::open(options);

            // Assert
            assert!(
                matches!(
                    (&result, prefix),
                    (Err(MidgeError::Corruption(_)), "control")
                        | (Err(MidgeError::CompatibilityError(_)), "sst" | "wal")
                ),
                "{prefix} {:?}",
                result.as_ref().err()
            );
            assert!(!cache.exists(), "{prefix}");
            assert_eq!(store.image().objects, image.objects);
            assert!(store.trace().iter().all(|(request, _)| !matches!(
                request.operation,
                Operation::Put | Operation::Delete
            )));
        }
    }

    #[test]
    fn should_refuse_a_torn_simulated_cloud_claim_before_any_startup_write() {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let store = root.join("cloud_store");
        fs::create_dir(&store).unwrap();
        let claim = store.join("NAMESPACE");
        fs::write(&claim, b"partial").unwrap();
        let options = OpenOptions::cloud_simulated(root, "bucket", "fixture")
            .build()
            .unwrap();

        // Act
        let result = Engine::open(options);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::Corruption(_))),
            "{:?}",
            result.as_ref().err()
        );
        assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        assert_eq!(fs::read_dir(store).unwrap().count(), 1);
        assert_eq!(fs::read(claim).unwrap(), b"partial");
    }

    #[test]
    fn should_reject_incompatible_roots_before_any_writer_effect() {
        use cntryl_midge::__internal::simulation::CrashDevice;
        use std::collections::BTreeMap;
        use std::sync::Arc;
        for (path, contents) in [
            ("FORMAT", &b"midge-format-version=8\n"[..]),
            ("FORMAT", b"midge-format-version=999\n"),
            ("FORMAT", b"midge-format-version=09\n"),
            ("NAMESPACE", b"interrupted bootstrap"),
            ("ROOT", b"selected history"),
            ("ROOT.tmp", b"interrupted publication"),
            ("manifest.json", b"old metadata"),
            ("wal/00000000000000000001.wal", b"old WAL"),
            ("sst/old.sst", b"old SST"),
        ] {
            // Arrange
            let files = BTreeMap::from([(path.to_string(), contents.to_vec())]);
            let device = CrashDevice::with_files(&files);
            let names = device.names_ever();
            let parent = tempfile::tempdir().unwrap();
            let host = parent.path().join("absent");

            // Act
            let result = Engine::open(
                OpenOptions::local(&host)
                    .filesystem_for_testing(Arc::new(device.fs()))
                    .build()
                    .unwrap(),
            );

            // Assert: even a temporary lease that is cleaned up is a mutation.
            assert!(
                matches!(
                    (&result, path),
                    (Err(MidgeError::Corruption(_)), "NAMESPACE")
                        | (Err(MidgeError::CompatibilityError(_)), _)
                ),
                "{path} {:?}",
                result.as_ref().err()
            );
            assert_eq!(device.names_ever(), names, "{path}");
            assert_eq!(device.files(), files, "{path}");
            assert!(!host.exists());
        }
    }

    #[test]
    fn should_leave_host_directory_untouched_when_an_unsupported_marker_is_present() {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("FORMAT");
        let bytes = b"midge-format-version=8\n";
        fs::write(&marker, bytes).unwrap();

        // Act
        let result = Engine::open(OpenOptions::local(directory.path()).build().unwrap());

        // Assert
        assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
        assert_eq!(fs::read(marker).unwrap(), bytes);
    }

    fn copy_fixture_dir(name: &str) -> tempfile::TempDir {
        let source = fixtures_root().join(name);
        assert!(
            source.exists(),
            "missing compatibility fixture: {}",
            source.display()
        );

        let temp = tempfile::tempdir().expect("create temp dir");
        copy_dir_recursive(&source, temp.path()).expect("copy compatibility fixture");
        temp
    }

    fn copy_dir_recursive(source: &Path, destination: &Path) -> std::io::Result<()> {
        fs::create_dir_all(destination)?;

        for entry in fs::read_dir(source)? {
            let entry = entry?;
            let ty = entry.file_type()?;
            let dest_path = destination.join(entry.file_name());

            if ty.is_dir() {
                copy_dir_recursive(&entry.path(), &dest_path)?;
            } else {
                fs::copy(entry.path(), &dest_path)?;
            }
        }

        Ok(())
    }

    fn assert_compatibility_error(error: MidgeError) {
        match error {
            MidgeError::CompatibilityError(message) => {
                assert!(
                    message.contains("FORMAT 12"),
                    "expected unsupported-format compatibility error, got: {message}"
                );
            }
            other => panic!("expected CompatibilityError, got: {other:?}"),
        }
    }

    #[test]
    fn should_refuse_populated_format_nine_fixture_without_mutating_it() {
        // Arrange
        let temp = copy_fixture_dir("v9_populated_v5_sst_db");
        let before = fs::read(temp.path().join("FORMAT")).expect("read fixture marker");

        // Act
        let verification = cntryl_midge::StorageVerifier::verify_path(temp.path());
        let opening = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build fixture options"),
        );

        // Assert
        assert_compatibility_error(verification.expect_err("FORMAT 9 verify must fail"));
        let Err(open_error) = opening else {
            panic!("FORMAT 9 open must fail");
        };
        assert_compatibility_error(open_error);
        assert_eq!(
            fs::read(temp.path().join("FORMAT")).expect("reread marker"),
            before
        );
    }

    fn assert_published_fixture_artifacts(path: &Path, cloud: bool) {
        assert_eq!(
            fs::read_to_string(path.join("FORMAT")).expect("read fixture format"),
            "midge-format-version=9\n"
        );
        assert!(
            fs::metadata(path.join("intent_log.json"))
                .expect("read fixture intent journal")
                .len()
                > 0
        );
        assert!(path.join("wal/LEDGER").is_file());
        if cloud {
            assert!(path.join("wal/00000000000000000006.wal").is_file());
            for selected in [
                "cloud_store/metadata/authority-initialized.v1",
                "cloud_store/metadata/committed-pointer.v1",
                "cloud_store/metadata/ddl.registry.json",
                "cloud_store/midge_primary_lease.json",
                "cloud_store/wal/publication-catalog.v1.json",
                "cloud_store/wal/publication-catalog.v1.mirror.json",
                "cloud_store/wal/epochs/00000000000000000001/00000000000000000006.wal",
                "cloud_store/sst/000000_00_00000000000000000001.sst",
                "cloud_store/sst/000001_00_00000000000000000001.sst",
            ] {
                assert!(path.join(selected).is_file(), "missing {selected}");
            }
        } else {
            assert!(path.join("wal/00000000000000000002.wal").is_file());
            assert!(path
                .join("sst/000000_00_00000000000000000001.sst")
                .is_file());
            assert!(path
                .join("sst/000001_00_00000000000000000001.sst")
                .is_file());
            assert!(
                fs::metadata(path.join("manifest.journal"))
                    .expect("read fixture manifest journal")
                    .len()
                    > 0
            );
        }
    }

    #[test]
    fn should_refuse_published_v0_5_3_fixtures_given_the_format_break() {
        for (fixture, cloud) in [
            ("v0_5_3_published_local", false),
            ("v0_5_3_published_cloud", true),
        ] {
            // Arrange
            let temp = copy_fixture_dir(fixture);
            assert_published_fixture_artifacts(temp.path(), cloud);

            let before = fs::read(temp.path().join("FORMAT")).expect("read old marker");

            // Act
            let verification = cntryl_midge::StorageVerifier::verify_path(temp.path());
            let result = Engine::open(
                OpenOptions::local(temp.path())
                    .build()
                    .expect("build strict fixture options"),
            );

            // Assert
            assert_compatibility_error(verification.expect_err("old fixture must fail verify"));
            let Err(open_error) = result else {
                panic!("old fixture must fail open");
            };
            assert_compatibility_error(open_error);
            assert_eq!(
                fs::read(temp.path().join("FORMAT")).expect("reread marker"),
                before
            );
        }
    }

    #[test]
    fn should_verify_only_root_selected_metadata_when_retired_files_remain(
    ) -> cntryl_midge::MidgeResult<()> {
        // Arrange
        let source = tempfile::tempdir()?;
        let options = OpenOptions::local(source.path()).build()?;
        let timeout = Duration::from_secs(10);
        let mut seeded = Engine::open(options.clone())?;
        let family = seeded.create_column_family("selected")?;
        let mut write = seeded.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        write.put(b"key".to_vec(), b"value".to_vec(), None)?;
        write.commit(cntryl_midge::WriteOptions::strict())?;
        seeded.shutdown(timeout)?;
        let before = cntryl_midge::StorageVerifier::verify_path(source.path())?;
        let retired = source.path().join("manifest.snapshot.json");
        fs::write(&retired, b"retired metadata bytes")?;

        // Act
        let after = cntryl_midge::StorageVerifier::verify_path(source.path())?;
        let mut engine = Engine::open(options)?;
        let online = engine.storage_verifier().verify_storage(timeout)?;

        // Assert
        assert_eq!(after.manifest_epoch, before.manifest_epoch);
        assert_eq!(after.sst_files_verified, before.sst_files_verified);
        assert_eq!(after.health, before.health);
        // Acquiring the next writer publishes a new generation. Compare
        // the two verifiers at that generation.
        let active = cntryl_midge::StorageVerifier::verify_path(source.path())?;
        assert!(online.manifest_epoch > after.manifest_epoch);
        assert_eq!(online.manifest_epoch, active.manifest_epoch);
        let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
        assert_eq!(read.get(b"key")?.as_deref(), Some(b"value".as_slice()));
        drop(read);
        engine.shutdown(timeout)?;
        assert_eq!(fs::read(&retired)?, b"retired metadata bytes");
        let head = source.path().join("ROOT");
        let mut selected = fs::read(&head)?;
        *selected.last_mut().expect("selected ROOT") ^= 1;
        fs::write(&head, &selected)?;
        assert!(cntryl_midge::StorageVerifier::verify_path(source.path()).is_err());
        assert_eq!(fs::read(head)?, selected);
        Ok(())
    }

    #[test]
    fn should_restore_selected_data_from_a_fresh_format_backup() {
        // Arrange
        let source = tempfile::tempdir().expect("source database");
        let output = tempfile::tempdir().expect("backup and restore parent");
        let artifact = output.path().join("artifact");
        let restore = output.path().join("restored");
        let timeout = Duration::from_secs(10);
        let opts = OpenOptions::local(source.path()).build().unwrap();
        let mut engine = Engine::open(opts).expect("open new-format source");
        let family = engine.create_column_family("archives").unwrap();
        let mut write = engine
            .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadWrite)
            .unwrap();
        write
            .put(b"before".to_vec(), b"selected".to_vec(), None)
            .unwrap();
        write.commit(cntryl_midge::WriteOptions::strict()).unwrap();

        engine
            .flush_cf(&family)
            .expect("publish table before capture");

        // Act
        let inventory = engine.backup_to(&artifact, timeout).expect("backup source");
        let mut write = engine
            .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadWrite)
            .unwrap();
        write
            .put(b"after".to_vec(), b"later".to_vec(), None)
            .unwrap();
        write.commit(cntryl_midge::WriteOptions::strict()).unwrap();
        engine
            .shutdown(timeout)
            .expect("shut down source after post-backup writes");
        let restore_opts = OpenOptions::local(restore).build().unwrap();
        Engine::restore_backup(&artifact, restore_opts.clone()).expect("restore backup");
        let mut restored = Engine::open(restore_opts).expect("open restored data");

        // Assert
        assert_eq!(inventory.database_format_version, 12);
        assert!(inventory.objects.iter().any(|object| object.path == "CUT"));
        assert!(inventory
            .objects
            .iter()
            .all(|object| object.path != "ROOT" && object.path != "wal/LEDGER"));
        assert!(inventory
            .objects
            .iter()
            .any(|object| Path::new(&object.path)
                .extension()
                .is_some_and(|ext| ext == "sst")
                && !object.path.contains('/')));
        let family = restored
            .get_column_family("archives")
            .expect("restored family");
        let read = restored
            .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(
            read.get(b"before").unwrap().as_deref(),
            Some(b"selected".as_slice())
        );
        assert_eq!(read.get(b"after").unwrap(), None);
        drop(read);
        restored.shutdown(timeout).expect("shut down restored data");
    }

    #[test]
    fn should_refuse_published_format_nine_cloudsim_before_recovery() {
        // Arrange
        let source = copy_fixture_dir("v0_5_3_published_cloud");
        let before = fs::read(source.path().join("FORMAT")).expect("read old marker");
        let options =
            OpenOptions::cloud_simulated(source.path(), "midge-fixtures", "published-v0.5.3")
                .build()
                .expect("strict CloudSim options");

        // Act
        let result = Engine::open(options);

        // Assert
        let Err(error) = result else {
            panic!("FORMAT 9 CloudSim must be refused");
        };
        assert_compatibility_error(error);
        assert_eq!(
            fs::read(source.path().join("FORMAT")).expect("reread marker"),
            before
        );
    }

    #[test]
    fn should_reject_populated_release_v3_fixture_given_unsupported_format_when_reopening() {
        // Arrange: format 3 predates the WAL segment ledger (#842).
        let temp = copy_fixture_dir("v3_populated_v4_sst_db");
        let before = fs::read(temp.path().join("FORMAT")).expect("read fixture marker");

        // Act
        let verify_error = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect_err("format 3 fixture must fail verify");
        let Err(open_error) = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build options"),
        ) else {
            panic!("format 3 fixture must fail open");
        };

        // Assert
        assert_compatibility_error(verify_error);
        assert_compatibility_error(open_error);
        assert_eq!(
            fs::read(temp.path().join("FORMAT")).expect("reread fixture marker"),
            before,
            "a rejected open must not rewrite the marker"
        );
        assert!(!temp.path().join("wal").join("LEDGER").exists());
    }

    #[test]
    fn should_reject_populated_v8_fixture_when_format_nine_has_no_migration() {
        // Arrange
        let temp = copy_fixture_dir("v8_populated_v4_sst_db");
        let before = fs::read(temp.path().join("FORMAT")).expect("read old marker");

        // Act
        let result = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build options"),
        );

        // Assert
        let Err(error) = result else {
            panic!("format 8 must be refused");
        };
        assert_compatibility_error(error);
        assert_eq!(
            fs::read(temp.path().join("FORMAT")).expect("read retained marker"),
            before
        );
    }

    #[test]
    fn should_refuse_format_nine_before_inspecting_its_sst() {
        // Arrange
        let temp = copy_fixture_dir("v9_populated_v4_sst_db");
        let marker = fs::read(temp.path().join("FORMAT")).unwrap();
        let sst = temp.path().join("sst/000000_00_00000000000000000001.sst");
        let before = fs::read(&sst).unwrap();

        // Act
        let verification = cntryl_midge::StorageVerifier::verify_path(temp.path());
        let opened = Engine::open(OpenOptions::local(temp.path()).build().unwrap());

        // Assert
        assert_compatibility_error(verification.expect_err("old format must be refused"));
        let Err(open_error) = opened else {
            panic!("old format must be refused");
        };
        assert_compatibility_error(open_error);
        assert_eq!(fs::read(temp.path().join("FORMAT")).unwrap(), marker);
        assert_eq!(fs::read(sst).unwrap(), before);
    }

    #[test]
    fn should_detect_damage_to_selected_metadata_in_a_fresh_format() {
        // Arrange
        let temp = tempfile::tempdir().expect("database directory");
        let options = OpenOptions::local(temp.path()).build().expect("options");
        let mut engine = Engine::open(options).expect("open database");
        let family = engine
            .create_column_family("selected")
            .expect("create family");
        let mut write = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        write
            .put(b"key".to_vec(), b"value".to_vec(), None)
            .expect("put");
        write
            .commit(cntryl_midge::WriteOptions::strict())
            .expect("commit");
        engine.shutdown(Duration::from_secs(5)).expect("shutdown");

        // Act
        let head = temp.path().join("ROOT");
        let mut selected = fs::read(&head).expect("read selected metadata head");
        *selected.last_mut().expect("nonempty ROOT") ^= 1;
        fs::write(&head, &selected).expect("corrupt selected ROOT");
        let result = cntryl_midge::StorageVerifier::verify_path(temp.path());

        // Assert
        assert!(
            result.is_err(),
            "corrupt selected metadata must fail verification"
        );
        assert_eq!(fs::read(head).expect("reread selected ROOT"), selected);
    }

    #[test]
    fn should_reject_v2_empty_fixture_given_breaking_v5_sst_format() {
        // Arrange
        let temp = copy_fixture_dir("v2_empty_db");

        // Act
        let verify_error = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect_err("V2 verify must fail");
        let Err(open_error) = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build options"),
        ) else {
            panic!("V2 fixture must fail open");
        };

        // Assert
        assert_compatibility_error(verify_error);
        assert_compatibility_error(open_error);
    }

    #[test]
    fn should_reject_format_ten_fixture_after_the_hard_break() {
        // Arrange
        let temp = copy_fixture_dir("future_v10");

        // Act
        let verify_error = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect_err("FORMAT 10 fixture must fail verify");

        let Err(open_error) = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build options"),
        ) else {
            panic!("FORMAT 10 fixture must fail open");
        };
        // Assert
        assert_compatibility_error(verify_error);
        assert_compatibility_error(open_error);
    }

    #[test]
    fn should_reject_future_v13_fixture_when_reopening() {
        // Arrange
        let temp = copy_fixture_dir("future_v10");
        std::fs::write(temp.path().join("FORMAT"), b"midge-format-version=13\n")
            .expect("write future FORMAT 13 marker");

        // Act
        let verify_error = cntryl_midge::StorageVerifier::verify_path(temp.path())
            .expect_err("future fixture should fail verify");
        let Err(open_error) = Engine::open(
            OpenOptions::local(temp.path())
                .build()
                .expect("build options"),
        ) else {
            panic!("future fixture should fail open");
        };

        // Assert
        assert_compatibility_error(verify_error);
        assert_compatibility_error(open_error);
    }
}
