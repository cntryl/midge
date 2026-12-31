//! Serial failpoint scenarios, crash recovery, and the external adopter smoke suite.

mod common;

#[path = "common/selected_history.rs"]
mod selected_fixture;

#[path = "common/cloud_sst_fixture.rs"]
mod cloud_sst_fixture;

#[path = "common/cloud_wal_fixture.rs"]
mod cloud_wal_fixture;

#[path = "common/spill_fixture.rs"]
mod spill_fixture;

#[path = "fault_injection/maintenance_concurrency.rs"]
mod maintenance_concurrency;

#[path = "fault_injection/wal_authority_regressions.rs"]
mod wal_authority_regressions;

#[path = "fault_injection/compaction_deadline.rs"]
mod compaction_deadline;

#[path = "fault_injection/compaction_outage.rs"]
mod compaction_outage;

#[path = "fault_injection/concurrent_compaction_crash.rs"]
mod concurrent_compaction_crash;

#[path = "fault_injection/local_wal_gc.rs"]
mod local_wal_gc;

#[path = "fault_injection/local_replay_checkpoints.rs"]
mod local_replay_checkpoints;

#[path = "fault_injection/l0_pressure.rs"]
mod l0_pressure;

#[path = "fault_injection/commit_timeout.rs"]
mod commit_timeout;

#[path = "fault_injection/commit_receipt.rs"]
mod commit_receipt;

#[path = "fault_injection/cloud_wait_timeout.rs"]
mod cloud_wait_timeout;

#[path = "fault_injection/manifest_torn_page.rs"]
mod manifest_torn_page;

#[path = "fault_injection/lease_loss_release.rs"]
mod lease_loss_release;

#[path = "fault_injection/overlapped_sync.rs"]
mod overlapped_sync;

mod failure_injection {
    use bytes::Bytes;
    use cntryl_midge::{
        Engine, EngineHealth, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };
    use cntryl_midge_core::simulation::crash_fs::{CrashDevice, FaultId};
    use std::path::Path;
    use std::sync::{Mutex, OnceLock};
    use tempfile::TempDir;

    static FAILPOINT_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    #[test]
    fn should_leave_column_family_absent_when_create_catalog_staging_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::selection::before_catalog_staging", "return")
            .expect("configure manifest append no-space failpoint");

        // Act
        let first_attempt = engine.create_column_family("create-atomic");
        let absent_after_failure = engine.get_column_family("create-atomic").is_none();
        let second_attempt = engine.create_column_family("create-atomic");
        fail::remove("midge::selection::before_catalog_staging");
        scenario.teardown();

        // Assert
        assert!(matches!(first_attempt, Err(MidgeError::NoSpace(_))));
        assert!(matches!(second_attempt, Err(MidgeError::NoSpace(_))));
        assert!(absent_after_failure);

        engine
            .create_column_family("create-atomic")
            .expect("retry create after manifest recovers");
        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        assert!(reopened.get_column_family("create-atomic").is_some());
    }

    #[test]
    fn should_keep_column_family_usable_when_drop_catalog_staging_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = engine
            .create_column_family("drop-atomic")
            .expect("create column family");
        write_cf_value(&engine, &cf, b"key", b"value");
        engine
            .flush_cf(&cf)
            .expect("flush before testing durable drop publication");
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::selection::before_catalog_staging", "return")
            .expect("configure manifest append no-space failpoint");

        // Act
        let drop_result = engine.drop_column_family(cf.id());
        let value_after_failure = read_cf_value(&engine, &cf, b"key");
        fail::remove("midge::selection::before_catalog_staging");
        scenario.teardown();

        // Assert
        assert!(matches!(drop_result, Err(MidgeError::NoSpace(_))));
        assert_eq!(value_after_failure, Some(Bytes::from_static(b"value")));
        engine
            .drop_column_family(cf.id())
            .expect("retry drop after manifest recovers");
        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        assert!(reopened.get_column_family("drop-atomic").is_none());
    }

    fn arm_ddl_failpoint_at_local_commit(point: &str) -> crossbeam::channel::Receiver<()> {
        // Other maintenance can append to the manifest before the caller's
        // DDL is dispatched. Arm the one-shot fault from the serialized DDL
        // boundary so an unrelated append cannot consume it first.
        let (armed_tx, armed_rx) = crossbeam::channel::bounded(1);
        let point = point.to_string();
        fail::cfg_callback("midge::ddl::before_local_commit", move || {
            fail::cfg(&point, "1*return->off").expect("arm DDL publication failure");
            let _ = armed_tx.try_send(());
        })
        .expect("configure DDL publication failure boundary");
        armed_rx
    }

    fn assert_uncertain_drop_fences_writes(point: &str, journal_is_certain: bool) {
        // Arrange: a drop journal write may have taken effect. The caller must
        // not lose a later accepted write.
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = open_local_engine(db_path);
        let family = engine
            .create_column_family("uncertain-drop")
            .expect("create family");
        write_cf_value(&engine, &family, b"seed", b"value");
        engine.flush_cf(&family).expect("flush before drop");
        let default = default_cf(&engine);
        write_cf_value(&engine, &default, b"retained", b"before-error");
        let scenario = fail::FailScenario::setup();
        let armed = arm_ddl_failpoint_at_local_commit(point);

        // Act
        let drop_result = engine.drop_column_family(family.id());
        fail::remove("midge::ddl::before_local_commit");
        fail::remove(point);
        let write_result = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(b"after-error".to_vec(), b"acknowledged".to_vec(), None)?;
                tx.commit(WriteOptions::sync())
            });
        let retry_drop = engine.drop_column_family(family.id());
        let retry_create = engine.create_column_family("must-not-create");
        let other_write = engine
            .begin_tx(default.id(), TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(b"other".to_vec(), b"value".to_vec(), None)?;
                tx.commit(WriteOptions::sync())
            });
        let shutdown_result = engine.shutdown(std::time::Duration::from_secs(5));
        drop(engine);
        let reopened = Engine::open(OpenOptions::local(db_path).build().expect("options"));
        scenario.teardown();

        // Assert: neither family nor metadata can advance until restart has
        // resolved which ROOT survived.
        assert!(
            armed.try_recv().is_ok(),
            "drop must reach the DDL publication failure boundary"
        );
        assert!(
            matches!(drop_result, Err(MidgeError::OutcomeUnknown(_))),
            "{drop_result:?}"
        );
        assert!(
            matches!(write_result, Err(MidgeError::Fenced(_))),
            "{write_result:?}"
        );
        assert!(
            matches!(other_write, Err(MidgeError::Fenced(_))),
            "{other_write:?}"
        );
        assert!(
            matches!(retry_drop, Err(MidgeError::Fenced(_))),
            "{retry_drop:?}"
        );
        assert!(
            matches!(retry_create, Err(MidgeError::Fenced(_))),
            "{retry_create:?}"
        );
        // A journal with a known ROOT still closes and keeps accepted writes.
        assert!(
            match &shutdown_result {
                Ok(()) => journal_is_certain,
                Err(error) => !journal_is_certain && matches!(error, MidgeError::Fenced(_)),
            },
            "{shutdown_result:?}"
        );
        let reopened = reopened.expect("recover after uncertain drop");
        assert_eq!(
            read_cf_value(&reopened, &default_cf(&reopened), b"retained"),
            Some(Bytes::from_static(b"before-error"))
        );
        if let Some(family) = reopened.get_column_family("uncertain-drop") {
            assert_eq!(
                read_cf_value(&reopened, &family, b"seed"),
                Some(Bytes::from_static(b"value"))
            );
            assert_eq!(read_cf_value(&reopened, &family, b"after-error"), None);
        }
    }

    #[test]
    fn should_not_acknowledge_lost_writes_when_drop_root_sync_fails() {
        // Arrange
        let point = "midge::io::staging::before_directory_sync";
        // Act
        assert_uncertain_drop_fences_writes(point, false);
        // Assert: the helper checks fencing and recovered authority.
    }

    #[test]
    fn should_fence_when_drop_root_receipt_is_lost() {
        // Arrange
        let point = "midge::selection::after_root_replace";
        // Act
        assert_uncertain_drop_fences_writes(point, false);
        // Assert: the helper checks fencing and recovered authority.
    }

    #[test]
    fn should_fence_when_drop_visibility_fails_after_journal_commit() {
        // Arrange
        let point = "midge::ddl::after_local_journal_before_memory";
        // Act
        assert_uncertain_drop_fences_writes(point, true);
        // Assert: the helper checks fencing and recovered authority.
    }

    fn assert_ddl_outcome_unknown_when_runtime_panics_after_journal(drop_family: bool) {
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let mut engine = open_local_engine(temp_dir.path());
        let family = drop_family.then(|| {
            engine
                .create_column_family("panic-boundary")
                .expect("create family before drop")
        });
        let scenario = fail::FailScenario::setup();
        let point = "midge::ddl::after_local_journal_before_memory";
        fail::cfg(point, "1*panic->off").expect("panic after the DDL journal commit");

        let result = if let Some(family) = family {
            engine.drop_column_family(family.id())
        } else {
            engine.create_column_family("panic-boundary").map(|_| ())
        };
        fail::remove(point);
        let _shutdown_result = engine.shutdown(std::time::Duration::from_secs(5));
        drop(engine);
        scenario.teardown();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let reopened = loop {
            let options = OpenOptions::local(temp_dir.path())
                .background_compaction(false)
                .build()
                .expect("local options");
            match Engine::open(options) {
                Ok(reopened) => break reopened,
                Err(MidgeError::LeaseHeld(_)) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => panic!("reopen after runtime exit: {error:?}"),
            }
        };

        assert_eq!(
            reopened.get_column_family("panic-boundary").is_none(),
            drop_family,
            "recovery must apply the committed DDL"
        );
        assert!(
            matches!(result, Err(MidgeError::OutcomeUnknown(_))),
            "an admitted DDL operation that lost its response must be uncertain: {result:?}"
        );
    }

    #[test]
    fn should_report_unknown_when_runtime_panics_after_drop_journal_commit() {
        // Arrange and act
        assert_ddl_outcome_unknown_when_runtime_panics_after_journal(true);
        // Assert: the helper checks the response and recovered authority.
    }

    #[test]
    fn should_report_unknown_when_runtime_panics_after_create_journal_commit() {
        // Arrange and act
        assert_ddl_outcome_unknown_when_runtime_panics_after_journal(false);
        // Assert: the helper checks the response and recovered authority.
    }

    #[test]
    fn should_fence_until_reopen_when_create_root_sync_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let mut engine = open_local_engine(temp_dir.path());
        let scenario = fail::FailScenario::setup();
        let armed = arm_ddl_failpoint_at_local_commit("midge::io::staging::before_directory_sync");

        // Act
        let create_result = engine.create_column_family("uncertain-create");
        fail::remove("midge::ddl::before_local_commit");
        fail::remove("midge::io::staging::before_directory_sync");
        let retry = engine.create_column_family("uncertain-create");
        let default = default_cf(&engine);
        let write = engine
            .begin_tx(default.id(), TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(b"during-fence".to_vec(), b"value".to_vec(), None)?;
                tx.commit(WriteOptions::sync())
            });
        let shutdown = engine.shutdown(std::time::Duration::from_secs(5));
        assert!(
            matches!(shutdown, Err(MidgeError::Fenced(_))),
            "{shutdown:?}"
        );
        drop(engine);
        let mut reopened = open_local_engine(temp_dir.path());
        let family = reopened
            .create_column_family("uncertain-create")
            .expect("reconcile family after reopen");
        write_cf_value(&reopened, &family, b"after-reopen", b"value");
        reopened
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown reopened");
        drop(reopened);
        let recovered = open_local_engine(temp_dir.path());
        let recovered_family = recovered
            .get_column_family("uncertain-create")
            .expect("recovered family");
        let recovered_value = read_cf_value(&recovered, &recovered_family, b"after-reopen");
        scenario.teardown();

        // Assert: the uncertain create cannot be retried in-process, while
        // reopening restores a usable, single authoritative family.
        assert!(
            armed.try_recv().is_ok(),
            "create must reach the DDL publication failure boundary"
        );
        assert!(
            matches!(create_result, Err(MidgeError::OutcomeUnknown(_))),
            "{create_result:?}"
        );
        assert!(matches!(retry, Err(MidgeError::Fenced(_))), "{retry:?}");
        assert!(matches!(write, Err(MidgeError::Fenced(_))), "{write:?}");
        assert_eq!(recovered_value, Some(Bytes::from_static(b"value")));
    }

    #[test]
    fn should_reject_column_family_create_when_wal_sync_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_sync", "return")
            .expect("configure WAL sync no-space failpoint");

        // Act
        let create_result = engine.create_column_family("sync-create");
        let absent_after_failure = engine.get_column_family("sync-create").is_none();
        fail::remove("midge::wal::inject_no_space_on_sync");
        scenario.teardown();

        // Assert
        assert!(matches!(create_result, Err(MidgeError::NoSpace(_))));
        assert!(absent_after_failure);
        engine
            .create_column_family("sync-create")
            .expect("create after WAL sync recovers");
        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        assert!(reopened.get_column_family("sync-create").is_some());
    }

    #[test]
    fn should_replay_intact_synced_tail_when_frontier_recording_fails() {
        // Arrange: preserve the current exact-floor contract. The injected
        // failure is after the WAL fsync but before its SyncOpen ledger edit.
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temporary database directory");
        let db_path = temp_dir.path();
        let mut engine = open_local_engine(db_path);
        let cf = default_cf(&engine);
        let scenario = fail::FailScenario::setup();
        let point = "midge::wal::after_fsync_before_durable_frontier";
        fail::cfg(point, "return").expect("configure post-fsync frontier failure");
        let mut transaction = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin strict transaction");
        transaction
            .put(b"synced-before-frontier".to_vec(), b"value".to_vec(), None)
            .expect("stage value");

        // Act: the sync completed, but no caller acknowledgment may claim the
        // logical frontier update succeeded.
        let commit = transaction.commit(WriteOptions::sync());
        fail::remove(point);
        scenario.teardown();
        assert!(commit.is_err(), "frontier failure must fail the commit");
        assert!(matches!(
            engine.shutdown(std::time::Duration::from_secs(5)),
            Err(MidgeError::RecoveryFailed(_))
        ));
        drop(engine);

        // Assert: a fresh strict recovery replays intact valid frames beyond
        // the previously recorded floor instead of discarding synced data.
        let reopened = Engine::open(
            OpenOptions::local(db_path)
                .background_compaction(false)
                .build()
                .expect("build strict recovery options"),
        )
        .expect("intact synced tail must replay beyond the prior floor");
        let cf = default_cf(&reopened);
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin recovered read transaction");
        assert_eq!(
            read.get(b"synced-before-frontier")
                .expect("read recovered value")
                .as_deref(),
            Some(&b"value"[..])
        );
        drop(read);
        shutdown_engine(reopened);
    }

    #[test]
    fn should_reject_column_family_drop_when_wal_sync_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = engine
            .create_column_family("sync-drop")
            .expect("create column family");
        write_cf_value(&engine, &cf, b"key", b"value");
        engine
            .flush_cf(&cf)
            .expect("flush before testing durable drop WAL barrier");
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_sync", "return")
            .expect("configure WAL sync no-space failpoint");

        // Act
        let drop_result = engine.drop_column_family(cf.id());
        let value_after_failure = read_cf_value(&engine, &cf, b"key");
        fail::remove("midge::wal::inject_no_space_on_sync");
        scenario.teardown();

        // Assert
        assert!(matches!(drop_result, Err(MidgeError::NoSpace(_))));
        assert_eq!(value_after_failure, Some(Bytes::from_static(b"value")));
        engine
            .drop_column_family(cf.id())
            .expect("drop after WAL sync recovers");
        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        assert!(reopened.get_column_family("sync-drop").is_none());
    }

    #[test]
    fn should_license_unflushed_discard_before_wal_sync_failure_when_safe_drop_has_unflushed_data()
    {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = engine
            .create_column_family("busy-before-sync")
            .expect("create column family");
        write_cf_value(&engine, &cf, b"key", b"value");
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_sync", "return")
            .expect("configure WAL sync no-space failpoint");

        // Act
        let drop_result = engine.drop_column_family(cf.id());

        // Assert
        let error = drop_result.expect_err("safe drop must refuse to discard committed data");
        assert!(
            error.licenses_unflushed_discard(),
            "unflushed data must be reported before the WAL sync failure: {error}"
        );
        assert_eq!(
            read_cf_value(&engine, &cf, b"key"),
            Some(Bytes::from_static(b"value"))
        );
        fail::remove("midge::wal::inject_no_space_on_sync");
        scenario.teardown();
        engine.flush_cf(&cf).expect("flush retained data");
        engine
            .drop_column_family(cf.id())
            .expect("drop after flushing retained data");
    }

    #[test]
    fn should_reject_transaction_when_no_space_hits_before_batch_append_and_remain_usable() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_txn_append_batch", "return")
            .expect("configure txn batch no-space failpoint");

        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(b"batch-fail-a".to_vec(), b"value-a".to_vec(), None)
            .expect("put a");
        tx.put(b"batch-fail-b".to_vec(), b"value-b".to_vec(), None)
            .expect("put b");

        // Act
        let error = tx
            .commit(WriteOptions::sync())
            .expect_err("txn append batch should fail with no space");

        // Assert
        assert_no_space_like(&error);
        assert_absent(&engine, &cf, b"batch-fail-a");
        assert_absent(&engine, &cf, b"batch-fail-b");
        fail::remove("midge::wal::inject_no_space_on_txn_append_batch");
        scenario.teardown();

        let mut recovery_tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin recovery tx");
        recovery_tx
            .put(b"batch-recovery".to_vec(), b"value".to_vec(), None)
            .expect("put recovery value");
        recovery_tx
            .commit(WriteOptions::sync())
            .expect("commit recovery txn");

        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        assert_absent(&reopened, &reopened_cf, b"batch-fail-a");
        assert_absent(&reopened, &reopened_cf, b"batch-fail-b");
        assert_visible(&reopened, &reopened_cf, b"batch-recovery", b"value");
    }

    #[test]
    fn should_preserve_acknowledged_state_when_no_space_tears_wal_frame() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = open_local_engine(db_path);
        let cf = default_cf(&engine);
        write_cf_value(&engine, &cf, b"stream-record", b"original-stream-bytes");
        write_cf_value(&engine, &cf, b"queue-record-a", b"queue-a");
        write_cf_value(&engine, &cf, b"queue-record-b", b"queue-b");
        let wal_path = crate::common::open_wal_segment(db_path);
        let wal_len_before_failure = std::fs::metadata(&wal_path)
            .expect("WAL metadata before partial write")
            .len();
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::partial_write_then_no_space", "return")
            .expect("configure partial WAL no-space failpoint");

        // Act
        let mut failed = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin failed mutation");
        failed
            .put(
                b"stream-record".to_vec(),
                b"corrupt-replacement".to_vec(),
                None,
            )
            .expect("stage failed overwrite");
        failed
            .delete(b"queue-record-a".to_vec())
            .expect("stage failed delete");
        failed
            .put(b"failed-new".to_vec(), b"must-not-appear".to_vec(), None)
            .expect("stage failed insertion");
        let failed_result = failed.commit(WriteOptions::sync());
        let wal_len_after_failure = std::fs::metadata(&wal_path)
            .expect("WAL metadata after partial write")
            .len();
        fail::remove("midge::wal::partial_write_then_no_space");
        scenario.teardown();

        let health_after_failure = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics after ambiguous WAL failure")
            .health;
        let mut followup = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin followup mutation");
        followup
            .put(b"followup".to_vec(), b"must-be-fenced".to_vec(), None)
            .expect("stage followup mutation");
        let followup_result = followup.commit(WriteOptions::sync());

        // Assert
        assert_no_space_like(&failed_result.expect_err("partial WAL write must fail"));
        assert_eq!(
            wal_len_after_failure, wal_len_before_failure,
            "failed positional WAL append must roll back its physical partial tail"
        );
        assert_eq!(health_after_failure, EngineHealth::Degraded);
        assert!(
            matches!(followup_result, Err(MidgeError::RecoveryFailed(_))),
            "followup result after partial WAL failure: {followup_result:?}"
        );
        assert_acknowledged_exhaustion_fixture(&engine, &cf);
        assert_absent(&engine, &cf, b"failed-new");
        assert_absent(&engine, &cf, b"followup");

        let _ = engine.shutdown(std::time::Duration::from_secs(5));
        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        assert_acknowledged_exhaustion_fixture(&reopened, &reopened_cf);
        assert_absent(&reopened, &reopened_cf, b"failed-new");
        assert_absent(&reopened, &reopened_cf, b"followup");
        write_cf_value(
            &reopened,
            &reopened_cf,
            b"post-recovery",
            b"durable-after-tail-repair",
        );
        shutdown_engine(reopened);

        let reopened_again = open_local_engine(db_path);
        let reopened_again_cf = default_cf(&reopened_again);
        assert_acknowledged_exhaustion_fixture(&reopened_again, &reopened_again_cf);
        assert_visible(
            &reopened_again,
            &reopened_again_cf,
            b"post-recovery",
            b"durable-after-tail-repair",
        );
        assert_absent(&reopened_again, &reopened_again_cf, b"failed-new");
    }

    #[test]
    fn should_not_leak_partial_transaction_when_no_space_hits_before_commit_marker_append() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_txn_commit_append", "return")
            .expect("configure txn commit no-space failpoint");

        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(b"commit-fail-a".to_vec(), b"value-a".to_vec(), None)
            .expect("put a");
        tx.put(b"commit-fail-b".to_vec(), b"value-b".to_vec(), None)
            .expect("put b");
        tx.put(b"commit-fail-c".to_vec(), b"value-c".to_vec(), None)
            .expect("put c");

        // Act
        let error = tx
            .commit(WriteOptions::sync())
            .expect_err("txn commit append should fail with no space");

        // Assert
        assert_no_space_like(&error);
        assert_absent(&engine, &cf, b"commit-fail-a");
        assert_absent(&engine, &cf, b"commit-fail-b");
        assert_absent(&engine, &cf, b"commit-fail-c");
        fail::remove("midge::wal::inject_no_space_on_txn_commit_append");
        scenario.teardown();

        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        assert_absent(&reopened, &reopened_cf, b"commit-fail-a");
        assert_absent(&reopened, &reopened_cf, b"commit-fail-b");
        assert_absent(&reopened, &reopened_cf, b"commit-fail-c");
    }

    #[test]
    fn should_preserve_range_tombstone_atomicity_given_crash_between_wal_append_and_memtable_apply()
    {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        seed_range(&engine, &cf, 0..10, "range");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_txn_append_batch", "return")
            .expect("configure delete_range no-space failpoint");

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin delete_range tx");
        tx.delete_range(b"range-03".to_vec(), b"range-07".to_vec())
            .expect("stage delete_range");
        let error = tx
            .commit(WriteOptions::sync())
            .expect_err("delete_range should fail with no space");

        // Assert
        assert_no_space_like(&error);

        for index in 0..10 {
            let key = format!("range-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&engine, &cf, key.as_bytes(), value.as_bytes());
        }
        fail::remove("midge::wal::inject_no_space_on_txn_append_batch");
        scenario.teardown();

        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        for index in 0..10 {
            let key = format!("range-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
        }
    }

    #[test]
    fn should_recover_wal_state_when_flush_sst_finalize_hits_no_space() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        seed_range(&engine, &cf, 0..12, "flush");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::sst::inject_no_space_on_finish_to_path", "return")
            .expect("configure sst finalize no-space failpoint");

        // Act
        let error = engine
            .flush_cf(&cf)
            .expect_err("flush should fail with no space");

        // Assert
        assert_no_space_like(&error);
        assert_eq!(
            count_sst_files(db_path),
            0,
            "failed flush must not publish any SST files"
        );
        fail::remove("midge::sst::inject_no_space_on_finish_to_path");
        scenario.teardown();

        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        for index in 0..12 {
            let key = format!("flush-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
        }
        reopened
            .flush_cf(&reopened_cf)
            .expect("flush after fault clears");
    }

    #[test]
    fn should_ignore_orphan_sst_when_flush_intent_log_save_hits_no_space() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        seed_range(&engine, &cf, 0..10, "intent-flush");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::intent::inject_no_space_on_save", "return")
            .expect("configure intent save no-space failpoint");

        // Act
        let error = engine
            .flush_cf(&cf)
            .expect_err("flush should fail when intent persistence runs out of space");
        let mut candidates = table_names_in(db_path);
        assert_eq!(candidates.len(), 1);
        let candidate = db_path.join(candidates.pop_first().unwrap());
        let mut changed = std::fs::read(&candidate).unwrap();
        changed[0] ^= 1;
        let replaced = candidate.clone();
        let bytes = changed.clone();
        let hook = "midge::flush_worker::before_discard_unpublished";
        fail::cfg_callback(hook, move || std::fs::write(&replaced, &bytes).unwrap()).unwrap();
        shutdown_engine(engine);
        fail::remove(hook);
        fail::remove("midge::intent::inject_no_space_on_save");
        scenario.teardown();

        // Assert
        assert_no_space_like(&error);
        assert_eq!(
            std::fs::read(&candidate).unwrap(),
            changed,
            "same-length replacement must survive"
        );
        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        for index in 0..10 {
            let key = format!("intent-flush-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
        }
        assert_eq!(
            reopened
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics")
                .sst_count,
            0,
            "orphan SST without durable intent must not become manifest-visible after reopen"
        );
    }

    #[test]
    fn should_not_publish_flush_output_given_sst_write_failure_when_flushing() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        seed_range(&engine, &cf, 0..10, "manifest-flush");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::manifest::inject_no_space_on_add_sst_edit", "return")
            .expect("configure manifest append no-space failpoint");

        // Act
        let error = engine
            .flush_cf(&cf)
            .expect_err("flush should fail when preparing the selected catalog runs out of space");

        // Assert
        assert_no_space_like(&error);
        assert!(
            count_sst_files(db_path) == 1,
            "flush should retain the verified file after failed preparation"
        );
        shutdown_engine(engine);
        fail::remove("midge::manifest::inject_no_space_on_add_sst_edit");
        scenario.teardown();
        assert_eq!(
            count_sst_files(db_path),
            0,
            "shutdown must reclaim the exact unselected output"
        );

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        for index in 0..10 {
            let key = format!("manifest-flush-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
        }

        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        assert_eq!(
            metrics.sst_count, 0,
            "an unsuccessful prepare cannot introduce a selected table"
        );
        assert_eq!(
            count_sst_files(db_path),
            0,
            "recovery must not recreate an abandoned flush table"
        );
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }

    #[test]
    fn should_retry_flush_given_transient_publish_failure_when_reopening() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        seed_range(&engine, &cf, 0..10, "retry-flush");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::manifest::inject_no_space_on_add_sst_edit", "return")
            .expect("configure manifest append no-space failpoint");
        let error = engine
            .flush_cf(&cf)
            .expect_err("flush should fail when manifest publication runs out of space");
        assert_no_space_like(&error);

        let failed_sst_name = table_names_in(db_path)
            .pop_first()
            .expect("failed publication should retain its durable SST output");

        fail::remove("midge::manifest::inject_no_space_on_add_sst_edit");
        scenario.teardown();

        let mut later = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin later transaction");
        later
            .put(b"retry-flush-later".to_vec(), b"later-value".to_vec(), None)
            .expect("put later active-memtable value");
        later
            .commit(WriteOptions::sync())
            .expect("commit later active-memtable value");

        // Act
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let metrics = loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if metrics.sst_count == 1 {
                break metrics;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "failed frozen memtable was not retried by runtime maintenance"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };

        // Assert
        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        let published_names: Vec<_> = layout
            .levels
            .iter()
            .flat_map(|level| level.files.iter())
            .map(|file| file.name.as_str())
            .collect();
        assert_eq!(
            published_names,
            vec![failed_sst_name.as_str()],
            "retry must publish the original frozen immutable under its stable SST identity"
        );
        assert!(
            metrics.manifest_flush_frontiers[&0].expect("default family remains live")
                < metrics.current_sequence,
            "retry must not advance the persisted frontier over later active-memtable writes"
        );
        assert_visible(&engine, &cf, b"retry-flush-later", b"later-value");
    }

    #[test]
    fn should_preserve_flush_identity_order_when_oldest_publication_retries() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_engine(temp_dir.path());
        let cf = default_cf(&engine);
        seed_range(&engine, &cf, 0..8, "oldest");
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::manifest::inject_no_space_on_add_sst_edit", "return")
            .expect("configure oldest publication failure");
        let first_error = engine
            .flush_cf(&cf)
            .expect_err("oldest publication should fail");
        assert_no_space_like(&first_error);
        let retained = table_names_in(temp_dir.path());
        assert_eq!(retained.len(), 1);
        fail::remove("midge::manifest::inject_no_space_on_add_sst_edit");

        let mut later = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin younger transaction");
        later
            .put(b"younger".to_vec(), vec![0x42; 512 * 1024], None)
            .expect("put younger value");
        later
            .commit(WriteOptions::sync())
            .expect("commit younger value");

        // Act
        engine
            .flush_cf(&cf)
            .expect("retry oldest then flush younger");
        scenario.teardown();

        // Assert
        let names = manifest_sst_file_names(&engine);
        assert_eq!(names.len(), 2);
        assert!(retained.is_subset(&names));
        assert_eq!(names, table_names_in(temp_dir.path()));
        shutdown_engine(engine);
        let reopened = open_local_engine(temp_dir.path());
        assert_eq!(manifest_sst_file_names(&reopened), names);
        let cf = default_cf(&reopened);
        let mut tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.put(b"successor".to_vec(), b"value".to_vec(), None)
            .unwrap();
        tx.commit(WriteOptions::sync()).unwrap();
        reopened.flush_cf(&cf).unwrap();
        let recovered_names = manifest_sst_file_names(&reopened);
        assert_eq!(recovered_names.len(), 3);
        assert!(names.is_subset(&recovered_names));
        assert_eq!(recovered_names, table_names_in(temp_dir.path()));
        assert_visible(&reopened, &cf, b"successor", b"value");
        assert_visible(&reopened, &cf, b"younger", &vec![0x42; 512 * 1024]);
    }

    #[test]
    fn should_retry_frozen_memtable_when_sst_creation_recovers() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_engine(temp_dir.path());
        let cf = default_cf(&engine);
        seed_range(&engine, &cf, 0..6, "journal-retry");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::sst::inject_no_space_on_create", "return")
            .expect("configure create failure");
        let error = engine.flush_cf(&cf).expect_err("SST creation should fail");
        assert_no_space_like(&error);
        assert!(table_names_in(temp_dir.path()).is_empty());
        fail::remove("midge::sst::inject_no_space_on_create");
        scenario.teardown();

        // Act
        wait_for_sst_count(&engine, 1);

        // Assert
        let names = manifest_sst_file_names(&engine);
        assert_eq!(names.len(), 1);
        assert_eq!(names, table_names_in(temp_dir.path()));
    }

    #[test]
    fn should_retry_frozen_memtable_when_sst_write_recovers() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_engine(temp_dir.path());
        let cf = default_cf(&engine);
        seed_range(&engine, &cf, 0..6, "sst-retry");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::sst::inject_no_space_on_finish_to_path", "return")
            .expect("configure SST write failure");
        let error = engine.flush_cf(&cf).expect_err("SST write should fail");
        assert_no_space_like(&error);
        fail::remove("midge::sst::inject_no_space_on_finish_to_path");
        scenario.teardown();

        // Act
        wait_for_sst_count(&engine, 1);

        // Assert
        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        assert_eq!(
            layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>(),
            1
        );
    }

    fn private_candidate(device: &CrashDevice) -> String {
        let mut candidates = device.files().into_keys().filter(|name| {
            Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
        });
        let candidate = candidates.next().expect("one private writer");
        assert!(
            candidates.next().is_none(),
            "the previous partition must be evicted"
        );
        candidate
    }

    fn private_storage_usage(engine: &Engine) -> cntryl_midge::LocalStorageUsage {
        engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics")
            .local_storage
            .expect("private disk budget")
            .usage
    }

    fn replace_private_candidate(device: &CrashDevice, name: &str, contents: Bytes) {
        use cntryl_midge_core::io::{Durability, Fs, FsPath, OpenMode, OpenOptions as FileOptions};

        let fs = device.fs();
        let path = FsPath::new(format!("{name}.replacement"));
        let options = FileOptions {
            mode: OpenMode::ReadWrite,
            create: true,
            create_new: true,
            truncate: false,
        };
        let mut other = fs.open(&path, options).unwrap();
        other.write_at(0, contents).unwrap();
        other.sync(Durability::Durable).unwrap();
        drop(other);
        // The original descriptor remains open. Its eventual sync failure
        // cannot authorize deletion of the new inode installed here.
        fs.rename_atomic(&path, &FsPath::new(name)).unwrap();
    }

    fn fail_private_sync(
        device: &CrashDevice,
        fail_unlink: bool,
    ) -> (String, FaultId, Option<FaultId>) {
        use cntryl_midge_core::simulation::crash_fs::{Fault, FaultEffect, FaultError, FaultOp};

        let name = private_candidate(device);
        let inject = |op, effect| {
            device.inject(Fault {
                op,
                path: name.clone(),
                nth: 1,
                effect,
                error: FaultError::Io,
            })
        };
        let sync = inject(FaultOp::Sync, FaultEffect::After);
        let unlink = fail_unlink.then(|| inject(FaultOp::RemoveFile, FaultEffect::Before));
        (name, sync, unlink)
    }

    #[test]
    fn should_charge_failed_flush_scratch_when_sync_and_rollback_unlink_fail() {
        assert_failed_flush_scratch(false);
    }

    #[test]
    fn should_preserve_replaced_flush_scratch_when_original_descriptor_sync_fails() {
        assert_failed_flush_scratch(true);
    }

    fn assert_failed_flush_scratch(replace: bool) {
        use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};
        use std::sync::Arc;

        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = TempDir::new().unwrap();
        let device = CrashDevice::new();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "failed-scratch")
            .background_compaction(false)
            .filesystem_for_testing(Arc::new(device.fs()))
            .object_store_for_testing(Arc::new(objects.process()))
            .build()
            .unwrap();
        let engine = Engine::open(options.clone()).unwrap();
        let cf = default_cf(&engine);
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.put(b"durable".to_vec(), b"original".to_vec(), None)
            .unwrap();
        tx.commit(WriteOptions::cloud_strict()).unwrap();
        let private = device.clone();
        let observed = Arc::new(OnceLock::new());
        let armed = observed.clone();
        let hook = "midge::sst::inject_no_space_on_finish_to_path";
        let replacement = b"foreign output";
        fail::cfg_callback(hook, move || {
            armed.get_or_init(|| {
                let failure = fail_private_sync(&private, !replace);
                if replace {
                    replace_private_candidate(
                        &private,
                        &failure.0,
                        Bytes::from_static(replacement),
                    );
                }
                failure
            });
        })
        .unwrap();

        // Act
        engine.flush_cf(&cf).expect_err("the first build must fail");
        fail::remove(hook);
        scenario.teardown();
        engine
            .flush_cf(&cf)
            .expect("a separate candidate can publish");
        let usage = private_storage_usage(&engine);

        // Assert
        let (name, sync, unlink) = observed.get().unwrap();
        assert!(device.fired(*sync));
        let abandoned = device.files().remove(name).expect("preserve private bytes");
        if replace {
            assert_eq!(abandoned.as_slice(), replacement);
        } else {
            assert!(device.fired(unlink.unwrap()));
        }
        assert_ne!(abandoned.len(), 0);
        assert!(
            usage.flush_staging_reserved_bytes >= abandoned.len() as u64,
            "uncharged failed output: {usage:?}"
        );
        shutdown_engine(engine);
        let reopened = Engine::open(options).unwrap();
        let usage = private_storage_usage(&reopened);
        assert_eq!(usage.startup_residue_bytes, abandoned.len() as u64);
        assert_eq!(device.files()[name], abandoned);
        assert_visible(&reopened, &default_cf(&reopened), b"durable", b"original");
    }

    #[test]
    fn should_charge_failed_compaction_scratch_when_second_partition_rollback_fails() {
        assert_compaction_sync_failure(true);
    }

    #[test]
    fn should_release_failed_compaction_scratch_when_first_partition_rollback_succeeds() {
        assert_compaction_sync_failure(false);
    }

    fn assert_compaction_sync_failure(after_spill: bool) {
        use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};
        use std::sync::Arc;

        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = TempDir::new().unwrap();
        let device = CrashDevice::new();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "partition-sync")
            .background_compaction(false)
            .target_sst_size_for_testing(64)
            .filesystem_for_testing(Arc::new(device.fs()))
            .object_store_for_testing(Arc::new(objects.process()))
            .build()
            .unwrap();
        let engine = Engine::open(options.clone()).unwrap();
        let cf = default_cf(&engine);
        for index in 0..4_u8 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(vec![index], vec![index; 512], None).unwrap();
            tx.put(b"shared".to_vec(), vec![index], None).unwrap();
            tx.commit(WriteOptions::cloud_strict()).unwrap();
            engine.flush_cf(&cf).unwrap();
        }
        let inputs = manifest_sst_file_names(&engine);
        assert_eq!(inputs.len(), 4);
        let first = Arc::new(OnceLock::new());
        let verified = first.clone();
        let private = device.clone();
        let completed = "midge::compaction::after_private_output_verified";
        fail::cfg_callback(completed, move || {
            verified.get_or_init(|| private_candidate(&private));
        })
        .unwrap();
        let observed = Arc::new(OnceLock::new());
        let armed = observed.clone();
        let private = device.clone();
        let ready = first.clone();
        let finish = "midge::sst::inject_no_space_on_finish_to_path";
        fail::cfg_callback(finish, move || {
            if ready.get().is_some() == after_spill {
                armed.get_or_init(|| fail_private_sync(&private, after_spill));
            }
        })
        .unwrap();

        // Act
        let result = engine.compact_all();
        fail::remove(finish);
        fail::remove(completed);
        scenario.teardown();

        // Assert
        let (name, sync, unlink) = observed.get().expect("armed the intended writer");
        assert!(device.fired(*sync));
        result.expect_err("compaction must report failed sync");
        assert_eq!(manifest_sst_file_names(&engine), inputs);
        let files = device.files();
        let usage = private_storage_usage(&engine);
        let residue = if after_spill {
            assert!(device.fired(unlink.unwrap()));
            assert!(!files.contains_key(first.get().unwrap()));
            let bytes = files[name].len() as u64;
            assert!(bytes > 0);
            assert!(
                usage.compaction_staging_reserved_bytes >= bytes,
                "uncharged partition: {usage:?}"
            );
            bytes
        } else {
            assert!(first.get().is_none());
            assert!(!files.contains_key(name));
            assert_eq!(
                usage.compaction_staging_reserved_bytes, 0,
                "leaked staging: {usage:?}"
            );
            0
        };
        shutdown_engine(engine);
        let reopened = Engine::open(options).unwrap();
        assert_eq!(manifest_sst_file_names(&reopened), inputs);
        let usage = private_storage_usage(&reopened);
        assert_eq!(usage.startup_residue_bytes, residue);
        assert_visible(&reopened, &default_cf(&reopened), b"shared", &[3]);
    }

    #[test]
    fn should_preserve_replaced_flush_scratch_when_its_upload_is_rejected() {
        assert_replaced_flush_scratch(true);
    }

    #[test]
    fn should_preserve_replaced_flush_scratch_when_its_upload_succeeds() {
        assert_replaced_flush_scratch(false);
    }

    fn assert_replaced_flush_scratch(reject: bool) {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = TempDir::new().unwrap();
        let root = directory.path();
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        let options = OpenOptions::cloud_simulated(root, "bucket", "replaced-flush")
            .background_compaction(false)
            .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let cf = default_cf(&engine);
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.put(b"preserved".to_vec(), b"original".to_vec(), None)
            .unwrap();
        tx.commit(WriteOptions::cloud_strict()).unwrap();
        let cache = root.join("cache");
        let (sender, observed) = std::sync::mpsc::channel();
        // Before reading the candidate the upload must fail. Once the worker
        // owns the verified buffer, replacing the local file cannot change it.
        let hook = if reject {
            "midge::flush_worker::after_sst_finalization"
        } else {
            "midge::cloud::inject_fail_sst_upload"
        };
        fail::cfg_callback(hook, move || {
            let path = cache.join(table_names_in(&cache).pop_first().unwrap());
            let mut replacement = std::fs::read(&path).unwrap();
            replacement[0] ^= 1;
            std::fs::write(&path, &replacement).unwrap();
            sender.send((path, replacement)).unwrap();
        })
        .unwrap();

        // Act
        let result = engine.flush_cf(&cf);
        fail::remove(hook);
        scenario.teardown();
        let (scratch, replacement) = observed.try_recv().expect("flush output reached the hook");
        let usage = private_storage_usage(&engine);
        let _ = engine.shutdown(std::time::Duration::from_secs(5));
        drop(engine);

        // Assert
        assert_eq!(result.is_err(), reject, "{result:?}");
        assert_eq!(
            std::fs::read(&scratch).expect("preserve replacement"),
            replacement
        );
        assert!(usage.flush_staging_reserved_bytes >= replacement.len() as u64);
        clock.advance(std::time::Duration::from_mins(5));
        let reopened = Engine::open(options).unwrap();
        assert_visible(&reopened, &default_cf(&reopened), b"preserved", b"original");
        assert_eq!(std::fs::read(scratch).unwrap(), replacement);
        assert_eq!(
            private_storage_usage(&reopened).startup_residue_bytes,
            replacement.len() as u64
        );
    }

    #[test]
    fn should_retry_frozen_memtable_when_cloud_sst_upload_recovers() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "retry-prefix")
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open simulated cloud engine");
        let cf = default_cf(&engine);
        seed_range_with_options(
            &engine,
            &cf,
            0..6,
            "cloud-retry",
            // Shared acknowledgement can precede private WAL reclamation.
            // Compare the flush ledger independently of any WAL retirement.
            WriteOptions::cloud_strict(),
        );
        let before = engine
            .metrics()
            .get_runtime_metrics()
            .expect("pre-flush metrics")
            .local_storage
            .expect("cloud storage budget");

        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::cloud::inject_fail_sst_upload", "return")
            .expect("configure cloud SST upload failure");
        let error = engine
            .flush_cf(&cf)
            .expect_err("cloud SST upload should fail");
        assert!(
            error.to_string().contains("cloud SST upload failed"),
            "unexpected cloud upload error: {error}"
        );
        let retry = engine
            .metrics()
            .get_runtime_metrics()
            .expect("failed flush metrics")
            .local_storage
            .expect("cloud storage budget");
        let cache = temp_dir.path().join("cache");
        let remote = temp_dir.path().join("cloud_store");
        // Unpublished SST scratch is disposable. The immutable and prepaid
        // headroom stay live for the retry, with no uncharged output.
        assert!(before.usage.flush_headroom_reserved_bytes > 0);
        assert!(
            retry.usage.flush_headroom_reserved_bytes + retry.usage.flush_staging_reserved_bytes
                >= before.usage.flush_headroom_reserved_bytes,
            "lost retry headroom: before={before:?} retry={retry:?}"
        );
        assert!(retry.total_committed_bytes <= retry.max_local_bytes);
        assert!(crate::cloud_sst_fixture::sst_object_names(&cache).is_empty());
        assert!(sst_file_names(&remote).is_empty());
        assert!(manifest_sst_file_names(&engine).is_empty());
        for index in 0..6 {
            let key = format!("cloud-retry-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&engine, &cf, key.as_bytes(), value.as_bytes());
        }
        fail::remove("midge::cloud::inject_fail_sst_upload");
        scenario.teardown();

        // Act
        wait_for_sst_count(&engine, 1);

        // Assert
        assert_eq!(manifest_sst_file_names(&engine), sst_file_names(&remote));
        assert!(crate::cloud_sst_fixture::sst_object_names(&cache).is_empty());
        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        let settled = engine
            .metrics()
            .get_runtime_metrics()
            .expect("settled flush metrics");
        let usage = settled.local_storage.expect("settled storage").usage;
        assert_eq!(usage.flush_staging_reserved_bytes, 0);
        assert_eq!(usage.flush_headroom_reserved_bytes, 0);
        assert_eq!(usage.reservations, 0);
        assert_eq!(usage.resident_sst_bytes, 0);
        assert!(settled.hybrid_total_committed_bytes <= before.total_committed_bytes);
        assert_eq!(
            layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>(),
            1
        );
    }

    #[test]
    fn should_restore_sequence_floor_from_flushed_ssts_without_wal_recovery() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        for index in 0..8 {
            let key = format!("sst-seq-{index:02}");
            let value = format!("value-{index:02}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write tx");
            tx.put(key.into_bytes(), value.into_bytes(), None)
                .expect("put sequence-floor value");
            tx.commit(WriteOptions::best_effort())
                .expect("commit best-effort value");
        }

        // Act
        engine.flush_cf(&cf).expect("flush sst-backed state");
        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");

        // Assert
        assert!(
            metrics.current_sequence >= 8,
            "reopen must restore sequence from SST-backed durable state, got {}",
            metrics.current_sequence
        );
        assert!(
            metrics.manifest_flush_frontiers[&0].expect("default family remains live") >= 8,
            "manifest durable sequence must reflect recovered SST data, got {}",
            metrics.manifest_flush_frontiers[&0].expect("default family remains live")
        );

        for index in 0..8 {
            let key = format!("sst-seq-{index:02}");
            let value = format!("value-{index:02}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
        }
    }

    #[test]
    fn should_refuse_replay_when_intent_clear_cannot_be_written() {
        assert_replay_write_failure("midge::catalog::before_intents_write");
    }

    #[test]
    fn should_fail_strict_open_when_intent_clear_cannot_be_synced() {
        assert_replay_write_failure("midge::catalog::before_intents_sync");
    }

    #[test]
    fn should_refuse_replay_when_manifest_checkpoint_cannot_be_written() {
        assert_replay_write_failure("midge::catalog::before_manifest_write");
    }

    #[test]
    fn should_fail_strict_open_when_manifest_checkpoint_cannot_be_synced() {
        assert_replay_write_failure("midge::catalog::before_manifest_sync");
    }

    fn assert_replay_write_failure(hook: &str) {
        use cntryl_midge_core::{io::RealFs, simulation::clock::SimulatedClock};
        use cntryl_midge_durability::selection::local;
        use std::time::Duration;

        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        let (prepared, table) = crate::selected_fixture::selected_history(path, false);
        let bytes = std::fs::read(path.join(&table)).unwrap();
        let clock = SimulatedClock::new();
        let open = || {
            clock.advance(Duration::from_mins(5));
            Engine::open(
                OpenOptions::local(path)
                    .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
                    .background_compaction(false)
                    .build()
                    .unwrap(),
            )
        };
        let scenario = fail::FailScenario::setup();
        fail::cfg(hook, "return").unwrap();

        // Act
        let error = open().err().expect("failed recovery must refuse startup");
        fail::remove(hook);
        scenario.teardown();

        // Assert
        assert_no_space_like(&error);
        let fs = RealFs::open_existing(path).unwrap();
        let selected = local::read(&fs, prepared.database).unwrap();
        assert_eq!(selected.manifest, prepared.manifest);
        assert_eq!(selected.intents, prepared.intents);
        let catalog = local::Catalog::read(&fs, &selected).unwrap();
        assert_eq!(catalog.pending_count(), 1);
        assert_eq!(catalog.family_frontier(0).unwrap(), 0);
        assert_eq!(catalog.tables().count(), 0);
        assert_eq!(std::fs::read(path.join(&table)).unwrap(), bytes);
        for restart in 0..2 {
            let engine = open().expect("resume the exact selected intent");
            let recovered = engine.metrics().get_recovery_metrics().unwrap();
            assert_eq!(
                recovered.intent_log_entries_replayed,
                u64::from(restart == 0)
            );
            assert_eq!(manifest_sst_file_names(&engine), [table.clone()].into());
            assert_visible(&engine, &default_cf(&engine), b"key", b"old");
            shutdown_engine(engine);
        }
    }

    #[test]
    fn should_recover_best_effort_rows_when_a_prepared_flush_cannot_commit() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        let mut engine = open_local_engine(path);
        let cf = default_cf(&engine);
        for index in 0..12 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(
                format!("checkpoint-{index}").into_bytes(),
                vec![index],
                None,
            )
            .unwrap();
            tx.commit(WriteOptions::best_effort()).unwrap();
        }
        let scenario = fail::FailScenario::setup();
        let hook = "midge::flush_worker::inject_no_space_on_commit";
        fail::cfg(hook, "return").unwrap();

        // Act
        let error = engine
            .flush_cf(&cf)
            .expect_err("selected preparation requires reconciliation");
        fail::remove(hook);
        scenario.teardown();

        // Assert
        assert!(matches!(error, MidgeError::OutcomeUnknown(_)), "{error}");
        assert_no_space_like(&error);
        let staged = table_names_in(path);
        assert_eq!(staged.len(), 1);
        assert!(manifest_sst_file_names(&engine).is_empty());
        let _ = engine.shutdown(std::time::Duration::from_secs(5));
        drop(engine);
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        clock.advance(std::time::Duration::from_mins(5));
        let reopened = Engine::open(
            OpenOptions::local(path)
                .lease_clock_for_testing(std::sync::Arc::new(clock))
                .background_compaction(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let recovered = reopened.metrics().get_recovery_metrics().unwrap();
        assert_eq!(recovered.intent_log_entries_replayed, 1);
        assert_eq!(manifest_sst_file_names(&reopened), staged);
        let cf = default_cf(&reopened);
        for index in 0..12 {
            assert_visible(
                &reopened,
                &cf,
                format!("checkpoint-{index}").as_bytes(),
                &[index],
            );
        }
        assert_eq!(
            reopened.metrics().get_runtime_metrics().unwrap().health,
            EngineHealth::Healthy
        );
    }

    #[test]
    fn should_preserve_compacted_input_state_when_compaction_output_hits_no_space() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);

        for batch in 0..6 {
            for index in 0..25 {
                let key = format!("cmp-b{batch}-k{index:02}");
                let value = format!("value-b{batch}-k{index:02}");
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin batch tx");
                tx.put(key.into_bytes(), value.into_bytes(), None)
                    .expect("put compaction seed");
                tx.commit(WriteOptions::sync())
                    .expect("commit compaction seed");
            }
            write_compaction_overlap_anchor(&engine, &cf, batch, WriteOptions::sync());
            engine.flush_cf(&cf).expect("flush compaction seed");
        }

        let initial_sst_count = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics")
            .sst_count;
        assert!(
            initial_sst_count >= 6,
            "expected multiple L0 files before forced compaction"
        );

        // Act
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::sst::inject_no_space_on_finish_to_path", "return")
            .expect("configure compaction output no-space failpoint");
        engine
            .compact_all()
            .expect_err("compact_all must report the compaction output failure");
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics")
                .sst_count,
            initial_sst_count,
            "failed compaction must not publish partial output SSTs"
        );
        fail::remove("midge::sst::inject_no_space_on_finish_to_path");
        scenario.teardown();

        shutdown_engine(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);

        // Assert
        assert_compaction_overlap_anchor(&reopened, &reopened_cf, 5);
        for batch in 0..6 {
            for index in 0..25 {
                let key = format!("cmp-b{batch}-k{index:02}");
                let value = format!("value-b{batch}-k{index:02}");
                assert_visible(&reopened, &reopened_cf, key.as_bytes(), value.as_bytes());
            }
        }
    }

    #[test]
    fn should_publish_partitioned_outputs_when_retrying_compaction_after_failed_manifest_restart() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 128);
        let cf = default_cf(&engine);

        seed_compaction_batches(&engine, &cf, "cmp-recover", 4, 25, WriteOptions::sync());

        let initial_layout = engine
            .metrics()
            .get_storage_layout()
            .expect("initial storage layout");
        let initial_sst_count = initial_layout
            .levels
            .iter()
            .map(|level| level.file_count)
            .sum::<usize>();
        assert!(
            !initial_layout
                .levels
                .iter()
                .any(|level| level.level > 0 && level.file_count > 0),
            "expected only L0 files before forcing compaction"
        );

        // Act
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::selection::before_root_replace", "return")
            .expect("reject the prepared catalog before ROOT selection");
        engine
            .compact_all()
            .expect_err("compact_all must report the manifest batch failure");
        fail::remove("midge::selection::before_root_replace");
        scenario.teardown();
        let live_retry = engine.compact_all();

        // Assert
        assert!(matches!(live_retry, Err(MidgeError::Fenced(_))));

        shutdown_fenced_compaction(engine);

        let reopened = open_local_engine_with_target(db_path, 128);
        let reopened_cf = default_cf(&reopened);

        assert_compaction_batches_visible(&reopened, &reopened_cf, "cmp-recover", 4, 25);

        let recovered_layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("recovered storage layout");
        assert!(
            recovered_layout
                .levels
                .iter()
                .all(|level| level.level == 0 || level.file_count == 0),
            "a failed prepare must not install any output"
        );
        assert_eq!(
            recovered_layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>(),
            initial_sst_count,
            "the prior selection must contain every input and no replacements"
        );

        reopened
            .compact_all()
            .expect("retry compaction after rollback recovery");
        let retried_layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("retried layout");
        assert!(
            retried_layout
                .levels
                .iter()
                .find(|level| level.level == 1)
                .map_or(0, |level| level.file_count)
                > 1,
            "successful retry must atomically publish the complete partitioned replacement set"
        );
        assert!(
            retried_layout
                .levels
                .iter()
                .find(|level| level.level == 0)
                .map_or(0, |level| level.file_count)
                < initial_sst_count,
            "successful retry must consume the original L0 inputs"
        );
        shutdown_engine(reopened);

        assert_partitioned_compaction_restart(db_path);
    }

    fn assert_partitioned_compaction_restart(db_path: &Path) {
        let final_reopen = open_local_engine_with_target(db_path, 128);
        let final_cf = default_cf(&final_reopen);
        assert_compaction_batches_visible(&final_reopen, &final_cf, "cmp-recover", 4, 25);
        let final_layout = final_reopen
            .metrics()
            .get_storage_layout()
            .expect("final recovered layout");
        assert!(
            final_layout
                .levels
                .iter()
                .find(|level| level.level == 1)
                .map_or(0, |level| level.file_count)
                > 1,
            "restart must preserve only the complete successful partition set"
        );
    }

    #[test]
    fn should_delete_untracked_compaction_output_on_reopen_when_intent_save_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 128);
        let cf = default_cf(&engine);
        for batch in 0..6 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(
                format!("intentless-output-{batch}").into_bytes(),
                b"value".to_vec(),
                None,
            )
            .expect("put compaction seed");
            tx.commit(WriteOptions::best_effort())
                .expect("commit compaction seed");
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let original = table_names_in(db_path);
        let initial_sst_count = original.len();
        assert_eq!(initial_sst_count, 6);
        let (observed, snapshots) = std::sync::mpsc::channel();
        let root = db_path.to_path_buf();
        let scenario = fail::FailScenario::setup();
        fail::cfg_callback(
            "slice6::after_compaction_update_before_manifest_persist",
            move || {
                observed.send(table_names_in(&root)).unwrap();
            },
        )
        .unwrap();
        fail::cfg("midge::intent::inject_no_space_on_save", "return")
            .expect("configure intent save failure");

        // Act
        engine
            .compact_all()
            .expect_err("compact_all must report the intent persistence failure");

        // Assert: the original writer can prove rejection before any ROOT
        // owns those outputs. A fresh process cannot infer ownership by name.
        let computed = snapshots.try_recv().unwrap();
        assert!(computed.is_superset(&original) && computed.len() > initial_sst_count);
        assert_eq!(table_names_in(db_path), original);
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("degraded live metrics")
                .health,
            EngineHealth::Degraded
        );
        fail::remove("midge::intent::inject_no_space_on_save");
        scenario.teardown();
        shutdown_engine(engine);

        let reopened = open_local_engine_with_target(db_path, 128);
        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("reopened runtime metrics");
        let layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("reopened storage layout");
        assert_eq!(metrics.health, EngineHealth::Healthy);
        assert_eq!(metrics.obsolete_file_backlog, 0);
        assert_eq!(count_sst_files(db_path), initial_sst_count);
        assert!(
            layout
                .levels
                .iter()
                .all(|level| level.level == 0 || level.file_count == 0),
            "intentless output must not become manifest-authoritative"
        );
    }

    /// Plant unrelated files under the table names, where only a writer that
    /// resolves a retired input against the wrong directory would find them.
    fn plant_foreign_tables(db_path: &Path) -> std::collections::BTreeSet<String> {
        let foreign = db_path.join("sst");
        std::fs::create_dir_all(&foreign).unwrap();
        let inputs = table_names_in(db_path);
        for name in &inputs {
            std::fs::write(foreign.join(name), b"unrelated").unwrap();
        }
        inputs
    }

    fn assert_foreign_tables_untouched(db_path: &Path, names: &std::collections::BTreeSet<String>) {
        for name in names {
            let foreign = db_path.join("sst").join(name);
            assert_eq!(std::fs::read(foreign).unwrap(), b"unrelated");
        }
    }

    #[test]
    fn should_reclaim_only_root_relative_inputs_when_compaction_replaces_them() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 128);
        let cf = default_cf(&engine);
        seed_compaction_batches(&engine, &cf, "reclaim", 6, 25, WriteOptions::best_effort());
        let inputs = plant_foreign_tables(db_path);

        // Act
        engine.compact_all().expect("compact");

        // Assert
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while table_names_in(db_path) != manifest_sst_file_names(&engine) {
            assert!(
                std::time::Instant::now() < deadline,
                "retired inputs were not reclaimed"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_ne!(table_names_in(db_path), inputs);
        assert_foreign_tables_untouched(db_path, &inputs);
        shutdown_engine(engine);
    }

    #[test]
    fn should_fence_followup_compaction_when_the_receipt_is_lost_after_authority_switch() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 128);
        let cf = default_cf(&engine);
        seed_compaction_batches(
            &engine,
            &cf,
            "lost-receipt",
            6,
            25,
            WriteOptions::best_effort(),
        );
        let inputs = plant_foreign_tables(db_path);
        let scenario = fail::FailScenario::setup();
        // Prepare succeeds. The next ROOT publishes the outputs, and the
        // writer never learns that it did.
        fail::cfg("midge::selection::after_root_replace", "1*off->return").unwrap();

        // Act
        engine
            .compact_all()
            .expect_err("compact_all must report the lost receipt");
        let switched = read_selected_catalog(db_path);
        fail::remove("midge::selection::after_root_replace");
        scenario.teardown();
        let followup = engine.compact_all();

        // Assert: an unconfirmed writer deletes nothing and changes nothing.
        assert_eq!(switched.pending_count(), 0);
        let selected: std::collections::BTreeSet<_> = switched
            .tables()
            .map(|(_, table)| table.id().name())
            .collect();
        assert_ne!(selected, inputs);
        assert!(table_names_in(db_path).is_superset(&inputs));
        assert_foreign_tables_untouched(db_path, &inputs);
        assert!(
            matches!(followup, Err(MidgeError::Fenced(_))),
            "{followup:?}"
        );
        shutdown_fenced_compaction(engine);
        let reopened = open_local_engine_with_target(db_path, 128);
        let reopened_cf = default_cf(&reopened);
        assert_compaction_batches_visible(&reopened, &reopened_cf, "lost-receipt", 6, 25);
        assert_eq!(manifest_sst_file_names(&reopened), selected);
        assert_eq!(
            reopened
                .metrics()
                .get_storage_layout()
                .expect("recovered storage layout")
                .health,
            EngineHealth::Healthy
        );
        shutdown_engine(reopened);
    }

    #[test]
    fn should_fence_followup_compaction_when_intent_clear_save_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 64);
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let key = format!("clear-save-{batch}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(key.into_bytes(), b"value".to_vec(), None)
                .expect("put compaction seed");
            tx.commit(WriteOptions::best_effort())
                .expect("commit compaction seed");
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let scenario = fail::FailScenario::setup();
        let inputs = manifest_sst_file_names(&engine);
        // Prepare succeeds. The next ROOT would both publish the outputs
        // and remove the intent. A failed rename must do neither.
        fail::cfg("midge::selection::before_root_replace", "1*off->return").unwrap();

        // Act
        engine
            .compact_all()
            .expect_err("compact_all must report the intent-clear failure");
        let pending = read_selected_catalog(db_path);
        assert_eq!(pending.pending_count(), 1);
        assert_eq!(
            pending
                .tables()
                .map(|(_, table)| table.id().name())
                .collect::<std::collections::BTreeSet<_>>(),
            inputs
        );
        let staged: std::collections::BTreeSet<_> = table_names_in(db_path)
            .difference(&inputs)
            .cloned()
            .collect();
        assert!(staged.len() > 1, "intent must cover multiple outputs");
        fail::remove("midge::selection::before_root_replace");
        scenario.teardown();
        let followup = engine.compact_all();

        // Assert
        assert!(matches!(followup, Err(MidgeError::Fenced(_))));
        shutdown_fenced_compaction(engine);
        let reopened = open_local_engine_with_target(db_path, 64);
        let recovered = read_selected_catalog(db_path);
        assert_eq!(recovered.pending_count(), 0);
        assert_eq!(
            recovered
                .tables()
                .filter(|(level, _)| *level == 1)
                .map(|(_, table)| table.id().name())
                .collect::<std::collections::BTreeSet<_>>(),
            staged
        );
        let reopened_cf = default_cf(&reopened);
        for batch in 0..4 {
            let key = format!("clear-save-{batch}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), b"value");
        }
        assert_eq!(
            reopened
                .metrics()
                .get_runtime_metrics()
                .expect("reopened metrics")
                .health,
            EngineHealth::Healthy
        );
    }

    #[test]
    fn should_fence_followup_compaction_when_manifest_sync_result_is_ambiguous() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine(db_path);
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let key = format!("ambiguous-sync-{batch}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(key.into_bytes(), b"value".to_vec(), None)
                .expect("put compaction seed");
            tx.commit(WriteOptions::best_effort())
                .expect("commit compaction seed");
            write_compaction_overlap_anchor(&engine, &cf, batch, WriteOptions::best_effort());
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let scenario = fail::FailScenario::setup();
        fail::cfg_callback(
            "slice7::after_compaction_output_durable_before_manifest_publish",
            || {
                fail::cfg("midge::io::staging::before_directory_sync", "1*return->off").unwrap();
            },
        )
        .expect("lose the directory sync after the commit rename");

        // Act
        engine
            .compact_all()
            .expect_err("compact_all must report the required sync failure");
        fail::remove("midge::io::staging::before_directory_sync");
        fail::remove("slice7::after_compaction_output_durable_before_manifest_publish");
        scenario.teardown();
        let fenced_retry = engine.compact_all();
        shutdown_fenced_compaction(engine);
        let recovered = open_local_engine(db_path);
        shutdown_engine(recovered);
        let reopened = open_local_engine(db_path);

        // Assert
        assert!(matches!(fenced_retry, Err(MidgeError::Fenced(_))));
        let reopened_cf = default_cf(&reopened);
        assert_compaction_overlap_anchor(&reopened, &reopened_cf, 3);
        for batch in 0..4 {
            let key = format!("ambiguous-sync-{batch}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), b"value");
        }
        let layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("reopened layout");
        assert_eq!(
            layout
                .levels
                .iter()
                .find(|level| level.level == 1)
                .map_or(0, |level| level.file_count),
            1,
            "ambiguous sync recovery must select one authoritative L1 output: {layout:?}"
        );
    }

    fn reject_staged_compaction(
        engine: &Engine,
        cloud_root: &Path,
    ) -> std::collections::BTreeSet<String> {
        let inputs = sst_file_names(cloud_root);
        let scenario = fail::FailScenario::setup();
        let failure = "midge::compaction::before_control_submission";
        let cleanup = "midge::cloud::before_compaction_orphan_delete";
        fail::cfg(failure, "return").expect("interrupt admission before ROOT submission");
        let (observed, snapshots) = std::sync::mpsc::channel();
        let root = cloud_root.to_owned();
        fail::cfg_callback(cleanup, move || {
            observed
                .send(sst_file_names(&root))
                .expect("record staged files");
        })
        .expect("inspect staged outputs before guarded cleanup");
        let error = engine.compact_all().expect_err("publication must fail");
        fail::remove(failure);
        fail::remove(cleanup);
        scenario.teardown();
        assert_no_space_like(&error);
        let staged = snapshots.try_recv().expect("observed all uploads");
        assert!(staged.is_superset(&inputs));
        assert_eq!(sst_file_names(cloud_root), inputs);
        assert_eq!(manifest_sst_file_names(engine), inputs);
        staged.difference(&inputs).cloned().collect()
    }

    #[test]
    fn should_remove_remote_compaction_orphan_on_reopen_when_manifest_batch_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let open_cloud = || {
            Engine::open(
                OpenOptions::cloud_simulated(db_path, "test-bucket", "compaction-cleanup")
                    .background_compaction(false)
                    .target_sst_size_for_testing(64)
                    .build()
                    .expect("build simulated cloud options"),
            )
            .expect("open simulated cloud engine")
        };
        let engine = open_cloud();
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let key = format!("remote-orphan-{batch}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(key.into_bytes(), b"value".to_vec(), None)
                .expect("put compaction seed");
            tx.commit(WriteOptions::cloud_async())
                .expect("commit compaction seed");
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let cloud_root = db_path.join("cloud_store");
        let inputs = sst_file_names(&cloud_root);
        assert_eq!(inputs.len(), 4);

        // Act
        let staged = reject_staged_compaction(&engine, &cloud_root);
        assert!(
            staged.len() > 1,
            "all partitions must stage before rejection"
        );
        shutdown_engine(engine);
        discard_local_cloud_data_cache(db_path);
        let reopened = open_cloud();

        // Assert
        assert_eq!(sst_file_names(&cloud_root), inputs);
        assert_eq!(manifest_sst_file_names(&reopened), inputs);
        let reopened_cf = default_cf(&reopened);
        for batch in 0..4 {
            let key = format!("remote-orphan-{batch}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), b"value");
        }
    }

    #[test]
    fn should_preserve_remote_inputs_after_partial_compaction_upload() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let open_cloud = || {
            Engine::open(
                OpenOptions::cloud_simulated(db_path, "test-bucket", "partial-mirror")
                    .background_compaction(false)
                    .target_sst_size_for_testing(64)
                    .build()
                    .expect("build simulated cloud options"),
            )
            .expect("open simulated cloud engine")
        };
        let engine = open_cloud();
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(
                format!("partial-mirror-{batch}").into_bytes(),
                vec![u8::try_from(batch).expect("batch fits u8"); 512],
                None,
            )
            .expect("put compaction seed");
            tx.commit(WriteOptions::cloud_async())
                .expect("commit compaction seed");
            write_compaction_overlap_anchor(&engine, &cf, batch, WriteOptions::cloud_async());
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let cloud_root = db_path.join("cloud_store");
        let initial_local = crate::cloud_sst_fixture::sst_object_names(&db_path.join("cache"));
        let initial_remote = sst_file_names(&cloud_root);
        assert!(initial_local.is_empty());
        assert_eq!(initial_remote.len(), 4);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::cloud::inject_fail_sst_upload", "1*off->return")
            .expect("fail the second partition upload");

        // Act
        engine
            .compact_all()
            .expect_err("compact_all must report the partial remote mirror failure");
        fail::remove("midge::cloud::inject_fail_sst_upload");
        scenario.teardown();

        // Assert: partition zero reached remote storage before the failure.
        // Without a complete output set, no output may become
        // manifest-authoritative or retire inputs, and the failed job reclaims
        // the partition it uploaded.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut failed_remote = sst_file_names(&cloud_root);
        while failed_remote != initial_remote && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
            failed_remote = sst_file_names(&cloud_root);
        }
        assert_eq!(
            failed_remote, initial_remote,
            "a failed job keeps every input and reclaims the partition it uploaded"
        );
        assert_eq!(manifest_sst_file_names(&engine), initial_remote);
        shutdown_engine(engine);
        discard_local_cloud_data_cache(db_path);

        let reopened = open_cloud();
        assert_eq!(
            crate::cloud_sst_fixture::sst_object_names(&db_path.join("cache")),
            initial_local
        );
        assert_eq!(manifest_sst_file_names(&reopened), initial_remote);
        assert_eq!(sst_file_names(&cloud_root), failed_remote);
        let reopened_cf = default_cf(&reopened);
        assert_compaction_overlap_anchor(&reopened, &reopened_cf, 3);
        for batch in 0..4 {
            let key = format!("partial-mirror-{batch}");
            assert_visible(
                &reopened,
                &reopened_cf,
                key.as_bytes(),
                &vec![u8::try_from(batch).expect("batch fits u8"); 512],
            );
        }
    }

    #[test]
    fn should_preserve_an_identical_replacement_when_a_dropped_cloud_table_is_reclaimed() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp = TempDir::new().unwrap();
        let path = temp.path();
        let options = OpenOptions::cloud_simulated(path, "bucket", "drop-replacement")
            .background_compaction(false)
            .build()
            .unwrap();
        let engine = Engine::open(options.clone()).unwrap();
        let cf = engine.create_column_family("retired").unwrap();
        seed_range_with_options(&engine, &cf, 0..6, "pin", WriteOptions::cloud_strict());
        engine.flush_cf(&cf).unwrap();
        let remote = path.join("cloud_store");
        let tables = sst_file_names(&remote);
        assert_eq!(tables.len(), 1);
        let table = remote.join("sst").join(tables.first().unwrap());
        let expected = std::fs::read(&table).unwrap();
        let snapshot = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        let scenario = fail::FailScenario::setup();
        let point = "midge::cloud::before_retired_table_delete";
        let (effect, observed) = std::sync::mpsc::channel();
        let candidate = table.clone();
        fail::cfg_callback(point, move || {
            let replacement = remote.join("replacement");
            std::fs::copy(&candidate, &replacement).unwrap();
            std::fs::rename(&replacement, &candidate).unwrap();
            effect.send(()).unwrap();
        })
        .unwrap();

        // Act
        engine.drop_column_family(cf.id()).unwrap();
        assert_eq!(
            snapshot.get(b"pin-03").unwrap().unwrap().as_ref(),
            b"value-03"
        );
        assert!(
            observed.try_recv().is_err(),
            "cannot reclaim a snapshot pin"
        );
        drop(snapshot);
        observed
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("guarded delete");
        fail::remove(point);
        scenario.teardown();
        shutdown_engine(engine);

        // Assert
        assert_eq!(std::fs::read(&table).unwrap(), expected);
        discard_local_cloud_data_cache(path);
        let reopened = Engine::open(options).unwrap();
        assert!(reopened.get_column_family("retired").is_none());
        assert_eq!(std::fs::read(table).unwrap(), expected);
    }

    #[test]
    fn should_retain_replaced_remote_compaction_orphan_when_cleanup_proof_is_stale() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let cloud_options = || {
            OpenOptions::cloud_simulated(db_path, "test-bucket", "guarded-compaction-cleanup")
                .background_compaction(false)
                .build()
                .expect("build simulated cloud options")
        };
        let engine = Engine::open(cloud_options()).expect("open simulated cloud engine");
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let key = format!("guarded-remote-orphan-{batch}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(key.into_bytes(), b"value".to_vec(), None)
                .expect("put compaction seed");
            tx.commit(WriteOptions::cloud_async())
                .expect("commit compaction seed");
            write_compaction_overlap_anchor(&engine, &cf, batch, WriteOptions::cloud_async());
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let cloud_root = db_path.join("cloud_store");
        let initial_remote_files = sst_file_names(&cloud_root);
        let selected = crate::common::selected_cloud_root(db_path);
        let scenario = fail::FailScenario::setup();
        let fail_stage = "midge::compaction::after_remote_partition_verified";
        let before_delete = "midge::cloud::before_compaction_orphan_delete";
        fail::cfg(fail_stage, "return").expect("interrupt staged compaction");
        let (observed, replacement) = std::sync::mpsc::channel();
        let inputs = initial_remote_files.clone();
        fail::cfg_callback(before_delete, move || {
            let files = sst_file_names(&cloud_root);
            let output = files.difference(&inputs).next().expect("new output");
            let path = cloud_root.join("sst").join(output);
            let bytes = std::fs::read(&path).expect("unpublished output");
            // Identical content with a new generation. A content hash alone
            // cannot guard the conditional delete against this replacement.
            let other = cloud_root.join("replacement");
            std::fs::write(&other, &bytes).unwrap();
            std::fs::rename(other, &path).unwrap();
            observed.send((path, bytes)).unwrap();
        })
        .expect("race remote replacement against guarded delete");

        // Act
        let interrupted = engine.compact_all();
        fail::remove(fail_stage);
        fail::remove(before_delete);
        scenario.teardown();

        // Assert
        interrupted.expect_err("staging interruption");
        let (path, bytes) = replacement.try_recv().expect("guarded deletion attempted");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(crate::common::selected_cloud_root(db_path), selected);
        assert_eq!(manifest_sst_file_names(&engine), initial_remote_files);
        shutdown_engine(engine);
        let reopened = Engine::open(cloud_options()).expect("reopen selected inputs");
        assert_eq!(manifest_sst_file_names(&reopened), initial_remote_files);
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        assert_compaction_overlap_anchor(&reopened, &default_cf(&reopened), 3);
    }

    #[test]
    fn should_remove_remote_compaction_orphan_when_column_family_is_dropped_before_reopen() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let open_cloud = || {
            Engine::open(
                OpenOptions::cloud_simulated(db_path, "test-bucket", "dropped-cf-cleanup")
                    .background_compaction(false)
                    .build()
                    .expect("build simulated cloud options"),
            )
            .expect("open simulated cloud engine")
        };
        let engine = open_cloud();
        let cf = engine
            .create_column_family("drop-after-compaction-failure")
            .expect("create compaction column family");
        for batch in 0..4 {
            let key = format!("dropped-remote-orphan-{batch}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(key.into_bytes(), b"value".to_vec(), None)
                .expect("put compaction seed");
            tx.commit(WriteOptions::cloud_async())
                .expect("commit compaction seed");
            write_compaction_overlap_anchor(&engine, &cf, batch, WriteOptions::cloud_async());
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let cloud_root = db_path.join("cloud_store");
        let initial_remote_files = sst_file_names(&cloud_root);
        assert_eq!(initial_remote_files.len(), 4);
        // Act
        let staged = reject_staged_compaction(&engine, &cloud_root);
        assert_eq!(staged.len(), 1);
        let orphan = cloud_root
            .join("sst")
            .join(staged.first().expect("uploaded orphan"));
        engine
            .drop_column_family(cf.id())
            .expect("drop column family after compaction failure");
        shutdown_engine(engine);
        assert!(!orphan.exists(), "rejected output must have been reclaimed");
        discard_local_cloud_data_cache(db_path);
        let reopened = open_cloud();

        // Assert
        assert!(reopened
            .get_column_family("drop-after-compaction-failure")
            .is_none());
        assert!(!orphan.exists());
        assert!(manifest_sst_file_names(&reopened).is_disjoint(&initial_remote_files));
    }

    /// A failed promotion can be observed on either side of its single ROOT
    /// update. Dropping the family must consume exactly the selected objects.
    fn reopen_after_dropping_family_with_failed_move(
        point: &str,
        expected_level: u32,
    ) -> (TempDir, cntryl_midge::MidgeResult<Engine>) {
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        // Fail on an edit covering all four disjoint objects. The latency
        // profile would publish only three in its first L0 batch.
        let options = OpenOptions::local(temp_dir.path())
            .goal(cntryl_midge::Goal::Economy)
            .background_compaction(false)
            .build()
            .expect("build four-input promotion");
        assert_eq!(options.l0_compaction_trigger(), 4);
        let engine = Engine::open(options).expect("open promotion fixture");
        let kept = default_cf(&engine);
        write_cf_value(&engine, &kept, b"kept", b"value");
        let family = engine
            .create_column_family("dropped-after-failed-move")
            .expect("create column family");
        for batch in 0..4 {
            write_cf_value(
                &engine,
                &family,
                format!("disjoint-{batch}").as_bytes(),
                b"value",
            );
            engine.flush_cf(&family).expect("flush disjoint file");
        }
        let original = manifest_sst_file_names(&engine);
        assert_eq!(original.len(), 4);
        let scenario = fail::FailScenario::setup();
        fail::cfg(point, "return").expect("configure move failure");
        let moved = engine.compact_all();
        fail::remove(point);
        assert!(moved.is_err(), "the move must fail at {point}");

        assert_eq!(manifest_sst_file_names(&engine), original);
        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("level after move");
        let level = layout
            .levels
            .iter()
            .find(|level| level.level == expected_level)
            .expect("expected selected level");
        assert_eq!(level.files.len(), 4);
        assert!(level.files.iter().all(|file| original.contains(&file.name)));
        engine
            .drop_column_family(family.id())
            .expect("drop column family after the failed move");
        assert!(manifest_sst_file_names(&engine).is_disjoint(&original));
        scenario.teardown();
        shutdown_engine(engine);
        let report = cntryl_midge::StorageVerifier::verify_path(temp_dir.path())
            .expect("verify the closed database");
        assert!(report.authoritative);
        assert_eq!(report.intent_entries_loaded, 0);
        let reopened = Engine::open(
            OpenOptions::local(temp_dir.path())
                .background_compaction(false)
                .build()
                .expect("build options"),
        );
        (temp_dir, reopened)
    }

    fn assert_dropped_family_stays_gone(reopened: cntryl_midge::MidgeResult<Engine>) {
        let reopened =
            reopened.expect("a failed promotion of a dropped family must not block open");
        assert!(reopened
            .get_column_family("dropped-after-failed-move")
            .is_none());
        assert_visible(&reopened, &default_cf(&reopened), b"kept", b"value");
    }

    #[test]
    fn should_reopen_when_family_is_dropped_after_its_move_failed_before_the_manifest_edit() {
        // Arrange
        let failure = "midge::manifest::inject_no_space_on_move_edit";

        // Act
        let (_directory, reopened) = reopen_after_dropping_family_with_failed_move(failure, 0);

        // Assert
        assert_dropped_family_stays_gone(reopened);
    }

    #[test]
    fn should_reopen_when_family_is_dropped_after_its_move_failed_after_the_manifest_edit() {
        // Arrange
        let failure = "midge::compaction::inject_failure_after_manifest_batch";

        // Act
        let (_directory, reopened) = reopen_after_dropping_family_with_failed_move(failure, 1);

        // Assert
        assert_dropped_family_stays_gone(reopened);
    }

    #[test]
    fn should_forget_the_failed_move_when_its_family_is_dropped() {
        // Arrange
        let failure = "midge::manifest::inject_no_space_on_move_edit";

        // Act
        let (_directory, reopened) = reopen_after_dropping_family_with_failed_move(failure, 0);

        // Assert
        let reopened = reopened.expect("open dropped family database");
        assert!(reopened
            .get_column_family("dropped-after-failed-move")
            .is_none());
        let recreated = reopened
            .create_column_family("dropped-after-failed-move")
            .expect("reuse the dropped name");
        for batch in 0..4 {
            assert!(read_cf_value(
                &reopened,
                &recreated,
                format!("disjoint-{batch}").as_bytes()
            )
            .is_none());
        }
        assert_visible(&reopened, &default_cf(&reopened), b"kept", b"value");
    }

    #[test]
    fn should_recover_cloud_compaction_when_intent_save_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let options = OpenOptions::cloud_simulated(db_path, "test-bucket", "intent-before-upload")
            .background_compaction(false)
            .target_sst_size_for_testing(64)
            .build()
            .expect("build simulated cloud options");
        let engine = Engine::open(options.clone()).expect("open simulated cloud engine");
        let cf = default_cf(&engine);
        for batch in 0..4 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin compaction seed");
            tx.put(
                format!("intent-first-{batch}").into_bytes(),
                b"value".to_vec(),
                None,
            )
            .expect("put compaction seed");
            tx.commit(WriteOptions::cloud_async())
                .expect("commit compaction seed");
            engine.flush_cf(&cf).expect("flush compaction seed");
        }
        let cloud_root = db_path.join("cloud_store");
        let initial_remote = sst_file_names(&cloud_root);
        assert_eq!(initial_remote.len(), 4);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::intent::inject_no_space_on_save", "return")
            .expect("configure intent persistence failure");

        // Act
        let error = engine
            .compact_all()
            .expect_err("compact_all must report the intent persistence failure");
        fail::remove("midge::intent::inject_no_space_on_save");
        scenario.teardown();

        // Assert
        assert_no_space_like(&error);
        let failed_remote = sst_file_names(&cloud_root);
        assert!(failed_remote.is_superset(&initial_remote));
        assert!(failed_remote.len() > initial_remote.len());
        assert_eq!(manifest_sst_file_names(&engine), initial_remote);
        let orphan_bytes: Vec<_> = failed_remote
            .difference(&initial_remote)
            .map(|name| {
                let path = cloud_root.join("sst").join(name);
                let bytes = std::fs::read(&path).expect("read uploaded orphan");
                (path, bytes)
            })
            .collect();
        shutdown_engine(engine);
        discard_local_cloud_data_cache(db_path);
        let reopened = Engine::open(options).expect("reopen with cold SST and WAL caches");
        assert_eq!(manifest_sst_file_names(&reopened), initial_remote);
        assert!(crate::cloud_sst_fixture::sst_object_names(&db_path.join("cache")).is_empty());
        reopened
            .compact_all()
            .expect("retry with a fresh generation");
        let published = manifest_sst_file_names(&reopened);
        assert!(!published.is_empty());
        assert!(published.is_disjoint(&failed_remote));
        for (path, bytes) in orphan_bytes {
            assert_eq!(
                std::fs::read(path).expect("untracked remote orphan retained"),
                bytes,
                "retry must not overwrite an orphan from the durably reserved earlier generation"
            );
        }
        let reopened_cf = default_cf(&reopened);
        for batch in 0..4 {
            let key = format!("intent-first-{batch}");
            assert_visible(&reopened, &reopened_cf, key.as_bytes(), b"value");
        }
    }

    #[test]
    fn should_recover_compaction_from_manifest_checkpoint_save_failure_after_batch_journal_success()
    {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let engine = open_local_engine_with_target(db_path, 64);
        let cf = default_cf(&engine);
        seed_checkpoint_compaction_batches(&engine, &cf);
        let inputs = manifest_sst_file_names(&engine);
        let original = selected_local_root(db_path);
        assert_eq!(inputs.len(), 6);

        // Act: persist a multi-page prepared batch, then reject its commit
        // while the second ROOT is staged, before the atomic rename.
        let scenario = fail::FailScenario::setup();
        let (sender, receiver) = std::sync::mpsc::channel();
        let path = db_path.to_path_buf();
        let boundary = "slice7::after_compaction_output_durable_before_manifest_publish";
        fail::cfg_callback(boundary, move || {
            sender.send(selected_local_root(&path)).unwrap();
            fail::cfg("midge::selection::before_root_replace", "1*return->off").unwrap();
        })
        .unwrap();
        let error = engine
            .compact_all()
            .expect_err("required commit rename failed");
        fail::remove(boundary);
        fail::remove("midge::selection::before_root_replace");
        scenario.teardown();
        let prepared = receiver.try_recv().expect("observed a prepared selection");

        // Assert
        assert!(matches!(error, MidgeError::OutcomeUnknown(_)), "{error}");
        assert!(prepared.generation > original.generation);
        assert_ne!(prepared.intents, original.intents);
        assert!(
            prepared.intents.length > 4096,
            "partition evidence must cross a page"
        );
        assert_eq!(selected_local_root(db_path), prepared);
        let cut = read_selected_catalog(db_path);
        assert_eq!(cut.pending_count(), 1);
        assert!(cut
            .tables()
            .all(|(level, table)| level == 0 && inputs.contains(&table.id().name())));
        let outputs = table_names_in(db_path)
            .difference(&inputs)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        assert!(outputs.len() > 1);
        assert_eq!(
            engine.metrics().get_runtime_metrics().unwrap().health,
            EngineHealth::Degraded
        );
        shutdown_fenced_compaction(engine);

        let reopened = open_local_engine(db_path);
        let reopened_cf = default_cf(&reopened);
        assert_compaction_overlap_anchor(&reopened, &reopened_cf, 5);
        assert_compaction_batches_visible(&reopened, &reopened_cf, "checkpoint-compaction", 6, 25);
        let layout = reopened.metrics().get_storage_layout().unwrap();
        assert_eq!(layout.health, EngineHealth::Healthy);
        assert_eq!(read_selected_catalog(db_path).pending_count(), 0);
        assert_eq!(
            layout
                .levels
                .iter()
                .filter(|level| level.level == 1)
                .flat_map(|level| &level.files)
                .map(|file| file.name.clone())
                .collect::<std::collections::BTreeSet<_>>(),
            outputs
        );
    }

    #[test]
    fn should_preserve_committed_create_when_the_next_root_sync_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let mut engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build options"),
        )
        .expect("open engine");
        let scenario = fail::FailScenario::setup();
        let created = engine.create_column_family("after-commit");
        let point = "midge::io::staging::before_directory_sync";
        let armed = arm_ddl_failpoint_at_local_commit(point);

        // Act
        let later = engine.create_column_family("later");
        fail::remove("midge::ddl::before_local_commit");
        fail::remove(point);
        scenario.teardown();

        // Assert
        armed.try_recv().expect("second DDL reached publication");
        assert!(
            matches!(later, Err(MidgeError::OutcomeUnknown(_))),
            "{later:?}"
        );
        let handle = created.expect("a committed create must not report failure");
        assert_eq!(handle.name(), "after-commit");
        assert!(engine.get_column_family("after-commit").is_some());
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("metrics")
                .health,
            EngineHealth::Degraded,
            "a failed ROOT sync must be recorded as a persistence anomaly"
        );
        let shutdown = engine.shutdown(std::time::Duration::from_secs(5));
        assert!(
            matches!(shutdown, Err(MidgeError::Fenced(_))),
            "{shutdown:?}"
        );
        drop(engine);
        let reopened = open_local_engine(temp_dir.path());
        assert_eq!(
            reopened.get_column_family("after-commit").unwrap().id(),
            handle.id()
        );
    }

    fn failpoint_test_lock() -> &'static Mutex<()> {
        FAILPOINT_TEST_LOCK.get_or_init(|| Mutex::new(()))
    }

    fn wait_for_sst_count(engine: &Engine, expected: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let actual = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics")
                .sst_count;
            if actual == expected {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {expected} SSTs; observed {actual}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    fn open_local_engine(db_path: &Path) -> Engine {
        Engine::open(
            OpenOptions::local(db_path)
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine")
    }

    fn open_local_engine_with_target(db_path: &Path, target_sst_size: usize) -> Engine {
        Engine::open(
            OpenOptions::local(db_path)
                .background_compaction(false)
                .target_sst_size_for_testing(target_sst_size)
                .build()
                .expect("build small-target options"),
        )
        .expect("open small-target engine")
    }

    fn shutdown_fenced_compaction(mut engine: Engine) {
        let shutdown = engine.shutdown(std::time::Duration::from_secs(5));
        assert!(
            matches!(shutdown, Err(MidgeError::Fenced(_))),
            "{shutdown:?}"
        );
    }

    fn shutdown_engine(mut engine: Engine) {
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown engine before same-path reopen");
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    fn write_cf_value(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
        value: &[u8],
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin column-family write");
        tx.put(key.to_vec(), value.to_vec(), None)
            .expect("put column-family value");
        tx.commit(WriteOptions::sync())
            .expect("commit column-family value");
    }

    fn read_cf_value(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
    ) -> Option<Bytes> {
        engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .and_then(|tx| tx.get(key))
            .expect("read column-family value")
    }

    fn seed_range(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        range: std::ops::Range<u32>,
        prefix: &str,
    ) {
        seed_range_with_options(engine, cf, range, prefix, WriteOptions::sync());
    }

    fn seed_range_with_options(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        range: std::ops::Range<u32>,
        prefix: &str,
        write_options: WriteOptions,
    ) {
        for index in range {
            let key = format!("{prefix}-{index:02}");
            let value = format!("value-{index:02}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin seed tx");
            tx.put(key.into_bytes(), value.into_bytes(), None)
                .expect("put seed value");
            tx.commit(write_options).expect("commit seed value");
        }
    }

    const COMPACTION_OVERLAP_ANCHOR: &[u8] = b"compaction-overlap-anchor";

    fn seed_checkpoint_compaction_batches(engine: &Engine, cf: &cntryl_midge::ColumnFamilyHandle) {
        for batch in 0..6 {
            for index in 0..25 {
                let key = format!("checkpoint-compaction-b{batch}-k{index:02}");
                let value = format!("value-b{batch}-k{index:02}");
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin batch tx");
                tx.put(key.into_bytes(), value.into_bytes(), None)
                    .expect("put best-effort compaction seed");
                tx.commit(WriteOptions::best_effort())
                    .expect("commit best-effort compaction seed");
            }
            write_compaction_overlap_anchor(engine, cf, batch, WriteOptions::best_effort());
            engine.flush_cf(cf).expect("flush compaction seed");
        }
    }

    fn write_compaction_overlap_anchor(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        batch: usize,
        options: WriteOptions,
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin overlapping compaction seed");
        tx.put(
            COMPACTION_OVERLAP_ANCHOR.to_vec(),
            batch.to_be_bytes().to_vec(),
            None,
        )
        .expect("put shared compaction anchor");
        tx.commit(options).expect("commit shared compaction anchor");
    }

    fn assert_compaction_overlap_anchor(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        batch: usize,
    ) {
        assert_visible(engine, cf, COMPACTION_OVERLAP_ANCHOR, &batch.to_be_bytes());
    }

    fn seed_compaction_batches(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        prefix: &str,
        batch_count: usize,
        keys_per_batch: usize,
        options: WriteOptions,
    ) {
        for batch in 0..batch_count {
            for index in 0..keys_per_batch {
                let key = format!("{prefix}-b{batch}-k{index:02}");
                let value = format!("value-b{batch}-k{index:02}");
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin batch tx");
                tx.put(key.into_bytes(), value.into_bytes(), None)
                    .expect("put compaction seed");
                tx.commit(options).expect("commit compaction seed");
            }
            engine.flush_cf(cf).expect("flush compaction seed");
        }
    }

    fn assert_compaction_batches_visible(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        prefix: &str,
        batch_count: usize,
        keys_per_batch: usize,
    ) {
        for batch in 0..batch_count {
            for index in 0..keys_per_batch {
                let key = format!("{prefix}-b{batch}-k{index:02}");
                let value = format!("value-b{batch}-k{index:02}");
                assert_visible(engine, cf, key.as_bytes(), value.as_bytes());
            }
        }
    }

    fn assert_visible(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
        expected: &[u8],
    ) {
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(key).expect("get visible key"),
            Some(Bytes::copy_from_slice(expected)),
            "key {:?} must remain visible",
            String::from_utf8_lossy(key)
        );
    }

    fn assert_absent(engine: &Engine, cf: &cntryl_midge::ColumnFamilyHandle, key: &[u8]) {
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(key).expect("get absent key"),
            None,
            "key {:?} must not become visible",
            String::from_utf8_lossy(key)
        );
    }

    fn assert_acknowledged_exhaustion_fixture(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
    ) {
        assert_visible(engine, cf, b"stream-record", b"original-stream-bytes");
        assert_visible(engine, cf, b"queue-record-a", b"queue-a");
        assert_visible(engine, cf, b"queue-record-b", b"queue-b");
    }

    fn assert_no_space_like(error: &MidgeError) {
        let error_text = error.to_string().to_ascii_lowercase();
        assert!(
            matches!(error, MidgeError::NoSpace(_)) || error_text.contains("no space"),
            "expected a no-space error, got: {error}"
        );
    }

    fn count_sst_files(db_path: &Path) -> usize {
        table_names_in(db_path).len()
    }

    fn manifest_sst_file_names(engine: &Engine) -> std::collections::BTreeSet<String> {
        engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout")
            .levels
            .into_iter()
            .flat_map(|level| level.files.into_iter().map(|file| file.name))
            .collect()
    }

    fn discard_local_cloud_data_cache(db_path: &Path) {
        // Every authoritative object is shared. Remove the entire private
        // journal, local roots, staged tables and decoded block cache.
        crate::cloud_wal_fixture::reset_dir(&db_path.join("cache"));
    }

    #[test]
    fn should_not_replace_or_collect_selected_tables_when_runtime_publish_hits_corrupt_manifest() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path();
        let mut engine = open_local_engine(path);
        let family = default_cf(&engine);
        for (key, value) in [(b"a", b"value-a"), (b"b", b"value-b")] {
            write_cf_value(&engine, &family, key, value);
            engine.flush_cf(&family).unwrap();
        }
        write_cf_value(&engine, &family, b"c", b"value-c");
        let selected = selected_local_root(path);
        let manifest =
            cntryl_midge_durability::selection::local::metadata_path(&selected.manifest).unwrap();
        let manifest_path = path.join(manifest.0);
        let original = std::fs::read(&manifest_path).unwrap();
        let mut corrupt = original.clone();
        corrupt[0] ^= 1;
        let objects: Vec<_> = manifest_sst_file_names(&engine)
            .into_iter()
            .map(|name| (name.clone(), std::fs::read(path.join(name)).unwrap()))
            .collect();
        assert_eq!(objects.len(), 2);
        std::fs::write(&manifest_path, &corrupt).unwrap();

        // Act
        let flush = engine.flush_cf(&family);
        let _ = engine.shutdown(std::time::Duration::from_secs(10));
        drop(engine);

        // Assert
        assert!(
            flush.is_err(),
            "a corrupted predecessor must not be replaced"
        );
        assert_eq!(selected_local_root(path).manifest, selected.manifest);
        assert_eq!(std::fs::read(&manifest_path).unwrap(), corrupt);
        assert!(Engine::open(OpenOptions::local(path).build().unwrap()).is_err());
        for (name, bytes) in objects {
            assert_eq!(std::fs::read(path.join(name)).unwrap(), bytes);
        }
        std::fs::write(manifest_path, original).unwrap();
        let recovered = open_local_engine(path);
        for (key, value) in [(b"a", b"value-a"), (b"b", b"value-b"), (b"c", b"value-c")] {
            assert_visible(&recovered, &family, key, value);
        }
    }

    fn selected_local_root(path: &Path) -> cntryl_midge_durability::selection::Root {
        let fs = cntryl_midge_core::io::RealFs::open_existing(path).unwrap();
        cntryl_midge_durability::selection::local::salvage_wal(&fs, |_| Ok(())).unwrap()
    }

    fn read_selected_catalog(path: &Path) -> cntryl_midge_durability::selection::Catalog {
        let fs = cntryl_midge_core::io::RealFs::open_existing(path).unwrap();
        cntryl_midge_durability::selection::Catalog::read(&fs, &selected_local_root(path)).unwrap()
    }

    fn sst_file_names(db_path: &Path) -> std::collections::BTreeSet<String> {
        table_names_in(&db_path.join("sst"))
    }

    fn table_names_in(directory: &Path) -> std::collections::BTreeSet<String> {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return std::collections::BTreeSet::new()
            }
            Err(error) => panic!("list SST directory: {error}"),
        };
        entries
            .map(|entry| entry.expect("read SST directory entry"))
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
            })
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect()
    }

    #[test]
    fn should_keep_retained_local_history_healthy_when_restart_seals_the_previous_epoch() {
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Arrange: restart seals the previous epoch's unflushed member.
        // Another family's write keeps later history needed for replay.
        let temp = TempDir::new().expect("tempdir");
        let options = || {
            OpenOptions::local(temp.path())
                .background_compaction(false)
                .build()
                .expect("build options")
        };
        let engine = Engine::open(options()).expect("open");
        engine.create_column_family("other").expect("create cf");
        write_cf_value(&engine, &default_cf(&engine), b"pre", b"value-pre");
        shutdown_engine(engine);
        let reopened = Engine::open(options()).expect("reopen");
        let cf = default_cf(&reopened);
        let other = reopened.get_column_family("other").expect("other cf");
        write_cf_value(&reopened, &cf, b"post", b"value-post");
        write_cf_value(&reopened, &other, b"other", b"value-other");

        // Act
        reopened.flush_cf(&cf).expect("flush default");
        let health = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("metrics")
            .health;

        let sealed = crate::common::wal_segment_files(temp.path())
            .len()
            .saturating_sub(1);

        // Assert: retained members from restart and flush remain healthy.
        assert!(
            sealed >= 1,
            "the unflushed family must retain a sealed member"
        );
        assert_eq!(health, EngineHealth::Healthy);
        assert_visible(&reopened, &cf, b"pre", b"value-pre");
        assert_visible(&reopened, &cf, b"post", b"value-post");
        assert_visible(&reopened, &other, b"other", b"value-other");
        shutdown_engine(reopened);
    }

    #[test]
    fn should_reconcile_committed_drop_when_the_caller_times_out_after_authority_switch() {
        // Arrange: hold the runtime after its durable drop, before it can
        // answer the caller or finish auxiliary metadata work.
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let options = OpenOptions::local(temp_dir.path())
            .background_compaction(false)
            .storage_io_timeout(std::time::Duration::from_millis(900))
            .runtime_response_timeout(std::time::Duration::from_secs(1))
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open engine");
        let cf = engine
            .create_column_family("timed-drop")
            .expect("create family");
        let scenario = fail::FailScenario::setup();
        let point = "midge::ddl::after_drop_selected_before_reply";
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded::<()>(1);
        fail::cfg_callback(point, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(10));
        })
        .expect("hold committed drop");

        // Act: the response deadline passes while the committed drop is held.
        let result = std::thread::scope(|scope| {
            let caller = scope.spawn(|| engine.drop_column_family(cf.id()));
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("drop reached the committed boundary");
            let result = caller.join().expect("join drop caller");
            release_tx.send(()).expect("release committed drop");
            result
        });
        fail::remove(point);
        engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime completed drop");
        let live_family = engine.get_column_family("timed-drop");
        let still_listed = engine
            .list_column_families()
            .expect("list live families")
            .iter()
            .any(|family| family.id() == cf.id());
        let old_handle_result = engine.begin_tx(cf.id(), TransactionMode::ReadOnly);
        let old_handle_rejected = matches!(&old_handle_result, Err(MidgeError::InvalidArgument(_)));
        drop(old_handle_result);
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown");
        drop(engine);
        let mut reopened = Engine::open(options).expect("reopen engine");
        let recovered_family = reopened.get_column_family("timed-drop");
        reopened
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown reopened");
        scenario.teardown();

        // Assert: committed authority survives restart and the live public
        // registry must agree; a timed-out committed drop has unknown outcome.
        assert!(
            recovered_family.is_none(),
            "the committed drop must survive restart"
        );
        assert!(
            live_family.is_none(),
            "the live registry retained a dropped family: {result:?}"
        );
        assert!(
            !still_listed,
            "the dropped family must not appear in listings"
        );
        assert!(
            old_handle_rejected,
            "the dropped family must reject new transactions"
        );
        assert!(
            matches!(result, Err(MidgeError::OutcomeUnknown(_))),
            "an admitted drop with uncertain outcome must not report an ordinary timeout: {result:?}"
        );
    }

    #[test]
    fn should_reconcile_committed_create_when_the_caller_times_out_after_authority_switch() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let options = OpenOptions::local(temp_dir.path())
            .background_compaction(false)
            .storage_io_timeout(std::time::Duration::from_millis(900))
            .runtime_response_timeout(std::time::Duration::from_secs(1))
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open engine");
        let scenario = fail::FailScenario::setup();
        let point = "midge::ddl::after_create_selected_before_reply";
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded::<()>(1);
        fail::cfg_callback(point, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(10));
        })
        .expect("hold committed create");

        // Act: the response deadline passes after the family is durable.
        let (result, visible_during_hold) = std::thread::scope(|scope| {
            let caller = scope.spawn(|| engine.create_column_family("timed-create"));
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("create reached the committed boundary");
            let visible_during_hold = engine.get_column_family("timed-create").is_some();
            let result = caller.join().expect("join create caller");
            release_tx.send(()).expect("release committed create");
            (result, visible_during_hold)
        });
        fail::remove(point);
        engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime completed create");
        let live_family = engine.get_column_family("timed-create");
        let live_id = live_family
            .as_ref()
            .map(cntryl_midge::ColumnFamilyHandle::id);
        let listed = engine
            .list_column_families()
            .expect("list live families")
            .iter()
            .any(|family| Some(family.id()) == live_id);
        let live_read = live_family.as_ref().map(|family| {
            engine
                .begin_tx(family.id(), TransactionMode::ReadOnly)
                .and_then(|transaction| transaction.get(b"missing"))
        });
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown");
        drop(engine);
        let mut reopened = Engine::open(options).expect("reopen engine");
        let recovered_family = reopened.get_column_family("timed-create");
        reopened
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown reopened");
        scenario.teardown();

        // Assert
        assert!(
            recovered_family.is_some(),
            "the committed create must survive restart"
        );
        assert!(
            visible_during_hold,
            "committed create must be visible before its caller gets the reply"
        );
        assert!(
            live_family.is_some(),
            "the live registry missed a committed family: {result:?}"
        );
        assert!(listed, "the committed family must appear in listings");
        assert!(
            matches!(live_read, Some(Ok(None))),
            "the committed family must accept reads"
        );
        assert!(
            matches!(result, Err(MidgeError::OutcomeUnknown(_))),
            "an admitted create with uncertain outcome must not report an ordinary timeout: {result:?}"
        );
    }

    #[test]
    fn should_wake_waiter_when_drop_removes_pending_compaction_debt() {
        // Arrange: four real L0 files in one family trigger the global pending
        // byte limit and stall an unrelated family's already waiting caller.
        use std::time::Duration;
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .goal(cntryl_midge::Goal::Economy)
                .background_compaction(false)
                .write_backpressure(cntryl_midge::WriteBackpressureConfig {
                    pending_compaction_hard_limit: Some(2),
                    ..Default::default()
                })
                .build()
                .expect("options"),
        )
        .expect("open engine");
        let family = engine.create_column_family("debt").expect("create family");
        let unrelated = engine
            .create_column_family("unrelated")
            .expect("create unrelated family");
        for ordinal in 0_u32..4 {
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("begin write");
            tx.put(ordinal.to_be_bytes().to_vec(), b"value".to_vec(), None)
                .expect("put value");
            tx.commit(WriteOptions::sync()).expect("commit");
            engine.flush_cf(&family).expect("flush");
        }
        assert!(
            engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .estimated_pending_compaction_bytes
                >= 2
        );
        engine
            .drop_column_family(unrelated.id())
            .expect("drop unrelated family");
        assert!(
            !engine
                .wait_for_write_stall_clear(0, Duration::from_millis(20))
                .expect("check retained debt"),
            "dropping an unrelated family must not clear another family's debt"
        );
        let scenario = fail::FailScenario::setup();
        let point = "midge::ddl::after_drop_selected_before_reply";
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded::<()>(1);
        fail::cfg_callback(point, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
        })
        .expect("hold auxiliary drop work");

        // Act: drop after the waiter has remained parked; keep later auxiliary
        // work held until the waiter has either woken or reached its deadline.
        let (wait_result, drop_result) = std::thread::scope(|scope| {
            let (started_tx, started_rx) = crossbeam::channel::bounded(1);
            let (result_tx, result_rx) = crossbeam::channel::bounded(1);
            let engine_ref = &engine;
            let waiter = scope.spawn(move || {
                started_tx.send(()).unwrap();
                result_tx
                    .send(engine_ref.wait_for_write_stall_clear(0, Duration::from_secs(2)))
                    .unwrap();
            });
            started_rx.recv().expect("waiter started");
            assert!(result_rx.recv_timeout(Duration::from_millis(200)).is_err());
            let dropper = scope.spawn(|| engine.drop_column_family(family.id()));
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("drop committed");
            let wait_result = result_rx
                .recv_timeout(Duration::from_secs(3))
                .expect("wait result");
            release_tx.send(()).expect("release drop");
            let drop_result = dropper.join().expect("join dropper");
            waiter.join().expect("join waiter");
            (wait_result, drop_result)
        });
        fail::remove(point);
        scenario.teardown();
        let remaining_debt = engine
            .metrics()
            .get_runtime_metrics()
            .expect("remaining pressure")
            .estimated_pending_compaction_bytes;

        // Assert: the committed drop already removed the last source of debt.
        assert!(drop_result.is_ok(), "{drop_result:?}");
        assert_eq!(remaining_debt, 0, "the dropped family owned all debt");
        assert!(
            matches!(wait_result, Ok(true)),
            "waiter saw {wait_result:?}"
        );
    }

    #[test]
    fn should_not_replay_commit_reported_as_retryable_when_wal_sync_fails() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = open_local_engine(db_path);
        let cf = default_cf(&engine);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::inject_no_space_on_sync", "return").expect("failpoint");

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(b"k".to_vec(), b"v".to_vec(), None).expect("put");
        let commit = tx.commit(WriteOptions::sync());
        assert!(
            commit.is_err(),
            "the configured WAL sync fault must fail the commit"
        );
        assert!(
            commit
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("no space on WAL sync"),
            "the configured WAL sync fault must be the commit failure: {commit:?}"
        );
        fail::remove("midge::wal::inject_no_space_on_sync");
        scenario.teardown();
        let visible_before_restart = read_cf_value(&engine, &cf, b"k");
        let _ = engine.shutdown(std::time::Duration::from_secs(5));
        let reopened = open_local_engine(db_path);
        let visible_after_restart = read_cf_value(&reopened, &default_cf(&reopened), b"k");

        // Assert
        eprintln!(
            "commit={commit:?} before={visible_before_restart:?} after={visible_after_restart:?}"
        );
        let retryable = matches!(commit, Err(MidgeError::NoSpace(_) | MidgeError::Io(_)));
        assert!(
            !(retryable && visible_after_restart.is_some()),
            "commit reported retryable {commit:?} but the write replayed after restart"
        );
    }
}

mod backup_capture {
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
    use cntryl_midge_core::common::time::calendar::parse_rfc3339;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use time::UtcDateTime;

    struct ResumeCopy(crossbeam::channel::Sender<()>);

    impl Drop for ResumeCopy {
        fn drop(&mut self) {
            let _ = self.0.try_send(());
        }
    }

    #[test]
    fn should_not_publish_backup_given_interrupted_object_materialization() {
        // Arrange
        let directory = tempfile::tempdir().expect("test directory");
        let source = directory.path().join("source");
        let artifact = directory.path().join("backup");
        let engine = Engine::open(OpenOptions::local(&source).build().expect("options"))
            .expect("source engine");
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::backup::after_object_copy", "return")
            .expect("configure interrupted backup failpoint");

        // Act
        let result = engine.backup_to(&artifact, Duration::from_secs(10));
        fail::remove("midge::backup::after_object_copy");
        scenario.teardown();

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::Internal(reason))
                if reason == "failpoint: backup interrupted during object copy"),
            "{result:?}"
        );
        assert!(!artifact.exists());
        assert!(std::fs::read_dir(directory.path())
            .expect("temporary directories")
            .all(|entry| !entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .starts_with(".midge-backup-")));
    }

    #[test]
    fn should_not_publish_restore_target_given_interrupted_object_copy() {
        // Arrange
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().expect("test directory");
        let source = directory.path().join("source");
        let artifact = directory.path().join("backup");
        let target = directory.path().join("restored");
        let engine = Engine::open(OpenOptions::local(&source).build().expect("options"))
            .expect("source engine");
        engine
            .backup_to(&artifact, Duration::from_secs(10))
            .expect("capture backup");
        drop(engine);
        let options = OpenOptions::local(&target)
            .build()
            .expect("restore options");
        fail::cfg("midge::backup::after_restore_object_copy", "return")
            .expect("configure interrupted restore failpoint");

        // Act
        let result = Engine::restore_backup(&artifact, options);
        fail::remove("midge::backup::after_restore_object_copy");
        scenario.teardown();

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::Internal(reason))
                if reason == "failpoint: restore interrupted during object copy"),
            "{result:?}"
        );
        assert!(!target.exists());
        assert!(std::fs::read_dir(directory.path())
            .expect("temporary directories")
            .all(|entry| !entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .starts_with(".midge-restore-")));
    }

    #[test]
    fn should_allow_writes_after_capture_given_backup_copy_is_blocked() {
        // Arrange
        let directory = tempfile::tempdir().expect("test directory");
        let source = directory.path().join("source");
        let artifact = directory.path().join("backup");
        let target = directory.path().join("restored");
        let engine = Engine::open(OpenOptions::local(&source).build().expect("options"))
            .expect("source engine");
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (resume_tx, resume_rx) = crossbeam::channel::bounded(1);
        let first_call = Arc::new(AtomicBool::new(true));
        let callback_first_call = Arc::clone(&first_call);
        let scenario = fail::FailScenario::setup();
        fail::cfg_callback("midge::backup::after_object_copy", move || {
            if callback_first_call.swap(false, Ordering::AcqRel) {
                let _ = entered_tx.send(());
                resume_rx
                    .recv_timeout(Duration::from_secs(30))
                    .expect("bounded backup hold must be released");
            }
        })
        .expect("pause backup materialization");

        // Act
        let backup = std::thread::scope(|scope| {
            let _release = ResumeCopy(resume_tx.clone());
            let backup_task = scope.spawn(|| engine.backup_to(&artifact, Duration::from_secs(10)));
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("backup reached post-capture materialization");
            let default = engine.get_column_family("default").expect("default CF");
            let mut transaction = engine
                .begin_tx(default.id(), TransactionMode::ReadWrite)
                .expect("begin post-capture write");
            transaction
                .put(b"post-capture".to_vec(), b"value".to_vec(), None)
                .expect("put post-capture value");
            transaction
                .commit(WriteOptions::sync())
                .expect("commit while backup copy is blocked");
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("metrics remain responsive during backup copy");
            resume_tx.send(()).expect("resume backup materialization");
            backup_task.join().expect("backup task")
        });
        fail::remove("midge::backup::after_object_copy");
        backup.expect("finish backup");
        drop(engine);

        let options = OpenOptions::local(&target)
            .build()
            .expect("restore options");
        Engine::restore_backup(&artifact, options).expect("restore captured cut");
        scenario.teardown();
        let restored = Engine::open(OpenOptions::local(&target).build().expect("options"))
            .expect("open restored engine");
        let default = restored.get_column_family("default").expect("default CF");
        let transaction = restored
            .begin_tx(default.id(), TransactionMode::ReadOnly)
            .expect("read captured cut");

        // Assert
        assert!(transaction
            .get(b"post-capture")
            .expect("get post-capture value")
            .is_none());
    }

    #[test]
    fn should_record_cut_time_before_bulk_copy_when_backup_copy_is_blocked() {
        // Arrange
        let directory = tempfile::tempdir().expect("test directory");
        let source = directory.path().join("source");
        let artifact = directory.path().join("backup");
        let engine = Engine::open(OpenOptions::local(&source).build().expect("options"))
            .expect("source engine");
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (resume_tx, resume_rx) = crossbeam::channel::bounded(1);
        let first_call = Arc::new(AtomicBool::new(true));
        let callback_first_call = Arc::clone(&first_call);
        let scenario = fail::FailScenario::setup();
        fail::cfg_callback("midge::backup::after_object_copy", move || {
            if callback_first_call.swap(false, Ordering::AcqRel) {
                let _ = entered_tx.send(());
                resume_rx
                    .recv_timeout(Duration::from_secs(30))
                    .expect("bounded backup hold must be released");
            }
        })
        .expect("pause backup materialization");

        // Act
        let (backup, latest_cut_time) = std::thread::scope(|scope| {
            let _release = ResumeCopy(resume_tx.clone());
            let backup_task = scope.spawn(|| engine.backup_to(&artifact, Duration::from_secs(10)));
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("backup reached post-capture materialization");
            let latest_cut_time = UtcDateTime::now();
            std::thread::sleep(Duration::from_millis(20));
            resume_tx.send(()).expect("resume backup materialization");
            (backup_task.join().expect("backup task"), latest_cut_time)
        });
        fail::remove("midge::backup::after_object_copy");
        scenario.teardown();
        let backup = backup.expect("finish backup");
        let captured_at = parse_rfc3339(&backup.captured_at).expect("RFC 3339 capture time");

        // Assert
        assert!(
            captured_at <= latest_cut_time,
            "capture time {captured_at} must precede materialization at {latest_cut_time}"
        );
    }
}

mod chaos_real {
    use std::collections::HashMap;
    use std::fs;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use cntryl_midge_durability::selection::{local, Root};
    use serde::{Deserialize, Serialize};
    use tempfile::TempDir;

    use crate::common::crash;

    const CHILD_TEST_NAME: &str =
        "chaos_real::should_abort_in_child_process_when_chaos_scenario_requested";
    const ENV_SCENARIO: &str = "MIDGE_CHAOS_REAL_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_CHAOS_REAL_DB_PATH";
    const ENV_TRIGGER_CF: &str = "MIDGE_CHAOS_REAL_TRIGGER_CF";
    const ENV_WAL_APPEND_CRASH_TARGET: &str = "MIDGE_WAL_APPEND_CRASH_TARGET";

    /*
    SCENARIO: commit returned Ok, process crashes after WAL append but before fsync, strict durability mode.
    STATUS: not currently testable honestly.
    BLOCKER: the strict commit path does not expose a post-ack, pre-fsync crash boundary. The available WAL append hook fires before commit returns Ok, which would make a failing write look committed if we tested it.
    NEEDED: a production hook after the client-visible acknowledgment boundary for a buffered/strict write and before the corresponding sync makes the write durable.
    */

    /*
    SCENARIO: compaction output SST fully written, process crashes before manifest swap.
    STATUS: not currently testable honestly.
    BLOCKER: the live runtime path does not currently wire compaction completion into manifest publication during normal engine operation, so there is no real manifest-swap boundary to crash between.
    NEEDED: live manifest publication for compaction outputs plus a failpoint after the output SST is durable and before the manifest version becomes visible.
    */

    /*
    SCENARIO: manifest references new SST set after compaction, process crashes before old SSTs are deleted.
    STATUS: not currently testable honestly.
    BLOCKER: the live runtime path does not currently drive obsolete-SST deletion after compaction publication, so there is no real old-file deletion boundary to crash between.
    NEEDED: end-to-end compaction publish and obsolete-file cleanup wiring, plus a failpoint after manifest publication and before old SST deletion.
    */

    /*
    SCENARIO: valid SST file is corrupted after crash and before reopen.
    STATUS: not currently testable honestly.
    BLOCKER: current reopen behavior is still dominated by WAL replay for the reachable crash flows above, so corrupting an SST file would not isolate an SST-only recovery path without additional production wiring.
    NEEDED: a reachable manifest-published SST-only reopen path, or a way to disable WAL replay for this scenario while keeping the engine on a real production code path.
    */

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct CommitRecord {
        key: Vec<u8>,
        value: Vec<u8>,
    }

    #[test]
    fn should_abort_in_child_process_when_chaos_scenario_requested() {
        // Arrange
        let Some(scenario) = std::env::var_os(ENV_SCENARIO) else {
            return;
        };

        let db_path = PathBuf::from(std::env::var_os(ENV_DB_PATH).expect("db path env"));

        // Act
        match scenario.to_string_lossy().as_ref() {
            "local_deferred_checkpoint" => child_local_deferred_checkpoint(&db_path),
            "local_forced_checkpoint_failure" => child_local_forced_checkpoint_failure(&db_path),
            "flush_after_sst_write" => child_flush_after_sst_write(&db_path),
            "flush_after_sst_write_best_effort" => {
                child_flush_after_sst_write_best_effort(&db_path);
            }
            "manifest_crash_after_sync" => child_manifest_crash_after_sync(&db_path, false),
            "buffered_tail" => child_manifest_crash_after_sync(&db_path, true),
            "concurrent_random_wal_append" => child_concurrent_random_wal_append(&db_path),
            other => panic!("unknown child scenario: {other}"),
        }

        // Assert
        panic!("child scenario returned without abort");
    }

    #[test]
    fn should_recover_sync_commits_when_crashing_after_sst_write_before_manifest_publication() {
        // WHAT THIS TEST DOES:
        // Runs a child process that writes sync commits, calls flush on the default CF,
        // and aborts at the real failpoint after the SST file is written but before the flush returns.
        // FAILURE INJECTED:
        // Real subprocess abort via midge::flush_worker::before_publication.
        // EXPECTED INVARIANT:
        // Every sync-committed key remains readable after reopen.
        // WHY THIS IS HONEST:
        // The child dies inside the production flush path; the parent then deletes the unpublished SSTs
        // and proves recovery came from WAL rather than a fake clean shutdown.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_flush_crash_before_publish(db_path);

        // Assert
        assert!(
            !committed.is_empty(),
            "child did not persist tracked commits"
        );
        let engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);
    }

    #[test]
    fn should_not_publish_best_effort_writes_when_crashing_after_sst_write_before_manifest_publication(
    ) {
        // WHAT THIS TEST DOES:
        // Runs a child process that writes best-effort commits, calls flush, and aborts at the real failpoint
        // after the SST is durable but before manifest publication completes.
        // FAILURE INJECTED:
        // Real subprocess abort via midge::flush_worker::before_publication.
        // EXPECTED INVARIANT:
        // Best-effort writes must not become restart-visible because flush did not return Ok.
        // WHY THIS IS HONEST:
        // The child dies in the production flush path after the file write; recovery must clean up the orphan SST
        // instead of incorrectly publishing it.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_best_effort_flush_crash_before_publish(db_path);

        // Assert
        assert!(
            !committed.is_empty(),
            "child did not stage tracked best-effort writes"
        );

        let engine = open_local_engine(db_path);
        assert_committed_records_absent(&engine, &committed);
    }

    #[test]
    fn should_preserve_complete_wal_records_when_partial_final_record_is_missing_one_byte() {
        // WHAT THIS TEST DOES:
        // The child appends a real transaction after the last selected group.
        // A crash and a one-byte truncation must preserve only the selected prefix.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_manifest_crash_with_partial_final_record(db_path);
        let engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);

        // Assert
        let default_cf = default_cf(&engine);
        let tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(b"synthetic_tail").expect("get synthetic tail"),
            None,
            "partial tail record must not appear after recovery"
        );
    }

    #[test]
    fn should_preserve_complete_wal_prefix_when_truncated_to_one_byte_past_last_complete_record() {
        // WHAT THIS TEST DOES:
        // Retain just one byte from the real appended transaction after the selected prefix.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_manifest_crash_with_prefix_fragment(db_path);
        let engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);

        // Assert
        let default_cf = default_cf(&engine);
        let tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(b"synthetic_prefix_tail")
                .expect("get synthetic prefix tail"),
            None,
            "one-byte tail fragment must not materialize as a recovered value"
        );
    }

    #[test]
    fn should_reject_reopen_when_the_selected_manifest_is_zeroed() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let (committed, path, original) = act_manifest_crash_with_zeroed_manifest(db_path);
        let root = fs::read(db_path.join("ROOT")).unwrap();
        let reopened = Engine::open(OpenOptions::local(db_path).build().expect("build options"));

        // Assert
        assert!(matches!(
            reopened,
            Err(cntryl_midge::MidgeError::Corruption(_))
        ));
        assert_eq!(fs::read(db_path.join("ROOT")).unwrap(), root);
        assert_eq!(fs::read(&path).unwrap().len(), 0);
        fs::write(path, original).unwrap();
        let engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);
    }

    #[test]
    fn should_recover_exact_selected_prefix_when_random_crash_interrupts_buffered_writes() {
        // WHAT THIS TEST DOES:
        // Runs four child threads that each attempt one hundred buffered commits under a start barrier,
        // with a real failpoint aborting the process at a random WAL append count.
        // FAILURE INJECTED:
        // Real subprocess abort via midge::wal::after_append_batch_before_sync.
        // EXPECTED INVARIANT:
        // The child follows each buffered ACK with a barrier. Recovery must
        // expose the exact selected prefix, excluding the interrupted append.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_concurrent_random_wal_append_crash(db_path);

        // Assert
        assert!(
            !committed.is_empty(),
            "expected at least one successful commit before crash"
        );
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);

        for thread_id in 0..4 {
            for index in 0..100 {
                let key = concurrent_key(thread_id, index);
                let tx = engine
                    .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                    .expect("begin read tx");
                let actual = tx.get(key.as_bytes()).expect("get concurrent key");

                match (actual, committed.get(key.as_bytes())) {
                    (Some(value), Some(expected)) => {
                        assert_eq!(
                            value.as_ref(),
                            expected.as_slice(),
                            "visible key {key} must match the exact value returned by a successful commit"
                        );
                    }
                    (Some(_), None) => panic!("unselected append became visible: {key}"),
                    (None, Some(_)) => panic!("committed key {key} was not recovered"),
                    (None, None) => {}
                }
            }
        }
    }

    #[test]
    fn should_fail_deterministically_given_fixed_offset_when_replaying_concurrent_wal_append_crash()
    {
        // Arrange
        let first = TempDir::new().expect("first temp dir");
        let second = TempDir::new().expect("second temp dir");
        let target = 17;

        // Act
        let first_committed = act_concurrent_wal_append_crash_at(first.path(), target);
        let second_committed = act_concurrent_wal_append_crash_at(second.path(), target);
        let first_visible = count_visible_concurrent_keys(first.path());
        let second_visible = count_visible_concurrent_keys(second.path());

        // Assert
        assert_eq!(first_committed.len(), target - 1);
        assert_eq!(second_committed.len(), target - 1);
        assert_eq!(first_visible, second_visible);
        assert_eq!(first_visible, target - 1);
    }

    #[test]
    fn should_preserve_recovered_data_when_two_crash_recovery_cycles_reuse_same_directory() {
        // WHAT THIS TEST DOES:
        // Runs one crashing child that writes sync commits and aborts in manifest persistence,
        // reopens and verifies recovery, then runs a second crashing child against the same directory and reopens again.
        // FAILURE INJECTED:
        // Abort before the staged ROOT replaces the prior selection in both runs.
        // EXPECTED INVARIANT:
        // Data that survived the first recovery is still present after the second crash/recovery cycle.
        // WHY THIS IS HONEST:
        // Both failures are real process aborts on the same on-disk database directory.
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let committed = act_two_manifest_crash_cycles(db_path);

        // Assert
        let engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);
    }

    fn act_flush_crash_before_publish(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort("flush_after_sst_write", db_path, &[]);
        expire_crashed_process_lease(db_path);

        let unpublished: Vec<_> = fs::read_dir(db_path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "sst"))
            .collect();
        assert_eq!(unpublished.len(), 1);
        fs::remove_file(&unpublished[0]).expect("remove unpublished SST");

        read_committed_records(db_path)
    }

    fn act_best_effort_flush_crash_before_publish(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort("flush_after_sst_write_best_effort", db_path, &[]);
        expire_crashed_process_lease(db_path);
        read_committed_records(db_path)
    }

    fn act_manifest_crash_with_partial_final_record(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort(
            "buffered_tail",
            db_path,
            &[(ENV_TRIGGER_CF, "synthetic_tail")],
        );
        expire_crashed_process_lease(db_path);

        let wal_path = open_wal_segment_path(db_path);
        let selected = selected_root(db_path).active.unwrap();
        assert!(fs::metadata(&wal_path).unwrap().len() > selected.end + 1);
        truncate_file_by(&wal_path, 1);

        read_committed_records(db_path)
    }

    fn act_manifest_crash_with_prefix_fragment(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort(
            "buffered_tail",
            db_path,
            &[(ENV_TRIGGER_CF, "synthetic_prefix_tail")],
        );
        expire_crashed_process_lease(db_path);

        let wal_path = open_wal_segment_path(db_path);
        let original_len = selected_root(db_path).active.unwrap().end;
        assert!(fs::metadata(&wal_path).unwrap().len() > original_len + 1);
        truncate_file_to(&wal_path, original_len + 1);

        read_committed_records(db_path)
    }

    fn act_manifest_crash_with_zeroed_manifest(
        db_path: &Path,
    ) -> (Vec<CommitRecord>, PathBuf, Vec<u8>) {
        run_child_expect_abort(
            "manifest_crash_after_sync",
            db_path,
            &[(ENV_TRIGGER_CF, "manifest-zero-trigger")],
        );
        expire_crashed_process_lease(db_path);

        let manifest_path = manifest_path(db_path);
        assert!(
            manifest_path.exists(),
            "manifest file should exist before corruption"
        );
        let original = fs::read(&manifest_path).unwrap();
        zero_file(&manifest_path);

        (read_committed_records(db_path), manifest_path, original)
    }

    fn act_concurrent_random_wal_append_crash(db_path: &Path) -> HashMap<Vec<u8>, Vec<u8>> {
        let target = selected_wal_append_crash_target();
        act_concurrent_wal_append_crash_at(db_path, target)
    }

    fn act_concurrent_wal_append_crash_at(
        db_path: &Path,
        target: usize,
    ) -> HashMap<Vec<u8>, Vec<u8>> {
        assert!((2..=400).contains(&target));
        let target_text = target.to_string();
        eprintln!(
            "[midge-test] {ENV_WAL_APPEND_CRASH_TARGET}={target}; replay with the same value"
        );
        run_child_expect_abort(
            "concurrent_random_wal_append",
            db_path,
            &[(ENV_WAL_APPEND_CRASH_TARGET, target_text.as_str())],
        );
        expire_crashed_process_lease(db_path);
        committed_map_by_key(&read_committed_records(db_path))
    }

    fn count_visible_concurrent_keys(db_path: &Path) -> usize {
        let mut engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let mut visible = 0;
        for thread_id in 0..4 {
            for index in 0..100 {
                let key = concurrent_key(thread_id, index);
                let tx = engine
                    .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                    .expect("begin replay verification transaction");
                visible += usize::from(tx.get(key.as_bytes()).expect("read replay key").is_some());
            }
        }
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown replay verification engine");
        visible
    }

    fn act_two_manifest_crash_cycles(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort(
            "manifest_crash_after_sync",
            db_path,
            &[(ENV_TRIGGER_CF, "cycle-one-trigger")],
        );
        expire_crashed_process_lease(db_path);

        let committed = read_committed_records(db_path);
        let mut engine = open_local_engine(db_path);
        assert_committed_records_visible(&engine, &committed);
        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("shutdown between crash cycles");

        run_child_expect_abort(
            "manifest_crash_after_sync",
            db_path,
            &[(ENV_TRIGGER_CF, "cycle-two-trigger")],
        );
        expire_crashed_process_lease(db_path);

        committed
    }

    /// Prove that no replayable WAL row can mask a missing selected SST.
    fn assert_flushed_cut(db_path: &Path) -> Root {
        let fs = cntryl_midge_core::io::RealFs::open_existing(db_path).unwrap();
        let root =
            local::salvage_wal(&fs, |_| panic!("unexpected WAL row after complete flush")).unwrap();
        assert!(root.wal.is_none());
        assert!(root.retired > 0 && root.anchor_sequence > 0);
        root
    }

    #[test]
    fn should_recover_acknowledged_sst_data_when_crashing_with_deferred_local_checkpoint() {
        // Arrange
        let directory = TempDir::new().expect("private crash database");
        let db_path = directory.path();

        // Act: abort only after two real, acknowledged flush publications.
        run_child_expect_abort("local_deferred_checkpoint", db_path, &[]);
        expire_crashed_process_lease(db_path);
        let committed = read_committed_records(db_path);
        assert_eq!(committed.len(), 16);
        assert_flushed_cut(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_committed_records_visible(&engine, &committed);
    }

    fn child_local_deferred_checkpoint(db_path: &Path) {
        let engine = Engine::open(
            OpenOptions::local(db_path)
                .background_compaction(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let cf = default_cf(&engine);
        let committed_path = committed_log_path(db_path);
        for round in 0..2 {
            for index in 0..8 {
                let key = format!("deferred-{round}-{index}");
                let value = format!("value-{round}-{index}");
                put_and_track_commit(
                    &engine,
                    &cf,
                    key.as_bytes(),
                    value.as_bytes(),
                    WriteOptions::sync(),
                    &committed_path,
                );
            }
            engine
                .flush_cf(&cf)
                .expect("acknowledged flush publication");
        }
        assert_flushed_cut(db_path);
        crash::abort_at_trigger(
            "local_deferred_checkpoint",
            "manual::after_deferred_flush_ack",
        );
    }

    #[test]
    fn should_recover_acknowledged_sst_data_when_cheap_forced_checkpoint_fails_before_crash() {
        // Arrange
        let directory = TempDir::new().unwrap();
        let db_path = directory.path();

        // Act: fail a later ROOT replacement after two successful flushes.
        run_child_expect_abort("local_forced_checkpoint_failure", db_path, &[]);
        expire_crashed_process_lease(db_path);
        let committed = read_committed_records(db_path);
        let selected = assert_flushed_cut(db_path);
        let engine = open_local_engine(db_path);

        // Assert: WAL replay cannot mask missing SST or frontier authority.
        assert_eq!(committed.len(), 2);
        assert!(selected.manifest.length > 0);
        assert!(engine.get_column_family("failed-publication").is_none());
        assert_committed_records_visible(&engine, &committed);
        let layout = engine.metrics().get_storage_layout().unwrap();
        assert_eq!(
            layout
                .levels
                .iter()
                .map(|level| level.files.len())
                .sum::<usize>(),
            2
        );
    }

    fn child_local_forced_checkpoint_failure(db_path: &Path) {
        let engine = Engine::open(
            OpenOptions::local(db_path)
                .background_compaction(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let cf = default_cf(&engine);
        // Deterministic incompressible data makes SST payload large enough
        // that checkpointing stays below the declared five-percent gate.
        let mut value = vec![0_u8; 128 * 1024];
        let mut generator = 0x1234_5678_u32;
        for chunk in value.as_chunks_mut::<4>().0 {
            generator ^= generator << 13;
            generator ^= generator >> 17;
            generator ^= generator << 5;
            chunk.copy_from_slice(&generator.to_le_bytes());
        }
        for round in 0..2 {
            put_and_track_commit(
                &engine,
                &cf,
                format!("cheap-{round}").as_bytes(),
                &value,
                WriteOptions::sync(),
                &committed_log_path(db_path),
            );
            engine.flush_cf(&cf).expect("acknowledged cheap flush");
            if round == 0 {
                let snapshot_bytes = assert_flushed_cut(db_path).manifest.length;
                let layout = engine.metrics().get_storage_layout().unwrap();
                let sst_bytes = layout
                    .levels
                    .iter()
                    .flat_map(|level| &level.files)
                    .map(|file| file.size_bytes)
                    .sum::<u64>();
                assert!(
                    snapshot_bytes * 20 < sst_bytes,
                    "fixture must take cheap forced path"
                );
            }
        }
        let acknowledged = assert_flushed_cut(db_path);
        fail::cfg("midge::selection::before_root_replace", "return").unwrap();
        let failure = engine.create_column_family("failed-publication");
        assert!(failure.is_err(), "publication bypassed the failing barrier");
        assert_eq!(assert_flushed_cut(db_path), acknowledged);
        crash::abort_at_trigger(
            "local_forced_checkpoint_failure",
            "manual::after_forced_flush_ack",
        );
    }

    fn child_flush_after_sst_write(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::flush_worker::before_publication",
            "flush_after_sst_write",
        );

        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let committed_path = committed_log_path(db_path);

        for index in 0..8 {
            let key = format!("flush-key-{index:02}");
            let value = format!("flush-value-{index:02}");
            put_and_track_commit(
                &engine,
                &default_cf,
                key.as_bytes(),
                value.as_bytes(),
                WriteOptions::sync(),
                &committed_path,
            );
        }

        engine
            .flush_cf(&default_cf)
            .expect("flush should reach failpoint");
    }

    fn child_flush_after_sst_write_best_effort(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::flush_worker::before_publication",
            "flush_after_sst_write_best_effort",
        );

        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let committed_path = committed_log_path(db_path);

        for index in 0..8 {
            let key = format!("best-effort-flush-key-{index:02}");
            let value = format!("best-effort-flush-value-{index:02}");
            put_and_track_commit(
                &engine,
                &default_cf,
                key.as_bytes(),
                value.as_bytes(),
                WriteOptions::best_effort(),
                &committed_path,
            );
        }

        engine
            .flush_cf(&default_cf)
            .expect("flush should reach failpoint");
    }

    fn child_manifest_crash_after_sync(db_path: &Path, buffered_tail: bool) {
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let committed_path = committed_log_path(db_path);

        if engine.get_column_family("manifest-seed").is_none() {
            engine
                .create_column_family("manifest-seed")
                .expect("seed manifest file");
        }

        for index in 0..8 {
            let key = format!("sync-key-{index:02}");
            let value = format!("sync-value-{index:02}");
            put_and_track_commit(
                &engine,
                &default_cf,
                key.as_bytes(),
                value.as_bytes(),
                WriteOptions::sync(),
                &committed_path,
            );
        }

        let trigger_cf = std::env::var(ENV_TRIGGER_CF).expect("trigger cf env");
        if buffered_tail {
            crash::configure_abort_failpoint(crash_trigger("buffered_tail"), "buffered_tail");
            let mut tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(trigger_cf.into_bytes(), b"unselected".to_vec(), None)
                .unwrap();
            tx.commit(WriteOptions::buffered()).unwrap();
            panic!("buffered append did not reach its abort boundary");
        }
        crash::configure_abort_failpoint(
            crash_trigger("manifest_crash_after_sync"),
            "manifest_crash_after_sync",
        );
        assert!(
            engine.get_column_family(&trigger_cf).is_none(),
            "trigger column family must be unique per child run"
        );
        engine
            .create_column_family(&trigger_cf)
            .expect("manifest persist should reach failpoint");
    }

    fn child_concurrent_random_wal_append(db_path: &Path) {
        let target = std::env::var(ENV_WAL_APPEND_CRASH_TARGET)
            .expect("WAL append crash target env")
            .parse::<usize>()
            .expect("WAL append crash target must be an integer");
        assert!(
            (2..=400).contains(&target),
            "WAL append crash target must be in 2..=400"
        );
        eprintln!("[midge-test-child] WAL append crash target={target}");
        crash::configure_nth_abort_failpoint(
            "midge::wal::after_append_batch_before_sync",
            "concurrent_random_wal_append",
            target,
        );

        let engine = Arc::new(open_local_engine(db_path));
        let default_cf = default_cf(&engine);
        let committed_path = Arc::new(committed_log_path(db_path));
        let start_barrier = Arc::new(Barrier::new(5));
        let commit_gate = Arc::new(std::sync::Mutex::new(()));

        for thread_id in 0..4 {
            let engine = Arc::clone(&engine);
            let committed_path = Arc::clone(&committed_path);
            let start_barrier = Arc::clone(&start_barrier);
            let commit_gate = Arc::clone(&commit_gate);
            let default_cf = default_cf.clone();
            thread::spawn(move || {
                start_barrier.wait();
                for index in 0..100 {
                    let key = concurrent_key(thread_id, index);
                    let value = concurrent_value(thread_id, index);
                    let _guard = commit_gate
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut tx = engine
                        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
                        .unwrap();
                    tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)
                        .unwrap();
                    tx.commit(WriteOptions::buffered()).unwrap();
                    engine
                        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
                        .unwrap()
                        .commit(WriteOptions::sync())
                        .expect("select the buffered append");
                    append_commit_record(&committed_path, key.as_bytes(), value.as_bytes());
                }
            });
        }

        start_barrier.wait();
        loop {
            thread::park();
        }
    }

    fn open_local_engine(db_path: &Path) -> Engine {
        Engine::open(OpenOptions::local(db_path).build().expect("build options"))
            .expect("open engine")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    fn put_and_track_commit(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
        value: &[u8],
        opts: WriteOptions,
        committed_path: &Path,
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(key.to_vec(), value.to_vec(), None)
            .expect("put value");
        tx.commit(opts).expect("commit value");
        append_commit_record(committed_path, key, value);
    }

    fn append_commit_record(committed_path: &Path, key: &[u8], value: &[u8]) {
        let record = CommitRecord {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let mut line = serde_json::to_vec(&record).expect("serialize commit record");
        line.push(b'\n');
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(committed_path)
            .expect("open committed log");
        file.write_all(&line).expect("write committed record");
        file.sync_all().expect("sync committed log");
    }

    fn read_committed_records(db_path: &Path) -> Vec<CommitRecord> {
        let committed_path = committed_log_path(db_path);
        let bytes = match fs::read(&committed_path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(error) => panic!("read acknowledged-commit log: {error}"),
        };

        let mut records = Vec::new();
        for line in bytes.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            records.push(
                serde_json::from_slice::<CommitRecord>(line)
                    .expect("decode acknowledged-commit log record"),
            );
        }
        records
    }

    fn assert_committed_records_visible(engine: &Engine, committed: &[CommitRecord]) {
        let default_cf = default_cf(engine);
        for record in committed {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let value = tx.get(&record.key).expect("get committed key");
            assert_eq!(
                value.as_deref(),
                Some(record.value.as_slice()),
                "committed key {:?} must recover exactly",
                String::from_utf8_lossy(&record.key)
            );
        }
    }

    fn assert_committed_records_absent(engine: &Engine, committed: &[CommitRecord]) {
        let default_cf = default_cf(engine);
        for record in committed {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let value = tx.get(&record.key).expect("get tracked key");
            assert_eq!(
                value,
                None,
                "best-effort key {:?} must not become visible after crash before flush publication",
                String::from_utf8_lossy(&record.key)
            );
        }
    }

    fn committed_map_by_key(committed: &[CommitRecord]) -> HashMap<Vec<u8>, Vec<u8>> {
        committed
            .iter()
            .map(|record| (record.key.clone(), record.value.clone()))
            .collect()
    }

    fn run_child_expect_abort(scenario: &str, db_path: &Path, extra_envs: &[(&str, &str)]) {
        let current_exe = std::env::current_exe().expect("current exe");
        let mut command = Command::new(current_exe);
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, scenario)
            .env(ENV_DB_PATH, db_path);

        for (name, value) in extra_envs {
            command.env(name, value);
        }

        crash::run_child_expect_abort(&mut command, scenario, crash_trigger(scenario), db_path);
    }

    fn crash_trigger(scenario: &str) -> &'static str {
        match scenario {
            "local_deferred_checkpoint" => "manual::after_deferred_flush_ack",
            "local_forced_checkpoint_failure" => "manual::after_forced_flush_ack",
            "flush_after_sst_write" | "flush_after_sst_write_best_effort" => {
                "midge::flush_worker::before_publication"
            }
            "manifest_crash_after_sync" => "midge::selection::before_root_replace",
            "concurrent_random_wal_append" | "buffered_tail" => {
                "midge::wal::after_append_batch_before_sync"
            }
            other => panic!("unknown crash trigger for scenario {other}"),
        }
    }

    fn selected_wal_append_crash_target() -> usize {
        let target = std::env::var(ENV_WAL_APPEND_CRASH_TARGET).map_or_else(
            |_| (usize::from(rand::random::<u16>()) % 399) + 2,
            |value| {
                value.parse::<usize>().unwrap_or_else(|error| {
                    panic!("invalid {ENV_WAL_APPEND_CRASH_TARGET}: {error}")
                })
            },
        );
        assert!(
            (2..=400).contains(&target),
            "{ENV_WAL_APPEND_CRASH_TARGET} must be in 2..=400, got {target}"
        );
        target
    }

    fn selected_root(path: &Path) -> Root {
        let fs = cntryl_midge_core::io::RealFs::open_existing(path).unwrap();
        local::salvage_wal(&fs, |event| {
            assert!(matches!(event, local::WalEvidence::Record(_)));
            Ok(())
        })
        .unwrap()
    }

    fn truncate_file_by(path: &Path, bytes: u64) {
        let current_len = fs::metadata(path).expect("file metadata").len();
        truncate_file_to(path, current_len - bytes);
    }

    fn truncate_file_to(path: &Path, len: u64) {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open file for truncation");
        file.set_len(len).expect("truncate file");
    }

    fn zero_file(path: &Path) {
        let file = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(path)
            .expect("open file for zeroing");
        file.sync_all().expect("sync zeroed file");
    }

    fn open_wal_segment_path(db_path: &Path) -> PathBuf {
        crate::common::open_wal_segment(db_path)
    }

    fn manifest_path(db_path: &Path) -> PathBuf {
        db_path.join(
            local::metadata_path(&selected_root(db_path).manifest)
                .unwrap()
                .0,
        )
    }

    fn committed_log_path(db_path: &Path) -> PathBuf {
        db_path.join("chaos_real_commits.ndjson")
    }

    fn expire_crashed_process_lease(db_path: &Path) {
        let leader_path = db_path.join(".midge_leader");
        if !leader_path.exists() {
            return;
        }

        let mut content = fs::read_to_string(&leader_path).expect("read leader record");
        if content.contains("acquired_at: ") {
            content = content
                .lines()
                // Drop the checksum line rather than recompute it: a record
                // with no checksum field is valid-but-unchecked (backward
                // compatibility with pre-checksum records), so this keeps the
                // rewritten timestamp from being rejected as corrupt.
                .filter(|line| !line.starts_with("checksum: "))
                .map(|line| {
                    if line.starts_with("acquired_at: ") {
                        "acquired_at: 1970-01-01T00:00:00Z".to_string()
                    } else {
                        line.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            content.push('\n');
            fs::write(&leader_path, content).expect("rewrite leader record as stale");
        }
        crash::clear_crashed_process_acquisition_lock(db_path);
    }

    fn concurrent_key(thread_id: usize, index: usize) -> String {
        format!("concurrent-thread-{thread_id}-key-{index:03}")
    }

    fn concurrent_value(thread_id: usize, index: usize) -> String {
        format!("concurrent-thread-{thread_id}-value-{index:03}")
    }
}

mod chaos_intent_log {
    //! Verify that a durable FORMAT 12 compaction survives process death
    //! between publication and garbage collection.
    use std::fs;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use serde::{Deserialize, Serialize};
    use tempfile::TempDir;

    use crate::common::crash;

    const CHILD_TEST_NAME: &str =
        "chaos_intent_log::should_crash_in_child_when_wal_compaction_crash_scenario_requested";
    const ENV_SCENARIO: &str = "MIDGE_WAL_COMPACTION_CHAOS_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_WAL_COMPACTION_CHAOS_DB_PATH";

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct CommitRecord {
        key: Vec<u8>,
        value: Vec<u8>,
    }

    // ============================================================================
    // WAL & COMPACTION CRASH TESTS
    // ============================================================================

    /// Validates WAL and compaction durable frontier alignment.
    /// Crashes after manifest persist, verifies recovery succeeds and all data intact.
    #[test]
    fn should_recover_all_data_after_wal_compaction_crash() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act: Spawn child that performs WAL writes, flush, compaction, then crashes
        run_child_crash_after_manifest_persist(db_path);

        // Assert
        {
            let engine = open_local_engine(db_path);
            let default_cf = default_cf(&engine);

            // Read what was committed before crash
            let committed = read_committed_records(db_path);
            assert_eq!(committed.len(), 500);

            // Verify all committed data is present after recovery
            for record in &committed {
                let query_tx = engine
                    .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                    .expect("begin query tx");
                let result = query_tx.get(&record.key).expect("query should succeed");
                assert_eq!(
                    result.as_deref(),
                    Some(record.value.as_slice()),
                    "key {:?} should be recoverable after WAL + compaction crash",
                    String::from_utf8_lossy(&record.key)
                );
            }
        }
    }

    // ============================================================================
    // CHILD PROCESS HELPERS
    // ============================================================================

    /// Child: Write, flush, compact, crash after manifest persist before GC.
    fn child_create_data_flush_compact_and_crash() {
        // Configure failpoint: crash after manifest persist but before GC
        crash::configure_abort_failpoint(
            "slice6::after_manifest_persist_before_sst_gc",
            "wal_compaction_crash",
        );

        let db_path_str = std::env::var("MIDGE_WAL_COMPACTION_CHAOS_DB_PATH")
            .expect("env var MIDGE_WAL_COMPACTION_CHAOS_DB_PATH");
        let db_path = PathBuf::from(&db_path_str);

        let engine = Engine::open(
            OpenOptions::local(&db_path)
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine");

        let default_cf = engine.get_column_family("default").expect("default cf");

        let mut commits = Vec::new();

        // Write 5 batches of 100 keys to create L0 SSTs for compaction
        for batch in 0..5 {
            let mut tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
                .expect("begin tx");

            for i in 0..100 {
                let key = format!("wal_compaction_key_{batch:02}_{i:03}");
                let value = format!("wal_compaction_value_{batch:02}_{i:03}");

                tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)
                    .expect("put");

                commits.push(CommitRecord {
                    key: key.into_bytes(),
                    value: value.into_bytes(),
                });
            }

            // Commit writes (goes to WAL)
            tx.commit(WriteOptions::buffered()).expect("commit tx");

            // Flush memtable to SST (creates L0 file)
            engine.flush_cf(&default_cf).expect("flush_cf");
        }

        // Persist commit log for recovery verification
        {
            let commit_file = db_path.join("commits.ndjson");
            let mut file = fs::File::create(&commit_file).expect("create commits file");
            for record in commits {
                let line = serde_json::to_string(&record).expect("serialize");
                file.write_all(line.as_bytes()).expect("write line");
                file.write_all(b"\n").expect("write newline");
            }
        }

        // Trigger compaction (will panic at failpoint)
        engine.compact_all().expect("compact_all");

        // Should not reach here (panicked at failpoint)
        panic!("expected crash at manifest persist failpoint");
    }

    // ============================================================================
    // PARENT PROCESS HELPERS
    // ============================================================================

    fn run_child_crash_after_manifest_persist(db_path: &Path) {
        let current_exe = std::env::current_exe().expect("current exe");
        let mut command = Command::new(current_exe);
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, "wal_compaction_crash")
            .env(ENV_DB_PATH, db_path);

        crash::run_child_expect_abort(
            &mut command,
            "wal_compaction_crash",
            "slice6::after_manifest_persist_before_sst_gc",
            db_path,
        );
    }

    // ============================================================================
    // CHILD DISPATCH TEST
    // ============================================================================

    #[test]
    fn should_crash_in_child_when_wal_compaction_crash_scenario_requested() {
        // Arrange
        let scenario = std::env::var(ENV_SCENARIO).unwrap_or_default();
        if scenario.is_empty() {
            return; // Not running as child
                    // Act
        }

        match scenario.as_str() {
            "wal_compaction_crash" => {
                child_create_data_flush_compact_and_crash();
                panic!("child should have crashed");
            }
            _ => {
                panic!("unknown scenario: {scenario}");
                // Assert (implicit: panics above prove test executed)
            }
        }
    }

    // ============================================================================
    // RECOVERY HELPERS (matching chaos_compaction.rs patterns)
    // ============================================================================

    fn read_committed_records(db_path: &Path) -> Vec<CommitRecord> {
        let committed_log = db_path.join("commits.ndjson");
        if !committed_log.exists() {
            return Vec::new();
        }

        let content = fs::read_to_string(&committed_log).expect("read commits log");
        content
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).expect("parse commit record"))
            .collect()
    }

    fn open_local_engine(db_path: &Path) -> Engine {
        let clock = cntryl_midge::__internal::simulation::SimulatedClock::new();
        clock.advance(std::time::Duration::from_mins(5));
        Engine::open(
            OpenOptions::local(db_path)
                .lease_clock_for_testing(std::sync::Arc::new(clock))
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine after crash")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }
}

mod chaos_compaction {
    //! Crash before preparation, after preparation and after atomic commit.
    //! The selected catalog and actual files must agree at each boundary.

    use std::collections::BTreeSet;
    use std::fs;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::time::Duration;

    use bytes::Bytes;
    use cntryl_midge::{Engine, OpenOptions, Query, TransactionMode, WriteOptions};
    use serde::{Deserialize, Serialize};
    use tempfile::TempDir;

    use crate::common::crash;
    use cntryl_midge_durability::selection::{local, Catalog};

    const CHILD_TEST_NAME: &str =
        "chaos_compaction::should_crash_in_child_when_compaction_crash_scenario_requested";
    const ENV_SCENARIO: &str = "MIDGE_COMPACTION_CHAOS_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_COMPACTION_CHAOS_DB_PATH";
    const COMPACTION_INPUTS_FILE: &str = "compaction-inputs.json";

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct CommitRecord {
        key: Vec<u8>,
        value: Vec<u8>,
    }

    // ============================================================================
    // COMPACTION CRASH SCENARIOS
    // ============================================================================

    /// Recovery rolls the exact prepared replacement forward. Until then,
    /// every original input must remain live and physically present.
    #[test]
    fn should_retain_input_ssts_given_compaction_failure_before_manifest_publish() {
        // Arrange: Create engine and write enough data to trigger compaction
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act: crash after outputs are durable and intented, but before manifest publish.
        let committed = run_child_crash_at_output_durable_before_publish(db_path);
        let input_names = read_compaction_input_names(db_path);
        let disk_before_reopen = sst_names_on_disk(db_path);

        // Assert
        assert!(
            !committed.is_empty(),
            "expected child to commit data before crash"
        );
        assert!(
            input_names.is_subset(&disk_before_reopen),
            "every authoritative input must survive the pre-publication crash: inputs={input_names:?}, disk={disk_before_reopen:?}"
        );

        let prepared = selected_catalog(db_path);
        assert_eq!(prepared.pending_count(), 1);
        assert_eq!(
            prepared
                .tables()
                .map(|(_, table)| table.id().name())
                .collect::<BTreeSet<_>>(),
            input_names
        );
        let replacements: BTreeSet<_> = disk_before_reopen
            .difference(&input_names)
            .cloned()
            .collect();
        assert!(
            !replacements.is_empty(),
            "missing durable compaction outputs"
        );
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let layout = engine.metrics().get_storage_layout().unwrap();
        assert_eq!(manifest_sst_names(&layout), replacements);
        assert_eq!(selected_catalog(db_path).pending_count(), 0);
        let files = sst_names_on_disk(db_path);
        assert!(replacements.is_subset(&files));
        for name in files.difference(&replacements) {
            assert!(input_names.contains(name) && layout.obsolete_files.contains(name));
        }

        for record in &committed {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let actual = tx.get(&record.key).expect("get committed key");
            assert_eq!(
                actual,
                Some(Bytes::copy_from_slice(&record.value)),
                "key {:?} must be recoverable after crash before manifest publish",
                String::from_utf8_lossy(&record.key)
            );
        }
    }

    #[test]
    fn should_recover_all_data_when_crashing_after_compaction_but_before_manifest_persist() {
        // Arrange: Create engine and write enough data to trigger compaction
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act: abort after output creation, before any publication request.
        let committed = run_child_crash_at_compaction_before_persist(db_path);

        // Assert
        assert!(
            !committed.is_empty(),
            "expected child to commit data before crash"
        );

        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);

        let inputs = read_compaction_input_names(db_path);
        assert_eq!(selected_catalog(db_path).pending_count(), 0);
        assert_eq!(
            manifest_sst_names(&engine.metrics().get_storage_layout().unwrap()),
            inputs
        );
        assert!(inputs.is_subset(&sst_names_on_disk(db_path)));
        for record in &committed {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let actual = tx.get(&record.key).expect("get committed key");
            assert_eq!(
                actual,
                Some(Bytes::copy_from_slice(&record.value)),
                "key {:?} must be recoverable from the original selected inputs",
                String::from_utf8_lossy(&record.key)
            );
        }
    }

    /// Crash AFTER manifest persist: manifest durably updated with new SSTs, input SSTs not yet deleted.
    /// Manifest references new SSTs, but old SSTs still exist on disk.
    /// Recovery should use manifest (with new SSTs), old files will be cleaned up on next GC.
    #[test]
    fn should_not_delete_input_ssts_given_compaction_gc_failure_after_manifest_publish() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act: Write data, trigger compaction, crash after manifest persist but before GC
        let committed = run_child_crash_at_manifest_persist_before_gc(db_path);
        let input_names = read_compaction_input_names(db_path);
        let disk_before_reopen = sst_names_on_disk(db_path);

        // Assert: Manifest is durable, data accessible from new SSTs
        assert!(
            !committed.is_empty(),
            "expected child to commit data before crash"
        );
        assert!(
            input_names.is_subset(&disk_before_reopen),
            "GC failure must retain every obsolete input at the crash boundary: inputs={input_names:?}, disk={disk_before_reopen:?}"
        );

        let committed_cut = selected_catalog(db_path);
        assert_eq!(committed_cut.pending_count(), 0);
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let recovered_layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout after post-publication recovery");
        let manifest_names = manifest_sst_names(&recovered_layout);
        assert_eq!(
            committed_cut
                .tables()
                .map(|(_, table)| table.id().name())
                .collect::<BTreeSet<_>>(),
            manifest_names
        );
        let disk_after_reopen = sst_names_on_disk(db_path);
        let compacted_inputs = input_names
            .difference(&manifest_names)
            .cloned()
            .collect::<BTreeSet<_>>();
        let replacement_names = manifest_names
            .difference(&input_names)
            .cloned()
            .collect::<BTreeSet<_>>();
        assert!(
            !compacted_inputs.is_empty() && !replacement_names.is_empty(),
            "the durable manifest must replace selected inputs with a new output: manifest={manifest_names:?}, inputs={input_names:?}"
        );
        assert!(
            !manifest_names.is_empty() && manifest_names.is_subset(&disk_after_reopen),
            "every manifest-owned replacement must exist on disk: manifest={manifest_names:?}, disk={disk_after_reopen:?}"
        );
        for retained_input in compacted_inputs.intersection(&disk_after_reopen) {
            assert!(
                recovered_layout.obsolete_files.contains(retained_input),
                "a retained obsolete input must be reported outside manifest ownership: {retained_input}"
            );
        }

        // All data must be recoverable (from manifest-referenced SSTs, not WAL replay)
        for record in &committed {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let actual = tx.get(&record.key).expect("get committed key");
            assert_eq!(
                actual,
                Some(Bytes::copy_from_slice(&record.value)),
                "key {:?} must be readable after crash (from manifest SSTs, not WAL)",
                String::from_utf8_lossy(&record.key)
            );
        }

        // Trigger another compaction to ensure no issues with orphaned files
        // (a 2nd compaction would try to re-compact old L0s if they still existed and manifest wasn't fixed)
        engine
            .compact_all()
            .expect("second compaction after crash recovery");

        // Verify data still accessible after 2nd compaction
        let tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx after 2nd compact");
        let count = tx
            .scan(&Query::new())
            .expect("scan")
            .try_collect()
            .expect("collect scan")
            .len();
        assert_eq!(
            tx.get(b"compaction-overlap-anchor")
                .expect("read shared anchor"),
            Some(Bytes::from_static(b"compaction_value"))
        );
        assert_eq!(
            count,
            committed.len() + 1,
            "all {} original committed keys plus the shared anchor must survive the 2nd compaction",
            committed.len()
        );
    }

    // ============================================================================
    // CHILD PROCESS SCENARIOS
    // ============================================================================

    #[test]
    fn should_crash_in_child_when_compaction_crash_scenario_requested() {
        // Arrange
        let Some(scenario) = std::env::var_os(ENV_SCENARIO) else {
            return;
        };

        let db_path = PathBuf::from(std::env::var_os(ENV_DB_PATH).expect("db path env"));

        // Act
        let scenario = scenario.to_string_lossy();
        crash::configure_abort_failpoint(crash_trigger(&scenario), &scenario);
        let engine = open_local_engine(&db_path);
        let family = default_cf(&engine);
        let mut log = fs::File::create(db_path.join("commits.ndjson")).expect("commit log");
        let batches = if scenario == "crash_before_manifest_persist" {
            5
        } else {
            4
        };
        for batch in 0..batches {
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .unwrap();
            let mut rows = Vec::new();
            for i in 0..100 {
                let key = format!("compaction_key_batch{batch:02}_{i:04}").into_bytes();
                let value = b"compaction_value".to_vec();
                tx.put(key.clone(), value.clone(), None).unwrap();
                rows.push(CommitRecord { key, value });
            }
            // All runs overlap so the crash crosses a physical rewrite.
            tx.put(
                b"compaction-overlap-anchor".to_vec(),
                b"compaction_value".to_vec(),
                None,
            )
            .unwrap();
            tx.commit(WriteOptions::buffered()).unwrap();
            engine.flush_cf(&family).unwrap();
            for row in rows {
                writeln!(log, "{}", serde_json::to_string(&row).unwrap()).unwrap();
            }
        }
        log.sync_all().unwrap();
        write_compaction_input_names(&engine, &db_path, batches);
        engine.compact_all().expect("compact_all");

        // Assert
        panic!("child scenario returned without abort");
    }

    fn selected_catalog(db_path: &Path) -> Catalog {
        let fs = cntryl_midge_core::io::RealFs::open_existing(db_path).unwrap();
        let root = local::salvage_wal(&fs, |_| {
            panic!("flushed inputs must be the only recovery source")
        })
        .unwrap();
        Catalog::read(&fs, &root).unwrap()
    }

    fn run_child_crash_at_compaction_before_persist(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort("crash_before_manifest_persist", db_path);
        read_committed_records(db_path)
    }

    fn run_child_crash_at_output_durable_before_publish(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort("crash_before_manifest_publish", db_path);
        read_committed_records(db_path)
    }

    fn run_child_crash_at_manifest_persist_before_gc(db_path: &Path) -> Vec<CommitRecord> {
        run_child_expect_abort("crash_before_sst_gc", db_path);
        read_committed_records(db_path)
    }

    fn run_child_expect_abort(scenario: &str, db_path: &Path) {
        let current_exe = std::env::current_exe().expect("current exe");
        let mut command = Command::new(current_exe);
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, scenario)
            .env(ENV_DB_PATH, db_path);

        crash::run_child_expect_abort(&mut command, scenario, crash_trigger(scenario), db_path);
    }

    fn crash_trigger(scenario: &str) -> &'static str {
        match scenario {
            "crash_before_manifest_publish" => {
                "slice7::after_compaction_output_durable_before_manifest_publish"
            }
            "crash_before_manifest_persist" => {
                "slice6::after_compaction_update_before_manifest_persist"
            }
            "crash_before_sst_gc" => "slice6::after_manifest_persist_before_sst_gc",
            other => panic!("unknown compaction crash trigger for scenario {other}"),
        }
    }

    fn read_committed_records(db_path: &Path) -> Vec<CommitRecord> {
        let committed_log = db_path.join("commits.ndjson");
        if !committed_log.exists() {
            return Vec::new();
        }

        let content = fs::read_to_string(&committed_log).expect("read commits log");
        content
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).expect("parse commit record"))
            .collect()
    }

    fn write_compaction_input_names(engine: &Engine, db_path: &Path, batches: usize) {
        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout before compaction");
        let names = manifest_sst_names(&layout);
        assert_eq!(
            names.len(),
            batches,
            "fixture must expose exactly the flushed L0 files"
        );
        assert!(
            layout
                .levels
                .iter()
                .all(|level| level.level == 0 || level.files.is_empty()),
            "fixture inputs must all be manifest-owned L0 files"
        );
        let encoded = serde_json::to_vec(&names).expect("serialize compaction input names");
        let mut file = fs::File::create(db_path.join(COMPACTION_INPUTS_FILE))
            .expect("create compaction input evidence");
        file.write_all(&encoded)
            .expect("write compaction input evidence");
        file.sync_all().expect("sync compaction input evidence");
    }

    fn read_compaction_input_names(db_path: &Path) -> BTreeSet<String> {
        let bytes = fs::read(db_path.join(COMPACTION_INPUTS_FILE))
            .expect("read child compaction input evidence");
        serde_json::from_slice(&bytes).expect("parse child compaction input evidence")
    }

    fn manifest_sst_names(layout: &cntryl_midge::StorageLayoutSnapshot) -> BTreeSet<String> {
        layout
            .levels
            .iter()
            .flat_map(|level| &level.files)
            .map(|file| file.name.clone())
            .collect()
    }

    fn sst_names_on_disk(db_path: &Path) -> BTreeSet<String> {
        fs::read_dir(db_path)
            .expect("read SST directory")
            .map(|entry| entry.expect("read SST directory entry"))
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension == "sst")
            })
            .map(|entry| {
                entry
                    .file_name()
                    .into_string()
                    .expect("SST file name is UTF-8")
            })
            .collect()
    }

    fn open_local_engine(db_path: &Path) -> Engine {
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        if db_path.join("ROOT").is_file() {
            clock.advance(Duration::from_mins(5));
        }
        Engine::open(
            OpenOptions::local(db_path)
                .goal(cntryl_midge::Goal::Economy)
                .lease_clock_for_testing(std::sync::Arc::new(clock))
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine after crash")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }
}

mod background_flush_pipeline {
    use bytes::Bytes;
    use cntryl_midge::{
        ColumnFamilyId, Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };
    use std::sync::{mpsc, Arc, Mutex, OnceLock};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    static FAILPOINT_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    fn failpoint_test_lock() -> &'static Mutex<()> {
        FAILPOINT_TEST_LOCK.get_or_init(|| Mutex::new(()))
    }

    fn open_small_memtable_engine(temp_dir: &TempDir) -> Arc<Engine> {
        Arc::new(
            Engine::open(
                OpenOptions::local(temp_dir.path())
                    .with_memtable_size_limit(512 * 1024)
                    .with_memtable_flush_threshold(128 * 1024)
                    .background_compaction(false)
                    .build()
                    .expect("build options"),
            )
            .expect("open engine"),
        )
    }

    fn commit_sync_put(engine: &Engine, cf_id: ColumnFamilyId, key: &[u8], value: Vec<u8>) {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin write transaction");
        tx.put(key.to_vec(), value, None).expect("stage put");
        tx.commit(WriteOptions::sync()).expect("commit sync put");
    }

    fn seed_visible_values(engine: &Engine, cf_id: ColumnFamilyId) {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin seed transaction");
        tx.put(b"overwrite".to_vec(), b"old".to_vec(), None)
            .expect("seed overwrite key");
        tx.put(b"point-delete".to_vec(), b"old".to_vec(), None)
            .expect("seed point delete key");
        tx.put(b"range-b".to_vec(), b"old".to_vec(), None)
            .expect("seed range key");
        tx.commit(WriteOptions::sync()).expect("commit seed values");
    }

    fn rotate_with_mixed_operations(engine: &Engine, cf_id: ColumnFamilyId) {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin rotation transaction");
        tx.delete_range(b"range-a".to_vec(), b"range-z".to_vec())
            .expect("stage range delete");
        tx.put(b"overwrite".to_vec(), b"new".to_vec(), None)
            .expect("stage overwrite");
        tx.delete(b"point-delete".to_vec())
            .expect("stage point delete");
        tx.put(b"rotation-payload".to_vec(), vec![0xA5; 160 * 1024], None)
            .expect("stage rotation payload");
        tx.commit(WriteOptions::sync())
            .expect("commit rotation transaction");
    }

    fn wait_for_metrics(
        engine: &Engine,
        timeout: Duration,
        predicate: impl Fn(&cntryl_midge::RuntimeMetricsSnapshot) -> bool,
    ) -> cntryl_midge::RuntimeMetricsSnapshot {
        let deadline = Instant::now() + timeout;
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if predicate(&metrics) {
                return metrics;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for flush state: {metrics:?}"
            );
            std::thread::yield_now();
        }
    }

    fn assert_visibility_while_flush_is_blocked(
        engine: &Engine,
        cf_id: ColumnFamilyId,
        old_snapshot: &cntryl_midge::Transaction,
    ) {
        let current = engine
            .begin_tx(cf_id, TransactionMode::ReadOnly)
            .expect("begin current read");
        assert_eq!(
            current.get(b"overwrite").expect("read overwrite"),
            Some(Bytes::from_static(b"new"))
        );
        assert_eq!(
            current.get(b"point-delete").expect("read point delete"),
            None
        );
        assert_eq!(current.get(b"range-b").expect("read range delete"), None);

        assert_eq!(
            old_snapshot.get(b"overwrite").expect("read old overwrite"),
            Some(Bytes::from_static(b"old"))
        );
        assert_eq!(
            old_snapshot
                .get(b"point-delete")
                .expect("read old point delete"),
            Some(Bytes::from_static(b"old"))
        );
        assert_eq!(
            old_snapshot.get(b"range-b").expect("read old range key"),
            Some(Bytes::from_static(b"old"))
        );
    }

    fn assert_followup_sync_commit_completes(engine: &Arc<Engine>, cf_id: ColumnFamilyId) {
        let (result_tx, result_rx) = mpsc::sync_channel(1);
        let worker_engine = Arc::clone(engine);
        let worker = std::thread::spawn(move || {
            let result = (|| {
                let mut tx = worker_engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
                tx.put(b"foreground-followup".to_vec(), b"committed".to_vec(), None)?;
                tx.commit(WriteOptions::sync())
            })();
            result_tx.send(result).expect("send commit result");
        });

        let result = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("sync commit must complete while flush I/O is blocked");
        result.expect("follow-up sync commit");
        worker.join().expect("join commit worker");
    }

    struct RemoveFailpoint(&'static str);

    impl Drop for RemoveFailpoint {
        fn drop(&mut self) {
            fail::remove(self.0);
        }
    }

    /// Leave a flushed memtable that only snapshots begun before the flush
    /// keep alive, beside an active memtable, so the two together are over the
    /// hard limit. `begin` takes those snapshots while the build is held.
    fn flush_under_snapshots<T>(
        engine: &Engine,
        cf_id: ColumnFamilyId,
        begin: impl FnOnce() -> T,
    ) -> T {
        let held_build = RemoveFailpoint("midge::flush_worker::before_build");
        fail::cfg(held_build.0, "pause").expect("configure build pause");
        commit_sync_put(engine, cf_id, b"flushed", vec![1; 560 * 1024]);
        commit_sync_put(engine, cf_id, b"active", vec![2; 500 * 1024]);
        let snapshots = begin();
        drop(held_build);
        wait_for_metrics(engine, Duration::from_secs(30), |metrics| {
            metrics.immutable_memtables == 0
        });
        snapshots
    }

    fn open_two_generation_engine(temp_dir: &TempDir) -> Engine {
        Engine::open(
            OpenOptions::local(temp_dir.path())
                .with_memtable_size_limit(512 * 1024)
                .with_memtable_flush_threshold(512 * 1024)
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine")
    }

    #[test]
    fn should_accept_commit_after_flush_when_only_the_committing_transaction_pins_the_flushed_memtable(
    ) {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_two_generation_engine(&temp_dir);
        let cf = engine
            .create_column_family("own-pin")
            .expect("create column family");
        let mut writer = flush_under_snapshots(&engine, cf.id(), || {
            engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin committing transaction")
        });
        writer
            .put(b"next".to_vec(), vec![3; 16], None)
            .expect("stage put");

        // Act
        let committed = writer.commit(WriteOptions::sync());
        scenario.teardown();

        // Assert
        committed.expect("a commit must not be rejected for memory its own snapshot holds");
    }

    #[test]
    fn should_stall_commit_until_reader_drops_when_another_transaction_pins_the_flushed_memtable() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_two_generation_engine(&temp_dir);
        let cf = engine
            .create_column_family("reader-pin")
            .expect("create column family");
        let (mut writer, reader) = flush_under_snapshots(&engine, cf.id(), || {
            let begin = |mode| engine.begin_tx(cf.id(), mode).expect("begin transaction");
            (
                begin(TransactionMode::ReadWrite),
                begin(TransactionMode::ReadOnly),
            )
        });
        writer
            .put(b"next".to_vec(), vec![3; 16], None)
            .expect("stage put");

        // Act
        let stalled = writer.commit(WriteOptions::sync());
        drop(reader);
        let mut retry = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin retry");
        retry
            .put(b"next".to_vec(), vec![3; 16], None)
            .expect("stage retry");
        let retried = retry.commit(WriteOptions::sync());
        scenario.teardown();

        // Assert
        assert!(
            matches!(stalled, Err(MidgeError::WriteStall(_))),
            "{stalled:?}"
        );
        retried.expect("commit once the reader is gone");
    }

    #[test]
    fn should_keep_foreground_responsive_while_sst_build_is_blocked() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::flush_worker::before_build", "pause").expect("configure build pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_small_memtable_engine(&temp_dir);
        let cf = engine
            .create_column_family("background-build")
            .expect("create column family");
        seed_visible_values(&engine, cf.id());
        let old_snapshot = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin pre-rotation snapshot");

        // Act
        rotate_with_mixed_operations(&engine, cf.id());
        let blocked = wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_inflight == 1 && metrics.immutable_memtables >= 1
        });
        assert_visibility_while_flush_is_blocked(&engine, cf.id(), &old_snapshot);
        assert_followup_sync_commit_completes(&engine, cf.id());

        fail::remove("midge::flush_worker::before_build");
        drop(old_snapshot);
        engine.flush_cf(&cf).expect("flush after releasing build");
        scenario.teardown();

        // Assert
        let finished = engine
            .metrics()
            .get_runtime_metrics()
            .expect("finished metrics");
        assert_eq!(blocked.flush_build_count, 0);
        assert!(finished.flush_build_count >= 1);
        assert!(finished.flush_publish_count >= 1);
        assert_eq!(finished.flush_inflight, 0);
    }

    #[test]
    fn should_keep_foreground_responsive_while_publication_is_blocked() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::flush_worker::before_publication", "pause")
            .expect("configure publication pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_small_memtable_engine(&temp_dir);
        let cf = engine
            .create_column_family("background-publish")
            .expect("create column family");
        seed_visible_values(&engine, cf.id());
        let old_snapshot = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin pre-rotation snapshot");

        // Act
        rotate_with_mixed_operations(&engine, cf.id());
        let blocked = wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_build_count >= 1
                && metrics.flush_publish_count == 0
                && metrics.flush_inflight == 1
        });
        assert_visibility_while_flush_is_blocked(&engine, cf.id(), &old_snapshot);
        assert_followup_sync_commit_completes(&engine, cf.id());

        fail::remove("midge::flush_worker::before_publication");
        drop(old_snapshot);
        engine
            .flush_cf(&cf)
            .expect("flush after releasing publication");
        scenario.teardown();

        // Assert
        let finished = engine
            .metrics()
            .get_runtime_metrics()
            .expect("finished metrics");
        assert_eq!(blocked.flush_publish_count, 0);
        assert!(finished.flush_publish_count >= 1);
        assert_eq!(finished.flush_inflight, 0);
    }

    #[test]
    fn should_preserve_followup_mutations_after_concurrent_flush_when_reopening() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::flush_worker::before_build", "pause").expect("configure build pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let options = OpenOptions::local(temp_dir.path())
            .with_memtable_size_limit(512 * 1024)
            .with_memtable_flush_threshold(128 * 1024)
            .background_compaction(false)
            .build()
            .expect("build options");
        let engine = Arc::new(Engine::open(options.clone()).expect("open engine"));
        let cf = engine
            .create_column_family("concurrent-followup")
            .expect("create column family");
        commit_sync_put(&engine, cf.id(), b"overwrite", b"old".to_vec());
        commit_sync_put(&engine, cf.id(), b"deleted", b"old".to_vec());
        commit_sync_put(&engine, cf.id(), b"rotation", vec![0xA5; 160 * 1024]);
        wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_inflight == 1 && metrics.immutable_memtables >= 1
        });

        // Act
        commit_sync_put(&engine, cf.id(), b"overwrite", b"new".to_vec());
        let mut delete = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin delete transaction");
        delete.delete(b"deleted".to_vec()).expect("stage delete");
        delete
            .commit(WriteOptions::sync())
            .expect("commit followup delete");
        fail::remove("midge::flush_worker::before_build");
        engine.flush_cf(&cf).expect("flush followup memtable");
        let mut engine = Arc::try_unwrap(engine).ok().expect("unique engine");
        engine
            .shutdown(Duration::from_secs(5))
            .expect("shutdown before reopen");
        scenario.teardown();
        let reopened = Engine::open(options).expect("reopen engine");
        let reopened_cf = reopened
            .get_column_family("concurrent-followup")
            .expect("reopen column family");
        let read = reopened
            .begin_tx(reopened_cf.id(), TransactionMode::ReadOnly)
            .expect("begin recovery read");

        // Assert
        assert_eq!(
            read.get(b"overwrite").expect("read overwrite"),
            Some(Bytes::from_static(b"new"))
        );
        assert_eq!(read.get(b"deleted").expect("read delete"), None);
    }

    #[test]
    fn should_retry_retained_immutable_after_flush_worker_panics() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_small_memtable_engine(&temp_dir);
        let cf = engine
            .create_column_family("worker-panic")
            .expect("create column family");
        fail::cfg("midge::flush_worker::before_build", "panic").expect("configure build panic");

        // Act
        commit_sync_put(&engine, cf.id(), b"panic-value", vec![0x5A; 160 * 1024]);
        let failed = wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_failures_total >= 1
        });
        fail::remove("midge::flush_worker::before_build");
        engine
            .flush_cf(&cf)
            .expect("retry retained immutable after panic");
        scenario.teardown();

        // Assert
        assert!(failed.immutable_memtables >= 1);
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        assert!(metrics.flush_failures_total >= 1);
        assert!(metrics.flush_retries_total >= 1);
        assert_eq!(metrics.immutable_memtables, 0);
        assert_eq!(metrics.flush_inflight, 0);
    }

    #[test]
    fn should_retain_writer_lease_until_blocked_flush_worker_exits() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::flush_worker::before_publication", "pause")
            .expect("configure publication pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let options = OpenOptions::local(temp_dir.path())
            .with_memtable_size_limit(512 * 1024)
            .with_memtable_flush_threshold(128 * 1024)
            .background_compaction(false)
            .build()
            .expect("build options");
        let mut engine = Engine::open(options.clone()).expect("open engine");
        let cf = engine
            .create_column_family("shutdown-fence")
            .expect("create column family");
        commit_sync_put(&engine, cf.id(), b"blocked", vec![0x7A; 160 * 1024]);
        wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_build_count >= 1 && metrics.flush_inflight == 1
        });

        // Act
        let first_shutdown = engine.shutdown(Duration::from_millis(25));
        let contending_open = Engine::open(options.clone());
        fail::remove("midge::flush_worker::before_publication");
        let second_shutdown = engine.shutdown(Duration::from_secs(2));
        scenario.teardown();

        // Assert
        assert!(matches!(first_shutdown, Err(MidgeError::Timeout(_))));
        assert!(matches!(contending_open, Err(MidgeError::LeaseHeld(_))));
        second_shutdown.expect("cleanup reaper should finish after publication resumes");
        let mut reopened =
            Engine::open(options).expect("lease should be acquirable after worker exit");
        reopened
            .shutdown(Duration::from_secs(2))
            .expect("shutdown reopened engine");
    }

    #[test]
    fn should_defer_drop_until_flush_pipeline_completes_given_immutable_flush_inflight() {
        // Arrange
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::flush_worker::before_build", "pause").expect("configure build pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_small_memtable_engine(&temp_dir);
        let cf = engine
            .create_column_family("drop-after-flush")
            .expect("create column family");
        commit_sync_put(&engine, cf.id(), b"drop-key", b"drop-value".to_vec());

        let (flush_tx, flush_rx) = mpsc::sync_channel(1);
        let flush_engine = Arc::clone(&engine);
        let flush_cf = cf.clone();
        let flush_thread = std::thread::spawn(move || {
            flush_tx
                .send(flush_engine.flush_cf(&flush_cf))
                .expect("send flush result");
        });
        wait_for_metrics(&engine, Duration::from_secs(2), |metrics| {
            metrics.flush_inflight == 1 && metrics.immutable_memtables == 1
        });

        // Act
        let (drop_tx, drop_rx) = mpsc::sync_channel(1);
        let drop_engine = Arc::clone(&engine);
        let cf_id = cf.id();
        let drop_thread = std::thread::spawn(move || {
            drop_tx
                .send(drop_engine.drop_column_family(cf_id))
                .expect("send drop result");
        });
        assert!(
            drop_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "target column-family deletion must wait for its active flush"
        );
        fail::remove("midge::flush_worker::before_build");
        flush_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("flush barrier should resolve")
            .expect("flush should succeed");
        drop_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("drop should resolve after flush")
            .expect("drop should succeed");
        flush_thread.join().expect("join flush thread");
        drop_thread.join().expect("join drop thread");
        scenario.teardown();

        // Assert
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        assert_eq!(metrics.flush_inflight, 0);
        assert_eq!(metrics.immutable_memtables, 0);
        let staging_dir = temp_dir.path().join("sst/.flush-staging");
        assert!(
            !staging_dir.exists()
                || std::fs::read_dir(staging_dir)
                    .expect("read staging directory")
                    .next()
                    .is_none(),
            "completed flush/drop must not leak staging files"
        );
    }
}

mod shutdown_orchestration {
    use cntryl_midge::__internal::simulation::SimulatedClock;
    use cntryl_midge::{
        CloudWritePolicy, Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    const BLOCKED_UPLOAD_FAILPOINT: &str = "midge::cloud::before_wal_upload";
    const CLOUD_DRAIN_TIMEOUT_FAILPOINT: &str = "midge::shutdown::after_cloud_upload_drain_timeout";
    static SHUTDOWN_TEST_LOCK: Mutex<()> = Mutex::new(());

    struct UploadRelease {
        gate: Arc<(Mutex<bool>, Condvar)>,
    }

    impl UploadRelease {
        fn release(&self) {
            let (released, changed) = &*self.gate;
            *released
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            changed.notify_all();
        }
    }

    impl Drop for UploadRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    fn observe_cloud_drain_timeout() -> std::sync::mpsc::Receiver<()> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        fail::cfg_callback(CLOUD_DRAIN_TIMEOUT_FAILPOINT, move || {
            let _ = sender.try_send(());
        })
        .expect("observe runtime cloud drain deadline");
        receiver
    }

    #[test]
    fn should_release_the_private_cache_when_a_timed_out_cloud_shutdown_completes() {
        // Arrange
        let _test_guard = SHUTDOWN_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = tempfile::TempDir::new().expect("create cloud shutdown directory");
        let db_path = temp_dir.path().join("db");
        let lease_loss_calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let drain_timed_out_rx = observe_cloud_drain_timeout();
        let release_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let callback_gate = Arc::clone(&release_gate);
        fail::cfg_callback(BLOCKED_UPLOAD_FAILPOINT, move || {
            let _ = entered_tx.try_send(());
            let (released, changed) = &*callback_gate;
            let mut released = released
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while !*released {
                released = changed
                    .wait(released)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        })
        .expect("configure blocked WAL upload boundary");
        let mut engine = Engine::open(cloud_options(&db_path, Arc::clone(&lease_loss_calls)))
            .expect("open cloud engine");
        let release = UploadRelease { gate: release_gate };
        let default_cf = engine
            .get_column_family("default")
            .expect("default column family");
        let mut transaction = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin cloud transaction");
        transaction
            .put(b"shutdown-key".to_vec(), b"shutdown-value".to_vec(), None)
            .expect("stage cloud write");
        transaction
            .commit(WriteOptions::cloud_async())
            .expect("commit CloudAsync write");
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("upload worker must reach deterministic blocked boundary");
        let wal_before_shutdown = local_wal_files(&db_path);
        assert!(
            !wal_before_shutdown.is_empty(),
            "CloudAsync write must have a sealed local WAL before upload"
        );

        // Act: the caller's budget expires while the event loop keeps ownership of
        // the blocked worker and lease. No lease-loss notification is appropriate
        // for an orderly, caller-bounded shutdown.
        let shutdown_started = Instant::now();
        let first_shutdown = engine.shutdown(Duration::from_millis(50));
        let shutdown_elapsed = shutdown_started.elapsed();
        let wal_after_timeout = local_wal_files(&db_path);
        drain_timed_out_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("runtime cloud drain reached its deadline");
        let cleanup_while_upload_blocked = engine.shutdown(Duration::from_millis(500));
        let competing = Engine::open(reopen_options(&db_path, Arc::clone(&lease_loss_calls)));

        // Assert
        assert!(matches!(first_shutdown, Err(MidgeError::Timeout(_))));
        assert!(
            shutdown_elapsed < Duration::from_millis(500),
            "shutdown exceeded its caller budget by too much: {shutdown_elapsed:?}"
        );
        assert!(
            wal_before_shutdown.is_subset(&wal_after_timeout),
            "timed-out shutdown removed local WAL needed for recovery: before={wal_before_shutdown:?}, after={wal_after_timeout:?}"
        );
        assert!(
            matches!(&cleanup_while_upload_blocked, Err(MidgeError::Timeout(message)) if message.contains("fencing cleanup")),
            "lease cleanup completed while the WAL upload was still blocked: {cleanup_while_upload_blocked:?}"
        );
        assert!(
            matches!(competing, Err(MidgeError::LeaseHeld(_))),
            "competing open must remain fenced after drain timeout: {:?}",
            competing.as_ref().err()
        );
        assert_eq!(lease_loss_calls.load(Ordering::SeqCst), 0);

        // Act: release the real upload worker. The retained cleanup reaper
        // must preserve that eventual durability result after the Engine
        // caller has already timed out.
        release.release();
        let terminal_shutdown = engine.shutdown(Duration::from_secs(5));
        let replayed_shutdown = engine.shutdown(Duration::from_millis(50));

        // Assert: every later caller observes the runtime's terminal error rather
        // than a synthetic cleanup success.
        let terminal_message = match terminal_shutdown {
            Err(MidgeError::OutcomeUnknown(message)) => message,
            other => panic!("expected terminal cloud-drain error, got {other:?}"),
        };
        assert!(terminal_message.contains("private WAL drain"));
        assert!(matches!(
            replayed_shutdown,
            Err(MidgeError::OutcomeUnknown(message)) if message == terminal_message
        ));
        fail::remove(BLOCKED_UPLOAD_FAILPOINT);
        fail::remove(CLOUD_DRAIN_TIMEOUT_FAILPOINT);
        scenario.teardown();

        assert_released_shutdown_recovers_acknowledged_value(&db_path, &lease_loss_calls);
    }

    fn assert_released_shutdown_recovers_acknowledged_value(
        db_path: &Path,
        lease_loss_calls: &Arc<AtomicUsize>,
    ) {
        let mut reopened = Engine::open(reopen_options(db_path, Arc::clone(lease_loss_calls)))
            .expect("reopen only after blocked runtime has exited");
        let default_cf = reopened
            .get_column_family("default")
            .expect("reopened default column family");
        let read = reopened
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin recovery read");

        // Assert
        assert_eq!(
            read.get(b"shutdown-key").expect("read recovered value"),
            Some(bytes::Bytes::from_static(b"shutdown-value"))
        );
        drop(read);
        assert_eq!(lease_loss_calls.load(Ordering::SeqCst), 0);
        reopened
            .shutdown(Duration::from_secs(5))
            .expect("shutdown reopened engine");
    }

    #[test]
    fn should_retain_primary_lease_when_engine_drops_with_blocked_wal_upload() {
        // Arrange
        let _test_guard = SHUTDOWN_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = tempfile::TempDir::new().expect("create cloud drop directory");
        let db_path = temp_dir.path().join("db");
        let lease_loss_calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let drain_timed_out_rx = observe_cloud_drain_timeout();
        let release_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let callback_gate = Arc::clone(&release_gate);
        fail::cfg_callback(BLOCKED_UPLOAD_FAILPOINT, move || {
            let _ = entered_tx.try_send(());
            let (released, changed) = &*callback_gate;
            let mut released = released
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while !*released {
                released = changed
                    .wait(released)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        })
        .expect("configure blocked WAL upload boundary");
        let engine = Engine::open(cloud_options(&db_path, Arc::clone(&lease_loss_calls)))
            .expect("open cloud engine");
        let release = UploadRelease { gate: release_gate };
        let default_cf = engine
            .get_column_family("default")
            .expect("default column family");
        let leaked = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin live transaction that outlives the engine");
        let mut transaction = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin cloud transaction");
        transaction
            .put(b"drop-key".to_vec(), b"drop-value".to_vec(), None)
            .expect("stage cloud write");
        transaction
            .commit(WriteOptions::cloud_async())
            .expect("commit CloudAsync write");
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("upload worker must reach deterministic blocked boundary");

        // Act: dropping the Engine hands cleanup to its detached reaper.
        drop(engine);
        drain_timed_out_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("runtime cloud drain reached its deadline");
        assert!(matches!(
            leaked.get(b"drop-key"),
            Err(MidgeError::Fenced(_))
        ));
        let blocked_until = Instant::now() + Duration::from_millis(500);
        loop {
            let competing = Engine::open(reopen_options(&db_path, Arc::clone(&lease_loss_calls)));
            assert!(
                matches!(competing, Err(MidgeError::LeaseHeld(_))),
                "drop reaper released the lease before WAL upload exit: {:?}",
                competing.as_ref().err()
            );
            if Instant::now() >= blocked_until {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        // Assert: the uploader can finish, then a successor can recover the write.
        release.release();
        let reopen_deadline = Instant::now() + Duration::from_secs(5);
        let mut reopened = loop {
            match Engine::open(reopen_options(&db_path, Arc::clone(&lease_loss_calls))) {
                Ok(reopened) => break reopened,
                Err(MidgeError::LeaseHeld(_)) if Instant::now() < reopen_deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("could not reopen after upload worker exit: {error:?}"),
            }
        };
        fail::remove(BLOCKED_UPLOAD_FAILPOINT);
        fail::remove(CLOUD_DRAIN_TIMEOUT_FAILPOINT);
        scenario.teardown();
        let default_cf = reopened
            .get_column_family("default")
            .expect("reopened default column family");
        let read = reopened
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin recovery read");
        assert_eq!(
            read.get(b"drop-key").expect("read recovered value"),
            Some(bytes::Bytes::from_static(b"drop-value"))
        );
        drop(read);
        assert_eq!(lease_loss_calls.load(Ordering::SeqCst), 0);
        drop(leaked);
        reopened
            .shutdown(Duration::from_secs(5))
            .expect("shutdown reopened engine");
    }

    fn cloud_options(
        db_path: &Path,
        lease_loss_calls: Arc<AtomicUsize>,
    ) -> cntryl_midge::OpenOptions {
        cloud_options_with_drain_timeout(
            db_path,
            lease_loss_calls,
            Duration::from_millis(100),
            SimulatedClock::new(),
        )
    }

    fn reopen_options(
        db_path: &Path,
        lease_loss_calls: Arc<AtomicUsize>,
    ) -> cntryl_midge::OpenOptions {
        // The previous owner's final publication has an unknown outcome.
        // A standby past the grant's expiry must still respect the private
        // cache lock until the last accepted worker actually exits.
        let clock = SimulatedClock::new();
        clock.advance(Duration::from_mins(5));
        cloud_options_with_drain_timeout(db_path, lease_loss_calls, Duration::from_secs(5), clock)
    }

    fn cloud_options_with_drain_timeout(
        db_path: &Path,
        lease_loss_calls: Arc<AtomicUsize>,
        shutdown_cloud_drain_timeout: Duration,
        clock: SimulatedClock,
    ) -> cntryl_midge::OpenOptions {
        OpenOptions::cloud_simulated(db_path, "shutdown-bucket", "shutdown/")
            .lease_clock_for_testing(Arc::new(clock))
            .drop_transaction_wait_timeout(Duration::from_millis(20))
            .background_compaction(false)
            .cloud_write_policy(CloudWritePolicy {
                eventual_flush_segment_gap: 128,
                wal_seal_min_segment_bytes: usize::MAX,
                wal_seal_max_flush_delay: Duration::from_mins(1),
                wal_seal_max_pending_writes: 1,
                ..CloudWritePolicy::default()
            })
            .shutdown_cloud_drain_timeout_for_testing(shutdown_cloud_drain_timeout)
            .on_lease_loss(move || {
                lease_loss_calls.fetch_add(1, Ordering::SeqCst);
            })
            .build()
            .expect("build cloud shutdown options")
    }

    fn local_wal_files(db_path: &Path) -> BTreeSet<(std::path::PathBuf, Vec<u8>)> {
        crate::common::sealed_wal_segment_files(db_path)
            .into_iter()
            .map(|path| {
                let bytes = std::fs::read(&path).expect("read the sealed private WAL");
                (path, bytes)
            })
            .collect()
    }
}

mod compaction_snapshot_publication {
    //! Compaction snapshot publication ordering regressions.

    use bytes::Bytes;
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    };
    use std::time::Duration;

    struct PublicationPauseRelease {
        gate: Arc<(Mutex<bool>, Condvar)>,
    }

    impl PublicationPauseRelease {
        fn release(&self) {
            let (released, changed) = &*self.gate;
            *released
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            changed.notify_all();
        }
    }

    impl Drop for PublicationPauseRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[test]
    fn should_publish_replacement_snapshot_before_obsolete_sst_deletion() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine");
        let cf = engine
            .get_column_family("default")
            .expect("default column family");

        for batch in 0..4 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write transaction");
            for index in 0..25 {
                let key = format!("snapshot_key_{batch}_{index:04}");
                tx.put(
                    key.into_bytes(),
                    format!("value_{batch}").into_bytes(),
                    None,
                )
                .expect("put compaction seed");
            }
            tx.put(b"snapshot-overlap".to_vec(), b"anchor".to_vec(), None)
                .expect("force a physical rewrite of the overlapping inputs");
            tx.commit(WriteOptions::buffered()).expect("commit batch");
            engine.flush_cf(&cf).expect("flush L0 generation");
        }

        let scenario = fail::FailScenario::setup();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let release_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let callback_gate = Arc::clone(&release_gate);
        let paused_once = Arc::new(AtomicBool::new(false));
        let callback_paused_once = Arc::clone(&paused_once);
        fail::cfg_callback("midge::compaction::after_input_sst_gc", move || {
            if !callback_paused_once.swap(true, Ordering::AcqRel) {
                entered_tx.send(()).expect("signal actual input GC");
                let (released, changed) = &*callback_gate;
                let released = released
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (released, waited) = changed
                    .wait_timeout_while(released, Duration::from_secs(30), |released| !*released)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                assert!(
                    *released && !waited.timed_out(),
                    "post-GC reader must release the held publisher"
                );
            }
        })
        .expect("configure post-GC pause");

        // Act
        let read_results = std::thread::scope(|scope| {
            let release = PublicationPauseRelease {
                gate: Arc::clone(&release_gate),
            };
            let compaction = scope.spawn(|| engine.compact_all());
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("compaction reached actual GC boundary");

            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin read transaction while compaction is paused");
            let reads = (0..4)
                .map(|batch| {
                    let key = format!("snapshot_key_{batch}_0000");
                    (batch, tx.get(key.as_bytes()))
                })
                .collect::<Vec<_>>();

            release.release();
            compaction
                .join()
                .expect("join compaction thread")
                .expect("complete compaction");
            reads
        });

        fail::remove("midge::compaction::after_input_sst_gc");
        scenario.teardown();

        // Assert
        for (batch, result) in read_results {
            assert_eq!(
                result.expect("read while obsolete SSTs are being collected"),
                Some(Bytes::from(format!("value_{batch}"))),
                "replacement snapshot must serve batch {batch} before old inputs disappear"
            );
        }
    }

    #[test]
    fn should_serve_runtime_metrics_while_compaction_output_publication_is_paused() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine");
        let cf = engine
            .get_column_family("default")
            .expect("default column family");
        for batch in 0..4 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write transaction");
            for index in 0..25 {
                tx.put(
                    format!("publication_key_{batch}_{index:04}").into_bytes(),
                    format!("value_{batch}").into_bytes(),
                    None,
                )
                .expect("seed compaction input");
            }
            tx.commit(WriteOptions::buffered()).expect("commit batch");
            engine.flush_cf(&cf).expect("flush L0 generation");
        }

        let scenario = fail::FailScenario::setup();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let release_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let callback_gate = Arc::clone(&release_gate);
        let paused_once = Arc::new(AtomicBool::new(false));
        let callback_paused_once = Arc::clone(&paused_once);
        fail::cfg_callback(
            "slice7::after_compaction_output_durable_before_manifest_publish",
            move || {
                if callback_paused_once.swap(true, Ordering::AcqRel) {
                    return;
                }
                let _ = entered_tx.try_send(());
                let (released, changed) = &*callback_gate;
                let mut released = released
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while !*released {
                    released = changed
                        .wait(released)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            },
        )
        .expect("configure compaction publication pause");

        // Act
        let (metrics, compaction_result) = std::thread::scope(|scope| {
            // This guard must live inside the scope: if an assertion below
            // unwinds, it releases the worker before scope joins its thread.
            let release = PublicationPauseRelease {
                gate: Arc::clone(&release_gate),
            };
            let compaction = scope.spawn(|| engine.compact_all());
            entered_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("compaction publisher must reach its paused boundary");
            let metrics = engine
                .metrics()
                .get_runtime_metrics_with_timeout(Duration::from_millis(200));
            release.release();
            let compaction_result = compaction.join().expect("join compaction thread");
            (metrics, compaction_result)
        });

        fail::remove("slice7::after_compaction_output_durable_before_manifest_publish");
        scenario.teardown();

        // Assert
        metrics.expect("runtime metrics must remain responsive during publication");
        compaction_result.expect("compaction completes after publication resumes");
    }
}

mod transaction_crash_boundaries {
    use bytes::Bytes;
    use cntryl_midge::{
        ConflictPolicy, Engine, EngineHealth, OpenOptions, TransactionMode, WriteOptions,
    };
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, Barrier};
    use tempfile::TempDir;

    use crate::common::crash;

    const CHILD_TEST_NAME: &str = "transaction_crash_boundaries::should_abort_in_child_process_when_txn_crash_scenario_requested";
    const ENV_SCENARIO: &str = "MIDGE_TXN_CRASH_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_TXN_CRASH_DB_PATH";

    #[derive(Clone, Copy)]
    struct ExpectedRecord {
        key: &'static [u8],
        value: &'static [u8],
    }

    const PRE_COMMIT_RECORDS: &[ExpectedRecord] = &[
        ExpectedRecord {
            key: b"txn-pre-commit-a",
            value: b"value-a",
        },
        ExpectedRecord {
            key: b"txn-pre-commit-b",
            value: b"value-b",
        },
        ExpectedRecord {
            key: b"txn-pre-commit-c",
            value: b"value-c",
        },
    ];

    const POST_SYNC_RECORDS: &[ExpectedRecord] = &[
        ExpectedRecord {
            key: b"txn-post-sync-a",
            value: b"value-a",
        },
        ExpectedRecord {
            key: b"txn-post-sync-b",
            value: b"value-b",
        },
        ExpectedRecord {
            key: b"txn-post-sync-c",
            value: b"value-c",
        },
    ];

    const POST_ACK_RECORDS: &[ExpectedRecord] = &[
        ExpectedRecord {
            key: b"txn-post-ack-a",
            value: b"value-a",
        },
        ExpectedRecord {
            key: b"txn-post-ack-b",
            value: b"value-b",
        },
        ExpectedRecord {
            key: b"txn-post-ack-c",
            value: b"value-c",
        },
    ];

    const GROUP_POST_ACK_RECORDS: &[ExpectedRecord] = &[
        ExpectedRecord {
            key: b"group-post-ack-a",
            value: b"value-a",
        },
        ExpectedRecord {
            key: b"group-post-ack-b",
            value: b"value-b",
        },
        ExpectedRecord {
            key: b"group-post-ack-c",
            value: b"value-c",
        },
        ExpectedRecord {
            key: b"group-post-ack-d",
            value: b"value-d",
        },
    ];

    const STRICT_CONFLICT_FIRST_COMMIT_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"txn-strict-conflict-key",
        value: b"first-commit",
    };

    const STRICT_CONFLICT_SECOND_COMMIT_VALUE: &[u8] = b"second-commit";

    const ASSERTION_ONLY_SYNC_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"assertion-only-sync-buffered",
        value: b"buffered-before-assertion-sync",
    };

    const EMPTY_SYNC_BUFFERED_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"empty-sync-then-buffered",
        value: b"buffered-after-empty-sync",
    };

    const WRITER_LOSS_ACCEPTED_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"writer-loss-accepted",
        value: b"durable-before-rotation",
    };

    const WRITER_LOSS_REJECTED_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"writer-loss-rejected",
        value: b"must-not-survive",
    };

    const ASSERTION_GUARDED_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"assertion-guarded-commit",
        value: b"guarded-value",
    };

    const ASSERTION_GUARDED_SPILLED_KEYS: &[&[u8]] = &[
        b"assertion-guarded-spilled-a",
        b"assertion-guarded-spilled-b",
        b"assertion-guarded-spilled-c",
        b"assertion-guarded-spilled-d",
    ];
    const ASSERTION_GUARDED_SPILL_VALUE_BYTES: usize = 8 * 1024;
    const ASSERTION_GUARDED_SPILL_POOL_BYTES: usize = 8 * 1024;

    const ASSERTION_CONCURRENT_RECORD: ExpectedRecord = ExpectedRecord {
        key: b"assertion-concurrent-key",
        value: b"concurrent-value",
    };

    #[test]
    fn should_abort_in_child_process_when_txn_crash_scenario_requested() {
        // Arrange
        let Some(scenario) = std::env::var_os(ENV_SCENARIO) else {
            return;
        };

        let db_path = PathBuf::from(std::env::var_os(ENV_DB_PATH).expect("db path env"));

        // Act
        match scenario.to_string_lossy().as_ref() {
            "after_ops_before_commit" => child_abort_after_ops_before_commit(&db_path),
            "after_sync_before_ack" => child_abort_after_sync_before_ack(&db_path),
            "after_commit_ack" => child_abort_after_commit_ack(&db_path),
            "group_after_commit_ack" => child_abort_group_after_commit_ack(&db_path),
            "after_strict_conflict_abort" => child_abort_after_strict_conflict_abort(&db_path),
            "after_assertion_only_sync_ack" => child_abort_after_assertion_only_sync_ack(&db_path),
            "after_empty_sync_buffered_batch" => {
                child_abort_after_empty_sync_buffered_batch(&db_path);
            }
            "after_rotation_writer_reopen_failure" => {
                child_abort_after_rotation_writer_reopen_failure(&db_path);
            }
            "after_rotation_writer_install_before_commit" => {
                child_abort_after_rotation_writer_install_before_commit(&db_path);
            }
            "assertion_guarded_after_sync_before_ack" => {
                child_abort_assertion_guarded_after_sync_before_ack(&db_path);
            }
            "assertion_guarded_spilled_after_sync_before_ack" => {
                child_abort_assertion_guarded_spilled_after_sync_before_ack(&db_path);
            }
            "after_assertion_conflict_abort" => {
                child_abort_after_assertion_conflict_abort(&db_path);
            }
            other => panic!("unknown txn crash scenario: {other}"),
        }

        // Assert
        panic!("child scenario returned without abort");
    }

    #[test]
    fn should_drop_sync_transaction_when_crashing_after_ops_append_before_commit_marker() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_ops_before_commit", db_path);
        expire_crashed_process_lease(db_path);

        let engine = open_local_engine(db_path);

        // Assert
        assert_records_absent(&engine, PRE_COMMIT_RECORDS);
    }

    #[test]
    fn should_recover_sync_transaction_when_crashing_after_sync_before_ack() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_sync_before_ack", db_path);
        expire_crashed_process_lease(db_path);

        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, POST_SYNC_RECORDS);
    }

    #[test]
    fn should_recover_sync_transaction_when_process_aborts_after_commit_ack() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_commit_ack", db_path);
        expire_crashed_process_lease(db_path);

        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, POST_ACK_RECORDS);
    }

    #[test]
    fn should_recover_every_acknowledged_concurrent_sync_commit_after_process_abort() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("group_after_commit_ack", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, GROUP_POST_ACK_RECORDS);
    }

    #[test]
    fn should_preserve_first_commit_when_process_aborts_after_strict_conflict_abort() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_strict_conflict_abort", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        let default_cf = default_cf(&engine);
        let tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(STRICT_CONFLICT_FIRST_COMMIT_RECORD.key)
                .expect("get strict conflict key"),
            Some(Bytes::from_static(
                STRICT_CONFLICT_FIRST_COMMIT_RECORD.value
            )),
            "first strict commit must remain visible after crash"
        );
    }

    #[test]
    fn should_recover_buffered_write_when_process_aborts_after_assertion_only_sync_commit() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_assertion_only_sync_ack", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[ASSERTION_ONLY_SYNC_RECORD]);
    }

    #[test]
    fn should_recover_buffered_write_when_process_aborts_after_empty_sync_barrier() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_empty_sync_buffered_batch", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[EMPTY_SYNC_BUFFERED_RECORD]);
    }

    #[test]
    fn should_recover_only_accepted_write_when_rotation_loses_replacement_writer() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_rotation_writer_reopen_failure", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[WRITER_LOSS_ACCEPTED_RECORD]);
        assert_records_absent(&engine, &[WRITER_LOSS_REJECTED_RECORD]);
    }

    #[test]
    fn should_recover_only_accepted_write_when_rotation_stops_after_writer_installation() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_rotation_writer_install_before_commit", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[WRITER_LOSS_ACCEPTED_RECORD]);
        assert_records_absent(&engine, &[WRITER_LOSS_REJECTED_RECORD]);
    }

    #[test]
    fn should_recover_assertion_guarded_transaction_when_crashing_after_sync_before_ack() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("assertion_guarded_after_sync_before_ack", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[ASSERTION_GUARDED_RECORD]);
    }

    #[test]
    fn should_recover_assertion_guarded_spilled_transaction_when_crashing_after_sync_before_ack() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("assertion_guarded_spilled_after_sync_before_ack", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_assertion_guarded_spilled_records_visible(&engine);
    }

    #[test]
    fn should_recover_concurrent_commit_when_process_aborts_after_assertion_rejection() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        run_child_expect_abort("after_assertion_conflict_abort", db_path);
        expire_crashed_process_lease(db_path);
        let engine = open_local_engine(db_path);

        // Assert
        assert_records_visible(&engine, &[ASSERTION_CONCURRENT_RECORD]);
    }

    fn child_abort_after_ops_before_commit(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::wal::txn_after_ops_append_before_commit",
            "after_ops_before_commit",
        );
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        commit_fixed_sync_transaction(&engine, &default_cf, PRE_COMMIT_RECORDS);
    }

    fn child_abort_after_sync_before_ack(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::wal::txn_after_sync_before_ack",
            "after_sync_before_ack",
        );
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        commit_fixed_sync_transaction(&engine, &default_cf, POST_SYNC_RECORDS);
    }

    fn child_abort_after_commit_ack(db_path: &Path) {
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        commit_fixed_sync_transaction(&engine, &default_cf, POST_ACK_RECORDS);
        crash::abort_at_trigger("after_commit_ack", "manual::after_commit_ack");
    }

    fn child_abort_after_assertion_only_sync_ack(db_path: &Path) {
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let mut buffered = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin buffered transaction");
        buffered
            .put(
                ASSERTION_ONLY_SYNC_RECORD.key.to_vec(),
                ASSERTION_ONLY_SYNC_RECORD.value.to_vec(),
                None,
            )
            .expect("stage buffered value");
        buffered
            .commit(WriteOptions::buffered())
            .expect("commit buffered value");
        let mut asserting = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin assertion-only transaction");
        asserting
            .assert_value(
                ASSERTION_ONLY_SYNC_RECORD.key.to_vec(),
                Some(ASSERTION_ONLY_SYNC_RECORD.value.to_vec()),
            )
            .expect("register buffered value assertion");
        asserting
            .commit(WriteOptions::sync())
            .expect("establish assertion-only sync barrier");
        crash::abort_at_trigger(
            "after_assertion_only_sync_ack",
            "manual::after_assertion_only_sync_ack",
        );
    }

    fn child_abort_after_empty_sync_buffered_batch(db_path: &Path) {
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let before = engine
            .metrics()
            .get_runtime_metrics()
            .expect("read baseline runtime metrics");
        let empty = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin empty write transaction");
        empty
            .commit(WriteOptions::sync())
            .expect("commit empty transaction synchronously");
        let mut buffered = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin buffered transaction");
        buffered
            .put(
                EMPTY_SYNC_BUFFERED_RECORD.key.to_vec(),
                EMPTY_SYNC_BUFFERED_RECORD.value.to_vec(),
                None,
            )
            .expect("stage buffered value");
        buffered
            .commit(WriteOptions::buffered())
            .expect("commit buffered value");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("read buffered durability metrics");
            if metrics.current_sequence > 0
                && metrics.wal_local_durable_seq == metrics.current_sequence
            {
                assert_eq!(metrics.wal_last_synced_seq, metrics.current_sequence);
                assert_eq!(metrics.health, EngineHealth::Healthy);
                assert_eq!(
                    metrics
                        .durability_waiters_fanned_out_total
                        .saturating_sub(before.durability_waiters_fanned_out_total),
                    1,
                    "buffered generation waiter must complete exactly once before abort"
                );
                assert_eq!(
                    metrics
                        .late_runtime_responses_total
                        .saturating_sub(before.late_runtime_responses_total),
                    0,
                    "buffered generation bookkeeping must remain healthy before abort"
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for buffered generation durability: {metrics:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        crash::abort_at_trigger(
            "after_empty_sync_buffered_batch",
            "manual::after_empty_sync_buffered_batch",
        );
    }

    fn child_abort_after_rotation_writer_reopen_failure(db_path: &Path) {
        child_abort_after_rotation_transition_failure(
            db_path,
            "midge::wal::before_replacement_writer",
            "after_rotation_writer_reopen_failure",
        );
    }

    fn child_abort_after_rotation_writer_install_before_commit(db_path: &Path) {
        child_abort_after_rotation_transition_failure(
            db_path,
            "midge::wal::after_replacement_writer",
            "after_rotation_writer_install_before_commit",
        );
    }

    fn child_abort_after_rotation_transition_failure(
        db_path: &Path,
        failpoint: &str,
        trigger: &str,
    ) {
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        commit_fixed_sync_transaction(&engine, &default_cf, &[WRITER_LOSS_ACCEPTED_RECORD]);
        let sequence_before_failure = engine
            .metrics()
            .get_runtime_metrics()
            .expect("read pre-rotation metrics")
            .current_sequence;
        let scenario = fail::FailScenario::setup();
        fail::cfg(failpoint, "return").expect("configure replacement writer transition failure");

        // The selected WAL is sealed before the frozen table can publish.
        let result = engine.flush_cf(&default_cf);
        assert!(
            matches!(result, Err(cntryl_midge::MidgeError::RecoveryFailed(_))),
            "{result:?}"
        );
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("read fenced runtime metrics")
                .health,
            EngineHealth::Degraded
        );
        fail::remove(failpoint);
        scenario.teardown();

        let mut rejected = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin rejected transaction");
        rejected
            .put(
                WRITER_LOSS_REJECTED_RECORD.key.to_vec(),
                WRITER_LOSS_REJECTED_RECORD.value.to_vec(),
                None,
            )
            .expect("stage rejected value");
        assert!(matches!(
            rejected.commit(WriteOptions::buffered()),
            Err(cntryl_midge::MidgeError::RecoveryFailed(_))
        ));
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("read post-rejection metrics")
                .current_sequence,
            sequence_before_failure,
            "fenced write must be rejected before sequence allocation"
        );
        let read = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
            .expect("begin child verification read");
        assert_eq!(
            read.get(WRITER_LOSS_REJECTED_RECORD.key)
                .expect("read rejected key"),
            None,
            "fenced write must not mutate the live memtable"
        );
        drop(read);

        crash::abort_at_trigger(trigger, "manual::after_rotation_transition_failure");
    }

    fn child_abort_assertion_guarded_after_sync_before_ack(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::wal::txn_after_sync_before_ack",
            "assertion_guarded_after_sync_before_ack",
        );
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let mut guarded = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin assertion-guarded transaction");
        guarded
            .assert_value(ASSERTION_GUARDED_RECORD.key.to_vec(), None)
            .expect("assert guarded key is absent");
        guarded
            .put(
                ASSERTION_GUARDED_RECORD.key.to_vec(),
                ASSERTION_GUARDED_RECORD.value.to_vec(),
                None,
            )
            .expect("stage assertion-guarded value");
        guarded
            .commit(WriteOptions::sync())
            .expect("commit assertion-guarded transaction");
    }

    fn child_abort_assertion_guarded_spilled_after_sync_before_ack(db_path: &Path) {
        let engine =
            open_local_engine_with_transaction_pool(db_path, ASSERTION_GUARDED_SPILL_POOL_BYTES);
        let default_cf = default_cf(&engine);
        let mut guarded = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin spilled assertion-guarded transaction");
        guarded
            .assert_value(b"assertion-guarded-spilled-guard".to_vec(), None)
            .expect("assert spilled guard key is absent");
        for (index, key) in ASSERTION_GUARDED_SPILLED_KEYS.iter().enumerate() {
            guarded
                .put(key.to_vec(), assertion_guarded_spill_value(index), None)
                .expect("stage spilled assertion-guarded value");
        }
        assert!(
            transaction_spill_run_count(db_path) > 0,
            "assertion-guarded transaction must spill before commit"
        );
        crash::configure_abort_failpoint(
            "midge::wal::txn_after_sync_before_ack",
            "assertion_guarded_spilled_after_sync_before_ack",
        );
        guarded
            .commit(WriteOptions::sync())
            .expect("commit spilled assertion-guarded transaction");
    }

    fn child_abort_group_after_commit_ack(db_path: &Path) {
        commit_concurrent_sync_transactions(db_path, GROUP_POST_ACK_RECORDS);
        crash::abort_at_trigger("group_after_commit_ack", "manual::group_after_commit_ack");
    }

    fn commit_concurrent_sync_transactions(db_path: &Path, records: &[ExpectedRecord]) {
        let engine = Arc::new(open_local_engine(db_path));
        let default_cf = default_cf(&engine);
        let barrier = Arc::new(Barrier::new(records.len() + 1));
        let mut handles = Vec::with_capacity(records.len());
        for record in records.iter().copied() {
            let engine = Arc::clone(&engine);
            let barrier = Arc::clone(&barrier);
            let cf_id = default_cf.id();
            handles.push(std::thread::spawn(move || {
                let mut tx = engine
                    .begin_tx(cf_id, TransactionMode::ReadWrite)
                    .expect("begin grouped write tx");
                tx.put(record.key.to_vec(), record.value.to_vec(), None)
                    .expect("put grouped record");
                barrier.wait();
                tx.commit(WriteOptions::sync())
                    .expect("commit grouped sync transaction");
            }));
        }
        barrier.wait();
        for handle in handles {
            handle.join().expect("join grouped sync transaction");
        }
    }

    fn child_abort_after_strict_conflict_abort(db_path: &Path) {
        // Arrange
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);

        let mut tx1 = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin tx1");
        let mut tx2 = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin tx2");

        tx1.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
        tx2.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);

        tx1.put(
            STRICT_CONFLICT_FIRST_COMMIT_RECORD.key.to_vec(),
            STRICT_CONFLICT_FIRST_COMMIT_RECORD.value.to_vec(),
            None,
        )
        .expect("tx1 put");
        tx2.put(
            STRICT_CONFLICT_FIRST_COMMIT_RECORD.key.to_vec(),
            STRICT_CONFLICT_SECOND_COMMIT_VALUE.to_vec(),
            None,
        )
        .expect("tx2 put");

        // Act
        tx1.commit(WriteOptions::sync()).expect("commit tx1");
        let conflict = tx2.commit(WriteOptions::sync());

        // Assert
        assert!(
            matches!(conflict, Err(cntryl_midge::MidgeError::WriteConflict(_))),
            "second strict commit must abort with WriteConflict"
        );

        // Crash after the conflict outcome has been observed.
        crash::abort_at_trigger(
            "after_strict_conflict_abort",
            "manual::after_strict_conflict_abort",
        );
    }

    fn child_abort_after_assertion_conflict_abort(db_path: &Path) {
        // Arrange
        let engine = open_local_engine(db_path);
        let default_cf = default_cf(&engine);
        let mut asserting = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin asserting transaction");
        asserting
            .assert_value(ASSERTION_CONCURRENT_RECORD.key.to_vec(), None)
            .expect("assert concurrent key is absent");
        let mut concurrent = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin concurrent transaction");
        concurrent
            .put(
                ASSERTION_CONCURRENT_RECORD.key.to_vec(),
                ASSERTION_CONCURRENT_RECORD.value.to_vec(),
                None,
            )
            .expect("stage concurrent value");

        // Act
        concurrent
            .commit(WriteOptions::sync())
            .expect("commit concurrent value");
        let conflict = asserting.commit(WriteOptions::sync());

        // Assert
        assert!(matches!(
            conflict,
            Err(cntryl_midge::MidgeError::WriteConflict(_))
        ));
        crash::abort_at_trigger(
            "after_assertion_conflict_abort",
            "manual::after_assertion_conflict_abort",
        );
    }

    fn commit_fixed_sync_transaction(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        records: &[ExpectedRecord],
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        for record in records {
            tx.put(record.key.to_vec(), record.value.to_vec(), None)
                .expect("put record");
        }
        tx.commit(WriteOptions::sync())
            .expect("commit fixed sync transaction");
    }

    fn open_local_engine(db_path: &Path) -> Engine {
        Engine::open(OpenOptions::local(db_path).build().expect("build options"))
            .expect("open engine")
    }

    fn open_local_engine_with_transaction_pool(db_path: &Path, pool_bytes: usize) -> Engine {
        Engine::open(
            OpenOptions::local(db_path)
                .transaction_memory_pool_size(pool_bytes)
                .build()
                .expect("build options"),
        )
        .expect("open engine")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    fn assert_records_visible(engine: &Engine, expected: &[ExpectedRecord]) {
        let default_cf = default_cf(engine);
        for record in expected {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let actual = tx.get(record.key).expect("get expected key");
            assert_eq!(
                actual,
                Some(Bytes::from_static(record.value)),
                "key {:?} must recover with the committed value",
                String::from_utf8_lossy(record.key)
            );
        }
    }

    fn assert_records_absent(engine: &Engine, expected: &[ExpectedRecord]) {
        let default_cf = default_cf(engine);
        for record in expected {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin read tx");
            let actual = tx.get(record.key).expect("get expected key");
            assert_eq!(
                actual,
                None,
                "key {:?} must not appear after crash before commit marker",
                String::from_utf8_lossy(record.key)
            );
        }
    }

    fn assert_assertion_guarded_spilled_records_visible(engine: &Engine) {
        let default_cf = default_cf(engine);
        for (index, key) in ASSERTION_GUARDED_SPILLED_KEYS.iter().enumerate() {
            let tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadOnly)
                .expect("begin spilled verification transaction");
            assert_eq!(
                tx.get(key).expect("read spilled assertion-guarded value"),
                Some(Bytes::from(assertion_guarded_spill_value(index))),
                "spilled key {index} must recover after the commit-marker sync"
            );
        }
    }

    fn assertion_guarded_spill_value(index: usize) -> Vec<u8> {
        let byte = b'a'.saturating_add(u8::try_from(index).expect("spill value index fits in u8"));
        vec![byte; ASSERTION_GUARDED_SPILL_VALUE_BYTES]
    }

    fn transaction_spill_run_count(db_path: &Path) -> usize {
        let entries = match fs::read_dir(db_path.join("txn")) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
            Err(error) => panic!("list spill directory: {error}"),
        };
        entries
            .map(|entry| entry.expect("read spill directory entry"))
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "run"))
            .count()
    }

    fn run_child_expect_abort(scenario: &str, db_path: &Path) {
        let current_exe = std::env::current_exe().expect("current exe");
        let mut command = Command::new(current_exe);
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, scenario)
            .env(ENV_DB_PATH, db_path);
        crash::run_child_expect_abort(&mut command, scenario, crash_trigger(scenario), db_path);
    }

    fn crash_trigger(scenario: &str) -> &'static str {
        match scenario {
            "after_ops_before_commit" => "midge::wal::txn_after_ops_append_before_commit",
            "after_sync_before_ack"
            | "assertion_guarded_after_sync_before_ack"
            | "assertion_guarded_spilled_after_sync_before_ack" => {
                "midge::wal::txn_after_sync_before_ack"
            }
            "after_commit_ack" => "manual::after_commit_ack",
            "group_after_commit_ack" => "manual::group_after_commit_ack",
            "after_strict_conflict_abort" => "manual::after_strict_conflict_abort",
            "after_assertion_only_sync_ack" => "manual::after_assertion_only_sync_ack",
            "after_empty_sync_buffered_batch" => "manual::after_empty_sync_buffered_batch",
            "after_rotation_writer_reopen_failure"
            | "after_rotation_writer_install_before_commit" => {
                "manual::after_rotation_transition_failure"
            }
            "after_assertion_conflict_abort" => "manual::after_assertion_conflict_abort",
            other => panic!("unknown transaction crash trigger for scenario {other}"),
        }
    }

    fn expire_crashed_process_lease(db_path: &Path) {
        let leader_path = db_path.join(".midge_leader");
        if leader_path.exists() {
            let mut content = fs::read_to_string(&leader_path).expect("read leader record");
            if content.contains("acquired_at: ") {
                content = content
                    .lines()
                    // Drop the checksum line rather than recompute it: a
                    // record with no checksum field is valid-but-unchecked
                    // (backward compatibility with pre-checksum records), so
                    // this keeps the rewritten timestamp from being rejected
                    // as corrupt.
                    .filter(|line| !line.starts_with("checksum: "))
                    .map(|line| {
                        if line.starts_with("acquired_at: ") {
                            "acquired_at: 1970-01-01T00:00:00Z".to_string()
                        } else {
                            line.to_string()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                content.push('\n');
                fs::write(&leader_path, content).expect("rewrite leader record as stale");
            }
        }

        crash::clear_crashed_process_acquisition_lock(db_path);
    }
}

mod cloud_crash_recovery {
    use bytes::Bytes;

    use crate::common::{crash, selected_cloud_root, MidgeOptions, StorageMode};
    use cntryl_midge::__internal::simulation::SimulatedClock;
    use cntryl_midge::{
        CloudWritePolicy, Engine, EngineHealth, RuntimeMetricsSnapshot, TransactionMode,
        WriteOptions,
    };
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::thread;
    use std::time::{Duration, Instant};
    use tempfile::TempDir;

    const CHILD_TEST_NAME: &str =
        "cloud_crash_recovery::should_abort_in_child_process_when_cloud_crash_scenario_requested";
    const ENV_SCENARIO: &str = "MIDGE_CLOUD_CRASH_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_CLOUD_CRASH_DB_PATH";
    const LARGE_MEMTABLE_BYTES: usize = 512 * 1024 * 1024;
    const EVENTUAL_FLUSH_GAP: u64 = 4;

    #[test]
    fn should_abort_in_child_process_when_cloud_crash_scenario_requested() {
        // Arrange
        let Some(scenario) = std::env::var_os(ENV_SCENARIO) else {
            return;
        };

        let db_path = PathBuf::from(std::env::var_os(ENV_DB_PATH).expect("db path env"));
        match scenario.to_string_lossy().as_ref() {
            "cloud_strict_after_ack" => child_cloud_strict_after_ack(&db_path),
            "cloud_async_active_after_ack" => child_cloud_async_active_after_ack(&db_path),
            #[cfg(feature = "failpoints")]
            "cloud_async_local_wal_after_ack" => child_cloud_async_local_wal_after_ack(&db_path),
            #[cfg(feature = "failpoints")]
            "cloud_async_after_rotation_coordinator_drift" => {
                child_cloud_async_after_rotation_coordinator_drift(&db_path);
            }
            #[cfg(feature = "failpoints")]
            "cloud_async_after_rename_writer_loss" => {
                child_cloud_async_after_rename_writer_loss(&db_path);
            }
            #[cfg(feature = "failpoints")]
            "cloud_orphan_sweep_before_delete" => {
                child_cloud_orphan_sweep_before_delete(&db_path);
            }
            #[cfg(feature = "failpoints")]
            name @ ("flush_scratch" | "compaction_scratch") => child_cloud_scratch(&db_path, name),
            #[cfg(feature = "failpoints")]
            "cloud_metadata_retention_before_delete" => {
                child_cloud_metadata_retention_before_delete(&db_path);
            }
            #[cfg(feature = "failpoints")]
            "cloud_metadata_publication_before_pointer_cas" => {
                child_cloud_metadata_publication_before_pointer_cas(&db_path);
            }
            #[cfg(feature = "failpoints")]
            "cloud_flush_and_compaction_pending_before_pointer_cas" => {
                child_cloud_flush_and_compaction_pending_before_pointer_cas(&db_path);
            }
            #[cfg(feature = "failpoints")]
            "cloud_metadata_retention_authority_read_failed" => {
                child_cloud_metadata_retention_authority_read_failed(&db_path);
            }
            "buffered_eventual_flush_after_publish" => {
                child_buffered_eventual_flush_after_publish(&db_path);
            }
            other => panic!("unknown cloud crash scenario: {other}"),
        }

        // Act
        // Assert
        panic!("child scenario returned without abort");
    }

    #[test]
    fn should_clear_acquisition_lock_when_simulating_crash_timeout() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        run_child_expect_abort("cloud_strict_after_ack", db_path);
        let crashed_epoch = selected_cloud_root(db_path).epoch;
        std::fs::write(
            db_path.join(".midge_leader.lock"),
            "holder_id=crashed@host\nowner_token=lock-token\ncreated_at=2026-07-26T11:00:10Z\n",
        )
        .expect("write acquisition lock");

        // Act
        crash::clear_crashed_process_acquisition_lock(db_path);

        // Assert
        assert!(!db_path.join(".midge_leader.lock").exists());
        let reopened = reopen_cloud_engine(db_path, None);
        commit_value(
            &reopened,
            b"crash-timeout-key",
            b"crash-timeout-value",
            WriteOptions::cloud_async(),
        );
        assert_value_visible(&reopened, b"crash-timeout-key", b"crash-timeout-value");
        assert!(selected_cloud_root(db_path).epoch > crashed_epoch);
        assert_value_visible(
            &reopened,
            b"cloud-strict-crash-key",
            b"cloud-strict-crash-value",
        );
    }

    #[test]
    fn should_clear_incomplete_acquisition_lock_when_crashed_child_has_exited() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        run_child_expect_abort("cloud_strict_after_ack", db_path);
        let crashed_epoch = selected_cloud_root(db_path).epoch;
        std::fs::write(db_path.join(".midge_leader.lock"), []).expect("write incomplete lock");

        // Act
        crash::clear_crashed_process_acquisition_lock(db_path);

        // Assert
        assert!(!db_path.join(".midge_leader.lock").exists());
        let reopened = reopen_cloud_engine(db_path, None);
        commit_value(
            &reopened,
            b"incomplete-lock-key",
            b"incomplete-lock-value",
            WriteOptions::cloud_async(),
        );
        assert_value_visible(&reopened, b"incomplete-lock-key", b"incomplete-lock-value");
        assert!(selected_cloud_root(db_path).epoch > crashed_epoch);
        assert_value_visible(
            &reopened,
            b"cloud-strict-crash-key",
            b"cloud-strict-crash-value",
        );
    }

    #[test]
    fn should_recover_cloud_strict_write_when_cache_lost_after_child_abort() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("cloud_strict_after_ack", db_path);
        discard_local_cloud_data_cache(db_path);

        // Act
        let reopened = reopen_cloud_engine(db_path, None);

        // Assert
        assert_value_visible(
            &reopened,
            b"cloud-strict-crash-key",
            b"cloud-strict-crash-value",
        );
    }

    #[test]
    fn should_resume_cloud_upload_from_recovered_active_wal_after_child_abort() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("cloud_async_active_after_ack", db_path);
        let acknowledged = acknowledged_sequence(db_path);
        let active_wal = crate::common::open_wal_segment(db_path);
        assert!(
            std::fs::metadata(&active_wal).is_ok_and(|metadata| metadata.len() > 0),
            "crashed child must leave the acknowledged write in the active WAL"
        );

        // Act
        let reopened = reopen_cloud_engine(db_path, None);
        let metrics = wait_for_metrics(&reopened, Duration::from_secs(10), |metrics| {
            metrics.wal_cloud_durable_seq >= acknowledged
        });

        // Assert
        assert_value_visible(
            &reopened,
            b"cloud-async-active-crash-key",
            b"cloud-async-active-crash-value",
        );
        assert_eq!(metrics.wal_cloud_durable_seq, acknowledged);
        let remote_wal_dir = db_path.join("cloud_store").join("wal");
        assert!(
            !crate::cloud_wal_fixture::remote_wal_segments(&remote_wal_dir).is_empty()
                && selected_cloud_root(db_path).wal.is_some(),
            "recovered active WAL must be sealed and uploaded"
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_recover_local_cloud_async_wal_when_child_aborts_before_upload() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("cloud_async_local_wal_after_ack", db_path);
        assert!(selected_cloud_root(db_path).wal.is_none());

        // Act
        let reopened = reopen_cloud_engine(db_path, None);

        // Assert
        assert_value_visible(
            &reopened,
            b"cloud-async-local-crash-key",
            b"cloud-async-local-crash-value",
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_resume_sealed_cloud_wal_when_child_aborts_after_coordinator_drift() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("cloud_async_after_rotation_coordinator_drift", db_path);
        let acknowledged = acknowledged_sequence(db_path);
        assert!(selected_cloud_root(db_path).wal.is_none());

        // Act
        let reopened = reopen_cloud_engine(db_path, None);
        let metrics = wait_for_metrics(&reopened, Duration::from_secs(30), |metrics| {
            metrics.wal_cloud_durable_seq >= acknowledged
        });

        // Assert
        assert_value_visible(
            &reopened,
            b"cloud-async-drift-crash-key",
            b"cloud-async-drift-crash-value",
        );
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }

    /// The cache selected a sealed segment and the next header together,
    /// but its writer exited before the owner received its cut.
    #[cfg(feature = "failpoints")]
    #[test]
    fn should_recover_orphaned_sealed_cloud_wal_when_child_aborts_after_writer_loss() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("cloud_async_after_rename_writer_loss", db_path);
        let acknowledged = acknowledged_sequence(db_path);
        assert!(selected_cloud_root(db_path).wal.is_none());

        // Act
        let reopened = reopen_cloud_engine(db_path, None);
        let metrics = wait_for_metrics(&reopened, Duration::from_secs(10), |metrics| {
            metrics.wal_cloud_durable_seq >= acknowledged
        });

        // Assert
        assert_value_visible(
            &reopened,
            b"cloud-async-writer-loss-key",
            b"cloud-async-writer-loss-value",
        );
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }

    #[test]
    fn should_restore_published_cloud_sst_when_cache_lost_after_child_abort() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        run_child_expect_abort("buffered_eventual_flush_after_publish", db_path);
        discard_local_cloud_data_cache(db_path);

        // Act
        let reopened = reopen_cloud_engine(db_path, Some(buffered_cloud_policy()));
        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        // Assert
        assert!(
            metrics.sst_count >= 1,
            "reopen should restore at least one SST from the authoritative cloud object"
        );
        assert!(
            metrics.manifest_flush_frontiers[&0].expect("default family remains live") > 0,
            "reopen should preserve manifest persistence progress after crash"
        );

        let layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        assert!(
            layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>()
                >= 1,
            "reopen should retain the published remote SST inventory"
        );

        for index in 0..17 {
            let key = format!("cloud-buffered-crash-key-{index:04}");
            assert_value_visible(&reopened, key.as_bytes(), b"cloud-buffered-crash-value");
        }
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_charge_abandoned_table_scratch_when_cloud_publication_crashes() {
        for scenario in ["flush_scratch", "compaction_scratch"] {
            // Arrange
            let directory = TempDir::new().unwrap();
            let root = directory.path();
            run_child_expect_abort(scenario, root);
            let cache = root.join("cache");
            let abandoned = std::fs::read_dir(&cache)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
                })
                .map(|path| (path.clone(), std::fs::read(path).unwrap()))
                .collect::<Vec<_>>();
            assert!(!abandoned.is_empty(), "no output at {scenario}");
            let expected: u64 = abandoned.iter().map(|(_, bytes)| bytes.len() as u64).sum();
            assert!(expected > 0);

            // Act
            let engine = reopen_cloud_engine(root, None);
            let storage = engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .local_storage
                .unwrap();

            // Assert: charge the exact retained bytes, never spend them as
            // headroom or confuse an unselected output with a live table.
            assert_eq!(storage.usage.startup_residue_bytes, expected, "{scenario}");
            assert!(storage.total_committed_bytes >= expected + storage.usage.wal_bytes);
            assert_eq!(
                storage.free_bytes + storage.total_committed_bytes,
                storage.max_local_bytes
            );
            for (path, bytes) in abandoned {
                assert_eq!(std::fs::read(path).unwrap(), bytes);
            }
            assert_value_visible(&engine, b"private-scratch", &[3; 4096]);
        }
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_keep_compacted_inputs_when_the_deleting_writer_crashes_before_unlink() {
        // Arrange
        let directory = TempDir::new().unwrap();
        let root = directory.path();
        run_child_expect_abort("cloud_orphan_sweep_before_delete", root);
        let names = std::fs::read_to_string(root.join("cache/compacted-inputs")).unwrap();
        let inputs = names
            .lines()
            .map(|name| root.join("cloud_store/sst").join(name))
            .map(|path| (path.clone(), std::fs::read(&path).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(inputs.len(), 9);
        discard_local_cloud_data_cache(root);

        // Act
        let reopened = reopen_cloud_engine(root, None);
        assert_value_visible(&reopened, b"compacted-key", &[8]);
        let selected = reopened.metrics().get_storage_layout().unwrap();
        let retired = inputs
            .iter()
            .filter(|(path, _)| {
                !selected
                    .levels
                    .iter()
                    .flat_map(|level| &level.files)
                    .any(|file| {
                        Some(file.name.as_str()) == path.file_name().and_then(|name| name.to_str())
                    })
            })
            .count();
        reopened.create_column_family("after-recovery").unwrap();

        // Assert: a successor cannot see the dead writer's backup pins.
        // Its own publication cannot authorize deleting inherited inputs.
        assert!(retired > 0);
        for (path, bytes) in inputs {
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_preserve_retired_metadata_when_its_owner_crashes_before_delete() {
        // Arrange
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        // Act
        run_child_expect_abort("cloud_metadata_retention_before_delete", path);
        // Assert
        assert_metadata_crash_recovery(path);
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_recover_committed_metadata_after_publication_process_abort() {
        // Arrange: establish a selected checkpoint and remember its immutable
        // history before a child starts a new, uncommitted metadata generation.
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = open_cloud_engine(db_path, None);
        let values = create_checkpointed_metadata_history(&mut engine, db_path);
        engine
            .shutdown(Duration::from_secs(30))
            .expect("shutdown before publication crash");
        let versions_before = remote_manifest_paths(db_path);

        // Act: the child aborts after uploading the new chain object but
        // before committing its pointer.
        run_child_expect_abort("cloud_metadata_publication_before_pointer_cas", db_path);
        let versions_after = remote_manifest_paths(db_path);
        let unpublished = versions_after
            .iter()
            .find(|path| !versions_before.contains(path))
            .expect("the in-flight publication uploaded an immutable version")
            .clone();
        assert!(unpublished.exists());
        discard_local_cloud_data_cache(db_path);

        // Assert: recovery reads the last committed checkpoint, replays the
        // strict child write, and never selects the uploaded object by LIST.
        let reopened = reopen_cloud_engine(db_path, None);
        assert_value_visible(
            &reopened,
            b"metadata-publication-crash-key",
            b"durable-before-flush-publication",
        );
        for (key, value) in &values {
            assert_value_visible(&reopened, key, value);
        }
        assert!(
            unpublished.exists(),
            "an unselected version above the committed pointer is retained"
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_recover_consistent_manifest_when_flush_and_compaction_edits_are_pending_at_process_abort(
    ) {
        // Arrange: keep the compaction publisher busy while a later logged
        // family flush queues behind the same publication gate.
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = open_cloud_engine(db_path, None);
        let cf = default_cf(&engine);
        let shared_key = b"pending-edits-seed-shared-key".to_vec();
        let mut shared_value = Vec::new();
        let mut values = Vec::new();
        for index in 0..4 {
            let next_shared_value = format!("pending-edits-seed-shared-value-{index}").into_bytes();
            let unique_key = format!("pending-edits-seed-z-{index}").into_bytes();
            let unique_value = format!("pending-edits-seed-unique-value-{index}").into_bytes();
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin overlapping compaction seed");
            tx.put(shared_key.clone(), next_shared_value.clone(), None)
                .expect("update overlapping seed key");
            tx.put(unique_key.clone(), unique_value.clone(), None)
                .expect("write distinct seed key");
            tx.commit(WriteOptions::cloud_strict())
                .expect("commit overlapping compaction seed");
            engine.flush_cf(&cf).expect("publish selected seed SST");
            shared_value = next_shared_value;
            values.push((unique_key, unique_value));
        }
        values.push((shared_key, shared_value));
        let selected_before = engine
            .metrics()
            .get_storage_layout()
            .expect("seed storage layout")
            .levels
            .into_iter()
            .flat_map(|level| level.files.into_iter().map(|file| file.name))
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            selected_before.len() >= 4,
            "seed must produce compaction inputs"
        );
        engine
            .shutdown(Duration::from_secs(30))
            .expect("shutdown before pending publication crash");
        let before = selected_cloud_root(db_path);
        let history = remote_manifest_paths(db_path);
        let inventory = remote_sst_paths(db_path);

        // Act: crash with the compaction metadata staged and a strict write
        // frozen for the next flush. Neither catalog edit has won the CAS.
        run_child_expect_abort(
            "cloud_flush_and_compaction_pending_before_pointer_cas",
            db_path,
        );
        let interrupted = selected_cloud_root(db_path);
        assert_eq!(interrupted.manifest, before.manifest);
        assert_eq!(interrupted.intents, before.intents);
        assert!(interrupted.wal.is_some());
        assert!(remote_manifest_paths(db_path)
            .iter()
            .any(|path| !history.contains(path)));
        let uploaded_candidates = remote_sst_paths(db_path)
            .into_iter()
            .filter(|path| !inventory.contains(path))
            .filter_map(|path| path.file_name()?.to_str().map(str::to_owned))
            .filter(|name| !selected_before.contains(name))
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            !uploaded_candidates.is_empty(),
            "compaction must upload a new SST"
        );

        discard_local_cloud_data_cache(db_path);

        // Assert: the committed metadata lineage remains coherent, the strict
        // flush write recovers, and no uncommitted compaction output is selected.
        let reopened = reopen_cloud_engine(db_path, None);
        for (key, value) in &values {
            assert_value_visible(&reopened, key, value);
        }
        assert_value_visible(
            &reopened,
            b"pending-edits-crash-flush-key",
            b"pending-edits-crash-flush-value",
        );
        let selected_after = reopened
            .metrics()
            .get_storage_layout()
            .expect("recovered storage layout")
            .levels
            .into_iter()
            .flat_map(|level| level.files.into_iter().map(|file| file.name))
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            uploaded_candidates.is_disjoint(&selected_after),
            "uncommitted flush and compaction outputs must not become manifest-authoritative"
        );
        assert!(
            selected_before.is_subset(&selected_after),
            "the previously selected input SSTs must remain authoritative after recovery"
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_retain_metadata_after_uncertain_authority_read_process_abort() {
        // Arrange
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        // Act
        run_child_expect_abort("cloud_metadata_retention_authority_read_failed", path);
        // Assert
        assert_metadata_crash_recovery(path);
    }

    fn assert_metadata_crash_recovery(path: &Path) {
        let old = std::fs::read_to_string(path.join("cache/retired-manifest")).unwrap();
        let inherited = path.join("cloud_store").join(old);
        let saved = std::fs::read(&inherited).unwrap();
        let selected = selected_cloud_root(path);
        assert_ne!(inherited, manifest_object(path, &selected));
        discard_local_cloud_data_cache(path);
        let reopened = reopen_cloud_engine(path, None);
        assert!(reopened.get_column_family("before").is_some());
        assert!(reopened.get_column_family("after").is_some());
        assert_value_visible(&reopened, b"metadata-key", b"acknowledged");

        // Old pins may outlive their writer. Only generations published
        // and then superseded by this same successor are eligible.
        reopened.create_column_family("successor").unwrap();
        let own = manifest_object(path, &selected_cloud_root(path));
        assert!(own.is_file());
        reopened.create_column_family("successor-next").unwrap();
        wait_for_remote_file_removal(&reopened, &own);
        assert_eq!(std::fs::read(&inherited).unwrap(), saved);
        assert_value_visible(&reopened, b"metadata-key", b"acknowledged");
    }

    fn manifest_object(path: &Path, root: &cntryl_midge_durability::selection::Root) -> PathBuf {
        let key = cntryl_midge_durability::selection::local::metadata_path(&root.manifest).unwrap();
        path.join("cloud_store").join(key.0)
    }

    fn child_cloud_strict_after_ack(db_path: &Path) {
        let engine = open_cloud_engine(db_path, None);
        commit_value(
            &engine,
            b"cloud-strict-crash-key",
            b"cloud-strict-crash-value",
            WriteOptions::cloud_strict(),
        );

        abort_after_marking_ready(db_path, "cloud_strict_after_ack");
    }

    fn child_cloud_async_active_after_ack(db_path: &Path) {
        let engine = open_cloud_engine(db_path, Some(unsealed_cloud_policy()));
        let through = commit_value(
            &engine,
            b"cloud-async-active-crash-key",
            b"cloud-async-active-crash-value",
            WriteOptions::cloud_async(),
        );
        record_acknowledged_sequence(db_path, through);

        abort_after_marking_ready(db_path, "cloud_async_active_after_ack");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_scratch(db_path: &Path, scenario: &str) {
        let engine = open_cloud_engine(db_path, None);
        let cf = default_cf(&engine);
        if scenario == "compaction_scratch" {
            for value in 0..3 {
                commit_value(
                    &engine,
                    b"private-scratch",
                    &[value; 4096],
                    WriteOptions::cloud_strict(),
                );
                engine.flush_cf(&cf).unwrap();
            }
        }
        commit_value(
            &engine,
            b"private-scratch",
            &[3; 4096],
            WriteOptions::cloud_strict(),
        );
        crash::configure_abort_failpoint(cloud_crash_trigger(scenario), scenario);
        engine.flush_cf(&cf).unwrap();
        engine.compact_all().unwrap();
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_orphan_sweep_before_delete(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::cloud::before_retired_table_delete",
            "cloud_orphan_sweep_before_delete",
        );
        let engine = open_cloud_engine(db_path, None);
        let cf = default_cf(&engine);
        for index in 0..9 {
            commit_value(
                &engine,
                b"compacted-key",
                &[index],
                WriteOptions::cloud_strict(),
            );
            engine.flush_cf(&cf).unwrap();
        }
        let names = remote_sst_paths(db_path)
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(db_path.join("cache/compacted-inputs"), names).unwrap();
        engine.compact_all().unwrap();
        wait_for_configured_crash(&engine, "compacted input generation delete");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_metadata_retention_before_delete(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::cloud::before_metadata_retention_delete",
            "cloud_metadata_retention_before_delete",
        );
        publish_retirement_candidate(db_path);
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_metadata_publication_before_pointer_cas(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::cloud::after_metadata_chain_upload_before_pointer_cas",
            "cloud_metadata_publication_before_pointer_cas",
        );
        let engine = open_cloud_engine(db_path, None);
        commit_value(
            &engine,
            b"metadata-publication-crash-key",
            b"durable-before-flush-publication",
            WriteOptions::cloud_strict(),
        );
        engine
            .flush_cf(&default_cf(&engine))
            .expect("flush should reach in-flight metadata publication");
        wait_for_configured_crash(&engine, "metadata chain upload before pointer CAS");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_flush_and_compaction_pending_before_pointer_cas(db_path: &Path) {
        use std::sync::mpsc;

        let engine = open_cloud_engine(db_path, None);
        let cf = default_cf(&engine);
        let (entered_tx, entered_rx) = mpsc::sync_channel(1);
        let (release, wait) = crossbeam::channel::bounded(1);
        let fail_scenario = fail::FailScenario::setup();
        fail::cfg_callback("midge::compaction::output::0", move || {
            entered_tx
                .send(())
                .expect("signal durable compaction output");
            wait.recv_timeout(Duration::from_secs(30))
                .expect("strict flush queued");
        })
        .expect("configure compaction output pause");
        std::mem::forget(fail_scenario);

        // The selected gate serializes these publications. Confirm the newer
        // flush is frozen before letting the first upload reach control CAS.
        std::thread::scope(|scope| {
            let _compaction = scope.spawn(|| engine.compact_all());
            entered_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("compaction output durability boundary");
            commit_value(
                &engine,
                b"pending-edits-crash-flush-key",
                b"pending-edits-crash-flush-value",
                WriteOptions::cloud_strict(),
            );
            fail::cfg_callback(
                "midge::cloud::after_metadata_chain_upload_before_pointer_cas",
                || {
                    crash::abort_at_trigger(
                        "cloud_flush_and_compaction_pending_before_pointer_cas",
                        "midge::cloud::after_metadata_chain_upload_before_pointer_cas",
                    );
                },
            )
            .expect("configure compaction metadata publication crash");
            let _flush = scope.spawn(|| engine.flush_cf(&cf));
            wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
                metrics.immutable_memtables > 0
                    && metrics.wal_cloud_durable_seq >= metrics.current_sequence
            });
            release.send(()).unwrap();
            wait_for_configured_crash(&engine, "compaction metadata staged before control CAS");
        });
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_metadata_retention_authority_read_failed(db_path: &Path) {
        crash::configure_abort_failpoint(
            "midge::cloud::metadata_retention_authority_read_failed",
            "cloud_metadata_retention_authority_read_failed",
        );
        fail::cfg(
            "midge::cloud::inject_metadata_retention_authority_read_failure",
            "return",
        )
        .unwrap();
        publish_retirement_candidate(db_path);
    }

    fn publish_retirement_candidate(path: &Path) -> ! {
        let engine = open_cloud_engine(path, None);
        commit_value(
            &engine,
            b"metadata-key",
            b"acknowledged",
            WriteOptions::cloud_strict(),
        );
        engine.create_column_family("before").unwrap();
        let manifest = manifest_object(path, &selected_cloud_root(path));
        std::fs::write(
            path.join("cache/retired-manifest"),
            manifest.file_name().unwrap().to_str().unwrap(),
        )
        .unwrap();
        engine.create_column_family("after").unwrap();
        wait_for_configured_crash(&engine, "metadata retirement");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_async_local_wal_after_ack(db_path: &Path) {
        let _scenario = fail::FailScenario::setup();
        let (entered, uploading) = std::sync::mpsc::channel();
        fail::cfg_callback("midge::cloud::before_wal_upload", move || {
            entered.send(()).unwrap();
            thread::sleep(Duration::from_secs(30));
        })
        .expect("hold the sealed WAL before the provider receives it");
        let engine = open_cloud_engine(db_path, None);
        commit_value(
            &engine,
            b"cloud-async-local-crash-key",
            b"cloud-async-local-crash-value",
            WriteOptions::cloud_async(),
        );
        uploading
            .recv_timeout(Duration::from_secs(10))
            .expect("WAL upload started");
        wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
            metrics.current_sequence >= 1
                && metrics.wal_cloud_durable_seq < metrics.current_sequence
        });

        abort_after_marking_ready(db_path, "cloud_async_local_wal_after_ack");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_async_after_rotation_coordinator_drift(db_path: &Path) {
        let _scenario = fail::FailScenario::setup();
        fail::cfg("midge::cloud::before_wal_upload", "pause").unwrap();
        fail::cfg(
            "midge::cloud::inject_coordinator_drift_after_wal_rotation",
            "return",
        )
        .expect("configure post-rotation coordinator drift");
        let engine = open_cloud_engine(db_path, None);
        let through = commit_value(
            &engine,
            b"cloud-async-drift-crash-key",
            b"cloud-async-drift-crash-value",
            WriteOptions::cloud_async(),
        );
        record_acknowledged_sequence(db_path, through);
        let fenced = wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
            metrics.wal_current_segment_id >= 2 && metrics.health == EngineHealth::Degraded
        });
        assert!(fenced.wal_local_durable_seq >= fenced.current_sequence);
        assert_value_visible(
            &engine,
            b"cloud-async-drift-crash-key",
            b"cloud-async-drift-crash-value",
        );

        abort_after_marking_ready(db_path, "cloud_async_after_rotation_coordinator_drift");
    }

    #[cfg(feature = "failpoints")]
    fn child_cloud_async_after_rename_writer_loss(db_path: &Path) {
        let _scenario = fail::FailScenario::setup();
        fail::cfg("midge::wal::lose_writer_after_private_rotation", "return")
            .expect("lose the cache writer before the owner receives the sealed cut");
        let engine = open_cloud_engine(db_path, None);
        let through = commit_value(
            &engine,
            b"cloud-async-writer-loss-key",
            b"cloud-async-writer-loss-value",
            WriteOptions::cloud_async(),
        );
        record_acknowledged_sequence(db_path, through);
        wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
            metrics.health == EngineHealth::Degraded
        });
        let fs = cntryl_midge_core::io::RealFs::open_existing(db_path.join("cache")).unwrap();
        let selected = cntryl_midge_durability::selection::local::read(
            &fs,
            selected_cloud_root(db_path).database,
        )
        .unwrap();
        assert_eq!(selected.active.unwrap().segment, 2);
        assert!(selected.wal.is_some());
        assert!(crate::common::first_wal_segment(&db_path.join("cache")).is_file());
        assert_value_visible(
            &engine,
            b"cloud-async-writer-loss-key",
            b"cloud-async-writer-loss-value",
        );
        let cf = default_cf(&engine);
        let mut rejected = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin rejected tx");
        rejected
            .put(b"rejected-after-fence".to_vec(), b"x".to_vec(), None)
            .expect("stage rejected value");
        assert!(matches!(
            rejected.commit(WriteOptions::cloud_async()),
            Err(cntryl_midge::MidgeError::RecoveryFailed(_) | cntryl_midge::MidgeError::Fenced(_))
        ));

        abort_after_marking_ready(db_path, "cloud_async_after_rename_writer_loss");
    }

    fn child_buffered_eventual_flush_after_publish(db_path: &Path) {
        let engine = open_cloud_engine(db_path, Some(buffered_cloud_policy()));
        let cf = default_cf(&engine);

        for index in 0..16 {
            let key = format!("cloud-buffered-crash-key-{index:04}");
            commit_value(
                &engine,
                key.as_bytes(),
                b"cloud-buffered-crash-value",
                WriteOptions::cloud_async(),
            );
        }

        // The commits return before their segments seal. The writes alone must
        // still trigger an eventual flush, and it must publish.
        let _published = wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
            metrics.flush_enqueued_total > 0
                && metrics.sst_count >= 1
                && metrics.manifest_flush_frontiers[&0].expect("default family remains live") > 0
        });
        // Add one acknowledged write after publication, below the four-segment
        // eventual-flush trigger. Recovery must reconcile an authoritative SST
        // with this newer WAL-only frontier.
        commit_value(
            &engine,
            b"cloud-buffered-crash-key-0016",
            b"cloud-buffered-crash-value",
            WriteOptions::cloud_async(),
        );
        wait_for_metrics(&engine, Duration::from_secs(10), |metrics| {
            metrics.current_sequence >= 17
                && metrics.wal_cloud_durable_seq >= metrics.current_sequence
        });
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(b"cloud-buffered-crash-key-0000")
                .expect("read back buffered key before crash"),
            Some(Bytes::from_static(b"cloud-buffered-crash-value"))
        );

        abort_after_marking_ready(db_path, "buffered_eventual_flush_after_publish");
    }

    fn abort_after_marking_ready(_db_path: &Path, scenario: &str) -> ! {
        crash::abort_at_trigger(scenario, cloud_crash_trigger(scenario));
    }

    fn buffered_cloud_policy() -> CloudWritePolicy {
        CloudWritePolicy {
            eventual_flush_segment_gap: EVENTUAL_FLUSH_GAP,
            wal_seal_min_segment_bytes: usize::MAX,
            wal_seal_max_flush_delay: Duration::from_hours(1),
            wal_seal_max_pending_writes: 1,
            ..CloudWritePolicy::default()
        }
    }

    fn unsealed_cloud_policy() -> CloudWritePolicy {
        CloudWritePolicy {
            eventual_flush_segment_gap: u64::MAX,
            wal_seal_min_segment_bytes: usize::MAX,
            wal_seal_max_flush_delay: Duration::from_hours(1),
            wal_seal_max_pending_writes: usize::MAX,
            ..CloudWritePolicy::default()
        }
    }

    fn cloud_options(db_path: &Path, policy: Option<CloudWritePolicy>) -> MidgeOptions {
        MidgeOptions {
            storage_mode: StorageMode::CloudBacked {
                local_cache_path: db_path.to_path_buf(),
            },
            memtable_size: LARGE_MEMTABLE_BYTES,
            enable_compaction: false,
            transaction_memory_pool_bytes: None,
            cloud_write_policy: policy,
            simulated_cloud_local_storage_budget_bytes: None,
            shutdown_cloud_drain_timeout: None,
        }
    }

    fn open_cloud_engine(db_path: &Path, policy: Option<CloudWritePolicy>) -> Engine {
        let opts = cloud_options(db_path, policy);
        Engine::open(opts.to_open_options()).expect("open cloud engine")
    }

    fn reopen_cloud_engine(db_path: &Path, policy: Option<CloudWritePolicy>) -> Engine {
        // Age the actual control lease without editing the authenticated object.
        let clock = SimulatedClock::new();
        clock.advance(Duration::from_mins(5));
        let options = cloud_options(db_path, policy)
            .open_builder()
            .lease_clock_for_testing(std::sync::Arc::new(clock))
            .build()
            .expect("recovery options");
        Engine::open(options).expect("reacquire expired lease and reopen cloud engine")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    // A fresh owner skips the previous epoch's unused sequence reservation.
    // Only the child's actual commit is required at the remote frontier.
    fn record_acknowledged_sequence(path: &Path, sequence: u64) {
        std::fs::write(path.join("cache/acknowledged"), sequence.to_le_bytes()).unwrap();
    }

    fn acknowledged_sequence(path: &Path) -> u64 {
        let path = path.join("cache/acknowledged");
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let sequence = u64::from_le_bytes(bytes.try_into().unwrap());
        assert!(sequence > 0);
        sequence
    }

    fn commit_value(engine: &Engine, key: &[u8], value: &[u8], opts: WriteOptions) -> u64 {
        let cf = default_cf(engine);
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(key.to_vec(), value.to_vec(), None)
            .expect("put value");
        tx.commit_with_sequence(opts).expect("commit value")
    }

    fn assert_value_visible(engine: &Engine, key: &[u8], expected: &[u8]) {
        let cf = default_cf(engine);
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        assert_eq!(
            tx.get(key).expect("read value"),
            Some(Bytes::copy_from_slice(expected))
        );
    }

    fn wait_for_metrics<F>(
        engine: &Engine,
        timeout: Duration,
        predicate: F,
    ) -> RuntimeMetricsSnapshot
    where
        F: Fn(&RuntimeMetricsSnapshot) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if predicate(&metrics) {
                return metrics;
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for cloud recovery condition; last metrics: sst_count={} persisted_seq={} wal_segment={} current_seq={} cloud_seq={} gap={}",
                metrics.sst_count,
                metrics.manifest_flush_frontiers[&0].expect("default family remains live"),
                metrics.wal_current_segment_id,
                metrics.current_sequence,
                metrics.wal_cloud_durable_seq,
                metrics.max_memtable_wal_segment_gap
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn run_child_expect_abort(scenario: &str, db_path: &Path) {
        let current_exe = std::env::current_exe().expect("current exe");
        let mut command = Command::new(current_exe);
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, scenario)
            .env(ENV_DB_PATH, db_path);
        crash::run_child_expect_abort(
            &mut command,
            scenario,
            cloud_crash_trigger(scenario),
            db_path,
        );
    }

    fn cloud_crash_trigger(scenario: &str) -> &'static str {
        match scenario {
            "cloud_strict_after_ack" => "manual::cloud_strict_after_ack",
            "cloud_async_active_after_ack" => "manual::cloud_async_active_after_ack",
            "cloud_async_local_wal_after_ack" => "manual::cloud_async_local_wal_after_ack",
            "cloud_async_after_rotation_coordinator_drift" => {
                "manual::cloud_async_after_rotation_coordinator_drift"
            }
            "cloud_async_after_rename_writer_loss" => {
                "manual::cloud_async_after_rename_writer_loss"
            }
            "buffered_eventual_flush_after_publish" => {
                "manual::buffered_eventual_flush_after_publish"
            }
            "cloud_orphan_sweep_before_delete" => "midge::cloud::before_retired_table_delete",
            "flush_scratch" => "midge::flush_worker::after_sst_finalization",
            "compaction_scratch" => "midge::compaction::after_remote_partition_verified",
            "cloud_metadata_retention_before_delete" => {
                "midge::cloud::before_metadata_retention_delete"
            }
            "cloud_metadata_publication_before_pointer_cas"
            | "cloud_flush_and_compaction_pending_before_pointer_cas" => {
                "midge::cloud::after_metadata_chain_upload_before_pointer_cas"
            }
            "cloud_metadata_retention_authority_read_failed" => {
                "midge::cloud::metadata_retention_authority_read_failed"
            }
            other => panic!("unknown cloud crash scenario: {other}"),
        }
    }

    fn create_checkpointed_metadata_history(
        engine: &mut Engine,
        db_path: &Path,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let cf = default_cf(engine);
        let values = (0..20)
            .map(|index| {
                if index == 10 {
                    engine.compact_all().expect("compact checkpoint history");
                }
                let key = format!("metadata-retention-key-{index:02}").into_bytes();
                let value = format!("metadata-retention-value-{index:02}").into_bytes();
                commit_value(engine, &key, &value, WriteOptions::cloud_strict());
                engine.flush_cf(&cf).expect("publish metadata version");
                (key, value)
            })
            .collect::<Vec<_>>();
        // Superseded versions can already have retired on an idle turn.
        let selected = selected_cloud_root(db_path);
        assert!(selected.generation > 16);
        assert!(manifest_object(db_path, &selected).is_file());
        values
    }

    fn remote_manifest_paths(db_path: &Path) -> Vec<PathBuf> {
        let directory = db_path.join("cloud_store");
        let mut paths = std::fs::read_dir(directory)
            .expect("list cloud manifest versions")
            .filter(|entry| {
                entry.as_ref().is_ok_and(|object| {
                    object
                        .file_name()
                        .to_string_lossy()
                        .starts_with("MANIFEST-")
                })
            })
            .map(|entry| entry.expect("read manifest object").path())
            .collect::<Vec<_>>();
        paths.sort();
        paths
    }

    fn wait_for_remote_file_removal(engine: &Engine, path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(12);
        while path.exists() {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("read metadata retention recovery metrics");
            assert!(
                Instant::now() < deadline,
                "metadata retention did not reclaim {}: {metrics:?}",
                path.display()
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    #[cfg(feature = "failpoints")]
    fn wait_for_configured_crash(engine: &Engine, boundary: &str) -> ! {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let _ = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            assert!(
                Instant::now() < deadline,
                "metadata retention crash boundary was not reached: {boundary}"
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn remote_sst_paths(db_path: &Path) -> Vec<PathBuf> {
        let directory = db_path.join("cloud_store/sst");
        let mut paths = std::fs::read_dir(directory)
            .expect("list remote SST directory")
            .map(|entry| entry.expect("read remote SST entry").path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("sst"))
            })
            .collect::<Vec<_>>();
        paths.sort();
        paths
    }

    fn discard_local_cloud_data_cache(db_path: &Path) {
        let cache = db_path.join("cache");
        assert!(cache.join("ROOT").is_file(), "child left a private cache");
        std::fs::remove_dir_all(cache).expect("discard private cloud cache");
        assert!(db_path.join("cloud_store").is_dir());
    }
}

mod cloud_persistence_hardening {
    use crate::cloud_wal_fixture::{
        cloud_db_path, default_cf, get_default, put_default, reset_dir, shutdown_test_engine,
        wait_for_remote_wal_count_at_least,
    };
    use crate::common::{opts_for_mode, selected_cloud_root};
    use bytes::Bytes;
    use cntryl_midge::__internal::simulation::{
        Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
    };
    use cntryl_midge::{
        CloudProviderConfig, CloudStorageLocation, Engine, EngineHealth, MidgeError, OpenOptions,
        TransactionMode, WriteOptions,
    };
    use std::path::Path;
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn should_retain_the_selected_wal_until_the_flush_is_published() {
        // Arrange: record the acknowledged WAL and hold its replacement before selection.
        let opts = opts_for_mode("cloud");
        let db_path = cloud_db_path(&opts);
        let mut engine = Engine::open(opts.to_open_options()).expect("open cloud engine");
        let key = b"catalog-retirement-key";
        let value = Bytes::from_static(b"catalog-retirement-value");
        put_default(&engine, key, &value, WriteOptions::cloud_strict());
        let files = wait_for_remote_wal_count_at_least(&db_path.join("cloud_store/wal"), 1);
        let wal_bytes = std::fs::read(&files[0]).unwrap();
        let before = selected_cloud_root(&db_path);
        assert!(before.wal.is_some());
        let through = engine.cloud_durable_sequence().unwrap();
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (resume_tx, resume_rx) = crossbeam::channel::bounded(1);
        let scenario = fail::FailScenario::setup();
        let point = "midge::flush_worker::before_manifest_persist";
        fail::cfg_callback(point, move || {
            entered_tx.send(()).expect("signal paused publication");
            resume_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("resume publication");
        })
        .expect("pause after table upload");

        // Act
        let cf = default_cf(&engine);
        thread::scope(|scope| {
            let flush = scope.spawn(|| engine.flush_cf(&cf));
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("table staged");
            let paused = selected_cloud_root(&db_path);
            let visible = get_default(&engine, key);
            resume_tx.send(()).expect("resume retirement");
            flush.join().unwrap().expect("publish flush");

            // Assert: staging an immutable table never retires its source by itself.
            assert_eq!(visible.as_ref(), Some(&value));
            assert_eq!(paused.wal, before.wal);
            assert_eq!(paused.manifest, before.manifest);
            assert_eq!(paused.retired, before.retired);
        });
        fail::remove(point);
        scenario.teardown();
        let selected = selected_cloud_root(&db_path);
        assert_eq!(selected.epoch, before.epoch);
        assert_ne!(selected.manifest, before.manifest);
        assert!(selected.wal.is_none());
        assert!(selected.retired > before.retired);
        assert!(selected.anchor_sequence >= through);
        assert_eq!(std::fs::read(&files[0]).unwrap(), wal_bytes);
        engine
            .shutdown(Duration::from_secs(5))
            .expect("quiesce writer");
        drop(engine);
        reset_dir(&db_path.join("cache"));
        let reopened = Engine::open(opts.to_open_options()).expect("cold reopen");
        assert_eq!(get_default(&reopened, key), Some(value));
        shutdown_test_engine(reopened);
    }

    fn provider_options(
        path: &Path,
        store: &SimulatedObjectStore,
        clock: &SimulatedClock,
    ) -> OpenOptions {
        OpenOptions::cloud(
            path,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "upload-outage/",
            ),
        )
        .object_store_for_testing(Arc::new(store.process()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .lease_ttl(Duration::from_mins(2))
        .storage_io_timeout(Duration::from_secs(2))
        .shutdown_cloud_drain_timeout_for_testing(Duration::from_millis(100))
        .build()
        .expect("outage options")
    }

    fn refuse_wal_uploads(store: &SimulatedObjectStore) {
        store.set_schedule(Schedule::Seeded {
            seed: 7,
            fates: vec![Fate::FailBefore(Failure::Server)],
            scope: vec!["upload-outage/wal/".into()],
            operations: vec![Operation::Put],
        });
    }

    #[test]
    fn should_keep_cloud_async_commit_visible_given_cloud_upload_failure_when_committing() {
        // Arrange
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().unwrap();
        let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).unwrap();
        put_default(&engine, b"covered", b"safe", WriteOptions::cloud_strict());
        let covered = engine.cloud_durable_sequence().unwrap();
        refuse_wal_uploads(&store);

        // Act
        put_default(
            &engine,
            b"buffered-local-only",
            b"buffered-value",
            WriteOptions::cloud_async(),
        );
        let metrics = wait_for_cloud_gap(&engine, covered + 1);

        // Assert
        assert!(metrics.current_sequence > covered);
        assert_eq!(metrics.wal_cloud_durable_seq, covered);
        assert_eq!(
            get_default(&engine, b"buffered-local-only"),
            Some(Bytes::from_static(b"buffered-value"))
        );
        assert_shutdown_fails_with_pending_cloud_uploads(&mut engine);
        drop(engine);
        store.set_schedule(Schedule::Eager);
        clock.advance(Duration::from_mins(5));
        let fresh = tempfile::tempdir().unwrap();
        let reopened = Engine::open(provider_options(fresh.path(), &store, &clock)).unwrap();
        assert_eq!(
            get_default(&reopened, b"covered").as_deref(),
            Some(b"safe".as_slice())
        );
        assert_eq!(get_default(&reopened, b"buffered-local-only"), None);
        shutdown_test_engine(reopened);
    }

    #[test]
    fn should_recover_cloud_async_commit_given_intact_local_wal_when_upload_fails() {
        // Arrange
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().unwrap();
        let mut engine = Engine::open(provider_options(cache.path(), &store, &clock)).unwrap();
        refuse_wal_uploads(&store);
        let key = b"intact-local-cloud-async";
        let value = Bytes::from_static(b"survives-same-node-restart");
        put_default(&engine, key, &value, WriteOptions::cloud_async());
        let claimed = wait_for_cloud_gap(&engine, 1).current_sequence;
        assert_shutdown_fails_with_pending_cloud_uploads(&mut engine);
        drop(engine);
        assert!(!store
            .keys()
            .iter()
            .any(|key| key.starts_with("upload-outage/wal/")));
        store.set_schedule(Schedule::Eager);
        clock.advance(Duration::from_mins(5));

        // Act
        let reopened = Engine::open(provider_options(cache.path(), &store, &clock)).unwrap();

        // Assert: the intact private log must be uploaded and recoverable remotely.
        assert_eq!(get_default(&reopened, key).as_ref(), Some(&value));
        // Restart skips unused sequence reservations. Only the recovered
        // commit may advance the durable frontier, never the skipped IDs.
        assert!(reopened
            .wait_cloud_durable(claimed, Duration::from_secs(2))
            .unwrap());
        assert_eq!(reopened.cloud_durable_sequence().unwrap(), claimed);
        assert!(store
            .keys()
            .iter()
            .any(|key| key.starts_with("upload-outage/wal/")));
        shutdown_test_engine(reopened);
        let fresh = tempfile::tempdir().unwrap();
        let cold = Engine::open(provider_options(fresh.path(), &store, &clock)).unwrap();
        assert_eq!(get_default(&cold, key), Some(value));
        shutdown_test_engine(cold);
    }

    #[test]
    fn should_finish_cloud_strict_upload_after_reporting_unknown_outcome_when_provider_recovers() {
        // Arrange
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().unwrap();
        let engine = Engine::open(provider_options(cache.path(), &store, &clock)).unwrap();
        refuse_wal_uploads(&store);
        let mut tx = engine
            .begin_tx(default_cf(&engine).id(), TransactionMode::ReadWrite)
            .unwrap();
        let key = b"cloud-strict-retry";
        let value = Bytes::from_static(b"strict-retry-value");
        tx.put(key.to_vec(), value.to_vec(), None).unwrap();

        // Act
        let error = tx
            .commit(WriteOptions::cloud_strict())
            .expect_err("cloud_strict cannot confirm durability while uploads fail");
        let before = engine.cloud_durable_sequence().unwrap();
        store.set_schedule(Schedule::Eager);
        let durable = wait_for_cloud_catch_up(&engine, before + 1);
        shutdown_test_engine(engine);
        let fresh = tempfile::tempdir().unwrap();
        let reopened = Engine::open(provider_options(fresh.path(), &store, &clock)).unwrap();

        // Assert
        assert!(matches!(&error, MidgeError::OutcomeUnknown(_)), "{error:?}");
        assert!(durable.wal_cloud_durable_seq >= durable.current_sequence);
        assert_eq!(get_default(&reopened, key), Some(value));
        shutdown_test_engine(reopened);
    }

    fn assert_shutdown_fails_with_pending_cloud_uploads(engine: &mut Engine) {
        let started = Instant::now();
        let error = engine
            .shutdown(Duration::from_secs(5))
            .expect_err("permanent upload failure must prevent a clean shutdown");
        let elapsed = started.elapsed();

        match error {
            MidgeError::Timeout(message) => assert!(
                message.contains("cloud uploads")
                    && (message.contains("storage-owned") || message.contains("runtime-owned")),
                "expected pending cloud-upload shutdown error, got: {message}"
            ),
            other => panic!("expected pending cloud-upload shutdown error, got: {other:?}"),
        }
        assert!(
            elapsed < Duration::from_secs(2),
            "terminal cloud-upload shutdown exceeded its injected drain budget: {elapsed:?}"
        );
    }

    fn wait_for_cloud_gap(
        engine: &Engine,
        min_sequence: u64,
    ) -> cntryl_midge::RuntimeMetricsSnapshot {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if metrics.current_sequence >= min_sequence
                && metrics.wal_cloud_durable_seq < metrics.current_sequence
                && metrics.health == EngineHealth::Degraded
            {
                return metrics;
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for failed cloud durability; last metrics: seq={} cloud_seq={} health={:?}",
                metrics.current_sequence,
                metrics.wal_cloud_durable_seq,
                metrics.health
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn wait_for_cloud_catch_up(
        engine: &Engine,
        min_sequence: u64,
    ) -> cntryl_midge::RuntimeMetricsSnapshot {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if metrics.current_sequence >= min_sequence
                && metrics.wal_cloud_durable_seq >= metrics.current_sequence
            {
                return metrics;
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for recovered WAL cloud acknowledgment; last metrics: seq={} cloud_seq={} health={:?}",
                metrics.current_sequence,
                metrics.wal_cloud_durable_seq,
                metrics.health
            );
            thread::sleep(Duration::from_millis(25));
        }
    }
}

mod cloud_remote_sst_compaction_recovery {
    #![cfg(feature = "failpoints")]

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::time::Duration;

    static FAILPOINT_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn sst_names(directory: &Path) -> BTreeSet<String> {
        std::fs::read_dir(directory)
            .expect("list authoritative SST objects")
            .map(|entry| entry.expect("read SST directory entry"))
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension == "sst")
            })
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn should_preserve_replaced_private_output_when_the_next_partition_needs_space() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let options = OpenOptions::cloud_simulated(root, "bucket", "changed-private-partition")
            .background_compaction(false)
            .target_sst_size_for_testing(64)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let cf = engine.create_column_family("data").unwrap();
        for index in 0..4_u8 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(vec![index], vec![index; 512], None).unwrap();
            tx.put(b"shared".to_vec(), vec![index], None).unwrap();
            tx.commit(WriteOptions::cloud_strict()).unwrap();
            engine.flush_cf(&cf).unwrap();
        }
        let remote = root.join("cloud_store/sst");
        let inputs = sst_names(&remote);
        assert_eq!(inputs.len(), 4);
        let selected = crate::common::selected_cloud_root(root);
        let cache = root.join("cache");
        assert_eq!(sst_names(&cache), BTreeSet::new());
        let (sender, observed) = std::sync::mpsc::channel();
        let boundary = "midge::compaction::after_private_output_verified";
        let replaced = std::sync::atomic::AtomicBool::new(false);
        fail::cfg_callback(boundary, move || {
            if replaced.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            let files = sst_names(&cache);
            assert_eq!(files.len(), 1);
            let first = cache.join(files.first().unwrap());
            let other = cache.join("foreign");
            std::fs::write(&other, b"unrelated").unwrap();
            std::fs::rename(other, &first).unwrap();
            sender.send(first).unwrap();
        })
        .unwrap();

        // Act
        let result = engine.compact_all();
        fail::remove(boundary);
        scenario.teardown();
        let changed = observed
            .try_recv()
            .expect("replaced the first private partition");

        // Assert
        result.expect_err("the next partition must reject the changed scratch file");
        assert_eq!(
            std::fs::read(&changed).expect("preserve foreign output"),
            b"unrelated"
        );
        assert_eq!(crate::common::selected_cloud_root(root), selected);
        assert_eq!(sst_names(&remote), inputs);
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let reopened = Engine::open(options).expect("reopen with the same private cache");
        assert_eq!(std::fs::read(&changed).unwrap(), b"unrelated");
        assert_eq!(sst_names(&remote), inputs);
        let cf = reopened.get_column_family("data").unwrap();
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap();
        for index in 0..4_u8 {
            assert_eq!(
                tx.get(&[index]).unwrap().as_deref(),
                Some([index; 512].as_slice())
            );
        }
        assert_eq!(tx.get(b"shared").unwrap().as_deref(), Some([3].as_slice()));
    }

    #[test]
    fn should_refuse_a_replaced_remote_generation_when_an_earlier_partition_was_evicted() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let options = OpenOptions::cloud_simulated(root, "bucket", "changed-partition")
            .background_compaction(false)
            .target_sst_size_for_testing(64)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let cf = engine.create_column_family("data").unwrap();
        for index in 0..4_u8 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(vec![index], vec![index; 512], None).unwrap();
            tx.put(b"shared".to_vec(), vec![index], None).unwrap();
            tx.commit(WriteOptions::cloud_strict()).unwrap();
            engine.flush_cf(&cf).unwrap();
        }
        let remote = root.join("cloud_store/sst");
        let inputs = sst_names(&remote);
        assert_eq!(inputs.len(), 4);
        let before = inputs.clone();
        let cache = root.join("cache");
        let (sender, observed) = std::sync::mpsc::channel();
        let boundary = "midge::compaction::after_private_output_verified";
        let replaced = std::sync::atomic::AtomicBool::new(false);
        fail::cfg_callback(boundary, move || {
            let files = sst_names(&remote);
            let Some(name) = files.difference(&before).next() else {
                return;
            };
            if replaced.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            assert!(!cache.join(name).exists());
            let staged = remote.join(name);
            let other = remote.join("changed");
            let mut bytes = std::fs::read(&staged).unwrap();
            bytes[0] ^= 1;
            std::fs::write(&other, &bytes).unwrap();
            std::fs::rename(other, &staged).unwrap();
            sender.send((staged, bytes)).unwrap();
        })
        .unwrap();

        // Act
        let result = engine.compact_all();
        fail::remove(boundary);
        scenario.teardown();
        let (changed, bytes) = observed.try_recv().expect("evicted a verified partition");

        // Assert
        assert!(result.is_err(), "a stale generation must not be selected");
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        assert_eq!(std::fs::read(&changed).unwrap(), bytes);
        let mut remaining = sst_names(&root.join("cloud_store/sst"));
        assert!(remaining.remove(changed.file_name().unwrap().to_str().unwrap()));
        assert_eq!(
            remaining, inputs,
            "reclaim only this job's other generations"
        );
        crate::cloud_wal_fixture::reset_dir(&root.join("cache"));
        let reopened = Engine::open(options).unwrap();
        let cf = reopened.get_column_family("data").unwrap();
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap();
        for index in 0..4_u8 {
            assert_eq!(
                tx.get(&[index]).unwrap().as_deref(),
                Some([index; 512].as_slice())
            );
        }
        assert_eq!(tx.get(b"shared").unwrap().as_deref(), Some([3].as_slice()));
    }

    #[test]
    fn should_preserve_replaced_private_scratch_when_cloud_compaction_is_rejected() {
        assert_replaced_private_scratch(true);
    }

    #[test]
    fn should_preserve_replaced_private_scratch_when_cloud_compaction_is_published() {
        assert_replaced_private_scratch(false);
    }

    fn assert_replaced_private_scratch(reject: bool) {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let options = OpenOptions::cloud_simulated(root, "bucket", "replaced-private-scratch")
            .background_compaction(false)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let cf = engine.create_column_family("data").unwrap();
        for key in [b"first".as_slice(), b"second"] {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(key.to_vec(), b"preserved".to_vec(), None).unwrap();
            tx.put(b"overlap".to_vec(), key.to_vec(), None).unwrap();
            tx.commit(WriteOptions::cloud_strict()).unwrap();
            engine.flush_cf(&cf).unwrap();
        }
        let remote = root.join("cloud_store/sst");
        let inputs = sst_names(&remote);
        assert_eq!(inputs.len(), 2);
        let cache = root.join("cache");
        let selected = inputs.clone();
        let (sender, observed) = std::sync::mpsc::channel();
        let boundary = "midge::compaction::after_remote_partition_verified";
        let refusal = "midge::compaction::before_control_submission";
        fail::cfg_callback(boundary, move || {
            let files = sst_names(&remote);
            let name = files.difference(&selected).next().expect("uploaded output");
            let scratch = cache.join(name);
            let other = cache.join("foreign");
            std::fs::write(&other, b"unrelated").unwrap();
            std::fs::rename(other, &scratch).unwrap();
            sender.send(scratch).unwrap();
        })
        .unwrap();
        if reject {
            fail::cfg(refusal, "return").unwrap();
        }

        // Act
        let result = engine.compact_all();
        fail::remove(boundary);
        fail::remove(refusal);
        scenario.teardown();
        let scratch = observed
            .try_recv()
            .expect("replaced the verified local output");
        if reject {
            assert!(
                matches!(result, Err(cntryl_midge::MidgeError::NoSpace(_))),
                "{result:?}"
            );
        } else {
            result.expect("the verified remote generation remains intact");
        }
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);

        // Assert
        assert_eq!(
            std::fs::read(&scratch).expect("preserve foreign bytes"),
            b"unrelated"
        );
        let objects = sst_names(&root.join("cloud_store/sst"));
        if reject {
            assert_eq!(objects, inputs);
        } else {
            assert_eq!(objects.len(), 1);
            assert!(objects.is_disjoint(&inputs));
        }
        crate::cloud_wal_fixture::reset_dir(&root.join("cache"));
        let reopened = Engine::open(options).unwrap();
        let cf = reopened.get_column_family("data").unwrap();
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap();
        for key in [b"first".as_slice(), b"second"] {
            assert_eq!(
                tx.get(key).unwrap().as_deref(),
                Some(b"preserved".as_slice())
            );
        }
        assert_eq!(
            tx.get(b"overlap").unwrap().as_deref(),
            Some(b"second".as_slice())
        );
    }

    #[test]
    fn should_roll_back_proven_remote_compaction_orphan_when_local_output_is_corrupt() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().expect("database directory");
        let options =
            OpenOptions::cloud_simulated(directory.path(), "bucket", "corrupt-local-orphan")
                .background_compaction(false)
                .build()
                .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.create_column_family("data").expect("column family");
        for key in [b"first".as_slice(), b"second".as_slice()] {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(key.to_vec(), b"preserved".to_vec(), None)
                .expect("put");
            tx.put(
                b"compaction-overlap-anchor".to_vec(),
                b"preserved".to_vec(),
                None,
            )
            .expect("put shared physical-compaction anchor");
            tx.commit(WriteOptions::cloud_strict())
                .expect("cloud commit");
            engine.flush_cf(&cf).expect("flush");
        }
        let remote_directory = directory.path().join("cloud_store/sst");
        let inputs = sst_names(&remote_directory);
        let failure = "midge::compaction::before_control_submission";
        let cleanup = "midge::cloud::before_compaction_orphan_delete";
        fail::cfg(failure, "return").expect("interrupt admission before ROOT submission");
        let (observed, staged) = std::sync::mpsc::channel();
        let cache = directory.path().join("cache");
        let selected = inputs.clone();
        let remote = remote_directory.clone();
        fail::cfg_callback(cleanup, move || {
            let current = sst_names(&remote);
            let mut outputs = current.difference(&selected);
            let output = outputs.next().expect("staged output");
            assert!(outputs.next().is_none());
            let local = cache.join(output);
            let path = remote.join(output);
            let mut bytes = std::fs::read(&path).expect("verified remote output");
            assert_eq!(std::fs::read(&local).expect("staged local output"), bytes);
            bytes[0] ^= 1;
            std::fs::write(&local, &bytes).expect("corrupt local scratch");
            observed.send((path, local, bytes)).unwrap();
        })
        .expect("corrupt the local copy during rollback");

        // Act
        engine.compact_all().expect_err("publication must fail");
        fail::remove(failure);
        fail::remove(cleanup);
        let (remote_output, local_output, changed) = staged.try_recv().expect("rollback ran");
        assert!(!remote_output.exists());
        assert_eq!(std::fs::read(&local_output).unwrap(), changed);
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);
        let mut reopened = Engine::open(options).expect("strict rollback with intact inputs");

        // Assert
        assert_eq!(sst_names(&remote_directory), inputs);
        assert!(!remote_output.exists());
        assert_eq!(std::fs::read(&local_output).unwrap(), changed);
        let cf = reopened.get_column_family("data").expect("recovered CF");
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        for key in [
            b"first".as_slice(),
            b"second".as_slice(),
            b"compaction-overlap-anchor".as_slice(),
        ] {
            assert_eq!(
                tx.get(key).expect("read preserved input").as_deref(),
                Some(b"preserved".as_slice())
            );
        }
        drop(tx);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");
        scenario.teardown();
    }

    #[test]
    fn should_retry_with_fresh_output_identity_after_remote_partition_eviction_fails() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().expect("database directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "orphan-retry")
            .local_storage_budget(1024 * 1024)
            .background_compaction(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.create_column_family("data").expect("column family");
        for key in [b"first".as_slice(), b"second".as_slice()] {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(key.to_vec(), b"preserved".to_vec(), None)
                .expect("put");
            tx.put(
                b"compaction-overlap-anchor".to_vec(),
                b"preserved".to_vec(),
                None,
            )
            .expect("put shared physical-compaction anchor");
            tx.commit(WriteOptions::cloud_strict())
                .expect("cloud commit");
            engine.flush_cf(&cf).expect("flush");
        }
        let remote_directory = directory.path().join("cloud_store/sst");
        let inputs = sst_names(&remote_directory);
        fail::cfg(
            "midge::compaction::after_remote_partition_verified",
            "return",
        )
        .expect("configure compaction interruption");

        // Act
        let interrupted = engine.compact_all();
        fail::remove("midge::compaction::after_remote_partition_verified");
        assert!(
            interrupted.is_err(),
            "the injected partition failure must reach the caller"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut after_failure = sst_names(&remote_directory);
        while after_failure != inputs && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            after_failure = sst_names(&remote_directory);
        }
        assert_eq!(
            after_failure, inputs,
            "a failed job keeps every input and reclaims the partitions it uploaded"
        );
        assert!(sst_names(&directory.path().join("cache")).is_empty());
        let usage = engine
            .metrics()
            .get_runtime_metrics()
            .expect("staging metrics")
            .local_storage
            .expect("private budget")
            .usage;
        assert_eq!(
            usage.compaction_staging_reserved_bytes, 0,
            "a verified rollback must release its compaction reservation"
        );
        engine
            .shutdown(Duration::from_secs(30))
            .expect("shutdown interrupted engine");
        drop(engine);
        let mut reopened = Engine::open(options).expect("reopen after interrupted job");
        reopened.compact_all().expect("retry remote compaction");

        // Assert
        let after_retry = sst_names(&remote_directory);
        assert!(
            after_retry.difference(&inputs).next().is_some(),
            "retry must publish its own fresh-generation output"
        );
        assert!(sst_names(&directory.path().join("cache")).is_empty());
        let cf = reopened
            .get_column_family("data")
            .expect("recovered column family");
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        for key in [
            b"first".as_slice(),
            b"second".as_slice(),
            b"compaction-overlap-anchor".as_slice(),
        ] {
            assert_eq!(
                tx.get(key).expect("read after retry").as_deref(),
                Some(b"preserved".as_slice())
            );
        }
        drop(tx);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown recovered engine");
        scenario.teardown();
    }
}

#[path = "fault_injection/cloud_family_publication.rs"]
mod cloud_family_publication;

mod engine_gc_cloud {
    use crate::cloud_sst_fixture::sst_object_names;
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;

    /// Simulates a cloud provider outage that specifically affects deleting
    /// GC'd (orphaned) objects, without disturbing the output upload that must
    /// precede manifest publication. A provider-boundary failpoint keeps this
    /// deterministic even when the process has permission to delete read-only
    /// files, as root does inside the Docker qualification image.
    #[test]
    fn should_handle_gc_when_cloud_delete_fails() {
        let _guard = failpoint_test_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        eprintln!("\n=== Cloud GC: Handle Delete Failure ===");

        // Arrange: real simulated cloud backend.
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let db_path = temp_dir.path();
        let options = OpenOptions::cloud_simulated(db_path, "test-bucket", "gc-delete-fail")
            .background_compaction(false)
            .build()
            .expect("build simulated cloud options");
        let l0_batch_size = options.l0_compaction_trigger();
        let mut engine = Engine::open(options).expect("open simulated cloud engine");
        let cf = engine.create_column_family("test").expect("create cf");

        // Write exactly one configured L0 batch. This isolates the delete failure
        // after publication without requiring a second upload while the simulated
        // bucket is deliberately read-only.
        for batch in 0..l0_batch_size {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            for i in 0..100 {
                let key = format!("del_fail_key_{i:04}");
                tx.put(
                    key.as_bytes().to_vec(),
                    format!("value_{batch}").into_bytes(),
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
            before_objects.len() >= l0_batch_size,
            "expected one configured L0 batch to be mirrored to cloud storage, got {before_objects:?}"
        );

        // Arm only the remote SST delete boundary. The compacted output upload
        // and manifest authority switch remain real simulated-cloud operations.
        let scenario = fail::FailScenario::setup();
        let (attempt, attempts) = std::sync::mpsc::channel();
        fail::cfg_callback("midge::cloud::before_retired_table_delete", move || {
            attempt.send(()).expect("record attempted provider delete");
        })
        .unwrap();
        fail::cfg("midge::cloud::inject_fail_sst_delete", "return")
            .expect("configure cloud delete outage failpoint");

        // Act: compaction should orphan the selected input SSTs and try (and fail)
        // to delete them from cloud storage.
        let compact_result = engine.compact_all();

        // Assert: compaction tolerates the delete failure rather than
        // propagating it as an error.
        assert!(
            compact_result.is_ok(),
            "compact_all should tolerate a cloud delete failure: {compact_result:?}"
        );

        // Assert: engine remains fully functional; no data was lost.
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin_tx");
        for i in 0..100 {
            let key = format!("del_fail_key_{i:04}");
            assert_eq!(
                tx.get(key.as_bytes()).expect("get").as_deref(),
                Some(format!("value_{}", l0_batch_size - 1).as_bytes()),
                "latest acknowledged key {key}"
            );
        }
        drop(tx);

        // Shutdown joins every cloud-delete worker while the outage remains
        // armed, so the filesystem observation cannot race an unattempted delete.
        engine
            .shutdown(Duration::from_secs(10))
            .expect("shutdown after failed cloud delete");
        let after_objects = sst_object_names(&cloud_sst_dir);
        let retained: Vec<_> = before_objects.intersection(&after_objects).collect();

        fail::remove("midge::cloud::before_retired_table_delete");
        fail::remove("midge::cloud::inject_fail_sst_delete");
        scenario.teardown();

        // Assert: the orphaned objects are still present in cloud storage
        // because their delete genuinely failed and was retained for retry,
        // not silently skipped or corrupted.
        assert!(
            attempts.try_recv().is_ok(),
            "no retired object reached conditional deletion"
        );
        assert_eq!(
            retained.len(),
            before_objects.len(),
            "expected the orphaned cloud objects whose delete failed to remain \
             in cloud storage for retry, got {after_objects:?}"
        );

        eprintln!("✓ Engine gracefully handled cloud delete failure");
    }

    fn failpoint_test_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }
}
mod external_adopter_smoke {
    //! Trust-critical smoke suite for early external evaluation.
    //!
    //! These tests are intentionally small and local-disk only. They are the
    //! minimum gate for saying Midge is "safe enough to try" in a controlled
    //! environment.

    use crate::common::*;
    use bytes::Bytes;
    use cntryl_midge::{Query, TransactionMode, WriteOptions};
    use std::sync::{Mutex, OnceLock};
    use std::time::Duration;

    #[test]
    fn should_recover_wal_backed_commit_when_reopening_local_engine() {
        // Arrange
        let _guard = lock_smoke_tests();
        let opts = opts_for_mode("local");

        // Act
        {
            let mut engine = open_with_mode(&opts, "local");
            let cf = engine.create_column_family("smoke").expect("create cf");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write tx");
            tx.put(b"wal-key".to_vec(), b"wal-value".to_vec(), None)
                .expect("put wal value");
            tx.commit(WriteOptions::sync()).expect("sync commit");
            engine
                .shutdown(Duration::from_secs(2))
                .expect("shutdown before reopen");
        }

        let engine = open_with_mode(&opts, "local");
        let cf = engine.get_column_family("smoke").expect("get smoke cf");
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");

        // Assert
        assert_eq!(
            tx.get(b"wal-key").expect("get wal key"),
            Some(Bytes::from_static(b"wal-value"))
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_keep_data_recoverable_when_flush_publication_is_interrupted() {
        // Arrange
        let _guard = lock_smoke_tests();
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::local(db_path)
                .build()
                .expect("build options"),
        )
        .expect("open engine");
        let cf = engine.get_column_family("default").expect("default cf");

        for index in 0..8 {
            let key = format!("flush-{index:02}");
            let value = format!("value-{index:02}");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write tx");
            tx.put(key.into_bytes(), value.into_bytes(), None)
                .expect("put flush seed");
            tx.commit(WriteOptions::sync()).expect("commit flush seed");
        }

        // Act
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::manifest::inject_no_space_on_add_sst_edit", "return")
            .expect("configure manifest append failpoint");
        let flush_error = engine
            .flush_cf(&cf)
            .expect_err("flush should fail before publish");
        fail::remove("midge::manifest::inject_no_space_on_add_sst_edit");
        scenario.teardown();
        assert!(
            flush_error
                .to_string()
                .to_ascii_lowercase()
                .contains("space"),
            "unexpected flush error: {flush_error}"
        );
        engine
            .shutdown(Duration::from_secs(2))
            .expect("shutdown before reopen");

        let reopened = cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::local(db_path)
                .build()
                .expect("build options"),
        )
        .expect("reopen engine");
        let cf = reopened.get_column_family("default").expect("default cf");
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");

        // Assert
        assert_eq!(
            tx.get(b"flush-00").expect("get recovered key"),
            Some(Bytes::from_static(b"value-00"))
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_keep_compacted_data_visible_when_compaction_crashes_before_publish() {
        // Arrange
        let _guard = lock_smoke_tests();
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let mut engine = cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::local(db_path)
                .background_compaction(false)
                .build()
                .expect("build options"),
        )
        .expect("open engine");
        let cf = engine.get_column_family("default").expect("default cf");

        for batch in 0..4 {
            for index in 0..20 {
                let key = format!("cmp-b{batch}-k{index:02}");
                let value = format!("value-{batch}-{index}");
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin write tx");
                tx.put(key.into_bytes(), value.into_bytes(), None)
                    .expect("put compaction seed");
                tx.commit(WriteOptions::sync())
                    .expect("commit compaction seed");
            }
            let mut anchor = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin overlapping compaction seed");
            anchor
                .put(
                    b"compaction-overlap-anchor".to_vec(),
                    b"overlapping-value".to_vec(),
                    None,
                )
                .expect("put shared physical-compaction anchor");
            anchor
                .commit(WriteOptions::sync())
                .expect("commit shared physical-compaction anchor");
            engine.flush_cf(&cf).expect("flush compaction seed");
        }

        // Act
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::selection::before_root_replace", "return")
            .expect("configure compaction publish failpoint");
        engine
            .compact_all()
            .expect_err("compact_all must report the injected publication failure");
        fail::remove("midge::selection::before_root_replace");
        scenario.teardown();
        let shutdown = engine.shutdown(Duration::from_secs(2));
        assert!(
            matches!(shutdown, Err(cntryl_midge::MidgeError::Fenced(_))),
            "{shutdown:?}"
        );
        drop(engine);

        let reopened = cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::local(db_path)
                .build()
                .expect("build options"),
        )
        .expect("reopen engine");
        let cf = reopened.get_column_family("default").expect("default cf");
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");

        // Assert
        assert_eq!(
            tx.get(b"compaction-overlap-anchor")
                .expect("get shared anchor"),
            Some(Bytes::from_static(b"overlapping-value"))
        );
        assert_eq!(
            tx.get(b"cmp-b0-k00").expect("get oldest compacted key"),
            Some(Bytes::from_static(b"value-0-0"))
        );
        assert_eq!(
            tx.get(b"cmp-b3-k19").expect("get newest compacted key"),
            Some(Bytes::from_static(b"value-3-19"))
        );
    }

    #[test]
    fn should_filter_point_delete_tombstones_during_cross_sst_iteration() {
        // Arrange
        let _guard = lock_smoke_tests();
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("smoke").expect("create cf");

        for batch in 0..2 {
            for i in 0..20 {
                let key = format!("k{:03}", batch * 20 + i);
                let value = format!("v{:03}", batch * 20 + i);
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin write tx");
                tx.put(key.into_bytes(), value.into_bytes(), None)
                    .expect("put iterator seed");
                tx.commit(WriteOptions::buffered())
                    .expect("commit iterator seed");
            }
            engine.flush_cf(&cf).expect("flush iterator batch");
        }

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin delete tx");
        for deleted in [b"k010", b"k011", b"k024"] {
            tx.delete(deleted.to_vec()).expect("delete iterator key");
        }
        tx.commit(WriteOptions::buffered())
            .expect("commit iterator deletes");
        engine.flush_cf(&cf).expect("flush iterator tombstones");

        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin read tx");
        let results = tx
            .scan(&Query::new())
            .expect("scan")
            .try_collect()
            .expect("collect scan");

        // Assert
        for deleted in [b"k010", b"k011", b"k024"] {
            assert!(
                !results.iter().any(|(k, _)| k.as_ref() == deleted),
                "deleted key {:?} should stay hidden",
                String::from_utf8_lossy(deleted)
            );
        }
        assert!(results.iter().any(|(k, _)| k.as_ref() == b"k000"));
        assert!(results.iter().any(|(k, _)| k.as_ref() == b"k039"));
    }

    fn smoke_test_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn lock_smoke_tests() -> std::sync::MutexGuard<'static, ()> {
        match smoke_test_lock().lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}
mod startup_cleanup {
    use cntryl_midge::{Engine, EngineHealth, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn should_report_degraded_health_when_an_unclaimed_sst_survives_restart() {
        // Arrange
        let _guard = super::metrics_and_cleanup_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        {
            let mut engine =
                Engine::open(OpenOptions::local(db_path).build().expect("build options"))
                    .expect("open engine");
            let default_cf = engine
                .get_column_family("default")
                .expect("default column family");

            let mut tx = engine
                .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
                .expect("begin tx");
            tx.put(b"echo".to_vec(), b"value-echo".to_vec(), None)
                .expect("put echo");
            tx.commit(WriteOptions::best_effort())
                .expect("commit best effort");
            engine.flush_cf(&default_cf).expect("flush default cf");
            engine
                .shutdown(Duration::from_secs(2))
                .expect("shutdown before reopen");
        }

        std::fs::write(db_path.join("orphan.sst"), b"orphan-bytes").expect("write orphan sst");

        // Act
        let reopened = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
            .expect("reopen engine");
        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        let layout = reopened
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        let report =
            cntryl_midge::StorageVerifier::verify_path(db_path).expect("offline verify path");

        // Assert
        assert_eq!(metrics.health, EngineHealth::Degraded);
        assert_eq!(layout.health, EngineHealth::Degraded);
        assert_eq!(report.health, EngineHealth::Degraded);
        assert!(
            layout
                .obsolete_files
                .iter()
                .any(|name| name == "orphan.sst"),
            "unclaimed table must remain visible to layout reporting"
        );
        assert_eq!(
            std::fs::read(db_path.join("orphan.sst")).unwrap(),
            b"orphan-bytes"
        );
    }
}

mod observability_api {
    use cntryl_midge::{Engine, EngineHealth, MidgeError, OpenOptions};
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn should_unregister_response_slot_when_runtime_metrics_response_times_out() {
        // Arrange
        let _guard = super::metrics_and_cleanup_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg(
            "midge::runtime::before_get_runtime_metrics_response",
            "pause",
        )
        .expect("configure runtime metrics pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build options"),
        )
        .expect("open engine");

        // Act
        let result = engine
            .metrics()
            .get_runtime_metrics_with_timeout(Duration::from_millis(200));

        // Assert
        assert!(
            matches!(result, Err(MidgeError::Timeout(_))),
            "expected a bounded timeout while the response is blocked, got: {result:?}"
        );

        // The event loop thread is still parked inside the paused handler for the
        // abandoned request above. Release it and confirm the timed-out response
        // slot was unregistered rather than left to wedge a later request.
        fail::remove("midge::runtime::before_get_runtime_metrics_response");
        scenario.teardown();

        let metrics = engine
            .metrics()
            .get_runtime_metrics_with_timeout(Duration::from_secs(2))
            .expect("runtime metrics after unblocking");
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }

    #[test]
    fn should_return_runtime_metrics_when_stall_clears_before_deadline() {
        // Arrange
        let _guard = super::metrics_and_cleanup_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg(
            "midge::runtime::before_get_runtime_metrics_response",
            "pause",
        )
        .expect("configure runtime metrics pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build options"),
        )
        .expect("open engine");

        // Act: release the stall well inside the deadline from another thread,
        // so the request must complete rather than time out.
        let releaser = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            fail::remove("midge::runtime::before_get_runtime_metrics_response");
        });
        let result = engine
            .metrics()
            .get_runtime_metrics_with_timeout(Duration::from_secs(5));
        releaser.join().expect("join stall releaser");
        scenario.teardown();

        // Assert
        let metrics = result.expect("runtime metrics once the stall clears");
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }

    #[test]
    fn should_not_leak_response_slots_across_repeated_timeouts() {
        // Arrange
        let _guard = super::metrics_and_cleanup_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        fail::cfg(
            "midge::runtime::before_get_runtime_metrics_response",
            "pause",
        )
        .expect("configure runtime metrics pause");
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build options"),
        )
        .expect("open engine");

        // Act: the very first call blocks the event loop inside the paused
        // handler. Every call after it queues behind that one blocked request
        // and times out on the client side without the event loop ever reaching
        // it, exercising the same abandon-and-unregister path repeatedly.
        for attempt in 0..5 {
            let result = engine
                .metrics()
                .get_runtime_metrics_with_timeout(Duration::from_millis(100));
            assert!(
                matches!(result, Err(MidgeError::Timeout(_))),
                "attempt {attempt} expected Timeout, got: {result:?}"
            );
        }

        fail::remove("midge::runtime::before_get_runtime_metrics_response");
        scenario.teardown();

        // Assert: none of the abandoned requests wedged the runtime; it still
        // answers once the stall clears.
        let metrics = engine
            .metrics()
            .get_runtime_metrics_with_timeout(Duration::from_secs(2))
            .expect("runtime metrics after repeated timeouts");
        assert_eq!(metrics.health, EngineHealth::Healthy);
    }
}

fn metrics_and_cleanup_lock() -> &'static std::sync::Mutex<()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    &LOCK
}
mod hybrid_storage {
    use crate::cloud_sst_fixture::count_files_recursive;
    use crate::common::test_temp_dir;
    use cntryl_midge::{
        Engine, EngineHealth, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };

    const CLOUD_OUTAGE_CHILD_ENV: &str = "MIDGE_HYBRID_CLOUD_OUTAGE_CHILD";

    fn run_cloud_outage_child() {
        let output = std::process::Command::new(
            std::env::current_exe().expect("locate hybrid storage test executable"),
        )
        .arg("--exact")
        .arg("hybrid_storage::should_handle_cloud_unavailable_during_eviction")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(CLOUD_OUTAGE_CHILD_ENV, "1")
        .output()
        .expect("run isolated cloud outage child");
        assert!(
            output.status.success(),
            "isolated cloud outage child failed: status={} stdout={} stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn should_handle_cloud_unavailable_during_eviction() {
        // Arrange
        // Failpoints are process-global. Run the injection in an exact-test child
        // so parallel tests in this binary cannot observe the simulated outage.
        if std::env::var_os(CLOUD_OUTAGE_CHILD_ENV).is_none() {
            run_cloud_outage_child();
            return;
        }

        // "local" storage mode has no cloud tier and no upload to fail. Exercise
        // the simulated-cloud provider boundary directly so the outage remains
        // deterministic even when this test runs as root in the Docker image.
        let temp_dir = test_temp_dir();
        let budget_bytes = 8 * 1024 * 1024; // Admit the flush so this test reaches the failed provider.
        let opts = OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "test-prefix")
            .with_simulated_cloud_local_storage_budget(budget_bytes)
            .build()
            .expect("build options");
        let mut engine = Engine::open(opts.clone()).expect("open cloud-simulated engine");
        let cf = engine.create_column_family("test").expect("create cf");

        let large_value = vec![b'U'; 64 * 1024];

        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in 0..12 {
            let key = format!("cloud_down_key_{i:02}");
            tx.put(key.as_bytes().to_vec(), large_value.clone(), None)
                .expect("put");
        }
        let cloud_sst_dir = temp_dir.path().join("cloud_store").join("sst");
        let files_before_outage_attempt = count_files_recursive(&cloud_sst_dir);
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::cloud::inject_fail_sst_upload", "return")
            .expect("configure cloud SST upload outage");
        // Commit may trigger an automatic flush under this working-disk budget.
        // Install the SST outage first so every publication attempt sees it.
        tx.commit(WriteOptions::cloud_async()).expect("commit");

        // Act: Flush with the remote SST provider unavailable.
        let flush_error = engine
            .flush_cf(&cf)
            .expect_err("cloud outage should fail the SST upload");
        let files_after_outage_attempt = count_files_recursive(&cloud_sst_dir);

        fail::remove("midge::cloud::inject_fail_sst_upload");
        scenario.teardown();

        // Assert: the provider boundary genuinely rejected the upload and no new
        // SST object landed in cloud storage.
        assert!(
            matches!(&flush_error, MidgeError::Io(error) if error.to_string().contains("cloud SST upload failed")),
            "unexpected cloud upload error: {flush_error:?}"
        );
        assert_eq!(
            files_after_outage_attempt, files_before_outage_attempt,
            "expected no SST objects to be written while the provider was unavailable"
        );

        // Assert: Engine still operational and data stayed available locally.
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin_tx");

        for i in 0..12 {
            let key = format!("cloud_down_key_{i:02}");
            assert_eq!(
                tx.get(key.as_bytes())
                    .expect("read during cloud outage")
                    .as_deref(),
                Some(large_value.as_slice()),
                "acknowledged outage member {i}"
            );
        }

        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        assert_ne!(
            metrics.health,
            EngineHealth::Corrupt,
            "engine must not become corrupt after a transient cloud outage"
        );
        drop(tx);
        engine.flush_cf(&cf).expect("retry flush");
        assert!(count_files_recursive(&cloud_sst_dir) > files_before_outage_attempt);
        engine
            .shutdown(std::time::Duration::from_secs(10))
            .expect("shutdown");
        drop(engine);
        crate::cloud_wal_fixture::reset_dir(&temp_dir.path().join("cache"));
        let reopened = Engine::open(opts).expect("reopen with empty cache");
        let cf = reopened
            .get_column_family("test")
            .expect("recovered family");
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("recovered read");
        for index in 0..12 {
            let key = format!("cloud_down_key_{index:02}");
            assert_eq!(
                read.get(key.as_bytes()).unwrap().as_deref(),
                Some(large_value.as_slice())
            );
        }
    }
}

mod storage_verification_hardening {
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
    use std::path::Path;
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};

    static FAILPOINT_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    struct VerificationHold {
        point: &'static str,
        resume: crossbeam::channel::Sender<()>,
    }

    impl VerificationHold {
        fn release(&self) {
            let _ = self.resume.try_send(());
        }
    }

    impl Drop for VerificationHold {
        fn drop(&mut self) {
            self.release();
            fail::remove(self.point);
        }
    }

    fn hold_verification(
        point: &'static str,
    ) -> (crossbeam::channel::Receiver<()>, VerificationHold) {
        let (entered, observed) = crossbeam::channel::bounded(1);
        let (resume, released) = crossbeam::channel::bounded(1);
        fail::cfg_callback(point, move || {
            entered.send(()).expect("signal owned verification barrier");
            released
                .recv_timeout(Duration::from_secs(30))
                .expect("verification hold must be released");
        })
        .expect("hold actual verification boundary");
        (observed, VerificationHold { point, resume })
    }

    fn time_out_held_verification(
        engine: &Engine,
        entered: &crossbeam::channel::Receiver<()>,
    ) -> Result<cntryl_midge::StorageVerificationReport, MidgeError> {
        let verifier = engine.storage_verifier();
        let caller = std::thread::spawn(move || verifier.verify_storage(Duration::from_secs(1)));
        entered
            .recv_timeout(Duration::from_secs(10))
            .expect("verifier reached its actual held boundary");
        caller.join().expect("join bounded verification caller")
    }

    #[test]
    fn should_verify_a_healthy_local_store_when_a_buffered_commit_syncs_inside_the_barrier() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let mut engine =
            Engine::open(OpenOptions::local(directory.path()).build().unwrap()).unwrap();
        let root = directory.path().join("ROOT");
        let timeout = Duration::from_secs(10);
        let (entered, hold) = hold_verification("midge::verification::after_barrier_acquired");
        let verifier = engine.storage_verifier();
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"healthy".to_vec(), b"value".to_vec(), None)
            .unwrap();
        let sequence = tx.commit_with_sequence(WriteOptions::buffered()).unwrap();

        // Act
        let caller = std::thread::spawn(move || verifier.verify_storage(timeout));
        entered.recv_timeout(timeout).unwrap();
        let captured = std::fs::read(&root).unwrap();
        let deadline = Instant::now() + timeout;
        while std::fs::read(&root).unwrap() == captured {
            assert!(Instant::now() < deadline, "buffered WAL never reached ROOT");
            std::thread::sleep(Duration::from_millis(2));
        }
        hold.release();
        drop(hold);
        let verified = caller.join().unwrap();
        scenario.teardown();

        // Assert
        let report = verified.expect("same-owner WAL sync should allow online verification");
        assert!(report.authoritative);
        assert_eq!(report.wal_boundary, Some(sequence));
        engine.shutdown(timeout).unwrap();
    }

    #[test]
    fn should_retain_verification_barrier_when_online_verification_times_out() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();

        let temp_dir = tempfile::tempdir().expect("create temp directory");
        let mut engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build local options"),
        )
        .expect("open local engine");
        let default_cf = engine
            .get_column_family("default")
            .expect("default column family");
        let (entered, hold) = hold_verification("midge::verification::after_barrier_acquired");

        // Act
        let started = Instant::now();
        let verification = time_out_held_verification(&engine, &entered);
        let elapsed = started.elapsed();

        let ddl_error = engine
            .create_column_family("after-verification")
            .expect_err("DDL must remain fenced while verifier owns the barrier");
        let mut tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin transaction while layout is pinned");
        tx.put(b"fenced".to_vec(), b"write".to_vec(), None)
            .expect("buffer transaction write");
        let write_error = tx
            .commit(WriteOptions::best_effort())
            .expect_err("WAL mutation must remain fenced while verifier owns the barrier");

        hold.release();
        let retry_deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match engine.create_column_family("after-verification") {
                Ok(_) => break,
                Err(MidgeError::Busy(_)) if Instant::now() < retry_deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("verification barrier was not released: {error}"),
            }
        }

        // Assert
        assert!(matches!(verification, Err(MidgeError::Timeout(_))));
        assert!(
            elapsed < Duration::from_secs(5),
            "caller timeout must not wait for verifier worker: {elapsed:?}"
        );
        assert!(matches!(ddl_error, MidgeError::Busy(_)));
        assert!(matches!(write_error, MidgeError::Busy(_)));

        fail::remove("midge::verification::after_barrier_acquired");
        scenario.teardown();
        engine
            .shutdown(Duration::from_secs(2))
            .expect("shutdown verified engine");
    }

    #[test]
    fn should_release_verification_barrier_when_acquire_response_is_lost() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();

        let temp_dir = tempfile::tempdir().expect("create temp directory");
        let mut engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build local options"),
        )
        .expect("open local engine");
        let (entered, hold) = hold_verification("midge::verification::before_barrier_response");

        // Act
        let verification = time_out_held_verification(&engine, &entered);
        hold.release();
        let retry_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match engine.create_column_family("after-lost-response") {
                Ok(_) => break,
                Err(MidgeError::Busy(_)) if Instant::now() < retry_deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("orphaned verification barrier was not released: {error}"),
            }
        }

        // Assert
        assert!(matches!(verification, Err(MidgeError::Timeout(_))));

        fail::remove("midge::verification::before_barrier_response");
        scenario.teardown();
        engine
            .shutdown(Duration::from_secs(2))
            .expect("shutdown after barrier cleanup");
    }

    type UseAfterProbe = [Result<(), MidgeError>; 3];

    /// Hold a sync commit in its fsync, let `probe` time out behind it, then
    /// finish the fsync. Returns the next commit, the next verification and
    /// the shutdown.
    fn use_engine_after_a_probe_timed_out_behind_a_slow_sync(
        options: impl FnOnce(&Path) -> OpenOptions,
        durability: WriteOptions,
        probe: impl Fn(&Engine) -> bool,
    ) -> UseAfterProbe {
        let _guard = FAILPOINT_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();
        let temp_dir = tempfile::tempdir().expect("create temp directory");
        let mut engine = Engine::open(options(temp_dir.path())).expect("open engine");
        let cf = engine.get_column_family("default").expect("default").id();
        let write = |key: &[u8]| {
            let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
            tx.put(key.to_vec(), b"value".to_vec(), None)?;
            tx.commit(durability)
        };
        let (entered, entry) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel::<()>(1);
        let held = Mutex::new(held);
        let point = "midge::wal::before_physical_sync";
        fail::cfg_callback(point, move || {
            let _ = entered.try_send(());
            let _ = held.lock().unwrap().recv_timeout(Duration::from_secs(5));
        })
        .expect("hold the fsync");
        let timed_out = std::thread::scope(|scope| {
            let slow = scope.spawn(|| write(b"slow"));
            entry.recv_timeout(Duration::from_secs(5)).expect("fsync");
            let timed_out = probe(&engine);
            // Let the caller's cleanup reach the runtime before the fsync ends.
            std::thread::sleep(Duration::from_millis(300));
            fail::remove(point);
            release.send(()).expect("finish the fsync");
            slow.join().expect("writer").expect("slow commit succeeds");
            timed_out
        });
        assert!(timed_out, "the probe must time out behind the fsync");
        let deadline = Instant::now() + Duration::from_secs(5);
        let commit = loop {
            match write(b"next") {
                Err(MidgeError::Busy(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                result => break result,
            }
        };
        let verification = engine
            .storage_verifier()
            .verify_storage(Duration::from_secs(30))
            .map(|_| ());
        let shutdown = engine.shutdown(Duration::from_secs(5));
        scenario.teardown();
        [commit, verification, shutdown]
    }

    fn local_options(path: &Path) -> OpenOptions {
        OpenOptions::local(path).build().expect("local options")
    }

    fn cloud_options(path: &Path) -> OpenOptions {
        OpenOptions::cloud_simulated(path, "bucket", "lost-barrier")
            .background_compaction(false)
            .build()
            .expect("cloud options")
    }

    fn verification_times_out(engine: &Engine) -> bool {
        matches!(
            engine
                .storage_verifier()
                .verify_storage(Duration::from_millis(100)),
            Err(MidgeError::Timeout(_))
        )
    }

    fn backup_times_out(engine: &Engine) -> bool {
        let parent = tempfile::tempdir().expect("backup parent");
        matches!(
            engine.backup_to(parent.path().join("backup"), Duration::from_millis(100)),
            Err(MidgeError::Timeout(_))
        )
    }

    #[test]
    fn should_accept_writes_when_a_verification_timed_out_behind_a_slow_wal_sync() {
        // Arrange
        let options = local_options;

        // Act
        let outcome = use_engine_after_a_probe_timed_out_behind_a_slow_sync(
            options,
            WriteOptions::sync(),
            verification_times_out,
        );

        // Assert
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    }

    #[test]
    fn should_accept_writes_when_a_backup_timed_out_behind_a_slow_wal_sync() {
        // Arrange
        let options = local_options;

        // Act
        let outcome = use_engine_after_a_probe_timed_out_behind_a_slow_sync(
            options,
            WriteOptions::sync(),
            backup_times_out,
        );

        // Assert
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    }

    #[test]
    fn should_accept_cloud_writes_when_a_verification_timed_out_behind_a_slow_wal_sync() {
        // Arrange
        let options = cloud_options;

        // Act
        let outcome = use_engine_after_a_probe_timed_out_behind_a_slow_sync(
            options,
            WriteOptions::cloud_strict(),
            verification_times_out,
        );

        // Assert
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    }

    #[test]
    fn should_retain_primary_lease_when_shutdown_overlaps_timed_out_verification() {
        // Arrange
        let _guard = FAILPOINT_TEST_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scenario = fail::FailScenario::setup();

        let temp_dir = tempfile::tempdir().expect("create temp directory");
        let mut engine = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build local options"),
        )
        .expect("open local engine");
        let (entered, hold) = hold_verification("midge::verification::after_barrier_acquired");
        let verification = time_out_held_verification(&engine, &entered);

        // Act
        let shutdown = engine.shutdown(Duration::from_millis(25));
        let competing_open = Engine::open(
            OpenOptions::local(temp_dir.path())
                .build()
                .expect("build competing options"),
        );

        // Assert
        assert!(matches!(verification, Err(MidgeError::Timeout(_))));
        assert!(matches!(shutdown, Err(MidgeError::Timeout(_))));
        assert!(
            matches!(competing_open, Err(MidgeError::LeaseHeld(_))),
            "shutdown released the primary lease while verification still read the path"
        );

        hold.release();
        fail::remove("midge::verification::after_barrier_acquired");
        scenario.teardown();
        drop(engine);

        let reopen_deadline = Instant::now() + Duration::from_secs(3);
        let mut reopened = loop {
            match Engine::open(
                OpenOptions::local(temp_dir.path())
                    .build()
                    .expect("build reopen options"),
            ) {
                Ok(engine) => break engine,
                Err(_) if Instant::now() < reopen_deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("verification reaper did not release the lease: {error}"),
            }
        };
        reopened
            .shutdown(Duration::from_secs(2))
            .expect("shutdown reopened engine");
    }
}

mod transaction_spill_hardening {
    //! Crash before the commit marker of a spilled transaction.

    use crate::common::crash;
    use crate::spill_fixture::{
        assert_spill_members, default_cf, fill_transaction, open_local, read_wal_frames,
        spill_files, spill_shutdown_timeout,
    };
    use cntryl_midge::{TransactionMode, WriteOptions};
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use tempfile::TempDir;

    const CHILD_TEST_NAME: &str =
        "transaction_spill_hardening::should_abort_in_child_process_when_spilled_transaction_commit_is_interrupted";
    const ENV_SCENARIO: &str = "MIDGE_SPILL_CRASH_SCENARIO";
    const ENV_DB_PATH: &str = "MIDGE_SPILL_CRASH_DB_PATH";
    const CHILD_REACHED_SPILL_MARKER: &str = "spill-child-ready";

    #[test]
    fn should_hide_spilled_transaction_when_commit_marker_is_missing() {
        // Arrange
        let temp = TempDir::new().expect("temp dir");

        // Act
        run_spill_child_expect_abort(temp.path());
        expire_crashed_process_lease(temp.path());
        let spill_count = fs::read_to_string(temp.path().join(CHILD_REACHED_SPILL_MARKER))
            .expect("child spill marker")
            .parse::<usize>()
            .expect("spill count");
        let frames = read_wal_frames(&crate::common::open_wal_segment(temp.path()));
        let mut engine = open_local(temp.path(), 8 * 1024);
        assert_spill_members(&engine, "crash", 12, None);
        let remaining_spills = spill_files(temp.path());
        engine
            .shutdown(spill_shutdown_timeout())
            .expect("shutdown recovered engine");

        // Assert
        assert!(
            spill_count > 0,
            "child must have spilled before commit began"
        );
        assert_eq!(frames.members, 11, "every preceding chunk must have landed");
        assert!(
            !frames.committed,
            "the last chunk carries the commit digest"
        );
        assert!(
            remaining_spills.is_empty(),
            "startup must remove crashed transaction spill runs: {remaining_spills:?}"
        );
    }

    #[test]
    fn should_abort_in_child_process_when_spilled_transaction_commit_is_interrupted() {
        // Arrange
        if std::env::var_os(ENV_SCENARIO).is_none() {
            return;
        }
        let db_path = PathBuf::from(std::env::var_os(ENV_DB_PATH).expect("db path env"));
        let engine = open_local(&db_path, 8 * 1024);
        let cf = default_cf(&engine);
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin child transaction");
        fill_transaction(&mut tx, "crash", 12, 8 * 1024);
        let spill_count = spill_files(&db_path).len();
        fs::write(
            db_path.join(CHILD_REACHED_SPILL_MARKER),
            spill_count.to_string(),
        )
        .expect("write child spill marker");

        // Act
        crash::configure_abort_failpoint(
            "midge::wal::spilled_txn_after_ops_append_before_commit",
            "before-commit-marker",
        );
        let _ = tx.commit(WriteOptions::sync());

        // Assert
        panic!("child commit returned without aborting before its commit marker");
    }

    fn run_spill_child_expect_abort(db_path: &Path) {
        let mut command = Command::new(std::env::current_exe().expect("current test executable"));
        command
            .arg("--exact")
            .arg(CHILD_TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV_SCENARIO, "before-commit-marker")
            .env(ENV_DB_PATH, db_path);
        crash::run_child_expect_abort(
            &mut command,
            "before-commit-marker",
            "midge::wal::spilled_txn_after_ops_append_before_commit",
            db_path,
        );
    }

    fn expire_crashed_process_lease(db_path: &Path) {
        let leader_path = db_path.join(".midge_leader");
        let content = fs::read_to_string(&leader_path).expect("read leader record");
        let body = content
            .lines()
            .filter(|line| !line.starts_with("checksum: "))
            .map(|line| {
                if line.starts_with("acquired_at: ") {
                    "acquired_at: 1970-01-01T00:00:00Z"
                } else {
                    line
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let checksum = crc32c::crc32c(body.as_bytes());
        fs::write(&leader_path, format!("{body}checksum: {checksum}\n"))
            .expect("expire crashed process lease");
        crash::clear_crashed_process_acquisition_lock(db_path);
    }
}
