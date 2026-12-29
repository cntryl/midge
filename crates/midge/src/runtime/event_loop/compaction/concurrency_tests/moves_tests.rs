//! Metadata-only promotion through real publication and restart.
use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_table::sst::traits::{DynSstWriter, SstReaderExt};
use std::path::Path;

/// A move must never ask for an SST reader or writer. Other filesystem work
/// still uses the real database so journal/intent durability is exercised.
struct NoRewriteFactory(Arc<dyn cntryl_midge_core::io::Fs>);
impl cntryl_midge_table::sst::SstFactory for NoRewriteFactory {
    fn output_fs(&self) -> Arc<dyn cntryl_midge_core::io::Fs> {
        Arc::clone(&self.0)
    }
    fn compaction_scratch_cleanup_verified(&self) -> bool {
        true
    }
    fn create(&self) -> MidgeResult<Box<dyn DynSstWriter>> {
        panic!("move created SST writer")
    }
    fn create_for_compaction(&self, _: ResourceBudget) -> MidgeResult<Box<dyn DynSstWriter>> {
        panic!("move created SST writer")
    }
    fn open(&self, _: &Path) -> MidgeResult<Box<dyn SstReaderExt>> {
        panic!("move opened SST reader")
    }
    fn open_for_compaction(
        &self,
        _: &Path,
        _: ResourceBudget,
    ) -> MidgeResult<Box<dyn SstReaderExt>> {
        panic!("move opened SST reader")
    }
}

fn move_fixture() -> MidgeResult<(ConcurrentFixture, String)> {
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let name = fixture.file(0, 1, b"key", b"value", 2)?;
    fixture.persist()?;
    let factory = Arc::new(NoRewriteFactory(cntryl_midge_core::io::subdirectory(
        Arc::clone(&fixture.event_loop.state.fs),
        "sst",
    )));
    let mut actor = crate::runtime::actors::CompactionActor::new_with_config(
        factory,
        crate::compaction::LeveledCompactionConfig::default(),
    );
    actor.set_execution_limits(64 * 1024, 16 * 1024 * 1024);
    actor.configure_concurrency(2)?;
    fixture.event_loop.actors.compaction_actor = actor;
    Ok((fixture, name))
}

fn range_tombstone_file(fixture: &mut ConcurrentFixture) -> MidgeResult<String> {
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"m".to_vec(), b"stale".to_vec(), 1, None)?;
    source.delete_range_with_seq(b"a", b"z", 2)?;
    fixture.flush_table(0, source, 2)
}

fn current_level(fixture: &ConcurrentFixture, name: &str) -> u32 {
    let files = &fixture.event_loop.state.manifest.files;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].name, name);
    assert!(fixture.event_loop.state.manifest.retired_ssts.is_empty());
    assert!(fixture.directory.path().join(name).exists());
    files[0].level
}

fn durable_level(fixture: &ConcurrentFixture, name: &str) -> MidgeResult<u32> {
    use cntryl_midge_durability::selection::{local, Catalog};
    let fs = fixture.event_loop.state.fs.as_ref();
    let root = local::salvage_wal(fs, |_| Ok(()))?;
    let catalog = Catalog::read(fs, &root)?;
    assert_eq!(catalog.pending_count(), 0);
    let mut tables = catalog.tables();
    let (level, table) = tables.next().expect("one live SST");
    assert!(tables.next().is_none());
    assert_eq!(table.id().name(), name);
    assert!(!catalog.retired(table.id().table));
    Ok(level)
}

struct HeldPublication {
    entered: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}
impl HeldPublication {
    fn new() -> Self {
        let (entered_tx, entered) = crossbeam::channel::bounded(1);
        let (release, released) = crossbeam::channel::bounded(1);
        fail::cfg_callback(
            "slice7::after_compaction_output_durable_before_manifest_publish",
            move || {
                entered_tx.send(()).unwrap();
                released.recv().unwrap();
            },
        )
        .unwrap();
        Self { entered, release }
    }
}
impl Drop for HeldPublication {
    fn drop(&mut self) {
        let _ = self.release.try_send(());
    }
}

#[test]
fn should_promote_existing_l0_identity_without_reading_or_writing_sst_bytes() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange
    let (mut fixture, name) = move_fixture()?;
    fixture.assert_rows(&[(b"key", b"value")])?;
    let original = std::fs::read(fixture.directory.path().join(&name))?;
    // Act
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&name, 0, 1))?;
    fixture.drain();
    // Assert: the original level-zero object name is now logically level one.
    // The refusing factory proves no compaction reader/writer was constructed.
    assert_eq!(current_level(&fixture, &name), 1);
    assert_eq!(
        std::fs::read(fixture.directory.path().join(&name))?,
        original
    );
    assert_eq!(durable_level(&fixture, &name)?, 1);
    fixture.assert_rows(&[(b"key", b"value")])?;
    fixture.restart(&[(b"key", b"value")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_preserve_range_tombstone_visibility_after_identity_move() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let name = range_tombstone_file(&mut fixture)?;
    let factory = Arc::new(NoRewriteFactory(cntryl_midge_core::io::subdirectory(
        Arc::clone(&fixture.event_loop.state.fs),
        "sst",
    )));
    let mut actor = crate::runtime::actors::CompactionActor::new_with_config(
        factory,
        crate::compaction::LeveledCompactionConfig::default(),
    );
    actor.set_execution_limits(64 * 1024, 16 * 1024 * 1024);
    actor.configure_concurrency(2)?;
    fixture.event_loop.actors.compaction_actor = actor;
    fixture.persist()?;
    fixture.assert_rows(&[])?;
    let source = fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .find(|file| file.name == name)
        .unwrap()
        .clone();
    assert!(
        !cntryl_midge_durability::metadata::manifest::validate_move_geometry(
            &fixture.event_loop.state.manifest.files,
            &[source],
            1,
        )?
    );
    let path = fixture.directory.path().join(&name);
    let original = std::fs::read(&path)?;

    // Act
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&name, 0, 1))?;
    fixture.drain();

    // Assert
    assert_eq!(current_level(&fixture, &name), 1);
    assert_eq!(std::fs::read(path)?, original);
    fixture.assert_rows(&[])?;
    fixture.restart(&[])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_retain_live_identity_when_logical_move_is_canceled_before_publication() -> MidgeResult<()>
{
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: the real move worker returns existing immutable names.
        let (mut fixture, name) = move_fixture()?;
        let original = std::fs::read(fixture.directory.path().join(&name))?;
        fixture
            .event_loop
            .launch_compaction(fixture.plan(&name, 0, 1))?;
        let completion = fixture.workers.recv_timeout(HANG_LIMIT).unwrap();
        assert!(matches!(completion, RuntimeMsg::CompactionComplete {
            output_ssts, succeeded: true, ..
        } if output_ssts == [name.clone()]));
        assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 1);

        // Act: shutdown owns the native ticket before any publication begins.
        fixture
            .event_loop
            .actors
            .compaction_actor
            .cancel_and_join_worker(&mut fixture.event_loop.state, None);

        // Assert: the canceled logical edit leaves its exact live SST intact.
        assert_eq!(current_level(&fixture, &name), 0);
        assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 0);
        assert_eq!(durable_level(&fixture, &name)?, 0);
        assert_eq!(
            std::fs::read(fixture.directory.path().join(&name))?,
            original
        );
        fixture.assert_rows(&[(b"key", b"value")])?;
        fixture.restart(&[(b"key", b"value")])
    })
}

#[test]
fn should_admit_later_compactions_when_a_move_expired_before_recording_its_intent(
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: the move finished computing, but its caller has timed out.
        let (mut fixture, name) = move_fixture()?;
        fixture
            .event_loop
            .launch_compaction(fixture.plan(&name, 0, 1))?;
        let completion = fixture.workers.recv_timeout(HANG_LIMIT).unwrap();
        assert!(matches!(
            completion,
            RuntimeMsg::CompactionComplete {
                succeeded: true,
                ..
            }
        ));
        fixture
            .event_loop
            .actors
            .compaction_actor
            .expire_manual_deadline_for_test();

        // Act: the loop polls for the result, because the message can arrive
        // before the worker has returned.
        fixture.drain();
        let level_after_expiry = current_level(&fixture, &name);
        let committed_after_expiry = durable_level(&fixture, &name)?;
        let refused = fixture.event_loop.authority.compaction_fence.is_degraded();
        fixture
            .event_loop
            .launch_compaction(fixture.plan(&name, 0, 1))?;
        fixture.drain();

        // Assert
        assert_eq!((level_after_expiry, committed_after_expiry), (0, 0));
        assert!(!refused, "nothing was written, so nothing is unsettled");
        assert_eq!(current_level(&fixture, &name), 1);
        fixture.restart(&[(b"key", b"value")])
    })
}

#[test]
fn should_delete_rewritten_files_when_the_caller_expired_before_publication() -> MidgeResult<()> {
    assert_expired_rewrite_cleanup(false)
}

#[test]
fn should_preserve_replaced_scratch_when_the_caller_expired_before_publication() -> MidgeResult<()>
{
    assert_expired_rewrite_cleanup(true)
}

fn assert_expired_rewrite_cleanup(replaced: bool) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: the rewrite finished computing, but its caller has timed out.
        let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
        fixture.file(0, 1, b"key", b"v1", 1)?;
        fixture.file(0, 2, b"key", b"v2", 2)?;
        fixture.persist()?;
        let before = fixture.sst_files()?;
        let plan = fixture
            .event_loop
            .actors
            .compaction_actor
            .check_manual_compaction(&fixture.event_loop.state)?
            .expect("two overlapping L0 files");
        fixture.event_loop.launch_compaction(plan)?;
        let completion = fixture.workers.recv_timeout(HANG_LIMIT).unwrap();
        assert!(matches!(
            completion,
            RuntimeMsg::CompactionComplete {
                succeeded: true,
                ..
            }
        ));
        let computed = fixture.sst_files()?;
        let candidate = computed
            .difference(&before)
            .next()
            .expect("new output")
            .clone();
        let path = fixture.directory.path().join(&candidate);
        let mut expected = before;
        let mut replacement = std::fs::read(&path)?;
        if replaced {
            // Keep the exact original extent but replace some of its bytes.
            replacement[0] ^= 1;
            std::fs::write(&path, &replacement)?;
            expected.insert(candidate);
        }
        fixture
            .event_loop
            .actors
            .compaction_actor
            .expire_manual_deadline_for_test();

        // Act
        fixture.drain();

        // Assert
        assert_eq!(fixture.sst_files()?, expected);
        if replaced {
            assert_eq!(std::fs::read(&path)?, replacement);
        }
        fixture.assert_rows(&[(b"key", b"v2")])?;
        fixture.restart(&[(b"key", b"v2")])
    })
}

#[test]
fn should_refuse_later_compactions_when_a_move_commit_loses_its_receipt() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange
    let (mut fixture, name) = move_fixture()?;
    fail::cfg("midge::compaction::lose_promotion_receipt", "return").unwrap();

    // Act
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&name, 0, 1))?;
    fixture.drain();
    fail::remove("midge::compaction::lose_promotion_receipt");

    // Assert
    assert_eq!(current_level(&fixture, &name), 0);
    assert_eq!(durable_level(&fixture, &name)?, 1);
    assert!(fixture.event_loop.authority.compaction_fence.is_degraded());
    fixture.restart(&[(b"key", b"value")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_preserve_newest_l0_visibility_when_hot_sources_overlap_cold_predecessors(
) -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: the newest file is hot and the target is empty, but both
    // overlapping L0 sources must be selected and rewritten together.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    fixture
        .event_loop
        .actors
        .compaction_actor
        .set_execution_limits(64 * 1024, 16 * 1024 * 1024);
    let older = fixture.file(0, 1, b"key", b"v1", 1)?;
    let newer = fixture.file(0, 2, b"key", b"v2", 2)?;
    fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .find(|file| file.name == newer)
        .unwrap()
        .read_count
        .store(100, Ordering::Relaxed);
    fixture.persist()?;
    fixture.assert_rows(&[(b"key", b"v2")])?;
    let plan = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .expect("legal L0 source plan");
    assert!(plan.source_files.contains(&older));
    assert!(plan.source_files.contains(&newer));
    // Act
    fixture.event_loop.launch_compaction(plan)?;
    fixture.drain();
    // Assert: neither first-hit point reads nor scans can see v1 above v2.
    assert!(!fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.name == newer));
    fixture.assert_rows(&[(b"key", b"v2")])?;
    fixture.restart(&[(b"key", b"v2")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_retain_live_objects_when_move_publication_acquires_conflicting_target_coverage(
) -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: hold the actual publication worker before its ROOT edit.
    let (mut fixture, source) = move_fixture()?;
    let held = HeldPublication::new();
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&source, 0, 1))?;
    let deadline = Instant::now() + HANG_LIMIT;
    loop {
        fixture.progress();
        if held.entered.try_recv().is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "move publication entered");
        std::thread::sleep(Duration::from_millis(1));
    }
    // Act: simulate another committed edit making the captured target stale.
    let target = fixture.file(1, 2, b"key", b"older", 1)?;
    fixture.persist()?;
    held.release.send(()).unwrap();
    fixture.drain();
    fail::remove("slice7::after_compaction_output_durable_before_manifest_publish");
    // Assert: a stale compare cannot install the losing level change or
    // manufacture retirement. The winning selection is unambiguous on disk.
    assert!(fixture.event_loop.authority.compaction_fence.is_degraded());
    assert_eq!(fixture.event_loop.state.manifest.files.len(), 2);
    assert!(fixture.event_loop.state.manifest.retired_ssts.is_empty());
    let cut = fixture
        .event_loop
        .state
        .wal
        .local_catalog()?
        .selected(HANG_LIMIT)?;
    assert_eq!(cut.catalog().pending_count(), 0);
    for (name, level) in [(source, 0), (target, 1)] {
        assert!(fixture.directory.path().join(&name).exists());
        assert!(cut
            .catalog()
            .tables()
            .any(|(actual, table)| actual == level && table.id().name() == name));
    }
    drop(cut);
    fixture.assert_rows(&[(b"key", b"value")])?;
    fixture.restart(&[(b"key", b"value")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_recover_exact_original_identity_on_each_side_of_the_logical_move_edit() -> MidgeResult<()>
{
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    for (point, level) in [
        ("midge::manifest::inject_no_space_on_move_edit", 0),
        ("midge::compaction::inject_failure_after_manifest_batch", 1),
    ] {
        // Arrange: fail just before the edit, then just after its durable append.
        let (mut fixture, name) = move_fixture()?;
        fail::cfg(point, "return").unwrap();
        // Act
        fixture
            .event_loop
            .launch_compaction(fixture.plan(&name, 0, 1))?;
        fixture.drain();
        fail::remove(point);
        // Assert: neither failure can turn the reused live name into an orphan
        // or retired input. The selected ROOT determines the level on reopen.
        assert_eq!(current_level(&fixture, &name), level);
        assert_eq!(durable_level(&fixture, &name)?, level);
        // Both outcomes are known, so compaction stays available.
        assert!(!fixture.event_loop.authority.compaction_fence.is_degraded());
        if level == 0 {
            fixture
                .event_loop
                .launch_compaction(fixture.plan(&name, 0, 1))?;
            fixture.drain();
            assert_eq!(durable_level(&fixture, &name)?, 1);
        }
        fixture.restart(&[(b"key", b"value")])?;
    }
    scenario.teardown();
    Ok(())
}
