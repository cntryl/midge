//! Refusals can race an independent publisher or precede worker ownership.
use super::*;

#[test]
fn should_keep_backoff_when_an_already_admitted_sibling_publishes() -> MidgeResult<()> {
    // Arrange: four overlapping L0 files and an independent L3 source in one family.
    let mut fixture = PressureFixture::new(5)?;
    let el = &mut fixture.el;
    el.actors.compaction_actor.configure_concurrency(2)?;
    el.actors.compaction_actor.set_l0_file_count_threshold(4);
    let file = el.state.manifest.test_mut().files.last_mut().unwrap();
    file.level = 3;
    let mut sibling = crate::compaction::CompactionPlan::new(0, 3, 4);
    sibling.source_files.push(file.name.clone());
    sibling.input_files.push(file.name.clone());
    publish_test_flush_frontier(el, 0, 81);
    let held = fixture.hold_pressure()?;
    fixture.launch();
    let failed =
        receive_owned_compaction_completion(&fixture.el, &fixture.worker, Instant::now() + WAIT);
    assert!(
        matches!(fixture.el.actors.compaction_actor.worker_error_for_test(),
        Some(MidgeError::ResourceLimit(reason)) if reason.starts_with("immutable file upload"))
    );
    drop(held);
    fixture.el.launch_compaction(sibling)?;
    let next = fixture.el.next_sst_name(0)?;

    // Act: both jobs already own their inputs when the loop observes pressure.
    fixture
        .el
        .handle_runtime_msg(failed, &crossbeam::channel::never());
    complete_compaction(&mut fixture.el, &fixture.worker);
    complete_compaction_publication(&mut fixture.el);
    fixture.el.run_background_compaction_maintenance_if_due();

    // Assert: an older admission cannot prove recovery for the refused merge.
    assert!(fixture
        .el
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.level == 4));
    assert!(!fixture.el.authority.compaction_fence.is_degraded());
    fixture.assert_idle(next);
    fixture.clock.advance(Duration::from_millis(500));
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.publish();
    fixture.assert_idle(next + 1);
    Ok(())
}

#[test]
fn should_defer_automatic_compaction_when_cursor_admission_fails() -> MidgeResult<()> {
    // Arrange: the L1 source exceeds its target and needs a selection cursor.
    let mut fixture = PressureFixture::new(1)?;
    let el = &mut fixture.el;
    el.state.manifest.test_mut().files[0].level = 1;
    publish_test_flush_frontier(el, 0, 81);
    let factory = crate::runtime::event_loop::resources::compaction_sst_factory(
        Arc::clone(&el.state.fs),
        cntryl_midge_core::codec::CompressionPolicy::default(),
    );
    el.actors.compaction_actor = crate::runtime::actors::CompactionActor::new_with_config(
        Arc::new(factory),
        crate::compaction::LeveledCompactionConfig {
            l1_target_size: 1,
            level_multiplier: 1_000_000,
            ..Default::default()
        },
    );
    let baseline = fixture.pool.used();
    let held = fixture
        .pool
        .reserve(fixture.pool.limit() - baseline, "live sibling")?;
    let first = fixture.el.next_sst_name(0)?;

    // Act
    for _ in 0..4 {
        assert_eq!(fixture.el.schedule_cloud_maintenance(), None);
    }

    // Assert: the actor may refuse before submitting a worker.
    fixture.assert_idle(first + 1);
    assert_eq!(fixture.pool.used(), fixture.pool.limit());
    let response = fixture.el.routing.router.register(91_605, "CompactAll");
    CompactionCoordinator::compact_all(&mut fixture.el, 91_605);
    assert!(matches!(response.try_recv(),
        Ok(RuntimeResponse::Error { error: MidgeError::ResourceLimit(message), .. })
            if message.contains("compaction selection cursor")));
    drop(held);
    assert_eq!(fixture.pool.used(), baseline);
    fixture.assert_idle(first + 2);
    fixture.clock.advance(Duration::from_millis(500));
    fixture.el.run_background_compaction_maintenance_if_due();
    complete_compaction(&mut fixture.el, &fixture.worker);
    complete_compaction_publication(&mut fixture.el);
    assert_eq!(fixture.el.state.manifest.files[0].level, 2);
    fixture.assert_idle(first + 3);
    let cursor = fixture.el.actors.compaction_actor.cursor_memory_usage();
    assert!(cursor > 0);
    let owners = fixture.pool.reservation_owners();
    assert_eq!(
        owners
            .iter()
            .find(|owner| owner.name == "compaction selection")
            .unwrap()
            .bytes,
        cursor
    );
    eprintln!("retained selection cursor {cursor}");
    drop(fixture.el);
    assert!(fixture
        .pool
        .reservation_owners()
        .iter()
        .all(|owner| owner.name != "compaction selection"));
    Ok(())
}

#[test]
fn should_keep_overlap_repair_priority_when_only_critical_l0_recovery_is_enabled() -> MidgeResult<()>
{
    // Arrange: the existing global repair pass takes priority over critical L0.
    let mut fixture = PressureFixture::new(4)?;
    let other = *fixture
        .el
        .state
        .column_families
        .keys()
        .find(|&&cf| cf != 0)
        .unwrap();
    // Two files may share a boundary. Three covering the same key require repair.
    fixture.add_overlapping_inputs(other, 3)?;
    let el = &mut fixture.el;
    for file in &mut el.state.manifest.test_mut().files {
        if file.cf_id == other {
            file.level = 1;
        }
    }
    el.state.limits.l0_compaction_trigger = 3;
    publish_test_flush_frontier(el, 0, 81);
    el.state.limits.max_immutable_memtables = 0;
    el.state.set_compaction_enabled(false);
    assert!(el.state.has_critical_l0_debt(0));
    assert!(!el.state.has_critical_l0_debt(other));
    let next = el.next_sst_name(0)?;

    // Act
    fixture.launch();
    let repair = fixture
        .el
        .actors
        .compaction_actor
        .active_same_level_repair();
    fixture.el.state.limits.l0_compaction_trigger = 10;
    complete_compaction(&mut fixture.el, &fixture.worker);
    complete_compaction_publication(&mut fixture.el);

    // Assert
    assert!(repair, "recovery bypassed the existing repair-first rule");
    assert_eq!(
        fixture
            .el
            .state
            .manifest
            .files
            .iter()
            .filter(|f| f.cf_id == other)
            .count(),
        1
    );
    fixture.assert_idle(next);
    Ok(())
}

#[test]
fn should_compact_a_critical_family_when_another_family_has_a_repair_that_always_fails(
) -> MidgeResult<()> {
    // Arrange: one family needs an overlap repair whose input is unreadable.
    let mut fixture = PressureFixture::new(4)?;
    let other = *fixture
        .el
        .state
        .column_families
        .keys()
        .find(|&&cf| cf != 0)
        .unwrap();
    fixture.add_overlapping_inputs(other, 3)?;
    let el = &mut fixture.el;
    let mut damaged = None;
    for file in &mut el.state.manifest.test_mut().files {
        if file.cf_id == other {
            file.level = 1;
            damaged.get_or_insert_with(|| file.name.clone());
        }
    }
    let damaged = damaged.unwrap();
    write_test_file(remote_sst_path_for_test(el, &damaged), b"damaged");
    el.state.limits.l0_compaction_trigger = 3;
    publish_test_flush_frontier(el, 0, 81);
    el.state.limits.max_immutable_memtables = 0;
    assert!(el.state.has_critical_l0_debt(0));
    assert!(!el.state.has_critical_l0_debt(other));
    let critical_inputs = |el: &EventLoop| {
        el.state
            .manifest
            .files
            .iter()
            .filter(|file| file.cf_id == 0 && file.level == 0)
            .count()
    };
    let before = critical_inputs(el);
    let mut attempts = Vec::new();

    // Act: give the scheduler several maintenance periods.
    for _ in 0..5 {
        fixture.clock.advance(Duration::from_mins(2));
        fixture.el.actors.cloud_coordinator.cloud_maintenance.next = MaintenanceTask::Compaction;
        fixture.el.run_background_compaction_maintenance_if_due();
        if fixture.el.actors.compaction_actor.active_count() == 0 {
            attempts.push("idle".to_string());
            continue;
        }
        let repair = fixture
            .el
            .actors
            .compaction_actor
            .active_same_level_repair();
        let message = receive_owned_compaction_completion(
            &fixture.el,
            &fixture.worker,
            Instant::now() + WAIT,
        );
        let error = fixture.el.actors.compaction_actor.worker_error_for_test();
        attempts.push(format!("repair={repair} error={error:?}"));
        fixture
            .el
            .handle_runtime_msg(message, &crossbeam::channel::never());
        complete_compaction_publication(&mut fixture.el);
    }

    // Assert
    assert!(
        critical_inputs(&fixture.el) < before,
        "the critical family was never compacted; attempts: {attempts:#?}"
    );
    Ok(())
}
