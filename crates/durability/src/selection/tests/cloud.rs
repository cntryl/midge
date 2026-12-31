use super::*;
use crate::selection::remote::ControlStore;
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_storage::object_store::{
    Failure, Fate, Operation, Schedule, SimulatedObjectStore,
};
use std::time::Duration;

mod handoff;
mod split_backup;
mod split_wal;
mod topology;

pub(super) fn cloud_root() -> Genesis {
    Genesis {
        database: DATABASE,
        owner: WRITER,
        epoch: 1,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 4,
    }
}

pub(super) fn control_fault(fate: Fate) -> Schedule {
    Schedule::Seeded {
        seed: 1,
        fates: vec![fate],
        scope: vec!["db/midge_primary_lease.json".into()],
        operations: vec![Operation::Put],
    }
}

/// Long enough for a writer to repeat a change that nobody answers.
pub(super) fn outage() -> OperationDeadline {
    OperationDeadline::from_budget(Duration::from_secs(1))
}

pub(super) fn control(store: &SimulatedObjectStore, clock: &SimulatedClock) -> ControlStore {
    let cloud = Arc::new(CloudStorage::new(
        Arc::new(store.process()),
        "db".to_owned(),
    ));
    ControlStore::new(
        cloud,
        DATABASE,
        Arc::new(clock.clone()),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )
    .unwrap()
}

#[test]
fn should_claim_all_three_roles_when_one_prefix_holds_the_shared_database() -> MidgeResult<()> {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let source = control(&store, &SimulatedClock::new());
    let cloud = CloudStorage::new(Arc::new(store.process()), "db".to_owned());
    let deadline = OperationDeadline::unbounded();

    // Act
    let _writer = source.initialize([7; 16], cloud_root(), &deadline)?;

    // Assert
    assert_eq!(
        Namespace::read_cloud(&cloud, "", &deadline)?,
        Some(Namespace::new(DATABASE, [7; 16], Roles::ALL)?)
    );
    Ok(())
}

#[test]
fn should_reject_writer_acquisition_when_a_shared_prefix_lacks_a_data_role() -> MidgeResult<()> {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    source
        .initialize([7; 16], cloud_root(), &deadline)?
        .release(&deadline)?;
    let mut image = store.image();
    for roles in [
        Roles::CONTROL,
        Roles::CONTROL | Roles::WAL,
        Roles::CONTROL | Roles::SST,
    ] {
        let misplaced = SimulatedObjectStore::versioned(Schedule::Eager);
        let cloud = CloudStorage::new(Arc::new(misplaced.process()), "db".to_owned());
        Namespace::new(DATABASE, [7; 16], roles)?.claim_cloud(&cloud, "", &deadline)?;
        image.objects.extend(misplaced.image().objects);
        let target = SimulatedObjectStore::from_image(Schedule::Eager, &image);

        // Act
        let result = control(&target, &clock).acquire([8; 16], &deadline);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::Corruption(_))),
            "{roles:?}"
        );
        assert_eq!(target.image().objects, image.objects);
    }
    Ok(())
}

#[test]
fn should_leave_no_staged_control_objects_after_a_creation_claim_changes() -> MidgeResult<()> {
    for catalog_edit in [false, true] {
        // Arrange
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let source = control(&objects, &SimulatedClock::new());
        let deadline = OperationDeadline::unbounded();
        let mut writer = source.initialize([7; 16], cloud_root(), &deadline)?;
        replace_shared_claim(&objects, &deadline)?;
        let before = objects.image();

        // Act
        let result = if catalog_edit {
            writer.create_family("new", [8; 16], &deadline).map(|_| ())
        } else {
            writer.reserve([8; 16], 2, 1, &deadline).map(|_| ())
        };

        // Assert
        assert!(result.is_err());
        assert_eq!(
            objects.keys().len(),
            before.objects.len(),
            "staged after losing the claim"
        );
        assert_eq!(objects.image().objects, before.objects);
    }
    Ok(())
}

#[test]
fn should_refuse_renewal_after_the_creation_claim_is_replaced() -> MidgeResult<()> {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let source = control(&objects, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline)?;
    replace_shared_claim(&objects, &deadline)?;
    let before = objects.image();

    // Act
    let result = writer.renew(&deadline);

    // Assert
    assert!(result.is_err(), "renewed under a different creation claim");
    assert_eq!(objects.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_refuse_takeover_with_a_foreign_creation_attempt_for_the_same_database() -> MidgeResult<()>
{
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let source = control(&objects, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    source
        .initialize([7; 16], cloud_root(), &deadline)?
        .release(&deadline)?;
    replace_shared_claim(&objects, &deadline)?;
    let before = objects.image();

    // Act
    let result = source.acquire([8; 16], &deadline);

    // Assert
    assert!(result.is_err(), "acquired under a foreign creation claim");
    assert_eq!(objects.image().objects, before.objects);
    Ok(())
}

fn replace_shared_claim(
    objects: &SimulatedObjectStore,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    use cntryl_midge_storage::cloud::BlockingCloud;
    let prefix = |name: &str| CloudStorage::new(Arc::new(objects.process()), name.into());
    Namespace::new(DATABASE, [99; 16], Roles::ALL)?.claim_cloud(&prefix("other"), "", deadline)?;
    BlockingCloud::new(&prefix("db"), deadline).put_with_headers(
        "NAMESPACE",
        objects.object("other/NAMESPACE").unwrap(),
        vec![],
    )
}

#[test]
fn should_preserve_shared_control_when_catalog_memory_is_busy() {
    use cntryl_midge_core::common::resource_budget::ResourceBudget;

    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let source = control(&store, &clock).with_catalog_budget(&memory);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let before = store.image();
    let busy = memory
        .reserve(memory.limit() - 128, "held by recovery")
        .unwrap();

    // Act
    let refused = writer.create_family("events", [8; 16], &deadline);
    let after = store.image();
    drop(busy);
    let id = writer.create_family("events", [9; 16], &deadline);
    writer.release(&deadline).unwrap();
    let successor = source.acquire([10; 16], &deadline).unwrap();

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(before.objects, after.objects);
    assert_eq!(id.unwrap(), 1);
    assert_eq!(successor.catalog().family_id("events"), Some(1));
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_recover_the_selected_family_incarnation_when_a_drop_reply_is_lost() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let original = writer.create_family("events", [8; 16], &deadline).unwrap();
    store.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));

    // Act
    writer.drop_family(original, [9; 16], &deadline).unwrap();
    store.set_schedule(Schedule::Eager);
    let next = writer.create_family("events", [10; 16], &deadline).unwrap();
    let selected = source.read(&deadline).unwrap();
    writer.release(&deadline).unwrap();
    let fresh = control(&store, &clock);
    let successor = fresh.acquire([11; 16], &deadline).unwrap();

    // Assert
    assert_ne!(original, next);
    assert_eq!(successor.catalog().family_id("events"), Some(next));
    assert_eq!(successor.catalog().family_id("default"), Some(0));
    assert_eq!(selected.manifest.id, [10; 16]);
    assert_eq!(selected.intents.id, selected.manifest.id);
}

#[test]
fn should_refuse_acquisition_before_mutation_when_a_selected_catalog_body_is_damaged() {
    for kind in [Kind::Manifest, Kind::Intents] {
        // Arrange
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let source = control(&store, &clock);
        let deadline = OperationDeadline::unbounded();
        let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
        writer.create_family("events", [8; 16], &deadline).unwrap();
        writer.release(&deadline).unwrap();
        let root = source.read(&deadline).unwrap();
        let selected = if kind == Kind::Manifest {
            root.manifest
        } else {
            root.intents
        };
        let key = format!("db/{}", local::metadata_path(&selected).unwrap().0);
        let mut image = store.image();
        image.objects.get_mut(&key).unwrap()[11] ^= 1;
        let damaged = SimulatedObjectStore::from_image(Schedule::Eager, &image);
        let restarted = control(&damaged, &clock);

        // Act
        let read = restarted.read(&deadline);
        let acquire = restarted.acquire([9; 16], &deadline);

        // Assert
        assert!(read.is_err());
        assert!(acquire.is_err());
        assert_eq!(damaged.image().objects, image.objects);
    }
}

#[test]
fn should_refuse_to_select_unverified_catalog_references_in_a_raw_proposal() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let before = source.read(&deadline).unwrap();
    let mut candidate = writer.proposal([8; 16]).unwrap();
    candidate.manifest.id = [9; 16];
    candidate.intents.id = [9; 16];

    // Act
    let result = writer.publish(candidate, &deadline);

    // Assert
    assert!(
        result.is_err(),
        "selected a manifest that was never uploaded"
    );
    assert_eq!(source.read(&deadline).unwrap(), before);
}

#[test]
fn should_grant_the_final_cut_to_one_replacement_even_when_acceptance_loses_its_reply() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let incumbent = control(&store, &clock);
    let replacement = control(&store, &clock);
    let contender = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = incumbent
        .initialize([7; 16], cloud_root(), &deadline)
        .unwrap();
    let mut drained = writer.proposal([8; 16]).unwrap();
    drained.sequence_limit += 128;
    writer.publish(drained.clone(), &deadline).unwrap();
    writer.offer_handoff([9; 16], &drained, &deadline).unwrap();
    let first = replacement.pending_handoff([9; 16], &deadline).unwrap();
    let duplicate = contender.pending_handoff([9; 16], &deadline).unwrap();
    let wrong_owner = contender.pending_handoff([10; 16], &deadline);
    let competing_claim = contender.acquire([10; 16], &deadline);
    assert_eq!(first.selected(), &drained);
    store.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));

    // Act
    let mut accepted = first.accept(&deadline).unwrap();
    store.set_schedule(Schedule::Eager);
    let repeated = duplicate.accept(&deadline);
    let next = accepted.proposal([11; 16]).unwrap();
    accepted.publish(next.clone(), &deadline).unwrap();

    // Assert
    assert!(wrong_owner.is_err());
    assert!(competing_claim.is_err());
    assert!(repeated.is_err(), "both acceptors received write authority");
    assert_eq!(next.owner, [9; 16]);
    assert_eq!(next.epoch, drained.epoch + 1);
    assert_eq!(next.predecessor, drained.identity().unwrap());
    assert_eq!(next.sequence_limit, drained.sequence_limit);
    assert_eq!(incumbent.read(&deadline).unwrap(), next);
    assert!(replacement.pending_handoff([9; 16], &deadline).is_err());
}

#[test]
fn should_refuse_a_handoff_for_an_earlier_selection_without_mutating_control() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let earlier = source.read(&deadline).unwrap();
    let last = writer.proposal([8; 16]).unwrap();
    writer.publish(last.clone(), &deadline).unwrap();
    let before = store.image();

    // Act
    let rejected = writer.offer_handoff([9; 16], &earlier, &deadline);

    // Assert
    assert!(rejected.is_err());
    assert!(source.pending_handoff([9; 16], &deadline).is_err());
    assert_eq!(source.read(&deadline).unwrap(), last);
    assert_eq!(store.image().objects, before.objects);
}

#[test]
fn should_fence_a_delayed_handoff_acceptance_after_takeover() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let source = control(&store, &clock);
    let target = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let writer = source.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let initial = source.read(&deadline).unwrap();
    writer.offer_handoff([9; 16], &initial, &deadline).unwrap();
    let delayed = target.pending_handoff([9; 16], &deadline).unwrap();
    let stale = target.pending_handoff([9; 16], &deadline).unwrap();
    store.set_schedule(control_fault(Fate::Late));

    // Act
    let result = delayed.accept(&deadline);
    store.set_schedule(Schedule::Eager);
    clock.advance(Duration::from_secs(34));
    let mut winner = target.acquire([10; 16], &deadline).unwrap();
    let landed = store.land_late_effects();
    let candidate = winner.proposal([11; 16]).unwrap();
    winner.publish(candidate.clone(), &deadline).unwrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
    assert_eq!(landed, 1);
    assert!(matches!(
        stale.accept(&deadline),
        Err(MidgeError::Fenced(_))
    ));
    assert!(target.pending_handoff([9; 16], &deadline).is_err());
    assert_eq!(source.read(&deadline).unwrap(), candidate);
}

#[test]
fn should_allocate_after_the_last_confirmed_range_when_a_delayed_claim_loses_to_takeover() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let control = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut current = control
        .initialize([7; 16], cloud_root(), &deadline)
        .unwrap();
    store.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));
    let first = current.reserve([8; 16], 16, 8, &deadline).unwrap();
    let confirmed = control.read(&deadline).unwrap();
    store.set_schedule(control_fault(Fate::Late));

    // Act
    let uncertain = current.reserve([9; 16], 64, 8, &outage());
    store.set_schedule(Schedule::Eager);
    let retry = current.reserve([10; 16], 8, 8, &deadline);
    clock.advance(Duration::from_secs(34));
    let mut next = control.acquire([11; 16], &deadline).unwrap();
    let second = next.reserve([12; 16], 8, 0, &deadline).unwrap();
    let late = store.land_late_effects();

    // Assert
    assert_eq!(first.selection, confirmed.identity().unwrap());
    assert_eq!(first.sequences, Some(17..=32));
    assert_eq!(first.segments, Some(5..=12));
    assert!(matches!(uncertain, Err(MidgeError::OutcomeUnknown(_))));
    assert!(matches!(retry, Err(MidgeError::Fenced(_))));
    assert_eq!(second.sequences, Some(33..=40));
    assert_eq!(second.segments, None);
    assert!(late > 1, "no repeated copy may displace the successor");
    assert_eq!(
        second.selection,
        control.read(&deadline).unwrap().identity().unwrap()
    );
}

#[test]
fn should_leave_late_publication_unselected_when_another_owner_takes_over() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let replacement = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut current = writer.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = writer.read(&deadline).unwrap();
    let candidate = Root {
        active: None,
        ..next(&root)
    };
    store.set_schedule(control_fault(Fate::Late));

    // Act
    let result = current.publish(candidate, &outage());
    store.set_schedule(Schedule::Eager);
    assert!(replacement.acquire([8; 16], &deadline).is_err());
    clock.advance(Duration::from_secs(34));
    let mut next_owner = replacement.acquire([8; 16], &deadline).unwrap();
    let landed = store.land_late_effects();
    let recovered = replacement.read(&deadline).unwrap();

    // Assert
    assert!(
        matches!(result, Err(MidgeError::OutcomeUnknown(_))),
        "{result:?}"
    );
    assert!(landed > 1, "no repeated copy may displace the successor");
    assert_eq!(recovered, root);
    assert!(matches!(
        current.renew(&deadline),
        Err(MidgeError::Fenced(_))
    ));
    next_owner.renew(&deadline).unwrap();
    let mut successor = next_owner.proposal([6; 16]).unwrap();
    successor.sequence_limit += 10;
    next_owner.publish(successor.clone(), &deadline).unwrap();
    next_owner.release(&deadline).unwrap();
    assert_eq!(replacement.read(&deadline).unwrap(), successor);
    assert!(store.object("db/midge_primary_lease.json").is_some());
}

#[test]
fn should_resolve_a_lost_reply_only_from_the_exact_selected_publication() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut current = writer.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let root = writer.read(&deadline).unwrap();
    let candidate = Root {
        active: None,
        ..next(&root)
    };
    store.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));

    // Act
    let result = current.publish(candidate.clone(), &deadline);
    let selected = writer.read(&deadline).unwrap();

    // Assert
    result.unwrap();
    assert_eq!(selected, candidate);
    store.set_schedule(Schedule::Eager);
    let stale = Root {
        active: None,
        ..next(&root)
    };
    assert!(current.publish(stale, &deadline).is_err());
    current.renew(&deadline).unwrap();
    assert_eq!(writer.read(&deadline).unwrap(), candidate);
}

#[test]
fn should_refuse_changed_selected_bytes_even_when_an_older_remote_root_survives() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut current = writer.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let candidate = current.proposal([9; 16]).unwrap();
    let path = format!("db/roots/{}", hex::encode(candidate.identity().unwrap()));
    current.publish(candidate, &deadline).unwrap();
    let mut image = store.image();
    image.objects.get_mut(&path).unwrap()[12] ^= 1;
    let restarted = SimulatedObjectStore::from_image(Schedule::Eager, &image);

    // Act
    let result = control(&restarted, &clock).read(&deadline);

    // Assert
    assert!(result.is_err());
    assert_eq!(restarted.image().objects, image.objects);
}

#[test]
fn should_refuse_to_recreate_a_missing_cloud_control_over_existing_objects() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    writer.initialize([7; 16], cloud_root(), &deadline).unwrap();
    clock.advance(Duration::from_secs(35));
    let mut image = store.image();
    image.objects.remove("db/midge_primary_lease.json").unwrap();
    let restarted = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    let writer = control(&restarted, &clock);

    // Act
    let second = writer.initialize([7; 16], cloud_root(), &deadline);

    // Assert
    assert!(second.is_err());
    assert_eq!(restarted.image().objects, image.objects);
}

#[cfg(feature = "failpoints")]
#[test]
fn should_expire_only_the_proposed_lease_when_an_acquisition_reply_is_lost() {
    // Arrange: the write is applied, but the deadline ends before readback.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    clock.advance(Duration::from_mins(5));
    let source = control(&store, &clock);
    let budget = Duration::from_millis(300);
    fail::cfg_callback("midge::selection::after_control_put", move || {
        std::thread::sleep(budget);
    })
    .unwrap();

    // Act
    let bounded = OperationDeadline::from_budget(budget);
    let lost = source.initialize([7; 16], cloud_root(), &bounded);
    fail::remove("midge::selection::after_control_put");
    let deadline = OperationDeadline::unbounded();
    let successor = source.acquire([11; 16], &deadline);
    let held = source.acquire([12; 16], &deadline);
    scenario.teardown();

    // Assert: a retry needs no wait, and a confirmed lease stays protected.
    assert!(matches!(lost, Err(MidgeError::OutcomeUnknown(_))));
    assert!(successor.is_ok(), "{:?}", successor.err());
    assert!(matches!(held, Err(MidgeError::LeaseHeld(_))));
}
