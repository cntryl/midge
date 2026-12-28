use super::*;
use crate::selection::remote::ControlStore;
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_storage::object_store::{
    Failure, Fate, Operation, Schedule, SimulatedObjectStore,
};
use std::time::Duration;

fn cloud_root() -> Root {
    let mut root = first();
    root.active = None;
    root.manifest.version = Some("manifest-v1".into());
    root.intents.version = Some("intents-v1".into());
    root
}

fn control_fault(fate: Fate) -> Schedule {
    Schedule::Seeded {
        seed: 1,
        fates: vec![fate],
        scope: vec!["db/midge_primary_lease.json".into()],
        operations: vec![Operation::Put],
    }
}

fn control(store: &SimulatedObjectStore, clock: &SimulatedClock) -> ControlStore {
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
fn should_leave_late_publication_unselected_when_another_owner_takes_over() {
    // Arrange
    let store = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let replacement = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let root = cloud_root();
    let mut current = writer.initialize([7; 16], root.clone(), &deadline).unwrap();
    let candidate = Root {
        active: None,
        ..next(&root)
    };
    store.set_schedule(control_fault(Fate::Late));

    // Act
    let result = current.publish(candidate, &deadline);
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
    assert_eq!(landed, 1);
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
    let store = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let writer = control(&store, &clock);
    let deadline = OperationDeadline::unbounded();
    let root = cloud_root();
    let mut current = writer.initialize([7; 16], root.clone(), &deadline).unwrap();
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
    let store = SimulatedObjectStore::eager();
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
    let store = SimulatedObjectStore::eager();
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
