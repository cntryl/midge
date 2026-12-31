use super::*;
use crate::selection::namespace::{Namespace, Roles};
use crate::selection::remote::RemoteStores;
use crate::selection::wal::SegmentWriter;
use cntryl_midge_storage::cloud::BlockingCloud;
use std::sync::Barrier;

struct Stores {
    backing: [SimulatedObjectStore; 3],
    cloud: [Arc<CloudStorage>; 3],
}

impl Stores {
    fn new() -> Self {
        let backing = std::array::from_fn(|_| SimulatedObjectStore::versioned(Schedule::Eager));
        let cloud = std::array::from_fn(|index| {
            Arc::new(CloudStorage::new(
                Arc::new(backing[index].process()),
                "db".to_owned(),
            ))
        });
        Self { backing, cloud }
    }

    fn control(&self, roles: [usize; 3], clock: &SimulatedClock) -> ControlStore {
        ControlStore::with_stores(
            RemoteStores::new(
                Arc::clone(&self.cloud[roles[0]]),
                Arc::clone(&self.cloud[roles[1]]),
                Arc::clone(&self.cloud[roles[2]]),
            ),
            DATABASE,
            Arc::new(clock.clone()),
            Duration::from_secs(30),
            Duration::from_secs(2),
        )
        .unwrap()
    }

    fn claims(&self, deadline: &OperationDeadline) -> [Option<Namespace>; 3] {
        std::array::from_fn(|index| {
            Namespace::read_cloud(&self.cloud[index], "", deadline).unwrap()
        })
    }
}

fn expected_roles(index: usize, mapping: [usize; 3]) -> Option<Roles> {
    let mut roles = None;
    for (position, role) in [Roles::CONTROL, Roles::WAL, Roles::SST]
        .into_iter()
        .enumerate()
    {
        if mapping[position] == index {
            roles = Some(roles.map_or(role, |current: Roles| current | role));
        }
    }
    roles
}

#[test]
fn should_claim_the_exact_roles_for_each_cloud_store_colocation_shape() -> MidgeResult<()> {
    let deadline = OperationDeadline::unbounded();

    for mapping in [[0, 0, 0], [0, 0, 1], [0, 1, 0], [0, 1, 1], [0, 1, 2]] {
        // Arrange
        let stores = Stores::new();
        let source = stores.control(mapping, &SimulatedClock::new());

        // Act
        let _writer = source.initialize([7; 16], cloud_root(), &deadline)?;

        // Assert
        let claims = stores.claims(&deadline);
        for (index, expected) in (0..3).map(|index| (index, expected_roles(index, mapping))) {
            let claim = claims[index];
            assert_eq!(
                claim.is_some(),
                expected.is_some(),
                "mapping {mapping:?}, store {index}"
            );
            if let Some(roles) = expected {
                assert_eq!(
                    claim,
                    Some(Namespace::new(DATABASE, [7; 16], roles)?),
                    "mapping {mapping:?}, store {index}"
                );
            }
        }
        assert_eq!(source.read(&deadline)?.database, DATABASE);
    }
    Ok(())
}

#[test]
fn should_leave_every_store_vacant_when_table_storage_has_no_object_versions() {
    for mapping in [[2, 2, 2], [0, 1, 2]] {
        // Arrange
        let stores = Stores::new();
        stores.backing[2].suspend_versioning();
        let source = stores.control(mapping, &SimulatedClock::new());

        // Act
        let refused = source.initialize([7; 16], cloud_root(), &OperationDeadline::unbounded());

        // Assert
        let error = refused.err().expect("tables need immutable versions");
        assert!(
            matches!(&error, MidgeError::NotSupported(reason) if reason.contains("enable object versioning")),
            "{error:?}"
        );
        for (index, store) in stores.backing.iter().enumerate() {
            assert!(
                store.image().objects.is_empty(),
                "mapping {mapping:?}, store {index}"
            );
        }
    }
}

#[test]
fn should_refuse_split_bootstrap_on_residue_without_mutating_other_stores() -> MidgeResult<()> {
    // Arrange
    let stores = Stores::new();
    let source = stores.control([0, 1, 2], &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    BlockingCloud::new(&stores.cloud[1], &deadline).put_with_precondition(
        "orphan",
        vec![42],
        &cntryl_midge_storage::StoragePrecondition::IfAbsent,
    )?;
    let before: Vec<_> = stores
        .backing
        .iter()
        .map(SimulatedObjectStore::image)
        .collect();

    // Act
    let result = source.initialize([7; 16], cloud_root(), &deadline);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::CompatibilityError(_))),
        "residue in the WAL store must reject bootstrap"
    );
    for (index, image) in before.iter().enumerate() {
        assert_eq!(
            stores.backing[index].image().objects,
            image.objects,
            "store {index}"
        );
    }
    Ok(())
}

#[test]
fn should_refuse_role_or_attempt_mismatch_without_mutating_other_stores() -> MidgeResult<()> {
    for (attempt, roles) in [([99; 16], Roles::WAL), ([7; 16], Roles::SST)] {
        // Arrange
        let stores = Stores::new();
        let source = stores.control([0, 1, 2], &SimulatedClock::new());
        let deadline = OperationDeadline::unbounded();
        Namespace::new(DATABASE, attempt, roles)?.claim_cloud(&stores.cloud[1], "", &deadline)?;
        let before: Vec<_> = stores
            .backing
            .iter()
            .map(SimulatedObjectStore::image)
            .collect();

        // Act
        let result = source.initialize([7; 16], cloud_root(), &deadline);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::CompatibilityError(_))),
            "data claim {attempt:?}/{roles:?} must reject the split bootstrap"
        );
        for (index, image) in before.iter().enumerate() {
            assert_eq!(
                stores.backing[index].image().objects,
                image.objects,
                "data claim {attempt:?}/{roles:?}, store {index}"
            );
        }
    }
    Ok(())
}

#[test]
fn should_refuse_a_second_control_even_when_the_creation_attempt_is_reused() -> MidgeResult<()> {
    // Arrange
    let stores = Stores::new();
    let clock = SimulatedClock::new();
    let first = stores.control([0, 1, 2], &clock);
    let other = SimulatedObjectStore::versioned(Schedule::Eager);
    let second = ControlStore::with_stores(
        RemoteStores::new(
            Arc::new(CloudStorage::new(Arc::new(other.process()), "db".into())),
            stores.cloud[1].clone(),
            stores.cloud[2].clone(),
        ),
        DATABASE,
        Arc::new(clock),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )?;
    let deadline = OperationDeadline::unbounded();
    let mut writer = first.initialize([7; 16], cloud_root(), &deadline)?;
    let before = stores.backing.each_ref().map(SimulatedObjectStore::image);

    // Act
    let result = second.initialize([7; 16], cloud_root(), &deadline);

    // Assert
    assert!(
        result.is_err(),
        "two controls selected the same data prefixes"
    );
    assert_eq!(other.keys(), Vec::<String>::new());
    for (store, image) in stores.backing.iter().zip(before) {
        assert_eq!(store.image().objects, image.objects);
    }
    writer.renew(&deadline)?;
    assert_eq!(first.read(&deadline)?.database, DATABASE);
    Ok(())
}

#[test]
fn should_allow_only_one_control_to_claim_shared_data_namespaces() -> MidgeResult<()> {
    // Arrange
    let wal_backing = SimulatedObjectStore::versioned(Schedule::Eager);
    let shared_wal = Arc::new(CloudStorage::new(
        Arc::new(wal_backing.process()),
        "db".into(),
    ));
    let shared_sst_backing = SimulatedObjectStore::versioned(Schedule::Eager);
    let shared_sst = Arc::new(CloudStorage::new(
        Arc::new(shared_sst_backing.process()),
        "db".into(),
    ));
    let make = |backing: &SimulatedObjectStore| {
        ControlStore::with_stores(
            RemoteStores::new(
                Arc::new(CloudStorage::new(Arc::new(backing.process()), "db".into())),
                Arc::clone(&shared_wal),
                Arc::clone(&shared_sst),
            ),
            DATABASE,
            Arc::new(SimulatedClock::new()),
            Duration::from_secs(30),
            Duration::from_secs(2),
        )
        .unwrap()
    };
    let first = make(&SimulatedObjectStore::versioned(Schedule::Eager));
    let second = make(&SimulatedObjectStore::versioned(Schedule::Eager));
    let start = Barrier::new(2);
    let deadline = OperationDeadline::unbounded();

    // Act
    let results = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            start.wait();
            first.initialize([7; 16], cloud_root(), &deadline)
        });
        let b = scope.spawn(|| {
            start.wait();
            second.initialize([8; 16], cloud_root(), &deadline)
        });
        [a.join().unwrap(), b.join().unwrap()]
    });

    // Assert
    assert_ne!(
        results[0].is_ok(),
        results[1].is_ok(),
        "exactly one control may claim the shared WAL and SST namespaces"
    );
    let winner = if results[0].is_ok() { [7; 16] } else { [8; 16] };
    assert_eq!(
        Namespace::read_cloud(&shared_wal, "", &deadline)?,
        Some(Namespace::new(DATABASE, winner, Roles::WAL)?)
    );
    assert_eq!(
        Namespace::read_cloud(&shared_sst, "", &deadline)?,
        Some(Namespace::new(DATABASE, winner, Roles::SST)?)
    );
    Ok(())
}

#[test]
fn should_recover_the_published_segment_from_the_wal_store() -> MidgeResult<()> {
    // Arrange
    let stores = Stores::new();
    let source = stores.control([0, 1, 2], &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let mut writer = source.initialize([7; 16], cloud_root(), &deadline)?;
    let root = source.read(&deadline)?;
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None)?;
    segment.append(
        super::super::wal::batch(1, 1),
        [Ok([super::super::wal::row(2)])],
    )?;
    let (bytes, prefix, summary) = segment.seal()?;
    let staged = writer
        .upload_plan()?
        .stage(&bytes, prefix, None, &deadline)?;
    writer.publish_wal([8; 16], &staged, &deadline)?;
    assert_eq!(writer.wal_tip(), Some(summary.link));

    // Act
    let mut rows = Vec::new();
    let selected = source.replay(&deadline, |_, row| {
        rows.push(row);
        Ok(())
    })?;

    // Assert
    assert!(selected.wal.is_some());
    assert_eq!(rows, [super::super::wal::row(2)]);
    assert!(stores.backing[1]
        .image()
        .objects
        .values()
        .any(|object| object == &bytes));
    assert!(!stores.backing[0]
        .image()
        .objects
        .values()
        .any(|object| object == &bytes));
    assert!(!stores.backing[2]
        .image()
        .objects
        .values()
        .any(|object| object == &bytes));
    Ok(())
}
