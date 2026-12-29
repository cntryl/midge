use super::*;
use cntryl_midge_core::simulation::crash_fs::{
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
};
use std::collections::BTreeMap;

fn owner(database: u8, roles: Roles) -> Namespace {
    Namespace::new([database; 16], [database + 1; 16], roles).unwrap()
}

#[test]
fn should_refuse_residue_before_claiming_an_unmarked_directory() {
    // Arrange
    let files = BTreeMap::from([("wal/segment".to_owned(), vec![1])]);
    let device = CrashDevice::with_files(&files);

    // Act
    let claim = owner(1, Roles::ALL).claim_local(&device.fs());

    // Assert
    assert!(matches!(claim, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(device.files(), files);
}

#[test]
fn should_refuse_the_previous_format_without_replacing_its_namespace() {
    // Arrange
    let claim = owner(1, Roles::ALL);
    let mut prior = claim.encode();
    prior[..8].copy_from_slice(b"MDGENS11");
    let checksum = crc32c::crc32c(&prior[..41]);
    prior[41..].copy_from_slice(&checksum.to_le_bytes());
    let files = BTreeMap::from([(NAMESPACE.to_owned(), prior.to_vec())]);
    let device = CrashDevice::with_files(&files);
    let cloud = CloudStorage::with_mock();
    let deadline = OperationDeadline::unbounded();
    let io = BlockingCloud::new(&cloud, &deadline);
    io.put_with_precondition(NAMESPACE, prior.to_vec(), &StoragePrecondition::IfAbsent)
        .unwrap();

    // Act
    let local = claim.claim_local(&device.fs());
    let remote = claim.claim_cloud(&cloud, "", &deadline);

    // Assert
    assert!(matches!(local, Err(MidgeError::CompatibilityError(_))));
    assert!(matches!(remote, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(device.files(), files);
    assert_eq!(io.get_optional(NAMESPACE).unwrap(), Some(prior.to_vec()));
}

#[test]
fn should_resume_only_the_original_claim_when_directory_sync_is_uncertain() {
    for effect in [FaultEffect::Before, FaultEffect::After] {
        // Arrange
        let device = CrashDevice::new();
        let claim = owner(1, Roles::ALL);
        let fault = device.inject(Fault {
            op: FaultOp::SyncDir,
            path: String::new(),
            nth: 1,
            effect,
            error: FaultError::Io,
        });

        // Act
        let failed = claim.claim_local(&device.fs());
        assert!(device.fired(fault));
        assert!(failed.is_err());
        let original = device.files();
        let other = owner(2, Roles::ALL).claim_local(&device.fs());
        let different_role = owner(1, Roles::WAL).claim_local(&device.fs());
        let different_attempt = Namespace::new([1; 16], [7; 16], Roles::ALL)
            .unwrap()
            .claim_local(&device.fs());

        // Assert
        assert!(other.is_err() && different_role.is_err() && different_attempt.is_err());
        assert_eq!(device.files(), original);
        claim.claim_local(&device.fs()).unwrap();
        device.power_loss_with(|_| 0);
        assert_eq!(device.files(), original);
        assert_eq!(Namespace::read_local(&device.fs()).unwrap(), Some(claim));
    }
}

#[test]
fn should_preserve_a_torn_claim_when_creation_is_retried() {
    // Arrange
    let device = CrashDevice::new();
    let fault = device.inject(Fault {
        op: FaultOp::Write,
        path: NAMESPACE.into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::NoSpace,
    });
    let claim = owner(1, Roles::ALL);
    assert!(claim.claim_local(&device.fs()).is_err());
    assert!(device.fired(fault));
    let torn = device.files();

    // Act
    let retry = claim.claim_local(&device.fs());

    // Assert
    assert!(retry.is_err());
    assert!(torn.contains_key(NAMESPACE));
    assert_eq!(device.files(), torn);
}

#[test]
fn should_allow_one_database_when_independent_controls_race_for_a_shared_prefix() {
    // Arrange
    let cloud = CloudStorage::with_mock();
    let deadline = OperationDeadline::unbounded();
    let owners = [owner(1, Roles::WAL), owner(2, Roles::WAL)];
    let start = std::sync::Barrier::new(2);

    // Act
    let results = std::thread::scope(|scope| {
        owners
            .each_ref()
            .map(|claim| {
                scope.spawn(|| {
                    start.wait();
                    claim.claim_cloud(&cloud, "shared/", &deadline)
                })
            })
            .map(|handle| handle.join().unwrap())
    });

    // Assert
    assert_ne!(results[0].is_ok(), results[1].is_ok(), "{results:?}");
    let winner = owners[usize::from(results[1].is_ok())];
    winner.claim_cloud(&cloud, "shared/", &deadline).unwrap();
    assert_eq!(
        Namespace::read_cloud(&cloud, "shared/", &deadline).unwrap(),
        Some(winner)
    );
    let other = owner(3, Roles::SST);
    assert!(other.claim_cloud(&cloud, "shared/", &deadline).is_err());
    other
        .claim_cloud(&cloud, "shared-sibling/", &deadline)
        .unwrap();
}

#[test]
fn should_refuse_a_cloud_claim_before_writing_into_a_nonempty_prefix() {
    // Arrange
    let cloud = CloudStorage::with_mock();
    let deadline = OperationDeadline::unbounded();
    let io = BlockingCloud::new(&cloud, &deadline);
    io.put_with_precondition("shared/old", vec![42], &StoragePrecondition::IfAbsent)
        .unwrap();

    // Act
    let result = owner(1, Roles::ALL).claim_cloud(&cloud, "shared/", &deadline);

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(
        Namespace::read_cloud(&cloud, "shared/", &deadline).unwrap(),
        None
    );
    assert_eq!(io.get_optional("shared/old").unwrap(), Some(vec![42]));
}
