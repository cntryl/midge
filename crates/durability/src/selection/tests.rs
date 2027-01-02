use super::*;
use crate::lease::{fs_leader_store::FsLeaderStore, LeaderStore, LeaseClock};
use cntryl_midge_core::io::Fs;
use cntryl_midge_core::simulation::crash_fs::{
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
};
use namespace::{Namespace, Roles};
use std::sync::Arc;

const DATABASE: [u8; 16] = [1; 16];
const WRITER: [u8; 16] = [2; 16];

pub(super) mod cache;
mod cloud;
mod cloud_wal;
mod edits;
mod table_publication;
mod tables;
mod wal;

fn first() -> Root {
    Root {
        database: DATABASE,
        epoch: 1,
        owner: WRITER,
        generation: 1,
        predecessor: [0; 32],
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 4,
        manifest: Reference::from_bytes(Kind::Manifest, [4; 16], b"manifest", None),
        intents: Reference::from_bytes(Kind::Intents, [5; 16], b"intents", None),
        wal: None,
        retired: 0,
        anchor_sequence: 0,
        anchor: [0; 32],
        active: Some(Prefix {
            segment: 1,
            end: 8,
            digest: digest(b"header11"),
        }),
        remote_ancestor: None,
    }
}

fn next(root: &Root) -> Root {
    Root {
        generation: root.generation + 1,
        predecessor: root.identity().unwrap(),
        publication: [9; 16],
        active: Some(Prefix {
            segment: 1,
            end: 12,
            digest: digest(b"header11data"),
        }),
        ..root.clone()
    }
}

#[test]
fn should_refuse_an_invalid_root_when_loading_a_database() {
    // Arrange
    let root = first();
    let encoded = root.encode().unwrap();

    // Act
    let decoded = Root::decode(&encoded, DATABASE).unwrap();

    // Assert
    assert_eq!(decoded, root);
    assert!(Root::decode(&encoded, [8; 16]).is_err());
    for index in 0..encoded.len() {
        assert!(Root::decode(&encoded[..index], DATABASE).is_err());
        let mut damaged = encoded.clone();
        damaged[index] ^= 1;
        assert!(Root::decode(&damaged, DATABASE).is_err());
    }
    let mut padded = encoded;
    padded.push(0);
    assert!(Root::decode(&padded, DATABASE).is_err());
    assert!(Root::decode(&vec![0; MAX_ROOT_BYTES + 1], DATABASE).is_err());
}

#[test]
fn should_reject_invalid_successors_when_advancing_a_root() {
    // Arrange
    let root = first();
    let good = next(&root);
    let mut invalid = vec![good.clone(); 8];
    invalid[0].manifest = root.intents.clone();
    invalid[1].sequence_limit -= 1;
    invalid[2].predecessor = [8; 32];
    invalid[3].active.as_mut().unwrap().end = 7;
    invalid[4].segment_limit -= 1;
    invalid[5].publication = root.publication;
    invalid[6].owner = [8; 16];
    invalid[7].active.as_mut().unwrap().segment = 5;

    // Act
    let replacement = good.validate_after(&root);

    // Assert
    replacement.unwrap();
    for candidate in invalid {
        assert!(candidate.validate_after(&root).is_err(), "{candidate:?}");
    }
    assert!(root.manifest.verify(b"manifest", None).is_ok());
    assert!(root.manifest.verify(b"manifesT", None).is_err());
    assert!(root.manifest.verify(b"manifest", Some("other")).is_err());
    let active = root.active.unwrap();
    active.verify(&b"header11partial"[..]).unwrap();
    assert!(active.verify(&b"header1"[..]).is_err());
    assert!(active.verify(&b"Header11"[..]).is_err());
}

fn initialized(device: &CrashDevice) -> (local::Selector, Root) {
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let owner = Namespace::new(DATABASE, [6; 16], Roles::ALL).unwrap();
    let claim = owner.claim_local(fs.as_ref()).unwrap();
    let lease = Arc::new(FsLeaderStore::new(Arc::clone(&fs), LeaseClock::default()));
    let mut root = first();
    root.epoch = lease
        .acquire_leadership(&hex::encode(WRITER))
        .unwrap()
        .epoch;
    let selector = local::Selector::initialize(fs, lease, claim, root.clone()).unwrap();
    (selector, root)
}

#[test]
fn should_require_the_selected_root_when_recovering_after_success() {
    // Arrange
    let device = CrashDevice::new();
    let (mut selector, first) = initialized(&device);
    let selected = next(&first);

    // Act
    selector.publish(selected.clone()).unwrap();
    let replay = selector.publish(next(&first));
    device.power_loss_with(|_| 0);

    // Assert
    assert!(replay.is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), selected);
    let mut files = device.files();
    files.insert(STAGED_ROOT.into(), first.encode().unwrap());
    files.get_mut(ROOT).unwrap().pop();
    let torn = CrashDevice::with_files(&files);
    assert!(local::read(&torn.fs(), DATABASE).is_err());
    files.remove(ROOT);
    assert!(local::read(&CrashDevice::with_files(&files).fs(), DATABASE).is_err());
}

#[test]
fn should_fence_publication_when_a_root_replacement_fails() {
    for (op, path) in [
        (FaultOp::Write, STAGED_ROOT),
        (FaultOp::Sync, STAGED_ROOT),
        (FaultOp::Rename, STAGED_ROOT),
        (FaultOp::SyncDir, ""),
    ] {
        for effect in [FaultEffect::Before, FaultEffect::After] {
            // Arrange
            let device = CrashDevice::new();
            let (mut selector, first) = initialized(&device);
            let selected = next(&first);
            let fault = device.inject(Fault {
                op,
                path: path.into(),
                nth: 1,
                effect,
                error: FaultError::Io,
            });

            // Act
            let result = selector.publish(selected.clone());
            assert!(device.fired(fault), "{op:?} {effect:?}");
            let retry = selector.publish(selected.clone());
            device.power_loss_with(|_| 0);
            let recovered = local::read(&device.fs(), DATABASE).unwrap();

            // Assert
            assert!(result.is_err());
            assert!(matches!(retry, Err(MidgeError::Fenced(_))));
            if op == FaultOp::SyncDir && effect == FaultEffect::After {
                assert_eq!(recovered, selected);
            } else {
                assert_eq!(recovered, first);
            }
        }
    }
}
