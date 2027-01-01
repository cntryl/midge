//! An edit keeps most entries of the catalog. Its cost should be one pass over
//! them, not one for every check on the way.
use super::*;
use crate::selection::{table::unverified_for_test, Prefix};
use cntryl_midge_core::simulation::crash_fs::CrashDevice;

const TABLES: u64 = 200;

fn id(index: u64) -> Identity {
    let mut id = [1; 16];
    id[..8].copy_from_slice(&index.to_be_bytes());
    id
}

/// A local selection of many tables, with its encoded objects on `fs`.
fn selected(fs: &dyn Fs) -> (Root, Catalog) {
    let (mut root, mut catalog, _) = Genesis {
        database: [1; 16],
        owner: [2; 16],
        epoch: 1,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 4,
    }
    .prepare()
    .unwrap();
    root.active = Some(Prefix {
        segment: 1,
        end: 1,
        digest: [1; 32],
    });
    for index in 0..TABLES {
        let table = unverified_for_test(id(index));
        catalog
            .live
            .tables
            .insert(id(index), Placement { level: 1, table });
    }
    let previous = catalog.clone();
    catalog
        .prepare(&previous, &mut root)
        .unwrap()
        .store(fs, &root)
        .unwrap();
    (root, catalog)
}

fn size(root: &Root) -> usize {
    usize::try_from(root.manifest.length + root.intents.length).unwrap()
}

#[test]
fn should_encode_each_entry_once_when_an_edit_keeps_it() {
    // Arrange
    let (mut candidate, previous) = selected(&CrashDevice::new().fs());
    let mut edited = previous.clone();
    candidate.publication = [4; 16];

    // Act
    let (encoded, bytes) = wire::count_bytes(|| edited.prepare(&previous, &mut candidate));

    // Assert
    encoded.unwrap();
    assert_eq!(bytes, size(&candidate));
}

#[test]
fn should_not_decode_the_catalog_when_its_own_writer_reads_it_again() {
    // Arrange
    let device = CrashDevice::new();
    let (root, catalog) = selected(&device.fs());

    // Act
    let (reread, bytes) = wire::count_bytes(|| catalog.reread(&device.fs(), &root));

    // Assert: it equals what a full read returns.
    let reread = reread.unwrap();
    assert_eq!(bytes, 0);
    reread.validate_root(&root).unwrap();
    let decoded = Catalog::read_metadata(&device.fs(), &root).unwrap();
    let (reread, decoded) = (reread.encode().unwrap(), decoded.encode().unwrap());
    assert_eq!(reread.manifest, decoded.manifest);
    assert_eq!(reread.intents, decoded.intents);
}

#[test]
fn should_refuse_to_read_again_when_a_selected_object_is_damaged() {
    for manifest in [true, false] {
        // Arrange
        let device = CrashDevice::new();
        let fs = device.fs();
        let (root, catalog) = selected(&fs);
        let damaged = if manifest {
            &root.manifest
        } else {
            &root.intents
        };
        let path = metadata_path(damaged).unwrap();
        let options = cntryl_midge_core::io::OpenOptions {
            mode: cntryl_midge_core::io::OpenMode::ReadWrite,
            ..cntryl_midge_core::io::OpenOptions::READ_ONLY
        };
        let mut file = fs.open(&path, options).unwrap();
        file.write_at(damaged.length - 1, bytes::Bytes::from_static(&[0xA5]))
            .unwrap();

        // Act
        let reread = catalog.reread(&fs, &root);

        // Assert
        assert!(reread.is_err(), "manifest: {manifest}");
    }
}

#[test]
fn should_refuse_to_read_again_when_root_selects_another_edit() {
    // Arrange: another edit published the same tables.
    let device = CrashDevice::new();
    let (mut root, previous) = selected(&device.fs());
    let mut other = previous.clone();
    root.publication = [4; 16];
    other
        .prepare(&previous, &mut root)
        .unwrap()
        .store(&device.fs(), &root)
        .unwrap();

    // Act
    let reread = previous.reread(&device.fs(), &root);

    // Assert
    assert!(reread.is_err());
}
