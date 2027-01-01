use crate::{Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::common::{
    time::SystemClock, MidgeError, MidgeResult, OperationDeadline,
    DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
};
use cntryl_midge_durability::selection::{
    remote::{ControlStore, RemoteStores},
    Root,
};
use cntryl_midge_storage::{
    cloud::{BlockingCloud, CloudStorage},
    simulation::{Failure, Fate, Operation, Schedule, SimulatedObjectStore},
};
use std::{fs, path::Path, sync::Arc};

fn options(directory: &Path, objects: &SimulatedObjectStore) -> MidgeResult<OpenOptions> {
    OpenOptions::cloud_simulated(directory, "recovery", "selected")
        .object_store_for_testing(Arc::new(objects.process()))
        .background_compaction_for_testing(false)
        .build()
}

fn write(engine: &Engine, key: &[u8]) -> MidgeResult<u64> {
    let mut txn = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    txn.put(key.to_vec(), key.to_vec(), None)?;
    txn.commit_with_sequence(WriteOptions::strict())
}

fn assert_values(engine: &Engine, keys: &[&[u8]]) -> MidgeResult<()> {
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    for &key in keys {
        assert_eq!(read.get(key)?.as_deref(), Some(key));
    }
    Ok(())
}

/// Leave both keys in a single authoritative table.
fn seed(directory: &Path) -> MidgeResult<SimulatedObjectStore> {
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(options(directory, &objects)?)?;
    let family = engine.get_column_family("default").expect("default");
    write(&engine, b"flushed")?;
    write(&engine, b"logged")?;
    engine.flush_cf(&family)?;
    engine.shutdown(TIMEOUT)?;
    Ok(objects)
}

pub(super) fn selected(objects: &SimulatedObjectStore) -> MidgeResult<Root> {
    let cloud = Arc::new(CloudStorage::new(
        Arc::new(objects.process()),
        String::new(),
    ));
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let store = ControlStore::probe(
        RemoteStores::new(cloud.clone(), cloud.clone(), cloud),
        Arc::new(SystemClock),
        std::time::Duration::from_mins(1),
        std::time::Duration::ZERO,
        &deadline,
    )?
    .expect("selected namespace");
    store.read(&deadline)
}

fn table_key(objects: &SimulatedObjectStore) -> String {
    let mut keys = objects.keys().into_iter().filter(|k| k.starts_with("sst/"));
    let table = keys.next().expect("one flushed table");
    assert_eq!(keys.next(), None);
    table
}

fn refuse_without_publication(directory: &Path, objects: &SimulatedObjectStore) -> MidgeResult<()> {
    let before = objects.image();
    let error = Engine::open(options(directory, objects)?)
        .err()
        .expect("invalid selection");
    assert!(
        matches!(
            error,
            MidgeError::Corruption(_)
                | MidgeError::CompatibilityError(_)
                | MidgeError::Fenced(_)
                | MidgeError::RecoveryFailed(_)
        ),
        "{error:?}"
    );
    assert_eq!(objects.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_share_simulated_metadata_authority_across_distinct_cache_roots() -> MidgeResult<()> {
    // Arrange
    let first_cache = tempfile::tempdir()?;
    let second_cache = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut first = Engine::open(options(first_cache.path(), &objects)?)?;
    let family = first.create_column_family("orders")?;
    let original = selected(&objects)?;
    first.shutdown(TIMEOUT)?;

    // Act
    let mut second = Engine::open(options(second_cache.path(), &objects)?)?;
    let current = selected(&objects)?;

    // Assert
    assert_eq!(
        second.get_column_family("orders").unwrap().id(),
        family.id()
    );
    assert_eq!(current.database, original.database);
    assert_eq!(current.manifest, original.manifest);
    assert_eq!(current.intents, original.intents);
    assert!(current.epoch > original.epoch);
    second.shutdown(TIMEOUT)
}

#[test]
fn should_reject_missing_or_corrupt_objects_when_the_selected_catalog_requires_them(
) -> MidgeResult<()> {
    // Arrange
    let original = tempfile::tempdir()?;
    let objects = seed(original.path())?;
    let root = selected(&objects)?;
    for name in [
        format!("MANIFEST-{}", hex::encode(root.manifest.id)),
        format!("INTENTS-{}", hex::encode(root.intents.id)),
        table_key(&objects),
    ] {
        for missing in [true, false] {
            let mut image = objects.image();
            let mut body = image.objects.remove(&name).expect("selected object");
            if !missing {
                body.pop();
                image.objects.insert(name.clone(), body);
            }
            let changed = SimulatedObjectStore::from_image(Schedule::Eager, &image);
            let cold = tempfile::tempdir()?;
            // Act
            refuse_without_publication(cold.path(), &changed)?;
            // Assert
            assert!(fs::read_dir(cold.path())?.next().is_none());
        }
    }
    Ok(())
}

#[test]
fn should_keep_the_selected_table_remote_when_the_same_cache_contains_untrusted_bytes(
) -> MidgeResult<()> {
    // Arrange
    let original = tempfile::tempdir()?;
    let objects = seed(original.path())?;
    let path = table_key(&objects);
    let cold = tempfile::tempdir()?;
    let opts = options(cold.path(), &objects)?;
    let mut first = Engine::open(opts.clone())?;
    assert_values(&first, &[b"flushed", b"logged"])?;
    first.shutdown(TIMEOUT)?;
    let private = cold.path().join(&path);
    assert!(!private.exists());
    fs::create_dir_all(private.parent().unwrap())?;
    let stale = vec![0; objects.object(&path).unwrap().len()];
    fs::write(&private, &stale)?;

    // Act
    let mut reopened = Engine::open(opts)?;

    // Assert
    assert_values(&reopened, &[b"flushed", b"logged"])?;
    assert_eq!(fs::read(private)?, stale);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_refuse_replaced_or_missing_cloud_generation_when_a_private_copy_is_valid(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = seed(directory.path())?;
    let path = table_key(&objects);
    let private = directory.path().join(&path);
    fs::create_dir_all(private.parent().unwrap())?;
    let bytes = objects.object(&path).unwrap();
    fs::write(&private, &bytes)?;
    let mut missing = objects.image();
    missing.objects.remove(&path);
    let absent = SimulatedObjectStore::from_image(Schedule::Eager, &missing);
    let cloud = CloudStorage::new(Arc::new(objects.process()), String::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    BlockingCloud::new(&cloud, &deadline).put_with_headers(&path, bytes.clone(), vec![])?;

    // Act
    refuse_without_publication(directory.path(), &absent)?;
    refuse_without_publication(directory.path(), &objects)?;

    // Assert
    assert_eq!(fs::read(private)?, bytes);
    Ok(())
}

#[test]
fn should_replay_selected_history_when_listing_is_unavailable_and_orphans_are_present(
) -> MidgeResult<()> {
    // Arrange
    let original = tempfile::tempdir()?;
    let objects = seed(original.path())?;
    let previous = selected(&objects)?;
    let cloud = CloudStorage::new(Arc::new(objects.process()), String::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let io = BlockingCloud::new(&cloud, &deadline);
    let residue = [
        "manifest.json",
        "INTENTS-orphan",
        "sst/orphan.sst",
        "wal/unselected",
    ];
    for key in residue {
        io.put_with_headers(key, b"damaged".to_vec(), vec![])?;
    }
    objects.set_schedule(Schedule::Seeded {
        seed: 42,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: Vec::new(),
        operations: vec![Operation::List],
    });
    let cold = tempfile::tempdir()?;

    // Act
    let mut engine = Engine::open(options(cold.path(), &objects)?)?;

    // Assert
    assert_values(&engine, &[b"flushed", b"logged"])?;
    engine.shutdown(TIMEOUT)?;
    let next = selected(&objects)?;
    assert_eq!(next.manifest, previous.manifest);
    assert_eq!(next.intents, previous.intents);
    for key in residue {
        assert_eq!(objects.object(key).as_deref(), Some(b"damaged".as_slice()));
    }
    Ok(())
}

#[test]
fn should_reject_a_hole_in_selected_wal_before_replaying_a_later_valid_segment() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(options(directory.path(), &objects)?)?;
    write(&engine, b"first")?;
    let first = objects
        .keys()
        .into_iter()
        .find(|k| k.starts_with("wal/"))
        .expect("sealed WAL");
    let last = write(&engine, b"later")?;
    // Clean shutdown checkpoints the live memtable. Take the simulated crash
    // image first, then advance only the successor's clock past grant expiry.
    let intact = objects.image();
    let history = selected(&objects)?.wal.expect("selected WAL history");
    engine.shutdown(TIMEOUT)?;
    let cold = tempfile::tempdir()?;
    let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
    clock.advance(std::time::Duration::from_hours(1));
    let open = |objects: &SimulatedObjectStore| {
        let options = OpenOptions::cloud_simulated(cold.path(), "recovery", "selected")
            .object_store_for_testing(Arc::new(objects.process()))
            .lease_clock_for_testing(Arc::new(clock.clone()))
            .background_compaction_for_testing(false)
            .build()?;
        Engine::open(options)
    };

    // Act
    for key in [first, format!("HISTORY-{}", hex::encode(history.id))] {
        for missing in [false, true] {
            let mut image = intact.clone();
            let bytes = image.objects.get_mut(&key).expect("selected object");
            if missing {
                image.objects.remove(&key);
            } else {
                bytes[0] ^= 1;
            }
            let damaged = SimulatedObjectStore::from_image(Schedule::Eager, &image);
            let error = open(&damaged).err().expect("cannot skip a WAL hole");
            assert!(
                matches!(
                    error,
                    MidgeError::Corruption(_) | MidgeError::RecoveryFailed(_)
                ),
                "{error:?}"
            );
            assert_eq!(damaged.image().objects, image.objects);
            assert!(fs::read_dir(cold.path())?.next().is_none());
        }
    }

    // Assert
    let mut reopened = open(&SimulatedObjectStore::from_image(Schedule::Eager, &intact))?;
    assert_values(&reopened, &[b"first", b"later"])?;
    assert!(write(&reopened, b"after")? > last);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_keep_every_selected_row_when_inventory_probes_fail_transiently() -> MidgeResult<()> {
    // Arrange
    let original = tempfile::tempdir()?;
    let objects = seed(original.path())?;
    let before = objects.image();
    let cold = tempfile::tempdir()?;
    let opts = options(cold.path(), &objects)?;
    objects.set_schedule(Schedule::Seeded {
        seed: 37,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["sst/".into()],
        operations: vec![Operation::Head],
    });

    // Act
    let refused = Engine::open(opts.clone());
    objects.set_schedule(Schedule::Eager);

    // Assert
    assert!(refused.is_err());
    assert_eq!(objects.image().objects, before.objects);
    assert!(fs::read_dir(cold.path())?.next().is_none());
    let mut reopened = Engine::open(opts)?;
    assert_values(&reopened, &[b"flushed", b"logged"])?;
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_fence_a_stale_private_cache_when_a_successor_has_published_later_writes(
) -> MidgeResult<()> {
    // Arrange
    let old = tempfile::tempdir()?;
    let objects = seed(old.path())?;
    let newer = tempfile::tempdir()?;
    let mut successor = Engine::open(options(newer.path(), &objects)?)?;
    let last = write(&successor, b"successor")?;
    successor.shutdown(TIMEOUT)?;
    let before = fs::read(old.path().join("ROOT"))?;

    // Act
    refuse_without_publication(old.path(), &objects)?;

    // Assert
    assert_eq!(fs::read(old.path().join("ROOT"))?, before);
    let cold = tempfile::tempdir()?;
    let mut recovered = Engine::open(options(cold.path(), &objects)?)?;
    assert_values(&recovered, &[b"flushed", b"logged", b"successor"])?;
    assert!(write(&recovered, b"next")? > last);
    recovered.shutdown(TIMEOUT)
}
