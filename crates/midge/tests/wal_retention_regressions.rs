//! Public baseline reproducers for #808 cloud retention pins.
mod common;

use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_durability::selection::Root;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Pin {
    None,
    EmptyRange,
    DroppedFamily { discard: bool },
}

fn retire_history(pin: Pin) -> Root {
    // Arrange: a special record precedes healthy flushed default-family commits.
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("database");
    let options = OpenOptions::cloud_simulated(&database, "audit", "retention")
        .background_compaction(false)
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    let default = engine.get_column_family("default").unwrap();
    let mut blocker = engine
        .begin_tx(default.id(), TransactionMode::ReadWrite)
        .unwrap();
    blocker
        .put(b"blocker".to_vec(), b"value".to_vec(), None)
        .unwrap();
    blocker.commit(WriteOptions::cloud_strict()).unwrap();
    let initial = common::selected_cloud_root(&database);
    assert!(initial.wal.is_some(), "the first write must pin history");
    let family = match pin {
        Pin::DroppedFamily { .. } => engine.create_column_family("drop-me").unwrap(),
        Pin::None | Pin::EmptyRange => default.clone(),
    };
    let mut tx = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"seed".to_vec(), b"value".to_vec(), None).unwrap();
    if matches!(pin, Pin::EmptyRange) {
        assert!(matches!(
            tx.delete_range(b"r".to_vec(), b"r".to_vec()),
            Err(cntryl_midge::MidgeError::InvalidArgument(_))
        ));
    }
    tx.commit(WriteOptions::cloud_strict()).unwrap();
    match pin {
        Pin::DroppedFamily { discard: true } => engine
            .drop_column_family_discarding_unflushed(family.id())
            .unwrap(),
        Pin::DroppedFamily { discard: false } => {
            engine.flush_cf(&family).unwrap();
            engine.drop_column_family(family.id()).unwrap();
        }
        Pin::None | Pin::EmptyRange => engine.flush_cf(&family).unwrap(),
    }

    // Act: keep the ordinary family advancing so the old range/family is the pin.
    let mut through = 0;
    for index in 0..8 {
        let mut tx = engine
            .begin_tx(default.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.put(
            format!("later-{index}").into_bytes(),
            b"value".to_vec(),
            None,
        )
        .unwrap();
        through = tx
            .commit_with_sequence(WriteOptions::cloud_strict())
            .unwrap();
        engine.flush_cf(&default).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let selected = loop {
        let root = common::selected_cloud_root(&database);
        if root.wal.is_none() || Instant::now() >= deadline {
            break root;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    std::fs::rename(database.join("cache"), dir.path().join("old-cache")).unwrap();
    let reopened = Engine::open(options).unwrap();
    let tx = reopened
        .begin_tx(default.id(), TransactionMode::ReadOnly)
        .unwrap();
    for key in [b"blocker".as_slice(), b"later-0", b"later-7"] {
        assert_eq!(tx.get(key).unwrap().as_deref(), Some(b"value".as_slice()));
    }
    if matches!(pin, Pin::DroppedFamily { .. }) {
        assert!(reopened.get_column_family("drop-me").is_none());
    } else {
        assert_eq!(
            tx.get(b"seed").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }
    assert!(selected.retired > initial.retired, "{selected:?}");
    assert!(selected.anchor_sequence >= through, "{selected:?}");
    selected
}

#[test]
fn should_retire_cloud_wal_when_every_ordinary_write_is_flushed() {
    // Arrange
    let pin = Pin::None;
    // Act
    let root = retire_history(pin);
    // Assert
    assert!(root.wal.is_none(), "ordinary writes pinned {root:?}");
}

#[test]
fn should_retire_cloud_wal_when_empty_range_has_no_replayable_effect() {
    // Arrange
    let pin = Pin::EmptyRange;
    // Act
    let root = retire_history(pin);
    // Assert
    assert!(root.wal.is_none(), "empty range pinned {root:?}");
}

#[test]
fn should_retire_cloud_wal_when_flushed_family_is_dropped() {
    // Arrange
    let pin = Pin::DroppedFamily { discard: false };
    // Act
    let root = retire_history(pin);
    // Assert
    assert!(root.wal.is_none(), "dropped family pinned {root:?}");
}

#[test]
fn should_retire_cloud_wal_when_unflushed_family_is_discarded() {
    // Arrange
    let pin = Pin::DroppedFamily { discard: true };
    // Act
    let root = retire_history(pin);
    // Assert
    assert!(root.wal.is_none(), "discarded family pinned {root:?}");
}
