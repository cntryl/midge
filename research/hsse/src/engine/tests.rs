use super::*;
use crate::{Learning, Router, Trainer};
use std::io::{Seek, SeekFrom, Write};

fn dual() -> Result<(Engine, Trainer)> {
    let mut engine = Engine::new(Config::default())?;
    engine.commit(1, vec![Mutation::Put(b"a".to_vec(), b"old".to_vec(), None)])?;
    let mut field = Trainer::new(Learning::Gold, 7, 4, 64 * 1024)?;
    engine.snapshot(1).train(&mut field, |q| q.get(b"a"))?;
    engine.compact(Layout::Dual, &field)?;
    Ok((engine, field))
}

#[test]
fn should_ignore_a_stale_copy_when_its_source_generation_has_changed() -> Result<()> {
    // Arrange
    let (mut engine, field) = dual()?;
    let old = engine.snapshot(1);
    let copy = old.view.directory[b"a".as_slice()].copy.unwrap();
    engine.commit(2, vec![Mutation::Put(b"a".to_vec(), b"new".to_vec(), None)])?;
    assert!(engine.current.directory[b"a".as_slice()].copy.is_none());
    engine.compact(Layout::Single, &field)?;

    // Act: inject a stale reference with a real, still-pinned strip.
    let view = Arc::make_mut(&mut engine.current);
    view.strips.extend(old.view.strips.clone());
    view.files.extend(old.view.files.clone());
    view.directory.get_mut(b"a".as_slice()).unwrap().copy = Some(copy);
    let new = engine.snapshot(2);

    // Assert
    assert_eq!(
        new.query(Router::Optical, |q| q.get(b"a"))?,
        Some(b"new".to_vec())
    );
    assert_eq!(
        new.query(Router::Optical, |q| q.scan(b"a", b"b", 1))?,
        vec![(b"a".to_vec(), b"new".to_vec())]
    );
    assert_eq!(
        old.query(Router::Optical, |q| q.get(b"a"))?,
        Some(b"old".to_vec())
    );
    Ok(())
}

#[test]
fn should_reject_a_corrupt_strip_when_an_adjacent_strip_is_still_readable() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    let value = vec![3; 50_000];
    engine.commit(
        0,
        vec![
            Mutation::Put(vec![0], value.clone(), None),
            Mutation::Put(vec![1], value.clone(), None),
        ],
    )?;
    let snapshot = engine.snapshot(0);
    let strip = &snapshot.view.strips[&snapshot.view.directory[&vec![1]].current().strip];
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(&snapshot.view.files[&strip.object.id].path)?;

    // Act
    file.seek(SeekFrom::Start(strip.offset + 10))?;
    file.write_all(&[99])?;

    // Assert
    for router in [Router::Optical, Router::Directory] {
        assert!(matches!(
            snapshot.query(router, |q| q.get(&[1])),
            Err(Error::Corrupt)
        ));
        assert!(snapshot.query(router, |q| q.scan(&[0], &[2], 2)).is_err());
        assert_eq!(
            snapshot.query(router, |q| q.get(&[0]))?,
            Some(value.clone())
        );
    }
    Ok(())
}

#[test]
fn should_retain_the_previous_layout_when_copy_publication_is_incomplete() -> Result<()> {
    // Arrange
    let (mut engine, field) = dual()?;
    let old = engine.snapshot(1);
    let before = engine.metrics();

    // Act
    engine.inject(Some(Fault::BeforePublish));
    let failed = engine.compact(Layout::Single, &field);

    // Assert
    assert!(failed.is_err());
    assert!(Arc::ptr_eq(&engine.current, &old.view));
    assert!(engine.metrics().failed_writes > before.failed_writes);
    assert_eq!(
        engine.snapshot(1).query(Router::Optical, |q| q.get(b"a"))?,
        Some(b"old".to_vec())
    );
    Ok(())
}

#[test]
fn should_reject_an_object_when_the_generation_differs_even_with_identical_bytes() -> Result<()> {
    // Arrange
    let (mut engine, _) = dual()?;
    let view = Arc::make_mut(&mut engine.current);
    let id = view.directory[b"a".as_slice()].current().strip;
    let strip = view.strips.get_mut(&id).unwrap();
    let file = &view.files[&strip.object.id];
    let bytes = std::fs::read(&file.path)?;
    let other = engine.shared.lock().unwrap().store.put(&bytes, false)?;
    view.files.insert(strip.object.id, other);

    // Act
    let result = engine.snapshot(2).query(Router::Directory, |q| q.get(b"a"));

    // Assert
    assert!(matches!(result, Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn should_retire_the_copy_when_its_last_observation_expires() -> Result<()> {
    // Arrange
    let (mut engine, mut field) = dual()?;
    let old = engine.snapshot(1);
    for _ in 0..4 {
        old.train(&mut field, |q| q.get(b"missing"))?;
    }

    // Act
    engine.compact(Layout::Dual, &field)?;

    // Assert
    assert!(engine.current.directory[b"a".as_slice()].copy.is_none());
    assert_eq!(
        old.query(Router::Optical, |q| q.get(b"a"))?,
        Some(b"old".to_vec())
    );
    assert_eq!(
        engine.snapshot(1).query(Router::Optical, |q| q.get(b"a"))?,
        Some(b"old".to_vec())
    );
    Ok(())
}
