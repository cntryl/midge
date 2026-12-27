use hsse::{Config, Engine, Error, Fault, Layout, Learning, Mutation, Result, Router, Trainer};

fn put(key: u8, value: u8) -> Mutation {
    Mutation::Put(vec![key], vec![value; 22_000], None)
}

fn trainer(learning: Learning, window: usize) -> Trainer {
    Trainer::new(learning, 42, window, 2 << 20).unwrap()
}

#[test]
fn should_keep_distinct_page_contributions_when_the_window_advances() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    engine.commit(0, vec![put(1, 1), put(2, 2), put(3, 3)])?;
    let snapshot = engine.snapshot(0);
    for learning in [Learning::Gold, Learning::Exact] {
        let mut field = trainer(learning, 2);
        snapshot.train(&mut field, |q| {
            q.get(&[1])?;
            q.scan(&[1], &[3], 2)
        })?;
        let unit = if learning == Learning::Gold { 1023 } else { 1 };
        assert_eq!(field.frequency(&[1]), 1);
        assert_eq!(field.affinity(&[1], &[2]), unit);

        // Act
        snapshot.train(&mut field, |q| q.scan(&[2], &[4], 2))?;
        snapshot.train(&mut field, |q| q.get(&[3]))?;

        // Assert
        assert_eq!(field.frequency(&[1]), 0);
        assert_eq!(field.frequency(&[2]), 1);
        assert_eq!(field.affinity(&[2], &[2]), unit);
        assert_eq!(field.affinity(&[1], &[2]), 0);
        assert!(field.affinity(&[2], &[3]) > 0);
    }
    Ok(())
}

#[test]
fn should_keep_the_training_window_intact_when_a_page_fails_or_exceeds_the_budget() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    engine.commit(0, vec![put(1, 1), put(2, 2), put(3, 3)])?;
    let snapshot = engine.snapshot(0);
    let mut field = Trainer::new(Learning::Gold, 1, 2, 4000)?;
    snapshot.train(&mut field, |q| q.get(&[1]))?;
    let before = field.used_bytes();

    // Act
    let large = snapshot.train(&mut field, |q| q.scan(&[1], &[4], 3));
    engine.inject(Some(Fault::ReadAlways));
    let failed = snapshot.train(&mut field, |q| q.get(&[2]));

    // Assert
    assert!(matches!(large, Err(Error::Budget)));
    assert!(failed.is_err());
    assert_eq!(field.used_bytes(), before);
    assert_eq!(field.frequency(&[1]), 1);
    assert_eq!(field.frequency(&[2]), 0);
    Ok(())
}

#[test]
fn should_repack_coaccessed_records_when_readers_pin_the_previous_layout() -> Result<()> {
    for layout in [Layout::Single, Layout::Dual] {
        for learning in [Learning::Exact, Learning::Gold] {
            // Arrange
            let mut engine = Engine::new(Config::default())?;
            engine.commit(0, (0..6).map(|key| put(key, key)).collect())?;
            let old = engine.snapshot(0);
            let mut field = trainer(learning, 4);
            let page = |q: &mut hsse::Query<'_>| Ok((q.get(&[0])?, q.get(&[5])?));
            let expected = old.train(&mut field, page)?;

            // Act
            engine.compact(layout, &field)?;
            let current = engine.snapshot(0);
            let before = engine.metrics();
            let actual = current.query(Router::Optical, page)?;
            let after = engine.metrics();
            engine.compact(layout, &field)?;

            // Assert
            assert_eq!(actual, expected);
            assert_eq!(after.gets - before.gets, 1);
            assert!(engine.metrics().reused_strips > after.reused_strips);
            assert_eq!(
                engine.metrics().written - after.written,
                engine.metrics().metadata - after.metadata
            );
            let before_old = engine.metrics().gets;
            assert_eq!(old.query(Router::Optical, page)?, expected);
            assert_eq!(engine.metrics().gets - before_old, 2);
            assert_eq!(
                current.query(Router::Optical, |q| q.scan(&[0], &[6], 3))?,
                old.query(Router::Directory, |q| q.scan(&[0], &[6], 3))?
            );
        }
    }
    Ok(())
}

#[test]
fn should_preserve_snapshot_visibility_when_deletes_expiration_and_updates_overlap() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    engine.commit(0, vec![put(1, 1), put(2, 2), put(3, 3), put(4, 4)])?;
    let mut field = trainer(Learning::Gold, 4);
    engine
        .snapshot(0)
        .train(&mut field, |q| q.scan(&[1], &[5], 4))?;
    engine.compact(Layout::Dual, &field)?;
    let old = engine.snapshot(0);

    // Act
    engine.commit(
        100,
        vec![
            Mutation::Delete(vec![1]),
            Mutation::DeleteRange(vec![2], vec![4]),
            Mutation::Put(vec![3], vec![9], Some(1)),
        ],
    )?;
    let live = engine.snapshot(1099);
    let expired = engine.snapshot(1100);
    engine.compact(Layout::Single, &field)?;

    // Assert
    for router in [Router::Directory, Router::Optical] {
        assert_eq!(old.query(router, |q| q.scan(&[1], &[5], 4))?.len(), 4);
        assert_eq!(
            live.query(router, |q| q.scan(&[1], &[5], 1))?,
            vec![(vec![3], vec![9])]
        );
        assert_eq!(expired.query(router, |q| q.get(&[3]))?, None);
        for snapshot in [&expired, &engine.snapshot(1200)] {
            assert_eq!(
                snapshot.query(router, |q| q.scan(&[1], &[5], 4))?,
                vec![(vec![4], vec![4; 22_000])]
            );
        }
    }
    Ok(())
}

#[test]
fn should_preserve_atomic_projection_visibility_when_publication_fails() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    engine.commit(0, vec![put(1, 1), put(2, 1)])?;
    let old = engine.snapshot(0);
    let read = |q: &mut hsse::Query<'_>| q.scan(&[1], &[3], 2);
    let expected = old.query(Router::Directory, read)?;

    // Act
    for fault in [Fault::PartialWrite, Fault::BeforePublish] {
        let before = engine.metrics();
        engine.inject(Some(fault));
        assert!(engine.commit(1, vec![put(1, 2), put(2, 2)]).is_err());

        // Assert
        let after = engine.metrics();
        assert!(after.failed_writes > before.failed_writes);
        assert_eq!(
            after.written - before.written,
            after.failed_writes - before.failed_writes
        );
        assert_eq!(engine.snapshot(1).query(Router::Optical, read)?, expected);
    }
    engine.commit(1, vec![put(1, 2), put(2, 2)])?;
    assert_eq!(old.query(Router::Optical, read)?, expected);
    assert_eq!(
        engine.snapshot(1).query(Router::Optical, read)?,
        vec![(vec![1], vec![2; 22_000]), (vec![2], vec![2; 22_000])]
    );
    Ok(())
}

#[test]
fn should_issue_one_range_get_when_a_strip_is_larger_than_the_target() -> Result<()> {
    // Arrange
    let mut engine = Engine::new(Config::default())?;
    let large = vec![7; 80_000];
    engine.commit(
        0,
        vec![Mutation::Put(vec![1], large.clone(), None), put(2, 2)],
    )?;
    let snapshot = engine.snapshot(0);
    engine.inject(Some(Fault::ReadOnce));

    // Act
    let empty = snapshot.query(Router::Optical, |q| q.scan(&[3], &[4], 2))?;
    let value = snapshot.query(Router::Optical, |q| q.get(&[1]))?;

    // Assert
    assert_eq!(empty, Vec::new());
    assert_eq!(value, Some(large));
    assert_eq!(engine.metrics().heads, 0);
    assert_eq!(engine.metrics().gets, 2);
    assert_eq!(engine.metrics().retries, 1);
    assert!((80_000..81_000).contains(&engine.metrics().fetched));
    Ok(())
}
