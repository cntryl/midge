use cntryl_midge::{Clock, Engine, OpenOptions, Query, TransactionMode, WriteOptions};
use hsse::{Config, Layout, Learning, Mutation, Router, Trainer};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct Time(AtomicU64);

impl Clock for Time {
    fn now_millis(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[test]
fn should_match_pinned_midge_transactions_when_checkpoints_deletes_and_ttl_change() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let time = Arc::new(Time::default());
    time.0.store(1_000_000, Ordering::Relaxed);
    let mut baseline = Engine::open(
        OpenOptions::local(dir.path())
            .ttl_clock(time.clone())
            .build()
            .unwrap(),
    )
    .unwrap();
    let cf = baseline.create_column_family("projection").unwrap();
    let mut engine = hsse::Engine::new(Config::default()).unwrap();
    let mut field = Trainer::new(Learning::Gold, 1, 16, 1 << 20).unwrap();
    let mut snapshots = Vec::new();

    // Act
    for batch in [
        vec![
            Mutation::Put(vec![1], vec![10], None),
            Mutation::Put(vec![2], vec![20], None),
            Mutation::Put(vec![3], vec![30], None),
            Mutation::Put(vec![9], vec![1], None),
        ],
        vec![
            Mutation::Delete(vec![1]),
            Mutation::Put(vec![2], vec![21], Some(1)),
            Mutation::DeleteRange(vec![3], vec![5]),
            Mutation::Put(vec![9], vec![2], None),
        ],
    ] {
        let mut tx = baseline
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        for mutation in &batch {
            match mutation {
                Mutation::Put(k, v, ttl) => tx.put(k.clone(), v.clone(), *ttl),
                Mutation::Delete(k) => tx.delete(k.clone()),
                Mutation::DeleteRange(a, b) => tx.delete_range(a.clone(), b.clone()),
            }
            .unwrap();
        }
        tx.commit(WriteOptions::sync()).unwrap();
        engine.commit(time.now_millis(), batch).unwrap();
        let pinned = engine.snapshot(time.now_millis());
        pinned
            .train(&mut field, |q| q.scan(&[0], &[10], 10))
            .unwrap();
        snapshots.push((
            pinned,
            baseline
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .unwrap(),
        ));
        engine.compact(Layout::Dual, &field).unwrap();
    }
    time.0.fetch_add(2000, Ordering::Relaxed);
    snapshots.push((
        engine.snapshot(time.now_millis()),
        baseline
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap(),
    ));
    engine.compact(Layout::Single, &field).unwrap();

    // Assert
    for (snapshot, tx) in snapshots {
        for router in [Router::Directory, Router::Optical] {
            for key in 0..10 {
                assert_eq!(
                    snapshot.query(router, |q| q.get(&[key])).unwrap(),
                    tx.get(&[key]).unwrap().map(|v| v.to_vec())
                );
            }
            for limit in [1, 2, 10] {
                let query = Query::new()
                    .start_key(vec![0].into())
                    .end_key(vec![10].into())
                    .limit(limit);
                let expected: Vec<_> = tx
                    .scan(&query)
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        (key.to_vec(), value.to_vec())
                    })
                    .collect();
                assert_eq!(
                    snapshot
                        .query(router, |q| q.scan(&[0], &[10], limit))
                        .unwrap(),
                    expected
                );
            }
        }
    }
    baseline.shutdown(Duration::from_secs(30)).unwrap();
}
