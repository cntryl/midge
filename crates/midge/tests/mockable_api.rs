use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use cntryl_midge::{
    Direction, Engine, MidgeError, MidgeResult, OpenOptions, Query, ScanIterator, TransactionApi,
    TransactionMode, WriteOptions,
};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Default)]
struct MockEngine {
    rows: Arc<Mutex<Rows>>,
    fail_commit: bool,
}

struct MockTransaction {
    rows: Arc<Mutex<Rows>>,
    snapshot: Rows,
    fail_commit: bool,
}

impl MockEngine {
    fn begin(&self) -> MockTransaction {
        MockTransaction {
            rows: Arc::clone(&self.rows),
            snapshot: self.rows.lock().unwrap().clone(),
            fail_commit: self.fail_commit,
        }
    }
}

impl TransactionApi for MockTransaction {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>, _ttl_seconds: Option<u64>) -> MidgeResult<()> {
        self.snapshot.insert(key, value);
        Ok(())
    }

    fn delete(&mut self, key: Vec<u8>) -> MidgeResult<()> {
        self.snapshot.remove(&key);
        Ok(())
    }

    fn get(&self, key: &[u8]) -> MidgeResult<Option<Bytes>> {
        Ok(self.snapshot.get(key).cloned().map(Bytes::from))
    }

    fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>> {
        let prefix = query.prefix.clone();
        let rows = self
            .snapshot
            .iter()
            .filter(move |(key, _)| prefix.as_ref().is_none_or(|prefix| key.starts_with(prefix)))
            .map(|(key, value)| Ok((Bytes::copy_from_slice(key), Bytes::copy_from_slice(value))));
        Ok(ScanIterator::from_iter(rows, Direction::Forward))
    }

    fn commit(self, _options: WriteOptions) -> MidgeResult<u64> {
        if self.fail_commit {
            return Err(MidgeError::Internal("injected commit failure".into()));
        }
        *self.rows.lock().unwrap() = self.snapshot;
        Ok(1)
    }

    fn rollback(self) -> MidgeResult<()> {
        Ok(())
    }
}

/// Begins a transaction on either the real engine or its double.
fn write_and_read<T: TransactionApi>(
    begin: impl Fn(TransactionMode) -> MidgeResult<T>,
) -> MidgeResult<Vec<(Bytes, Bytes)>> {
    let mut tx = begin(TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
    assert_eq!(tx.get(b"key")?.as_deref(), Some(b"value".as_slice()));
    let rows = tx.scan(&Query::new())?.try_collect()?;
    assert!(tx.commit(WriteOptions::strict())? > 0);
    let tx = begin(TransactionMode::ReadOnly)?;
    assert_eq!(tx.get(b"key")?.as_deref(), Some(b"value".as_slice()));
    tx.rollback()?;
    Ok(rows)
}

#[test]
fn should_accept_both_transactions_when_using_generic_consumer() {
    // Arrange
    let mut real = Engine::open(OpenOptions::in_memory().build().unwrap()).unwrap();
    let mock = MockEngine::default();

    // Act
    let real_rows = write_and_read(|mode| real.begin_tx(0, mode)).unwrap();
    let mock_rows = write_and_read(|_| Ok(mock.begin())).unwrap();

    // Assert
    assert_eq!(
        real_rows,
        vec![(Bytes::from_static(b"key"), Bytes::from_static(b"value"))]
    );
    assert_eq!(mock_rows, real_rows);
    real.shutdown(std::time::Duration::from_secs(5)).unwrap();
}

#[test]
fn should_preserve_bounded_batch_progress_when_using_a_transaction_double() -> MidgeResult<()> {
    // Arrange
    let engine = MockEngine::default();
    let mut tx = engine.begin();
    tx.put(b"short".to_vec(), b"a".to_vec(), None)?;
    tx.put(b"long".to_vec(), b"bcdef".to_vec(), None)?;
    let keys: [&[u8]; 4] = [b"absent", b"short", b"long", b"short"];

    // Act
    let prefix = tx.batch_get_bounded(&keys, 2)?;
    let oversized = tx.batch_get_bounded(&keys[prefix.len()..], 2)?;

    // Assert
    assert_eq!(prefix, [None, Some(Bytes::from_static(b"a"))]);
    assert_eq!(oversized, [Some(Bytes::from_static(b"bcdef"))]);
    Ok(())
}

#[test]
fn should_preserve_scan_reductions_when_using_generic_transactions() {
    fn check<T: TransactionApi>(
        begin: impl Fn(TransactionMode) -> MidgeResult<T>,
    ) -> MidgeResult<()> {
        // Arrange
        let mut writer = begin(TransactionMode::ReadWrite)?;
        for (key, value) in [(b"p:b", 3), (b"q:a", 9), (b"p:a", 2), (b"p:c", 5)] {
            writer.put(key.to_vec(), vec![value], None)?;
        }
        writer.commit(WriteOptions::strict())?;
        let reader = begin(TransactionMode::ReadOnly)?;
        let prefix = Query::new().prefix(Bytes::from_static(b"p:"));
        let missing = Query::new().prefix(Bytes::from_static(b"missing"));

        // Act
        let count = reader.count_scan(&prefix)?;
        let sum = reader.try_fold_scan(&prefix, 0_u64, |sum, key, value| -> MidgeResult<_> {
            let next = sum + u64::from(value[0]);
            Ok(if key == b"p:b" {
                ControlFlow::Break(next)
            } else {
                ControlFlow::Continue(next)
            })
        })?;
        let empty = reader.try_fold_scan(&missing, 42, |_, _, _| -> MidgeResult<_> {
            panic!("an empty scan must not invoke the callback")
        })?;
        let mut visits = 0;
        let canceled: Result<(), Box<dyn std::error::Error>> =
            reader.try_fold_scan(&prefix, (), |(), _, _| {
                visits += 1;
                Err("canceled by consumer".into())
            });

        // Assert
        assert_eq!(count, 3);
        assert_eq!(sum, 5);
        assert_eq!(empty, 42);
        assert_eq!(reader.count_scan(&missing)?, 0);
        assert_eq!(visits, 1);
        assert_eq!(canceled.unwrap_err().to_string(), "canceled by consumer");
        reader.rollback()
    }

    let mut real = Engine::open(OpenOptions::in_memory().build().unwrap()).unwrap();
    let mock = MockEngine::default();
    check(|_| Ok(mock.begin())).unwrap();
    check(|mode| real.begin_tx(0, mode)).unwrap();
    real.shutdown(std::time::Duration::from_secs(5)).unwrap();
}

#[test]
fn should_propagate_mock_commit_failure_without_persisting_writes() {
    // Arrange
    let mock = MockEngine {
        fail_commit: true,
        ..MockEngine::default()
    };

    // Act
    let result = write_and_read(|_| Ok(mock.begin()));

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Internal(message)) if message == "injected commit failure")
    );
    assert!(mock.rows.lock().unwrap().is_empty());
}

#[test]
fn should_keep_late_mock_scan_errors_sticky() {
    // Arrange
    let rows = vec![
        Ok((Bytes::from_static(b"key"), Bytes::from_static(b"value"))),
        Err(MidgeError::Corruption("injected scan failure".into())),
    ];
    let mut scan = ScanIterator::from_iter(rows.into_iter(), Direction::Forward);

    // Act
    assert!(scan.next().unwrap().is_ok());
    let first_error = scan.next().unwrap();
    let repeated_error = scan.next().unwrap();

    // Assert
    assert!(
        matches!(first_error, Err(MidgeError::Corruption(ref message)) if message == "injected scan failure")
    );
    assert!(
        matches!(repeated_error, Err(MidgeError::Corruption(ref message)) if message == "injected scan failure")
    );
    assert!(scan.failed());
}
