//! A persisted WAL sync floor must distinguish lost acknowledged bytes from
//! an unsynced tail without accepting missing acknowledged bytes.

use cntryl_midge::__internal::io::{
    Durability, Fs, FsPath, MockFs, OpenMode, OpenOptions as FileOptions, ReadFs,
};
use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_durability::selection::local::segment_path;
use std::sync::Arc;
use std::time::Duration;

struct SyncedHistory {
    directory: tempfile::TempDir,
    fs: Arc<MockFs>,
    options: OpenOptions,
    path: FsPath,
    bytes: Vec<u8>,
    first_end: usize,
    last_sequence: u64,
}

impl SyncedHistory {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("database name");
        let fs = Arc::new(MockFs::new());
        let options = OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .filesystem_for_testing(fs.clone())
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.get_column_family("default").expect("default");
        let path = segment_path(1);
        let mut first_end = None;
        let mut last_sequence = 0;
        for key in [b"first", b"later"] {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(key.to_vec(), b"acknowledged".to_vec(), None)
                .expect("put");
            last_sequence = tx
                .commit_with_sequence(WriteOptions::strict())
                .expect("sync commit");
            if first_end.is_none() {
                let file = fs.open_read(&path).expect("first WAL");
                first_end = Some(usize::try_from(file.len().unwrap()).unwrap());
            }
        }
        engine.shutdown(Duration::from_secs(5)).expect("shutdown");
        let file = fs.open_read(&path).expect("read WAL");
        let bytes = file
            .read_at(0, file.len().expect("WAL length"))
            .expect("WAL bytes")
            .to_vec();
        drop(file);
        let first_end = first_end.expect("first acknowledged WAL prefix");
        assert!(bytes.len() > first_end + 3);
        Self {
            directory,
            fs,
            options,
            path,
            bytes,
            first_end,
            last_sequence,
        }
    }

    fn write_prefix(&self, end: usize) {
        let mut file = self
            .fs
            .open(
                &self.path,
                FileOptions {
                    mode: OpenMode::ReadWrite,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .expect("open acknowledged WAL");
        file.write_at(0, self.bytes[..end].to_vec().into())
            .expect("write prefix");
        file.truncate(end as u64).expect("set WAL length");
        file.sync(Durability::Durable).expect("persist WAL");
    }
}

#[test]
fn should_recover_all_acknowledged_rows_when_lost_bytes_are_restored_after_refusal() {
    // Arrange: acknowledged bytes disappear after a complete first commit.
    let history = SyncedHistory::new();
    history.write_prefix(history.first_end + 3);
    let options = OpenOptions::local(history.directory.path())
        .background_compaction_for_testing(false)
        .filesystem_for_testing(history.fs.clone())
        .build()
        .expect("strict options");

    // Act
    let result = Engine::open(options);
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    history.write_prefix(history.bytes.len());
    let mut reopened = Engine::open(history.options).expect("recover exact WAL");

    // Assert
    let cf = reopened.get_column_family("default").unwrap();
    let mut tx = reopened
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    for key in [b"first", b"later"] {
        assert_eq!(
            tx.get(key).unwrap().as_deref(),
            Some(b"acknowledged".as_slice())
        );
    }
    tx.put(b"next".to_vec(), b"value".to_vec(), None).unwrap();
    assert!(tx.commit_with_sequence(WriteOptions::strict()).unwrap() > history.last_sequence);
    reopened.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn should_reject_lost_acknowledged_suffix_given_strict_recovery_even_at_a_frame_boundary() {
    // Arrange
    for partial_header in [0, 3] {
        let history = SyncedHistory::new();
        let end = history.first_end + partial_header;
        history.write_prefix(end);

        // Act
        let result = Engine::open(history.options.clone());

        // Assert: strict open neither accepts loss nor rewrites the evidence.
        let error = result
            .err()
            .expect("strict recovery rejects acknowledged loss");
        assert!(matches!(error, MidgeError::Corruption(_)), "{error:?}");
        let file = history.fs.open_read(&history.path).expect("retained WAL");
        assert_eq!(file.len().unwrap(), end as u64);
        assert_eq!(
            file.read_at(0, end as u64).unwrap().as_ref(),
            &history.bytes[..end]
        );
    }
}
