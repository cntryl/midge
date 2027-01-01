//! Real selected history supplied by a writer with no private cache.
use super::{large_recovery_value, options, value, Engine, DOWNSIZE_ROWS, DOWNSIZE_VALUE_BYTES};
use cntryl_midge_core::common::{MidgeResult, OperationDeadline};
use cntryl_midge_durability::{
    selection::{
        remote::{ControlStore, Writer},
        wal::{SegmentWriter, Transaction},
        Reference,
    },
    wal::{encoding::TxnBatchRecord, WalOpKind},
};
use std::path::{Path, PathBuf};

fn identity() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

pub(super) fn store(path: &Path) -> ControlStore {
    crate::engine::startup::resolve_cloud(
        &options(path, 512 * 1024),
        &OperationDeadline::unbounded(),
    )
    .unwrap()
    .store
}

fn seed(path: &Path) -> MidgeResult<(ControlStore, Writer)> {
    let deadline = OperationDeadline::unbounded();
    let admission = crate::engine::startup::resolve_cloud(&options(path, 512 * 1024), &deadline)?;
    let writer = admission.store.initialize(
        identity(),
        admission.genesis.expect("empty simulated store"),
        &deadline,
    )?;
    Ok((admission.store, writer))
}

pub(super) struct Source {
    body: Vec<u8>,
    key: PathBuf,
    history: Option<Reference>,
}

impl Source {
    pub(super) fn len(&self) -> usize {
        self.body.len()
    }

    pub(super) fn assert_unchanged(&self, path: &Path) {
        let root = store(path).read(&OperationDeadline::unbounded()).unwrap();
        assert_eq!(root.wal, self.history);
        assert!(
            std::fs::read(&self.key).unwrap() == self.body,
            "selected WAL changed"
        );
    }

    pub(super) fn assert_retired(&self, path: &Path, through: u64) {
        let root = store(path).read(&OperationDeadline::unbounded()).unwrap();
        assert_eq!(root.wal, None);
        assert_eq!(root.retired, 1);
        assert_eq!(root.anchor_sequence, through);
        assert_eq!(uncovered(path).len(), 0);
        // The recovering writer may delete a retired segment at any time, but
        // never changes one.
        match std::fs::read(&self.key) {
            Ok(body) => assert!(body == self.body, "retired WAL changed"),
            Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}"),
        }
    }
}

fn publish(
    path: &Path,
    store: &ControlStore,
    mut writer: Writer,
    segment: SegmentWriter<Vec<u8>>,
) -> MidgeResult<Source> {
    let deadline = OperationDeadline::unbounded();
    let (body, prefix, _) = segment.seal()?;
    let key = path.join("db/cloud_store/wal").join(format!(
        "{:020}-{}",
        prefix.segment,
        hex::encode(prefix.digest)
    ));
    let staged = writer
        .upload_plan()?
        .stage(&body, prefix, None, &deadline)?;
    writer.publish_wal(identity(), &staged, &deadline)?;
    writer.release(&deadline)?;
    let history = store.read(&deadline)?.wal;
    assert!(history.is_some());
    Ok(Source { body, key, history })
}

fn row(family: u32, seq: u64, key: &[u8], payload: Vec<u8>) -> TxnBatchRecord {
    TxnBatchRecord {
        cf_id: family,
        op: WalOpKind::Put,
        key: bytes::Bytes::copy_from_slice(key),
        value: Some(payload.into()),
        seq,
        expiration: None,
        range_end: None,
    }
}

pub(super) fn publish_large(path: &Path, split: bool) -> MidgeResult<Source> {
    let (store, writer) = seed(path)?;
    let root = store.read(&OperationDeadline::unbounded())?;
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None)?;
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: DOWNSIZE_ROWS + 2,
    };
    let rows = (2..txn.commit).map(|seq| {
        row(
            0,
            seq,
            &seq.to_be_bytes(),
            large_recovery_value(seq, DOWNSIZE_VALUE_BYTES),
        )
    });
    if split {
        segment.append(txn, rows.map(|entry| Ok([entry])))?;
    } else {
        segment.append(txn, [Ok(rows.collect::<Vec<_>>())])?;
    }
    publish(path, &store, writer, segment)
}

pub(super) fn publish_wal(path: &Path, records: u64) -> Source {
    publish_rows(path, records, None).unwrap()
}

pub(super) fn publish_rows(path: &Path, records: u64, second: Option<u32>) -> MidgeResult<Source> {
    let deadline = OperationDeadline::unbounded();
    let (store, mut writer) = seed(path)?;
    if let Some(id) = second {
        assert_eq!(writer.create_family("second", identity(), &deadline)?, id);
    }
    let root = store.read(&deadline)?;
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None)?;
    let mut begin = 1;
    for index in 1..=records {
        if second.is_some() && matches!(index, 2 | 4) {
            continue;
        }
        let family = if index == 3 { second.unwrap_or(0) } else { 0 };
        let key = index.to_be_bytes();
        let key = if second.is_some() && matches!(index, 1 | 3) {
            b"atomic".as_slice()
        } else {
            key.as_slice()
        };
        let txn = Transaction {
            id: index,
            family,
            begin,
            commit: begin + 2,
        };
        segment.append(txn, [Ok([row(family, begin + 1, key, value(index))])])?;
        begin += 3;
    }
    publish(path, &store, writer, segment)
}

pub(super) fn installed(engine: &Engine) -> std::sync::Arc<std::collections::HashSet<String>> {
    engine
        .runtime_handle
        .snapshot_cache
        .load_family(0)
        .unwrap()
        .1
        .sst_view
        .pinned_sst_names()
}

pub(super) fn uncovered(path: &Path) -> Vec<u32> {
    let mut remaining = vec![];
    store(path)
        .replay(&OperationDeadline::unbounded(), |txn, _| {
            remaining.push(txn.family);
            Ok(())
        })
        .unwrap();
    remaining
}

#[cfg(feature = "failpoints")]
pub(super) fn uploaded(path: &Path) -> Vec<String> {
    std::fs::read_dir(path.join("db/cloud_store/sst"))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

#[test]
fn should_refuse_a_replaced_segment_when_the_selected_chain_no_longer_matches() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let opts = options(path, 1024 * 1024);
    let source = publish_wal(path, 2);
    let mut changed = source.body;
    let last = changed.len() - 1;
    changed[last] ^= 1;
    std::fs::write(&source.key, &changed)?;

    // Act
    let result = Engine::open(opts);

    // Assert
    assert!(matches!(result, Err(crate::MidgeError::Corruption(_))));
    assert_eq!(std::fs::read(&source.key)?, changed);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_keep_all_versions_uncovered_until_every_recovery_partition_is_uploaded() -> MidgeResult<()>
{
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let (control, writer) = seed(path)?;
    let root = control.read(&OperationDeadline::unbounded())?;
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None)?;
    let mut rows: Vec<_> = [b"b", b"d", b"b", b"e", b"d", b"f", b"b"]
        .into_iter()
        .zip(2_u8..)
        .map(|(key, seq)| row(0, u64::from(seq), key, vec![seq; 110 * 1024]))
        .collect();
    rows[4].op = WalOpKind::DeleteRange;
    rows[4].value = None;
    rows[4].key = bytes::Bytes::from_static(b"b");
    rows[4].range_end = Some(bytes::Bytes::from_static(b"f"));
    segment.append(
        Transaction {
            id: 1,
            family: 0,
            begin: 1,
            commit: 9,
        },
        [Ok(rows)],
    )?;
    let source = publish(path, &control, writer, segment)?;
    let uploads = Arc::new(AtomicUsize::new(0));
    let count = uploads.clone();
    let observed = path.to_owned();
    fail::cfg_callback("midge::flush_worker::after_cloud_sst_upload", move || {
        assert_eq!(uncovered(&observed), vec![0; 7]);
        source.assert_unchanged(&observed);
        count.fetch_add(1, Ordering::Relaxed);
    })
    .unwrap();
    let options =
        crate::OpenOptions::cloud_simulated(path.join("db"), "bucket", "streaming-recovery")
            .cloud_wal_recovery_memory_budget(4 * super::MIB)
            .background_compaction_for_testing(false)
            .build()?;

    // Act
    let mut recovered = Engine::open(options.clone())?;
    fail::remove("midge::flush_worker::after_cloud_sst_upload");
    let uploaded = uploads.load(Ordering::Relaxed);
    let replay = recovered.metrics().cloud_wal_recovery_memory().unwrap();
    recovered.shutdown(std::time::Duration::from_secs(30))?;
    let mut reopened = Engine::open(options)?;

    // Assert
    assert!(uploaded > 1);
    assert!(replay.peak_accounted_bytes <= 4 * super::MIB);
    assert!(replay.pending_transaction_buffer_bytes >= 6 * 110 * 1024);
    assert_eq!(installed(&reopened).len(), uploaded);
    assert_eq!(uncovered(path).len(), 0);
    let read = reopened.begin_tx(0, crate::TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"b")?.unwrap().as_ref(), vec![8; 110 * 1024]);
    assert_eq!(read.get(b"d")?, None);
    assert_eq!(read.get(b"e")?, None);
    assert_eq!(read.get(b"f")?.unwrap().as_ref(), vec![7; 110 * 1024]);
    drop(read);
    reopened.shutdown(std::time::Duration::from_secs(30))
}
