use super::{default_cf, ensure_sqrzl_namespace, require_sqrzl};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, ColumnFamilyHandle, Engine, EngineMemorySnapshot,
    MemoryBudget, MidgeError, MidgeResult, OpenOptions, Transaction, TransactionMode, WriteOptions,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const MIB: usize = 1024 * 1024;
const VALUE_BYTES: usize = 128 * 1024;
const WAIT: Duration = Duration::from_secs(60);
const PROVIDER_WAIT: Duration = Duration::from_secs(15);

#[test]
fn should_keep_memory_within_fixed_budget_when_native_storage_work_overlaps() {
    // Arrange
    let _guard = super::sqrzl_compaction_failpoint_test_lock();
    let scenario = fail::FailScenario::setup();
    require_sqrzl("fixed-memory-envelope");
    let provider = CloudProviderConfig::sqrzl_s3("midge-sqrzl-fixed-memory-envelope");
    ensure_sqrzl_namespace(&provider).unwrap();

    // Act
    let small = exercise_envelope(&provider, 24 * MIB);
    let large = exercise_envelope(&provider, 48 * MIB);

    // Assert
    assert!(
        small > 0 && large > small,
        "admitted small={small}, large={large}"
    );
    scenario.teardown();
}

fn exercise_envelope(provider: &CloudProviderConfig, budget: usize) -> usize {
    let root = tempfile::tempdir().unwrap();
    let prefix = format!("memory-envelope/{}/", uuid::Uuid::new_v4());
    let location = CloudStorageLocation::new(provider.clone(), prefix);
    let mut engine = open(&root.path().join("writer"), &location, budget);
    let compact = default_cf(&engine);
    let flush = engine.create_column_family("flush").unwrap();
    let queued = engine.create_column_family("queued").unwrap();

    write_value(
        &engine,
        compact.id(),
        b"cold",
        vec![1; VALUE_BYTES],
        WriteOptions::strict(),
    )
    .unwrap();
    engine.flush_cf(&compact).unwrap();
    let historical = engine
        .begin_tx(compact.id(), TransactionMode::ReadOnly)
        .unwrap();
    write_value(
        &engine,
        compact.id(),
        b"cold",
        vec![2; VALUE_BYTES],
        WriteOptions::strict(),
    )
    .unwrap();
    engine.flush_cf(&compact).unwrap();
    let mut pending_value = vec![0; VALUE_BYTES];
    StdRng::seed_from_u64(1205).fill(&mut pending_value[..]);
    write_value(
        &engine,
        flush.id(),
        b"pending",
        pending_value.clone(),
        WriteOptions::strict(),
    )
    .unwrap();
    let pinned_generation = engine
        .begin_tx(flush.id(), TransactionMode::ReadOnly)
        .unwrap();
    write_value(
        &engine,
        queued.id(),
        b"guard",
        vec![4; VALUE_BYTES],
        WriteOptions::strict(),
    )
    .unwrap();
    engine.flush_cf(&queued).unwrap();

    let (admitted, at_pressure) = overlap(&engine, &flush, queued.id(), &historical, budget);
    assert_eq!(
        pinned_generation.get(b"pending").unwrap().as_deref(),
        Some(pending_value.as_slice())
    );
    drop(pinned_generation);
    drop(historical);
    engine.flush_cf(&queued).unwrap();
    let after = engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .memory_budget
        .unwrap();
    assert!(after.peak_bytes <= budget && after.used_bytes < at_pressure.used_bytes);
    eprintln!(
        "fixed memory {budget}, staged writes {admitted}, held={} after={}",
        serde_json::to_string(&at_pressure).unwrap(),
        serde_json::to_string(&after).unwrap()
    );
    engine.shutdown(WAIT).unwrap();
    verify_recovery(root.path(), &location, budget, admitted, &pending_value);
    admitted
}

fn overlap(
    engine: &Engine,
    flush: &ColumnFamilyHandle,
    queued: u32,
    historical: &Transaction,
    budget: usize,
) -> (usize, EngineMemorySnapshot) {
    std::thread::scope(|scope| {
        let compaction_hold =
            HeldWorker::at("midge::compaction::after_private_output_verified", "");
        let compaction = scope.spawn(|| engine.compact_all());
        compaction_hold.wait();

        let flush_hold = HeldWorker::at(
            "midge::flush_worker::after_sst_finalization",
            "midge-flush-",
        );
        let flush_request = scope.spawn(|| engine.flush_cf(flush));
        flush_hold.wait();

        let append_hold = HeldWorker::at("midge::wal::before_append_receipt", "");
        let first = scope.spawn(|| {
            write_value(
                engine,
                queued,
                b"first",
                vec![5; 4096],
                WriteOptions::buffered(),
            )
        });
        append_hold.wait();
        let (committing, second_started) = crossbeam::channel::bounded(0);
        let second = scope.spawn(move || {
            let mut transaction = engine.begin_tx(queued, TransactionMode::ReadWrite)?;
            transaction.put(b"second".to_vec(), vec![6; 4096], None)?;
            committing.send(()).unwrap();
            transaction.commit(WriteOptions::buffered())
        });
        second_started.recv_timeout(WAIT).unwrap();

        let before_read = engine.metrics().get_runtime_metrics().unwrap();
        assert_eq!(
            historical.get(b"cold").unwrap().as_deref(),
            Some(&vec![1; VALUE_BYTES][..])
        );
        let staged = fill_transaction_pool(engine, queued, budget);
        let metrics = engine.metrics().get_runtime_metrics().unwrap();
        assert!(metrics.sst_data_blocks_read_total > before_read.sst_data_blocks_read_total);
        assert!(
            metrics.active_snapshots > 0
                && metrics.active_compactions > 0
                && metrics.flush_inflight > 0
        );
        assert!(!first.is_finished() && !second.is_finished());
        let storage = metrics.local_storage.expect("private cache budget");
        assert!(
            storage.usage.flush_staging_reserved_bytes >= VALUE_BYTES as u64,
            "the finalized flush must retain its output reservation: {storage:?}"
        );
        assert!(storage.total_committed_bytes <= storage.max_local_bytes);
        let ledger = metrics.memory_budget.unwrap();
        assert_held_pools(&ledger, budget);

        drop(append_hold);
        drop(flush_hold);
        drop(compaction_hold);
        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        flush_request.join().unwrap().unwrap();
        compaction.join().unwrap().unwrap();
        let admitted = staged.len();
        for transaction in staged {
            transaction.commit(WriteOptions::strict()).unwrap();
        }
        (admitted, ledger)
    })
}

fn assert_held_pools(ledger: &EngineMemorySnapshot, budget: usize) {
    assert_eq!(ledger.limit_bytes, budget);
    assert!(ledger.used_bytes < budget && ledger.used_bytes <= ledger.peak_bytes);
    assert!(ledger.peak_bytes <= budget);
    assert!(
        [
            ledger.foreground_bytes,
            ledger.transaction_bytes,
            ledger.compaction_bytes,
            ledger.read_bytes,
            ledger.wal_bytes,
            ledger.flush_bytes,
            ledger.memtable_bytes,
        ]
        .into_iter()
        .all(|bytes| bytes > 0 && bytes <= ledger.used_bytes),
        "working owners must be represented in the same ledger: {ledger:?}"
    );
}

fn fill_transaction_pool(engine: &Engine, family: u32, budget: usize) -> Vec<Transaction> {
    let mut staged = Vec::new();
    for index in 0..budget / VALUE_BYTES {
        let mut transaction = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
        let staged_write = transaction
            .assert_value(b"guard".to_vec(), Some(vec![4; VALUE_BYTES]))
            .and_then(|()| {
                transaction.put(format!("staged-{index}").into_bytes(), vec![7; 4096], None)
            });
        match staged_write {
            Ok(()) => {}
            Err(MidgeError::ResourceLimit(message)) => {
                eprintln!("typed admission pressure at {index} staged writes: {message}");
                return staged;
            }
            Err(error) => panic!("unexpected transaction admission error: {error}"),
        }
        staged.push(transaction);
    }
    panic!("held transaction memory never applied admission pressure");
}

fn verify_recovery(
    root: &Path,
    location: &CloudStorageLocation,
    budget: usize,
    admitted: usize,
    pending_value: &[u8],
) {
    let mut engine = open(&root.join("fresh"), location, budget);
    for (family, key, byte, len) in [
        ("default", b"cold".as_slice(), 2, VALUE_BYTES),
        ("queued", b"guard", 4, VALUE_BYTES),
        ("queued", b"first", 5, 4096),
        ("queued", b"second", 6, 4096),
    ] {
        let family = engine.get_column_family(family).unwrap();
        let transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(
            transaction.get(key).unwrap().as_deref(),
            Some(&vec![byte; len][..])
        );
    }
    let flush = engine.get_column_family("flush").unwrap();
    let transaction = engine
        .begin_tx(flush.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        transaction.get(b"pending").unwrap().as_deref(),
        Some(pending_value)
    );
    drop(transaction);
    let queued = engine.get_column_family("queued").unwrap();
    let transaction = engine
        .begin_tx(queued.id(), TransactionMode::ReadOnly)
        .unwrap();
    for index in 0..admitted {
        let key = format!("staged-{index}");
        assert_eq!(
            transaction.get(key.as_bytes()).unwrap().as_deref(),
            Some(&[7; 4096][..])
        );
    }
    assert_eq!(
        transaction
            .get(format!("staged-{admitted}").as_bytes())
            .unwrap(),
        None
    );
    drop(transaction);
    engine.shutdown(WAIT).unwrap();
}

fn open(cache: &Path, location: &CloudStorageLocation, budget: usize) -> Engine {
    Engine::open(
        OpenOptions::cloud(cache, location.clone())
            .cpu_budget_millicores(250)
            .memory_budget(MemoryBudget::Bytes(budget))
            .transaction_memory_pool_size_for_testing(budget / 4)
            .with_memtable_size_limit(2 * MIB)
            .memtable_flush_threshold_for_testing(MIB)
            .storage_io_timeout_for_testing(PROVIDER_WAIT)
            .runtime_response_timeout_for_testing(WAIT)
            .background_compaction_for_testing(false)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn write_value(
    engine: &Engine,
    family: u32,
    key: &[u8],
    value: Vec<u8>,
    options: WriteOptions,
) -> MidgeResult<()> {
    let mut transaction = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    transaction.put(key.to_vec(), value, None)?;
    transaction.commit(options)?;
    Ok(())
}

struct HeldWorker {
    hook: &'static str,
    entered: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}

impl HeldWorker {
    fn at(hook: &'static str, thread_prefix: &'static str) -> Self {
        let (signal, entered) = crossbeam::channel::bounded(1);
        let (release, released) = crossbeam::channel::bounded(1);
        let first = AtomicBool::new(true);
        fail::cfg_callback(hook, move || {
            if (thread_prefix.is_empty()
                || std::thread::current()
                    .name()
                    .is_some_and(|name| name.starts_with(thread_prefix)))
                && first.swap(false, Ordering::AcqRel)
            {
                let _ = signal.send(());
                let _ = released.recv_timeout(WAIT);
            }
        })
        .unwrap();
        Self {
            hook,
            entered,
            release,
        }
    }

    fn wait(&self) {
        self.entered
            .recv_timeout(WAIT)
            .unwrap_or_else(|error| panic!("{}: {error}", self.hook));
    }
}

impl Drop for HeldWorker {
    fn drop(&mut self) {
        let _ = self.release.try_send(());
        fail::remove(self.hook);
    }
}
