//! Tier 1 — Hot Path API Benchmarks
//!
//! Covers memory-only public API write and read hot paths.

#[path = "./bench_support/batch_get.rs"]
mod batch_get;
#[path = "./stress_config.rs"]
mod stress_config;

use cntryl_midge::{Bytes, Engine, MidgeError, Query, Transaction, TransactionMode, WriteOptions};
use cntryl_stress::{black_box, stress, stress_main, StressContext};
use stress_config::{MidgeOptions, StorageMode};

const BATCH_PUT_ROUNDS: usize = 128;
const SINGLE_GET_BATCH_SIZE: usize = 2048;
const SINGLE_PUT_BATCH_SIZE: usize = 32_768;
const SCAN_ROWS: usize = 12_000;
const PAGE_ROWS: usize = 256;
const SCAN_VALUE_BYTES: usize = 210;
const PREFIX: &[u8] = b"sales_line/";

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).expect("benchmark count fits in u64")
}

fn memory_budget_bytes() -> Option<usize> {
    std::env::var("MIDGE_BENCH_HOTPATH_API_TRANSACTION_MEMORY_BUDGET_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

fn make_fixed_kv(size: usize) -> (Vec<Bytes>, Vec<Bytes>) {
    let mut keys = Vec::with_capacity(size);
    let mut vals = Vec::with_capacity(size);
    for i in 0..size {
        let mut key = [0u8; 16];
        key[8..16].copy_from_slice(&(i as u64).to_be_bytes());
        keys.push(Bytes::copy_from_slice(&key));
        let mut val = [0u8; 32];
        val[24..32].copy_from_slice(&(i as u64).to_be_bytes());
        vals.push(Bytes::copy_from_slice(&val));
    }
    (keys, vals)
}

fn setup_db() -> Engine {
    let opts = MidgeOptions {
        storage_mode: StorageMode::Memory,
        wal_sync: false,
        wal_batch_config: None,
        memtable_size: 1024 * 1024 * 1024,
        compression: false,
        enable_compaction: false,
        memory_budget: memory_budget_bytes(),
        cloud_write_policy: None,
        simulated_cloud_overrides: None,
        #[cfg(feature = "candidate-write-backpressure-bench")]
        write_backpressure: None,
    };

    Engine::open(opts.to_open_options()).unwrap()
}

fn run_batch_put(ctx: &mut StressContext, scenario: &'static str, batch_size: usize) {
    let engine = setup_db();
    let cf = engine.create_column_family("cf1").unwrap();
    let cf_id = cf.id();
    let write_opts = cntryl_midge::WriteOptions::buffered();
    let (keys, vals) = make_fixed_kv(batch_size * BATCH_PUT_ROUNDS);
    ctx.parameter("batch_size", batch_size);
    ctx.parameter("rounds", BATCH_PUT_ROUNDS);
    ctx.parameter("logical_unit", "put_transaction_batch");
    ctx.parameter("batch_per_logical_operation", 1);
    ctx.parameter("items_per_batch", batch_size);
    ctx.parameter("storage_profile", "memory");

    ctx.benchmark(scenario)
        .measure_batch(usize_to_u64(BATCH_PUT_ROUNDS), || {
            let mut committed_records = 0usize;
            for round in 0..BATCH_PUT_ROUNDS {
                let offset = round * batch_size;
                let mut tx = engine
                    .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadWrite)
                    .unwrap();
                for i in 0..batch_size {
                    let idx = offset + i;
                    tx.put(keys[idx].to_vec(), vals[idx].to_vec(), None)
                        .unwrap();
                }
                tx.commit(write_opts).unwrap();
                committed_records = committed_records.wrapping_add(batch_size);
            }
            black_box(committed_records);
        });

    let _ = engine.flush_cf(&cf);
}

#[stress(tier = 1, metadata(component = "api", scenario = "batch_put_100"))]
fn batch_put_100(ctx: &mut StressContext) {
    run_batch_put(ctx, "batch_put_100", 100);
}

#[stress(tier = 1, metadata(component = "api", scenario = "batch_put_1000"))]
fn batch_put_1000(ctx: &mut StressContext) {
    run_batch_put(ctx, "batch_put_1000", 1_000);
}

fn setup_get_fixture() -> (Engine, cntryl_midge::ColumnFamilyId, Vec<Bytes>, Vec<Bytes>) {
    let engine = setup_db();
    let cf = engine.create_column_family("cf1").unwrap();
    let num_keys = 1_000;
    let (keys, vals) = make_fixed_kv(num_keys);
    for i in 0..num_keys {
        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(keys[i].to_vec(), vals[i].to_vec(), None).unwrap();
        tx.commit(cntryl_midge::WriteOptions::buffered()).unwrap();
    }
    (engine, cf.id(), keys, vals)
}

#[stress(
    tier = 1,
    metadata(component = "api", scenario = "single_get_hit_memtable")
)]
fn single_get_hit_memtable(ctx: &mut StressContext) {
    let (engine, cf_id, keys, _vals) = setup_get_fixture();
    let mut key_index = 0usize;
    ctx.parameter("batch_size", SINGLE_GET_BATCH_SIZE);
    ctx.parameter("key_count", keys.len());
    stress_config::mark_validated_micro(ctx, "api_point_get_hit");

    stress_config::measure_hot_path_batch(
        ctx,
        "single_get_hit_memtable",
        SINGLE_GET_BATCH_SIZE as u64,
        || {
            let mut hits = 0usize;
            for _ in 0..SINGLE_GET_BATCH_SIZE {
                let idx = key_index % keys.len();
                key_index = key_index.wrapping_add(1);
                let tx = engine
                    .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadOnly)
                    .expect("begin");
                if tx.get(black_box(&keys[idx])).unwrap().is_some() {
                    hits += 1;
                }
            }
            black_box(hits);
        },
    );
}

#[stress(tier = 1, metadata(component = "api", scenario = "single_get_miss"))]
fn single_get_miss(ctx: &mut StressContext) {
    let (engine, cf_id, keys, _vals) = setup_get_fixture();
    let num_keys = keys.len();
    let miss_keys: Vec<Bytes> = (0..num_keys)
        .map(|i| {
            let mut key = [0u8; 16];
            key[8..16].copy_from_slice(&((i + num_keys * 2) as u64).to_be_bytes());
            Bytes::copy_from_slice(&key)
        })
        .collect();
    let mut key_index = 0usize;
    ctx.parameter("batch_size", SINGLE_GET_BATCH_SIZE);
    ctx.parameter("key_count", num_keys);
    stress_config::mark_validated_micro(ctx, "api_point_get_miss");

    stress_config::measure_hot_path_batch(
        ctx,
        "single_get_miss",
        SINGLE_GET_BATCH_SIZE as u64,
        || {
            let mut misses = 0usize;
            for _ in 0..SINGLE_GET_BATCH_SIZE {
                let idx = key_index % num_keys;
                key_index = key_index.wrapping_add(1);
                let tx = engine
                    .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadOnly)
                    .expect("begin");
                if tx.get(black_box(&miss_keys[idx])).unwrap().is_none() {
                    misses += 1;
                }
            }
            black_box(misses);
        },
    );
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "single_put")
)]
fn single_put(ctx: &mut StressContext) {
    let engine = setup_db();
    let cf = engine.create_column_family("cf1").unwrap();
    let cf_id = cf.id();
    let num_ops = 65_536;
    let (keys, vals) = make_fixed_kv(num_ops);
    let mut key_index = 0usize;
    ctx.parameter("batch_size", SINGLE_PUT_BATCH_SIZE);
    ctx.parameter("key_count", num_ops);
    stress_config::mark_validated_micro(ctx, "api_put_commit");
    stress_config::mark_local_rsd_diagnostic(ctx);

    ctx.benchmark("single_put")
        .measure_batch(SINGLE_PUT_BATCH_SIZE as u64, || {
            for _ in 0..SINGLE_PUT_BATCH_SIZE {
                let idx = key_index % num_ops;
                key_index = key_index.wrapping_add(1);
                let mut tx = engine
                    .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadWrite)
                    .expect("begin");
                tx.put(keys[idx].to_vec(), vals[idx].to_vec(), None)
                    .unwrap();
                tx.commit(cntryl_midge::WriteOptions::buffered()).unwrap();
            }
            black_box(key_index);
        });
}

fn scan_record(index: usize) -> (Vec<u8>, Vec<u8>) {
    let ordinal = usize_to_u64(index).to_be_bytes();
    let key = [PREFIX, &ordinal].concat();
    // Match the size of an encoded sales row without timing application decoding.
    let mut value = vec![0; SCAN_VALUE_BYTES];
    value[..ordinal.len()].copy_from_slice(&ordinal);
    (key, value)
}

fn scan_pages(tx: &Transaction, mut visit: impl FnMut(usize, &[u8], &[u8])) {
    let mut start = None;
    let mut count = 0;
    loop {
        let mut query = Query::new()
            .prefix(Bytes::copy_from_slice(PREFIX))
            .limit(PAGE_ROWS);
        if let Some(key) = start.take() {
            query = query.start_key(key);
        }
        let mut last = None;
        let before = count;
        let rows = tx.scan(&query).expect("open prefix scan");
        for row in rows.take(PAGE_ROWS) {
            let (key, value) = row.expect("read prefix entry");
            visit(count, &key, &value);
            last = Some(key);
            count += 1;
        }
        if count - before < PAGE_ROWS {
            break;
        }
        assert!(count <= SCAN_ROWS);
        // start_key is inclusive. Appending a zero resumes after this exact key.
        let key = last.expect("full page");
        let mut next = Vec::with_capacity(key.len() + 1);
        next.extend_from_slice(&key);
        next.push(0);
        start = Some(Bytes::from(next));
    }
    assert_eq!(count, SCAN_ROWS);
}

fn scan_fixture(ctx: &mut StressContext) -> (Engine, Transaction) {
    let engine = setup_db();
    let cf = engine.create_column_family("scan").unwrap();
    let mut writer = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    for index in 0..SCAN_ROWS {
        let (key, value) = scan_record(index);
        writer.put(key, value, None).unwrap();
    }
    writer.commit(WriteOptions::buffered()).unwrap();
    let reader = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    scan_pages(&reader, |index, key, value| {
        let (expected_key, expected_value) = scan_record(index);
        assert_eq!(key, expected_key);
        assert_eq!(value, expected_value);
    });

    ctx.parameter("key_count", SCAN_ROWS);
    ctx.parameter("value_bytes", SCAN_VALUE_BYTES);
    ctx.parameter("storage_profile", "memory");
    // A timed iteration covers SCAN_ROWS distinct keys. The fixture checks
    // every row above, and each workload consumes the timed result below.
    stress_config::mark_validated_micro(ctx, "prefix_scan_entry");
    stress_config::mark_diagnostic(ctx, "pending_three_clean_baselines");
    (engine, reader)
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "paged_prefix_scan_memtable")
)]
fn paged_prefix_scan_memtable(ctx: &mut StressContext) {
    let (_engine, reader) = scan_fixture(ctx);
    ctx.parameter("page_size", PAGE_ROWS);
    stress_config::measure_hot_path_batch(
        ctx,
        "paged_prefix_scan_memtable",
        usize_to_u64(SCAN_ROWS),
        || {
            scan_pages(&reader, |_, key, value| {
                black_box((key, value));
            });
        },
    );
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "owned_prefix_scan_memtable")
)]
fn owned_prefix_scan_memtable(ctx: &mut StressContext) {
    let (_engine, reader) = scan_fixture(ctx);
    let query = Query::new().prefix(Bytes::copy_from_slice(PREFIX));
    stress_config::measure_hot_path_batch(
        ctx,
        "owned_prefix_scan_memtable",
        usize_to_u64(SCAN_ROWS),
        || {
            let mut count = 0;
            for row in reader.scan(black_box(&query)).unwrap() {
                let (key, value) = row.unwrap();
                black_box((key.as_ref(), value.as_ref()));
                count += 1;
            }
            assert_eq!(count, SCAN_ROWS);
        },
    );
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "fold_prefix_scan_memtable")
)]
fn fold_prefix_scan_memtable(ctx: &mut StressContext) {
    let (_engine, reader) = scan_fixture(ctx);
    let query = Query::new().prefix(Bytes::copy_from_slice(PREFIX));
    stress_config::measure_hot_path_batch(
        ctx,
        "fold_prefix_scan_memtable",
        usize_to_u64(SCAN_ROWS),
        || {
            let count = reader
                .try_fold_scan::<_, MidgeError>(black_box(&query), 0, |count, key, value| {
                    black_box((key, value));
                    Ok(std::ops::ControlFlow::Continue(count + 1))
                })
                .unwrap();
            assert_eq!(count, SCAN_ROWS);
        },
    );
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "count_prefix_scan_memtable")
)]
fn count_prefix_scan_memtable(ctx: &mut StressContext) {
    let (_engine, reader) = scan_fixture(ctx);
    let query = Query::new().prefix(Bytes::copy_from_slice(PREFIX));
    let expected = usize_to_u64(SCAN_ROWS);
    assert_eq!(
        reader
            .count_scan(&query.clone().limit(SCAN_ROWS - 1))
            .unwrap(),
        expected - 1
    );
    stress_config::measure_hot_path_batch(ctx, "count_prefix_scan_memtable", expected, || {
        let count = reader.count_scan(black_box(&query)).unwrap();
        assert_eq!(black_box(count), expected);
    });
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "batch_get_memory_clustered")
)]
fn batch_get_memory_clustered(ctx: &mut StressContext) {
    batch_get::run(
        ctx,
        "memory_warm",
        cntryl_midge::OpenOptions::in_memory(),
        false,
    );
}

#[stress(
    tier = 1,
    role = "diagnostic",
    metadata(component = "api", scenario = "batch_get_memory_scattered")
)]
fn batch_get_memory_scattered(ctx: &mut StressContext) {
    batch_get::run(
        ctx,
        "memory_warm",
        cntryl_midge::OpenOptions::in_memory(),
        true,
    );
}

stress_main!();
