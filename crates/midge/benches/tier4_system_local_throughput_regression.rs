//! Tier 4 - Local Durability Throughput Regression Guard
//!
//! Measures end-to-end batched write throughput for memory and local storage modes.

#[path = "./stress_config.rs"]
mod stress_config;

use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_stress::{stress, stress_main, ObservationDirection, ObservationUnit, StressContext};
use stress_config::{init_benchmark_telemetry, write_coordination_opts_for_mode};

const NUM_OPS_PER_BATCH: usize = 100;
const VALUE_SIZE: usize = 128;
const BATCH_ITERATIONS: usize = 1_000;

type KeyValueBatch = Vec<(Vec<u8>, Vec<u8>)>;
type KeyValueBatches = Vec<KeyValueBatch>;

fn make_key_value_batches() -> KeyValueBatches {
    (0..BATCH_ITERATIONS)
        .map(|batch| {
            (0..NUM_OPS_PER_BATCH)
                .map(|index| {
                    let ordinal = batch * NUM_OPS_PER_BATCH + index;
                    let key = format!("key_{ordinal:016}").into_bytes();
                    let value_byte = u8::try_from(ordinal % 251).expect("value byte fits in u8");
                    let value = vec![value_byte; VALUE_SIZE];
                    (key, value)
                })
                .collect()
        })
        .collect()
}

fn run_batched_write_workload(
    engine: &Engine,
    cf_id: cntryl_midge::ColumnFamilyId,
    batches: &[KeyValueBatch],
) -> u64 {
    let mut completed = 0_u64;

    for keys_vals in batches {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin transaction");

        for (key, value) in keys_vals {
            tx.put(key.clone(), value.clone(), None)
                .expect("put batch value");
        }

        tx.commit(WriteOptions::buffered())
            .expect("commit buffered batch");
        completed += u64::try_from(keys_vals.len()).expect("batch length fits in u64");
    }

    completed
}

fn run_mode(ctx: &mut StressContext, mode: &'static str) {
    init_benchmark_telemetry().expect("initialize benchmark telemetry");
    let opts = write_coordination_opts_for_mode(mode);
    ctx.parameter("storage_profile", mode);
    ctx.parameter("batch_size", NUM_OPS_PER_BATCH);
    ctx.parameter("batch_iterations", BATCH_ITERATIONS);
    ctx.parameter("memtable_size_bytes", opts.memtable_size);
    ctx.parameter(
        "logical_bytes",
        NUM_OPS_PER_BATCH * VALUE_SIZE * BATCH_ITERATIONS,
    );
    stress_config::mark_capped_probe(ctx, "fixed_batch_inventory_regression_probe");

    let measurement_name = format!("{mode}_batched_write_throughput");
    stress_config::measure_tier4_cycles(ctx, measurement_name, "write", || {
        let directory =
            (mode == "local").then(|| tempfile::tempdir().expect("local cycle directory"));
        let mut cycle_options = opts.clone();
        if let Some(directory) = &directory {
            cycle_options.storage_mode = stress_config::StorageMode::LocalDisk {
                db_path: directory.path().to_path_buf(),
            };
        }
        let mut engine =
            Engine::open(cycle_options.to_open_options()).expect("failed to open engine");
        let cf = engine
            .create_column_family("test")
            .expect("failed to create column family");
        let batches = make_key_value_batches();
        let started_at = std::time::Instant::now();
        let completed = run_batched_write_workload(&engine, cf.id(), &batches);
        let elapsed = started_at.elapsed();
        engine
            .shutdown(std::time::Duration::from_secs(30))
            .expect("shutdown local write cycle");
        drop(engine);
        (completed, elapsed)
    });
}

#[stress(
    tier = 4,
    role = "diagnostic",
    metadata(component = "engine_batch_throughput", scenario = "memory")
)]
fn memory(ctx: &mut StressContext) {
    run_mode(ctx, "memory");
}

#[stress(
    tier = 4,
    role = "diagnostic",
    metadata(component = "engine_batch_throughput", scenario = "local")
)]
fn local(ctx: &mut StressContext) {
    run_mode(ctx, "local");
}

fn hot_key_flush_case(ctx: &mut StressContext, rewrites: u32) {
    use std::time::{Duration, Instant};
    const COMMITS: u32 = 400;
    const ROWS: u32 = 1_000;
    const MEMTABLE: usize = 64 << 20;

    ctx.parameter("hot_key_writes_per_transaction", rewrites);
    ctx.parameter("logical_batch_size", ROWS);
    ctx.parameter("memtable_size_bytes", MEMTABLE);
    stress_config::mark_capped_probe(ctx, "fixed_hot_key_flush_probe");
    let mut latencies = Vec::new();
    let mut peak = 0;
    stress_config::measure_tier4_cycles(ctx, "hot_key_flush_ingest", "write", || {
        let directory = tempfile::tempdir().expect("hot-key workspace");
        let options = OpenOptions::local(directory.path())
            .with_memtable_size_limit(MEMTABLE)
            .memtable_flush_threshold_for_testing(MEMTABLE)
            .build()
            .expect("hot-key options");
        let mut engine = Engine::open(options).expect("open hot-key engine");
        let family = engine.get_column_family("default").expect("default family");
        let started = Instant::now();
        for batch in 0..COMMITS {
            let begin = Instant::now();
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("begin hot-key transaction");
            for _ in 0..rewrites {
                tx.put(b"hot".to_vec(), vec![1; 100], None)
                    .expect("rewrite hot key");
            }
            for row in rewrites..ROWS {
                tx.put(
                    format!("{batch:06}{row:06}").into_bytes(),
                    vec![2; 100],
                    None,
                )
                .expect("add unique key");
            }
            tx.commit(WriteOptions::buffered())
                .expect("commit hot-key batch");
            latencies.push(begin.elapsed());
        }
        let elapsed = started.elapsed();
        engine.flush_cf(&family).expect("drain final flush");
        peak = peak.max(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("hot-key metrics")
                .memory_budget
                .expect("memory accounting")
                .peak_bytes,
        );
        engine
            .shutdown(Duration::from_secs(30))
            .expect("shutdown hot-key engine");
        (u64::from(COMMITS) * u64::from(ROWS), elapsed)
    });
    latencies.sort_unstable();
    let p99 = latencies[(latencies.len() * 99).div_ceil(100) - 1];
    let maximum = latencies.last().expect("measured hot-key commits");
    for (name, latency) in [("commit_p99_ns", &p99), ("commit_max_ns", maximum)] {
        ctx.record_observation(
            name,
            latency.as_secs_f64() * 1e9,
            ObservationUnit::Nanoseconds,
            ObservationDirection::Informational,
        );
    }
    ctx.record_observation(
        "peak_reserved_bytes",
        f64::from(u32::try_from(peak).expect("hot-key workspace fits in 4 GiB")),
        ObservationUnit::Bytes,
        ObservationDirection::Informational,
    );
}

#[stress(tier = 4, role = "diagnostic")]
fn hot_key_flush_1(ctx: &mut StressContext) {
    hot_key_flush_case(ctx, 1);
}

#[stress(tier = 4, role = "diagnostic")]
fn hot_key_flush_128(ctx: &mut StressContext) {
    hot_key_flush_case(ctx, 128);
}

#[stress(tier = 4, role = "diagnostic")]
fn hot_key_flush_256(ctx: &mut StressContext) {
    hot_key_flush_case(ctx, 256);
}

#[stress(tier = 4, role = "diagnostic")]
fn hot_key_flush_512(ctx: &mut StressContext) {
    hot_key_flush_case(ctx, 512);
}

stress_main!();
