//! Tier 4 - Compaction write backpressure
//!
//! Measures sustained local and simulated-cloud write throughput with compaction enabled.
//! The reported throughput is write throughput under compaction pressure, not raw bytes compacted.

#[path = "./stress_config.rs"]
mod stress_config;

use cntryl_midge::__internal::diagnostics::{write_admission_snapshot, WriteAdmissionSnapshot};
use cntryl_midge::{Engine, MidgeError, RuntimeMetricsSnapshot, TransactionMode, WriteOptions};
use cntryl_stress::{
    stress, stress_main, LogicalUnit, ObservationDirection, ObservationUnit, OperationOutcome,
    StressContext,
};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use stress_config::{ycsb, MidgeOptions};

const VALUE_SIZE: usize = 512;
const WRITE_BATCH_SIZE: usize = 64;
const COMPACTION_MEMTABLE_SIZE_BYTES: usize = 512 * 1024;

#[derive(Default)]
struct PhaseResult {
    elapsed: Duration,
    writes: u64,
    transactions: u64,
    hard_stalls: u64,
    commit_latencies: Vec<Duration>,
    l0_bytes: [u64; 4],
}

fn make_value(fill: u8) -> [u8; VALUE_SIZE] {
    [fill; VALUE_SIZE]
}

const WRITERS: usize = 1;
const WARMUP: Duration = Duration::from_secs(1);
const MEASURED: Duration = Duration::from_secs(8);
const TIME_ORDERED_INGEST_WRITES: u64 = 16_384;
const COMPACTION_CONCURRENCY_ENV: &str = "MIDGE_COMPACTION_CONCURRENCY";

fn compaction_concurrency() -> usize {
    match std::env::var(COMPACTION_CONCURRENCY_ENV) {
        Ok(value) => value.parse().unwrap_or_else(|error| {
            panic!("{COMPACTION_CONCURRENCY_ENV} must be an integer: {error}")
        }),
        Err(_) => 1,
    }
}

fn counter_as_f64(value: u64) -> f64 {
    let high = u32::try_from(value >> 32).expect("upper counter bits fit u32");
    let low = u32::try_from(value & u64::from(u32::MAX)).expect("lower counter bits fit u32");
    f64::from(high) * 4_294_967_296.0 + f64::from(low)
}

fn open_compaction_engine(
    mut opts: MidgeOptions,
    compaction_concurrency: usize,
) -> (Engine, usize) {
    opts.enable_compaction = true;
    opts.memtable_size = COMPACTION_MEMTABLE_SIZE_BYTES;
    let options = opts.to_open_options_with_compaction_concurrency(compaction_concurrency);
    let trigger = options.derived_for_testing().l0_compaction_trigger;
    (
        Engine::open(options).expect("open compaction backpressure engine"),
        trigger,
    )
}

fn l0_debt(engine: &Engine) -> (usize, u64) {
    engine
        .metrics()
        .get_storage_layout()
        .expect("read compaction debt")
        .levels
        .iter()
        .find(|level| level.level == 0)
        .map_or((0, 0), |level| (level.file_count, level.total_bytes))
}

fn offered_rate() -> Option<u32> {
    std::env::var("MIDGE_COMPACTION_WRITES_PER_SEC")
        .ok()
        .map(|value| {
            let rate = value.parse::<u32>().expect("positive writes per second");
            assert!(rate > 0);
            rate
        })
}

fn wait_for_batch_slot(scheduled: &mut Instant, end: Instant, interval: Option<Duration>) -> bool {
    if let Some(interval) = interval {
        if *scheduled >= end {
            return false;
        }
        let wait = scheduled.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            thread::sleep(wait);
        }
        *scheduled += interval;
    }
    Instant::now() < end
}

fn run_write_phase(
    engine: &Arc<Engine>,
    cf_id: cntryl_midge::ColumnFamilyId,
    write_options: fn() -> WriteOptions,
    next_key: &Arc<AtomicU64>,
    rate: Option<u32>,
    duration: Duration,
    count: bool,
) -> PhaseResult {
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(WRITERS + 1));
    let mut handles = Vec::with_capacity(WRITERS);
    let interval = rate.map(|rate| {
        Duration::from_secs_f64(
            f64::from(u32::try_from(WRITE_BATCH_SIZE * WRITERS).unwrap()) / f64::from(rate),
        )
    });

    for _ in 0..WRITERS {
        let engine = Arc::clone(engine);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        let next_key = Arc::clone(next_key);

        handles.push(thread::spawn(move || {
            barrier.wait();

            let mut local_writes = 0u64;
            let mut local_transactions = 0u64;
            let mut hard_stalls = 0u64;
            let mut commit_latencies = Vec::new();
            let mut scheduled = Instant::now();
            let end = scheduled + duration;

            while !stop.load(Ordering::Acquire)
                && wait_for_batch_slot(&mut scheduled, end, interval)
            {
                let transaction_started_at = Instant::now();
                loop {
                    let mut tx = engine
                        .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadWrite)
                        .expect("begin compaction pressure transaction");

                    for _ in 0..WRITE_BATCH_SIZE {
                        let seq = next_key.fetch_add(1, Ordering::Relaxed);
                        let key = ycsb::make_key(seq);
                        let value = make_value((seq & 0xFF) as u8);
                        tx.put(key.to_vec(), value.to_vec(), None)
                            .expect("put compaction pressure value");
                    }

                    match tx.commit(write_options()) {
                        Ok(()) => {
                            if count {
                                local_writes = local_writes.wrapping_add(WRITE_BATCH_SIZE as u64);
                                local_transactions = local_transactions.wrapping_add(1);
                                commit_latencies.push(transaction_started_at.elapsed());
                            }
                            break;
                        }
                        Err(MidgeError::WriteStall(_)) => {
                            assert!(
                                Instant::now() < end + Duration::from_secs(120),
                                "compaction did not resume stalled writes"
                            );
                            if count {
                                hard_stalls = hard_stalls.saturating_add(1);
                            }
                            let _ = engine
                                .wait_for_write_stall_clear(cf_id, Duration::from_millis(500))
                                .expect("wait for compaction pressure stall");
                        }
                        Err(error) => panic!("commit compaction pressure transaction: {error}"),
                    }
                }
            }

            PhaseResult {
                writes: local_writes,
                transactions: local_transactions,
                hard_stalls,
                commit_latencies,
                ..PhaseResult::default()
            }
        }));
    }

    barrier.wait();
    let started_at = Instant::now();
    let mut l0_bytes = [0; 4];
    for (sample, fraction) in l0_bytes.iter_mut().zip(1..=4) {
        thread::sleep((duration * fraction / 4).saturating_sub(started_at.elapsed()));
        if count {
            *sample = l0_debt(engine).1;
        }
    }
    stop.store(true, Ordering::Release);

    let mut out = PhaseResult {
        l0_bytes,
        ..PhaseResult::default()
    };
    for handle in handles {
        let result = handle
            .join()
            .expect("compaction pressure worker should finish");
        out.writes = out.writes.wrapping_add(result.writes);
        out.transactions = out.transactions.wrapping_add(result.transactions);
        out.hard_stalls = out.hard_stalls.saturating_add(result.hard_stalls);
        out.commit_latencies.extend(result.commit_latencies);
    }

    out.elapsed = started_at.elapsed();
    out
}

fn record_drain(ctx: &mut StressContext, engine: &Engine, trigger: usize, phase: &mut PhaseResult) {
    let start = Instant::now();
    let drained = loop {
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("read drain progress");
        if metrics.active_compactions == 0
            && metrics.immutable_memtables == 0
            && l0_debt(engine).0 < trigger
        {
            break metrics;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "L0 debt did not drain"
        );
        thread::sleep(Duration::from_millis(10));
    };
    let elapsed = start.elapsed();
    let info = ObservationDirection::Informational;
    for (name, bytes) in [
        "l0_bytes_25pct",
        "l0_bytes_50pct",
        "l0_bytes_75pct",
        "l0_bytes_100pct",
    ]
    .into_iter()
    .zip(phase.l0_bytes)
    {
        ctx.record_observation(name, counter_as_f64(bytes), ObservationUnit::Bytes, info);
    }
    let peak = drained
        .memory_budget
        .expect("engine reservation accounting")
        .peak_bytes;
    ctx.record_observation(
        "peak_reserved_bytes",
        counter_as_f64(u64::try_from(peak).unwrap()),
        ObservationUnit::Bytes,
        info,
    );
    ctx.record_observation(
        "l0_drain_ns",
        elapsed.as_secs_f64() * 1e9,
        ObservationUnit::Nanoseconds,
        info,
    );
    ctx.record_observation(
        "admitted_writes_per_second",
        counter_as_f64(phase.writes) / phase.elapsed.as_secs_f64(),
        ObservationUnit::Count,
        info,
    );
    let rank = (phase.commit_latencies.len() * 99).div_ceil(100);
    let (_, p99, _) = phase
        .commit_latencies
        .select_nth_unstable(rank.checked_sub(1).expect("no commits completed"));
    ctx.record_observation(
        "commit_p99_ns",
        p99.as_secs_f64() * 1e9,
        ObservationUnit::Nanoseconds,
        info,
    );
}

fn run_compaction_backpressure_case(
    ctx: &mut StressContext,
    scenario: &'static str,
    mode: &'static str,
    write_options: fn() -> WriteOptions,
) {
    stress_config::init_benchmark_telemetry().expect("initialize benchmark telemetry");

    let measured_duration = stress_config::tier4_measured_duration(MEASURED);
    #[cfg(feature = "candidate-write-backpressure-bench")]
    let opts = {
        let opts = stress_config::opts_for_mode(mode);
        if mode == "local" {
            opts.with_write_backpressure(cntryl_midge::WriteBackpressureConfig {
                l0_soft_limit: Some(2),
                max_admission_delay: Duration::from_micros(100),
                ..Default::default()
            })
        } else {
            opts
        }
    };
    #[cfg(not(feature = "candidate-write-backpressure-bench"))]
    let opts = stress_config::opts_for_mode(mode);
    let compaction_concurrency = compaction_concurrency();
    let (engine, trigger) = open_compaction_engine(opts, compaction_concurrency);
    let engine = Arc::new(engine);
    let rate = offered_rate();
    ctx.parameter("offered_writes_per_second", rate.unwrap_or_default());
    ctx.parameter("l0_trigger", trigger);
    let cf = engine
        .create_column_family("cf1")
        .expect("create compaction pressure column family");
    let cf_id = cf.id();
    let next_key = Arc::new(AtomicU64::new(0));
    let _warmup = run_write_phase(
        &engine,
        cf_id,
        write_options,
        &next_key,
        rate,
        WARMUP,
        false,
    );

    let start = ycsb::capture_runtime_perf_snapshot(&engine);
    let metrics_before = engine
        .metrics()
        .get_runtime_metrics()
        .expect("capture backpressure metrics before measurement");
    let admission_before = write_admission_snapshot(&engine);
    let mut measured = run_write_phase(
        &engine,
        cf_id,
        write_options,
        &next_key,
        rate,
        measured_duration,
        true,
    );
    let perf = ycsb::runtime_perf_report(&engine, start);
    let metrics_after = engine
        .metrics()
        .get_runtime_metrics()
        .expect("capture backpressure metrics after measurement");

    record_backpressure_parameters(ctx, mode, compaction_concurrency, measured_duration);
    assert_eq!(
        measured.writes,
        measured
            .transactions
            .saturating_mul(WRITE_BATCH_SIZE as u64),
        "each completed transaction must account for one full write batch"
    );

    ctx.record_external_outcome(
        scenario,
        measured.elapsed,
        LogicalUnit::new("write"),
        OperationOutcome::success(measured.writes),
    );
    ycsb::record_runtime_correctness(ctx, &perf);
    for latency in measured.commit_latencies.iter().copied() {
        ctx.record_latency(latency);
    }
    ctx.record_observation(
        "end_to_end_commit_latency_sample_count",
        counter_as_f64(measured.transactions),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    record_stall_causes(ctx, &admission_before, &write_admission_snapshot(&engine));
    record_backpressure_observations(ctx, &metrics_before, &metrics_after, measured.hard_stalls);
    record_drain(ctx, &engine, trigger, &mut measured);
}

fn record_backpressure_parameters(
    ctx: &mut StressContext,
    mode: &'static str,
    compaction_concurrency: usize,
    measured_duration: Duration,
) {
    ctx.parameter("storage_profile", mode);
    ctx.parameter(
        "provider_evidence",
        if mode == "cloud" {
            "simulated_cloud_no_live_provider"
        } else {
            "local_filesystem"
        },
    );
    ctx.parameter("measurement_window_shape", "continuous_same_owner");
    #[cfg(feature = "candidate-write-backpressure-bench")]
    ctx.parameter("candidate_soft_limits_enabled", mode == "local");
    #[cfg(not(feature = "candidate-write-backpressure-bench"))]
    ctx.parameter("candidate_soft_limits_enabled", false);
    #[cfg(feature = "candidate-write-backpressure-bench")]
    if mode == "local" {
        ctx.parameter("l0_soft_limit", 2);
        ctx.parameter("max_admission_delay_us", 100);
    }
    ctx.parameter("writers", WRITERS);
    ctx.parameter("compaction_concurrency", compaction_concurrency);
    ctx.parameter("write_batch_size", WRITE_BATCH_SIZE);
    ctx.parameter("value_size_bytes", VALUE_SIZE);
    ctx.parameter("memtable_size_bytes", COMPACTION_MEMTABLE_SIZE_BYTES);
    ctx.parameter("logical_bytes_per_operation", ycsb::KEY_SIZE + VALUE_SIZE);
    ctx.parameter("warmup_secs", WARMUP.as_secs_f64());
    ctx.parameter("measured_secs", measured_duration.as_secs_f64());
}

/// Attribute the measured window's rejected commits to the pressure sources
/// the engine reported with each rejection. One rejection can name several.
fn record_stall_causes(
    ctx: &mut StressContext,
    before: &WriteAdmissionSnapshot,
    after: &WriteAdmissionSnapshot,
) {
    let causes = [
        (
            "stall_rejections_ingest_hint",
            before.ingest_hint_total,
            after.ingest_hint_total,
        ),
        (
            "stall_cause_runtime",
            before.hint_runtime_total,
            after.hint_runtime_total,
        ),
        ("stall_cause_l0", before.hint_l0_total, after.hint_l0_total),
        (
            "stall_cause_memory",
            before.hint_memory_total,
            after.hint_memory_total,
        ),
        (
            "stall_cause_upload_stalled",
            before.hint_upload_stalled_total,
            after.hint_upload_stalled_total,
        ),
        (
            "stall_cause_unknown",
            before.hint_unknown_total,
            after.hint_unknown_total,
        ),
        (
            "stall_rejections_commit",
            before.commit_write_stall_total,
            after.commit_write_stall_total,
        ),
        (
            "stall_rejections_queue",
            before.queue_total,
            after.queue_total,
        ),
    ];
    for (name, start, end) in causes {
        ctx.record_observation(
            name,
            counter_as_f64(end.saturating_sub(start)),
            ObservationUnit::Count,
            ObservationDirection::Informational,
        );
    }
}

fn record_backpressure_observations(
    ctx: &mut StressContext,
    before: &RuntimeMetricsSnapshot,
    after: &RuntimeMetricsSnapshot,
    hard_stalls: u64,
) {
    // Publication latency includes both rewrites and published logical moves.
    let completed_compactions = after
        .latency
        .compaction
        .count
        .checked_sub(before.latency.compaction.count)
        .expect("completed compaction publications must be monotonic");
    ctx.record_observation(
        "completed_compactions",
        counter_as_f64(completed_compactions),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    let slowdown_ns = after
        .write_slowdown_ns_total
        .saturating_sub(before.write_slowdown_ns_total);
    let slowdown_count = after
        .write_slowdown_count
        .saturating_sub(before.write_slowdown_count);
    ctx.record_observation(
        "admission_delay_total_ns",
        counter_as_f64(slowdown_ns),
        ObservationUnit::Nanoseconds,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "admission_delay_submission_count",
        counter_as_f64(slowdown_count),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    if slowdown_count > 0 {
        ctx.record_observation(
            "admission_delay_mean_ns_per_submission",
            counter_as_f64(slowdown_ns) / counter_as_f64(slowdown_count),
            ObservationUnit::Nanoseconds,
            ObservationDirection::Informational,
        );
    }
    ctx.record_observation(
        "hard_stall_count",
        counter_as_f64(hard_stalls),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "flush_publication_deferred_by_gate",
        counter_as_f64(
            after
                .flush_publication_deferred_by_gate
                .saturating_sub(before.flush_publication_deferred_by_gate),
        ),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
}

fn write_time_ordered_ingest(engine: &Engine, cf_id: u32) {
    for batch_start in (0..TIME_ORDERED_INGEST_WRITES).step_by(WRITE_BATCH_SIZE) {
        let batch_end = batch_start
            .saturating_add(u64::try_from(WRITE_BATCH_SIZE).expect("batch size fits u64"))
            .min(TIME_ORDERED_INGEST_WRITES);
        loop {
            let mut transaction = engine
                .begin_tx(cf_id, TransactionMode::ReadWrite)
                .expect("begin time-ordered ingest transaction");
            for sequence in batch_start..batch_end {
                transaction
                    .put(
                        ycsb::make_key(sequence).to_vec(),
                        make_value(u8::try_from(sequence % 251).expect("value byte fits u8"))
                            .to_vec(),
                        None,
                    )
                    .expect("stage time-ordered ingest value");
            }
            match transaction.commit(WriteOptions::buffered()) {
                Ok(()) => break,
                Err(MidgeError::WriteStall(_)) => {
                    engine
                        .wait_for_write_stall_clear(cf_id, Duration::from_secs(30))
                        .expect("wait for time-ordered ingest stall");
                }
                Err(error) => panic!("commit time-ordered ingest batch: {error}"),
            }
        }
    }
}

fn logical_move_from_layouts(
    files_before: &[cntryl_midge::StorageFileLayout],
    files_after: &[cntryl_midge::StorageFileLayout],
    output_bytes: u64,
    compactions_run: u64,
) -> bool {
    assert!(!files_before.is_empty(), "fixture must produce L0 SSTs");
    assert!(files_before.iter().all(|file| file.level == 0));
    assert!(!files_after.is_empty(), "compaction must preserve SSTs");
    assert!(files_after.iter().all(|file| file.level != 0));
    let mut before_names: Vec<_> = files_before.iter().map(|file| file.name.as_str()).collect();
    let mut after_names: Vec<_> = files_after.iter().map(|file| file.name.as_str()).collect();
    before_names.sort_unstable();
    after_names.sort_unstable();
    let logical_move = before_names == after_names;
    assert_eq!(logical_move, output_bytes == 0);
    assert!(logical_move || compactions_run > 0);
    logical_move
}

fn record_time_ordered_ingest_result(
    ctx: &mut StressContext,
    elapsed: Duration,
    logical_move: bool,
    compactions_run: u64,
    output_bytes: u64,
) {
    let logical_ingest_bytes = TIME_ORDERED_INGEST_WRITES
        .saturating_mul(u64::try_from(ycsb::KEY_SIZE + VALUE_SIZE).expect("write bytes fit u64"));
    ctx.parameter("storage_profile", "local_filesystem");
    ctx.parameter("measurement_window_shape", "fixed_workload");
    ctx.parameter("logical_writes", TIME_ORDERED_INGEST_WRITES);
    ctx.parameter("writers", 1);
    ctx.parameter("write_batch_size", WRITE_BATCH_SIZE);
    ctx.parameter("value_size_bytes", VALUE_SIZE);
    ctx.parameter("memtable_size_bytes", 64 * 1024 * 1024);
    ctx.parameter(
        "compaction_output_metric",
        "published compaction output SST bytes",
    );
    ctx.parameter("flush_bytes_in_compaction_output_metric", false);
    ctx.record_observation(
        "logical_move_completed",
        if logical_move { 1.0 } else { 0.0 },
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "compactions_run",
        counter_as_f64(compactions_run),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_external_outcome(
        "tier4_time_ordered_ingest_write_amplification",
        elapsed,
        LogicalUnit::new("write"),
        OperationOutcome::success(TIME_ORDERED_INGEST_WRITES),
    );
    ctx.record_observation(
        "compaction_output_bytes",
        counter_as_f64(output_bytes),
        ObservationUnit::Bytes,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "compaction_output_bytes_per_logical_ingest_byte",
        counter_as_f64(output_bytes) / counter_as_f64(logical_ingest_bytes.max(1)),
        ObservationUnit::Ratio,
        ObservationDirection::LowerIsBetter,
    );
}

fn tier4_time_ordered_ingest_write_amplification(ctx: &mut StressContext) {
    stress_config::init_benchmark_telemetry().expect("initialize benchmark telemetry");
    let mut opts = stress_config::opts_for_mode("local");
    opts.enable_compaction = false;
    opts.memtable_size = 64 * 1024 * 1024;
    let mut engine = Engine::open(opts.to_open_options()).expect("open time-ordered ingest engine");
    let cf = engine
        .create_column_family("time-ordered-ingest")
        .expect("create time-ordered ingest column family");
    let before = engine
        .metrics()
        .get_runtime_metrics()
        .expect("read compaction metrics before ingest");
    let started = Instant::now();
    write_time_ordered_ingest(&engine, cf.id());
    engine.flush_cf(&cf).expect("flush time-ordered ingest");
    let files_before = engine
        .metrics()
        .get_storage_layout()
        .expect("read layout before compaction");
    let files_before: Vec<_> = files_before
        .levels
        .into_iter()
        .flat_map(|level| level.files)
        .filter(|file| file.cf_id == cf.id())
        .collect();
    engine
        .compact_all()
        .expect("compact time-ordered ingest files");
    let elapsed = started.elapsed();
    let after = engine
        .metrics()
        .get_runtime_metrics()
        .expect("read compaction metrics after ingest");
    let files_after = engine
        .metrics()
        .get_storage_layout()
        .expect("read layout after compaction");
    let files_after: Vec<_> = files_after
        .levels
        .into_iter()
        .flat_map(|level| level.files)
        .filter(|file| file.cf_id == cf.id())
        .collect();
    let output_bytes = after
        .compaction_bytes_rewritten
        .saturating_sub(before.compaction_bytes_rewritten);
    let compactions_run = after.compactions_run.saturating_sub(before.compactions_run);
    let logical_move =
        logical_move_from_layouts(&files_before, &files_after, output_bytes, compactions_run);
    record_time_ordered_ingest_result(ctx, elapsed, logical_move, compactions_run, output_bytes);
    engine
        .shutdown(Duration::from_secs(30))
        .expect("shutdown time-ordered ingest engine");
}

#[stress(
    tier = 4,
    metadata(
        component = "logical_sst_moves",
        scenario = "fixed_ingest",
        measurement_shape = "fixed_workload"
    )
)]
fn tier4_compaction_time_ordered_ingest_write_amplification(ctx: &mut StressContext) {
    tier4_time_ordered_ingest_write_amplification(ctx);
}

#[stress(tier = 4)]
fn tier4_compaction_write_backpressure_local(ctx: &mut StressContext) {
    run_compaction_backpressure_case(
        ctx,
        "tier4_compaction_write_backpressure_local",
        "local",
        WriteOptions::buffered,
    );
}

#[stress(tier = 4)]
fn tier4_compaction_write_backpressure_cloud_simulated(ctx: &mut StressContext) {
    run_compaction_backpressure_case(
        ctx,
        "tier4_compaction_write_backpressure_cloud_simulated",
        "cloud",
        WriteOptions::buffered,
    );
}

stress_main!();
