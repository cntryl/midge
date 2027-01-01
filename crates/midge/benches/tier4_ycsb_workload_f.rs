//! Tier 4 â€” YCSB Workload F (Read-modify-write)
//!
//! Workload F: read-modify-write on an existing keyspace.

#[path = "./stress_config.rs"]
mod stress_config;

use cntryl_stress::{stress, stress_main, StressContext};

use std::sync::Arc;
use std::time::Duration;

use stress_config::ycsb;
use stress_config::zipfian::ZipfianGenerator;
use stress_config::MidgeOptions;

const DEFAULT_INITIAL_KEYS: usize = 50_000; // Overridable for larger-than-RAM nightly runs
const WARMUP: Duration = Duration::from_secs(1);
const MEASURED: Duration = Duration::from_secs(5);

const ZIPFIAN_THETA: f64 = 0.99;

const CLIENTS_1: usize = 1;
const CLIENTS_16: usize = 16;
const CLIENTS_64: usize = 64;

const WORKLOAD_SEED: u64 = 0xF0F0_EA5E_5678_9ABC;

fn run_workload_f_warmup(
    engine: &Arc<cntryl_midge::Engine>,
    cf_id: cntryl_midge::ColumnFamilyId,
    clients: usize,
    initial_keys: usize,
) {
    let zipf = Arc::new(ZipfianGenerator::new(initial_keys, ZIPFIAN_THETA));
    let _warmup_ops =
        ycsb::run_multi_client_for_duration(engine, clients, WARMUP, |client_id, stop| {
            let zipf = Arc::clone(&zipf);
            move |e, _cf, op_index| {
                let mut draw = 0_u64;
                let key_idx = zipf.next_from_u64(&mut || {
                    let r = ycsb::deterministic_u64(WORKLOAD_SEED, client_id, op_index, draw);
                    draw = draw.wrapping_add(1);
                    r
                }) as u64;
                let k = ycsb::make_key(key_idx);
                let tx = e
                    .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadOnly)
                    .expect("begin");
                let _old = tx.get(&k[..]).expect("warmup get");
                drop(tx);
                let v = ycsb::make_value((op_index % 251) as u8);
                ycsb::retry_write_stall(e, cf_id, stop.as_ref(), || {
                    let mut tx = e
                        .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadWrite)
                        .expect("begin");
                    tx.put(k.to_vec(), v.clone(), None).expect("warmup put");
                    tx.commit(cntryl_midge::WriteOptions::best_effort())?;
                    Ok(())
                })
                .expect("commit");
            }
        });
}

fn run_workload_f(ctx: &mut StressContext, opts: MidgeOptions, profile: &str, clients: usize) {
    let measured_duration = stress_config::tier4_measured_duration(MEASURED);
    ycsb::configure_workload_parameters(ctx, profile, clients, measured_duration);
    ctx.parameter("measurement_window_shape", "continuous_same_owner");
    ctx.parameter(
        "logical_bytes_per_operation",
        ycsb::logical_entry_size_bytes(),
    );
    if matches!(
        (profile, clients),
        ("cloud", CLIENTS_1 | CLIENTS_64)
            | ("local", CLIENTS_1)
            | ("hybrid" | "memory", CLIENTS_16 | CLIENTS_64)
    ) {
        stress_config::mark_duration_plateau_probe(
            ctx,
            "deterministic_ycsb_f_duration_window_plateau",
        );
    } else if profile == "local" && clients == CLIENTS_16 {
        stress_config::mark_local_rsd_diagnostic(ctx);
    }
    let initial_keys = ycsb::configured_initial_keys(DEFAULT_INITIAL_KEYS);
    let measured_write_opts = stress_config::measured_write_options(&opts);
    let reopen = (profile == "hybrid").then(|| opts.clone());
    let acknowledged = reopen.as_ref().map(|_| {
        (0..clients)
            .map(|_| ycsb::acknowledged_updates::ClientUpdates::default())
            .collect::<Vec<_>>()
    });

    // Phase 1: Load (not measured)
    let engine = Arc::new(ycsb::open_tier4_engine(opts));
    let cf = engine.create_column_family("cf1").unwrap();
    ycsb::load_initial_dataset(engine.as_ref(), &cf, initial_keys);

    // Phase 2: Warm-up (not measured)
    run_workload_f_warmup(&engine, cf.id(), clients, initial_keys);

    // Flush to ensure warmup data is durable before measured phase
    ycsb::flush_after_phase(engine.as_ref(), &cf).expect("flush warmup phase");
    let perf_start = ycsb::capture_runtime_perf_snapshot(engine.as_ref());

    // Phase 3: Measured (duration-based; multi-client)
    let client_suffix = if clients == 1 { "client" } else { "clients" };
    let measurement_name = format!("tier4_ycsb_f_{profile}_{clients}_{client_suffix}");
    let measured = stress_config::measure_counted(ctx, measurement_name, "ycsb_operation", || {
        let measured = {
            let zipf = Arc::new(ZipfianGenerator::new(initial_keys, ZIPFIAN_THETA));
            let write_opts = measured_write_opts;
            ycsb::run_multi_client_for_duration_observed_with_stats(
                &engine,
                clients,
                measured_duration,
                |client_id, stop| {
                    let zipf = Arc::clone(&zipf);
                    let acknowledged = acknowledged
                        .as_ref()
                        .map(|clients| clients[client_id].clone());
                    move |e, cf, op_index| {
                        let cf_id = cf.id();
                        let mut draw: u64 = 0;
                        let key_idx = zipf.next_from_u64(&mut || {
                            let r =
                                ycsb::deterministic_u64(WORKLOAD_SEED, client_id, op_index, draw);
                            draw = draw.wrapping_add(1);
                            r
                        }) as u64;
                        let k = ycsb::make_key(key_idx);
                        let tx = e
                            .begin_tx(cf_id, cntryl_midge::TransactionMode::ReadOnly)
                            .expect("measured begin");
                        let _old = tx.get(&k[..]).expect("measured get");
                        drop(tx);
                        ycsb::acknowledged_updates::commit_update(
                            e,
                            cf_id,
                            k,
                            (op_index % 251) as u8,
                            stop.as_ref(),
                            write_opts,
                            acknowledged.as_ref(),
                        )
                        .expect("measured commit")
                    }
                },
            )
        };
        let operations = measured.operations;
        (measured, operations)
    });

    measured.record_latencies(ctx);
    let perf = ycsb::runtime_perf_report(engine.as_ref(), perf_start);
    ycsb::record_runtime_report(ctx, &perf);
    if let (Some(options), Some(acknowledged)) = (reopen, acknowledged) {
        let verified = ycsb::acknowledged_updates::verify_reopened_updates(
            engine,
            options,
            &cf,
            &acknowledged,
        )
        .expect("exact values from acknowledged hybrid updates after reopen");
        ycsb::record_sample_count(ctx, "hybrid_reopened_updated_keys", verified);
    }
}

#[stress(tier = 4)]
fn tier4_ycsb_f_memory_1_client(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("memory");
    run_workload_f(ctx, opts, "memory", CLIENTS_1);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_memory_16_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("memory");
    run_workload_f(ctx, opts, "memory", CLIENTS_16);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_memory_64_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("memory");
    run_workload_f(ctx, opts, "memory", CLIENTS_64);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_local_1_client(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("local");
    run_workload_f(ctx, opts, "local", CLIENTS_1);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_local_16_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("local");
    run_workload_f(ctx, opts, "local", CLIENTS_16);
}

#[stress(tier = 4)]
fn tier4_ycsb_f_local_64_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("local");
    run_workload_f(ctx, opts, "local", CLIENTS_64);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_cloud_1_client(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("cloud");
    run_workload_f(ctx, opts, "cloud", CLIENTS_1);
}

#[stress(tier = 4)]
fn tier4_ycsb_f_cloud_16_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("cloud");
    run_workload_f(ctx, opts, "cloud", CLIENTS_16);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_cloud_64_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("cloud");
    run_workload_f(ctx, opts, "cloud", CLIENTS_64);
}

#[stress(tier = 4)]
fn tier4_ycsb_f_hybrid_1_client(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("hybrid");
    run_workload_f(ctx, opts, "hybrid", CLIENTS_1);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_hybrid_16_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("hybrid");
    run_workload_f(ctx, opts, "hybrid", CLIENTS_16);
}

#[stress(tier = 4, role = "diagnostic")]
fn tier4_ycsb_f_hybrid_64_clients(ctx: &mut StressContext) {
    let opts = stress_config::opts_for_mode("hybrid");
    run_workload_f(ctx, opts, "hybrid", CLIENTS_64);
}

stress_main!();
