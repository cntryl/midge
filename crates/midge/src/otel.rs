//! Registration of the engine's OpenTelemetry instruments.
//!
//! The library only uses the `opentelemetry` API. It records into the
//! [`Meter`] the host supplied through `OpenOptionsBuilder::otel_meter`, or
//! the host's global meter, and never installs a provider or an exporter.
//!
//! Counters and gauges are observable instruments that read the engine's
//! existing atomics when the host's reader collects, so recording costs the
//! hot paths nothing. Latency histograms are recorded where the engine
//! already records them (see `Metrics::attach_otel`). Every callback holds
//! weak references: it stops reporting once the engine is gone and never
//! keeps engine state alive.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use cntryl_midge_core::telemetry::names::{metric, StallReason};
use cntryl_midge_core::telemetry::Metrics;
use opentelemetry::metrics::{AsyncInstrument, Meter};
use opentelemetry::KeyValue;

use crate::diagnostics::{PoolReading, RuntimeDiagnostics};
use cntryl_midge_table::sst::read_path_metrics::SstReadObserver;

/// Attach one engine's instruments to `meter`, or to the host's global meter.
pub(crate) fn attach(meter: Option<&Meter>, diagnostics: &Arc<RuntimeDiagnostics>) {
    let meter = meter
        .cloned()
        .unwrap_or_else(cntryl_midge_core::telemetry::global_meter);
    diagnostics.engine_counters().attach_otel(&meter);
    register_counters(&meter, diagnostics);
    register_memory(&meter, diagnostics);
}

/// Register the gauges backed by runtime handles rather than diagnostics.
pub(crate) fn attach_runtime_gauges(
    meter: Option<&Meter>,
    diagnostics: &Arc<RuntimeDiagnostics>,
    write_admission: &Arc<crate::runtime::write_admission::WriteAdmission>,
    snapshot_cache: &Arc<crate::runtime::snapshot_cache::SnapshotCache>,
    pending_uploads: &Arc<crate::runtime::frontiers::ObservedPendingCloudUploads>,
) {
    let meter = meter
        .cloned()
        .unwrap_or_else(cntryl_midge_core::telemetry::global_meter);
    let alive = Arc::downgrade(diagnostics);
    let admission = Arc::downgrade(write_admission);
    let published = Arc::downgrade(snapshot_cache);
    let alive_for_uploads = alive.clone();
    let uploads = Arc::downgrade(pending_uploads);
    meter
        .u64_observable_gauge(metric::COMPACTION_PENDING_BYTES)
        .with_unit("By")
        .with_description("Estimated bytes of compaction debt")
        .with_callback(move |observer| {
            let (Some(_), Some(admission), Some(published)) =
                (alive.upgrade(), admission.upgrade(), published.upgrade())
            else {
                return;
            };
            if let Some(bytes) = admission.published_pending_bytes(&published) {
                observer.observe(bytes, &[]);
            }
        })
        .build();
    meter
        .u64_observable_gauge(metric::CLOUD_PENDING_UPLOADS)
        .with_unit("{upload}")
        .with_description("Uploads queued for the cloud")
        .with_callback(move |observer| {
            if let (Some(_), Some(uploads)) = (alive_for_uploads.upgrade(), uploads.upgrade()) {
                observer.observe(u64::try_from(uploads.load()).unwrap_or(u64::MAX), &[]);
            }
        })
        .build();
}

/// An observable counter whose callback reads one engine's diagnostics.
fn counter(
    meter: &Meter,
    diagnostics: &Arc<RuntimeDiagnostics>,
    (name, unit, description): (&'static str, &'static str, &'static str),
    observe: impl Fn(&RuntimeDiagnostics, &dyn AsyncInstrument<u64>) + Send + Sync + 'static,
) {
    let engine: Weak<RuntimeDiagnostics> = Arc::downgrade(diagnostics);
    meter
        .u64_observable_counter(name)
        .with_unit(unit)
        .with_description(description)
        .with_callback(move |observer| {
            if let Some(diagnostics) = engine.upgrade() {
                observe(&diagnostics, observer);
            }
        })
        .build();
}

fn load(value: &std::sync::atomic::AtomicU64) -> u64 {
    value.load(Ordering::Relaxed)
}

fn register_counters(meter: &Meter, diagnostics: &Arc<RuntimeDiagnostics>) {
    register_wal_and_compaction(meter, diagnostics);
    register_stalls_and_conflicts(meter, diagnostics);
    register_cache_and_cloud(meter, diagnostics);
}

fn register_wal_and_compaction(meter: &Meter, diagnostics: &Arc<RuntimeDiagnostics>) {
    counter(
        meter,
        diagnostics,
        (metric::WAL_BYTES, "By", "Bytes appended to the WAL"),
        |diagnostics, observer| {
            observer.observe(load(&diagnostics.engine_counters().wal_bytes_written), &[]);
        },
    );
    counter(
        meter,
        diagnostics,
        (
            metric::WAL_BACKPRESSURE_WAITS,
            "{wait}",
            "WAL appends that waited on a full writer queue",
        ),
        |diagnostics, observer| {
            let counters: &Metrics = diagnostics.engine_counters();
            observer.observe(load(&counters.wal_backpressure_wait_count), &[]);
        },
    );
    counter(
        meter,
        diagnostics,
        (
            metric::COMPACTION_BYTES_REWRITTEN,
            "By",
            "Bytes written by completed compactions",
        ),
        |diagnostics, observer| {
            observer.observe(
                load(&diagnostics.engine_counters().compaction_bytes_rewritten),
                &[],
            );
        },
    );
    counter(
        meter,
        diagnostics,
        (
            metric::COMPACTION_FAILURES,
            "{failure}",
            "Compactions that failed",
        ),
        |diagnostics, observer| {
            observer.observe(
                load(&diagnostics.engine_counters().compaction_failures),
                &[],
            );
        },
    );
}

fn register_stalls_and_conflicts(meter: &Meter, diagnostics: &Arc<RuntimeDiagnostics>) {
    counter(
        meter,
        diagnostics,
        (metric::WRITE_STALLS, "{stall}", "Write stalls by reason"),
        |diagnostics, observer| {
            let counters = diagnostics.engine_counters();
            for reason in StallReason::ALL {
                let total = match reason {
                    StallReason::Memory => &counters.write_stalls_memory,
                    StallReason::Compaction => &counters.write_stalls_compaction,
                    StallReason::Cloud => &counters.write_stalls_cloud,
                    StallReason::NoSpace => &counters.write_stalls_no_space,
                };
                observer.observe(
                    load(total),
                    &[KeyValue::new("midge.stall.reason", reason.as_str())],
                );
            }
        },
    );
    counter(
        meter,
        diagnostics,
        (
            metric::TRANSACTION_CONFLICTS,
            "{conflict}",
            "Write-write conflicts by kind",
        ),
        |diagnostics, observer| {
            let counters = diagnostics.engine_counters();
            for (kind, total) in [
                ("point", &counters.write_conflicts_point),
                ("range", &counters.write_conflicts_range),
            ] {
                observer.observe(load(total), &[KeyValue::new("midge.conflict.kind", kind)]);
            }
        },
    );
}

fn register_cache_and_cloud(meter: &Meter, diagnostics: &Arc<RuntimeDiagnostics>) {
    counter(
        meter,
        diagnostics,
        (
            metric::CACHE_REQUESTS,
            "{request}",
            "Block cache lookups by result",
        ),
        |diagnostics, observer| {
            let sst = diagnostics.sst_metrics();
            for (result, total) in [
                ("hit", sst.block_cache_hits()),
                ("miss", sst.block_cache_misses()),
            ] {
                observer.observe(total, &[KeyValue::new("midge.cache.result", result)]);
            }
        },
    );
    counter(
        meter,
        diagnostics,
        (metric::CLOUD_BYTES, "By", "Cloud bytes by direction"),
        |diagnostics, observer| {
            let uploaded = load(&diagnostics.engine_counters().cloud_bytes_uploaded);
            let downloaded = diagnostics.sst_metrics().remote_range_bytes_total();
            for (direction, total) in [("upload", uploaded), ("download", downloaded)] {
                observer.observe(total, &[KeyValue::new("midge.cloud.direction", direction)]);
            }
        },
    );
}

fn register_memory(meter: &Meter, diagnostics: &Arc<RuntimeDiagnostics>) {
    for (name, description, pick) in [
        (
            metric::MEMORY_USAGE,
            "Bytes held by each memory pool",
            (|reading: PoolReading| reading.usage) as fn(PoolReading) -> u64,
        ),
        (
            metric::MEMORY_LIMIT,
            "Configured limit of each memory pool",
            |reading: PoolReading| reading.limit,
        ),
    ] {
        let engine = Arc::downgrade(diagnostics);
        meter
            .u64_observable_gauge(name)
            .with_unit("By")
            .with_description(description)
            .with_callback(move |observer| {
                let Some(diagnostics) = engine.upgrade() else {
                    return;
                };
                let pools = diagnostics.memory_pools();
                let readings = [
                    ("memtable", Some(pools.memtable())),
                    ("block_cache", pools.block_cache()),
                    ("write_buffer", pools.write_buffer()),
                ];
                for (pool, reading) in readings {
                    if let Some(reading) = reading {
                        observer
                            .observe(pick(reading), &[KeyValue::new("midge.memory.pool", pool)]);
                    }
                }
            })
            .build();
    }
}
