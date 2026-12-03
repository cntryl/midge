//! OpenTelemetry instruments fed by the engine's existing recording points.
//!
//! The library only uses the `opentelemetry` API crate. It never installs a
//! meter provider, tracer provider, subscriber or exporter: the host passes a
//! [`Meter`] or the library falls back to the host's global meter.

use std::time::Duration;

use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::{InstrumentationScope, KeyValue};

use super::metrics::CommitDurabilityKind;
use super::names::{metric, StallReason, SCOPE_NAME};

/// Latency bucket boundaries in seconds, from 10 microseconds to one minute.
const LATENCY_BOUNDARIES: [f64; 15] = [
    0.000_01, 0.000_05, 0.000_1, 0.000_5, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0,
    60.0,
];

/// SST probes per read: a few files is normal, dozens is read amplification.
const PROBE_BOUNDARIES: [f64; 9] = [0.0, 1.0, 2.0, 3.0, 5.0, 8.0, 16.0, 32.0, 64.0];

/// The meter the library records into when the host supplies none: the host's
/// global meter, scoped to this crate and version.
#[must_use]
pub fn global_meter() -> Meter {
    opentelemetry::global::meter_with_scope(
        InstrumentationScope::builder(SCOPE_NAME)
            .with_version(env!("CARGO_PKG_VERSION"))
            .build(),
    )
}

fn latency(meter: &Meter, name: &'static str, description: &'static str) -> Histogram<f64> {
    meter
        .f64_histogram(name)
        .with_unit("s")
        .with_description(description)
        .with_boundaries(LATENCY_BOUNDARIES.to_vec())
        .build()
}

/// Push-style instruments: the ones a latency or per-event size is recorded
/// into at the same point the engine already records it. Counters and gauges
/// over existing atomics are observable instruments registered by the runtime.
#[derive(Debug)]
pub(crate) struct Instruments {
    commit_duration: Histogram<f64>,
    commit_attributes: [[KeyValue; 1]; 5],
    read_duration: Histogram<f64>,
    point_attributes: [KeyValue; 1],
    scan_attributes: [KeyValue; 1],
    read_sst_probes: Histogram<u64>,
    flush_duration: Histogram<f64>,
    flush_bytes: Counter<u64>,
    compaction_duration: Histogram<f64>,
    stall_duration: Histogram<f64>,
    stall_attributes: [[KeyValue; 1]; 4],
    wal_fsync_duration: Histogram<f64>,
    cloud_upload_duration: Histogram<f64>,
}

impl Instruments {
    pub(crate) fn new(meter: &Meter) -> Self {
        let durability = |value: &'static str| [KeyValue::new("midge.durability", value)];
        let read_kind = |value: &'static str| [KeyValue::new("midge.read.kind", value)];
        Self {
            commit_duration: latency(meter, metric::COMMIT_DURATION, "Commit latency"),
            commit_attributes: [
                CommitDurabilityKind::Sync,
                CommitDurabilityKind::Buffered,
                CommitDurabilityKind::BestEffort,
                CommitDurabilityKind::CloudAsync,
                CommitDurabilityKind::CloudStrict,
            ]
            .map(|kind| durability(kind.as_str())),
            read_duration: latency(meter, metric::READ_DURATION, "Sampled read latency"),
            point_attributes: read_kind("point"),
            scan_attributes: read_kind("scan"),
            read_sst_probes: meter
                .u64_histogram(metric::READ_SST_PROBES)
                .with_unit("{probe}")
                .with_description("SST files probed per point read")
                .with_boundaries(PROBE_BOUNDARIES.to_vec())
                .build(),
            flush_duration: latency(
                meter,
                metric::FLUSH_DURATION,
                "Memtable freeze to flush publication",
            ),
            flush_bytes: meter
                .u64_counter(metric::FLUSH_BYTES)
                .with_unit("By")
                .with_description("SST bytes written by flushes")
                .build(),
            compaction_duration: latency(
                meter,
                metric::COMPACTION_DURATION,
                "Compaction worker start to publication",
            ),
            stall_duration: latency(
                meter,
                metric::WRITE_STALL_DURATION,
                "Duration of completed write stalls",
            ),
            stall_attributes: StallReason::ALL
                .map(|reason| [KeyValue::new("midge.stall.reason", reason.as_str())]),
            wal_fsync_duration: latency(meter, metric::WAL_FSYNC_DURATION, "Logical WAL sync wait"),
            cloud_upload_duration: latency(
                meter,
                metric::CLOUD_UPLOAD_DURATION,
                "Cloud WAL segment upload latency",
            ),
        }
    }

    pub(crate) fn commit(&self, kind: CommitDurabilityKind, elapsed: Duration) {
        let index = match kind {
            CommitDurabilityKind::Sync => 0,
            CommitDurabilityKind::Buffered => 1,
            CommitDurabilityKind::BestEffort => 2,
            CommitDurabilityKind::CloudAsync => 3,
            CommitDurabilityKind::CloudStrict => 4,
        };
        self.commit_duration
            .record(elapsed.as_secs_f64(), &self.commit_attributes[index]);
    }

    pub(crate) fn point_read(&self, elapsed: Duration) {
        self.read_duration
            .record(elapsed.as_secs_f64(), &self.point_attributes);
    }

    pub(crate) fn scan(&self, elapsed: Duration) {
        self.read_duration
            .record(elapsed.as_secs_f64(), &self.scan_attributes);
    }

    pub(crate) fn sst_probes(&self, probes: u64) {
        self.read_sst_probes.record(probes, &[]);
    }

    pub(crate) fn flush(&self, elapsed: Duration) {
        self.flush_duration.record(elapsed.as_secs_f64(), &[]);
    }

    pub(crate) fn flush_bytes(&self, bytes: u64) {
        self.flush_bytes.add(bytes, &[]);
    }

    pub(crate) fn compaction(&self, elapsed: Duration) {
        self.compaction_duration.record(elapsed.as_secs_f64(), &[]);
    }

    pub(crate) fn stall(&self, reason: StallReason, elapsed: Duration) {
        let index = match reason {
            StallReason::Memory => 0,
            StallReason::Compaction => 1,
            StallReason::Cloud => 2,
            StallReason::NoSpace => 3,
        };
        self.stall_duration
            .record(elapsed.as_secs_f64(), &self.stall_attributes[index]);
    }

    pub(crate) fn wal_fsync(&self, elapsed: Duration) {
        self.wal_fsync_duration.record(elapsed.as_secs_f64(), &[]);
    }

    pub(crate) fn cloud_upload(&self, elapsed: Duration) {
        self.cloud_upload_duration
            .record(elapsed.as_secs_f64(), &[]);
    }
}
