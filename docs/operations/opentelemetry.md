# OpenTelemetry

Enable the `otel` feature on `cntryl-midge`. Midge emits spans through
`tracing` and metrics through the OpenTelemetry API. The host owns the
subscriber, meter and tracer providers, exporters, and shutdown. The
`telemetry` and `telemetry-otlp` Cargo feature names remain aliases.

## Host setup

Install the host subscriber and configure provider readers and exporters before
opening the engine. This example assumes the application configured its
`SdkTracerProvider` and `SdkMeterProvider`.

```rust,ignore
use cntryl_midge::{Engine, OpenOptions};
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::layer::SubscriberExt as _;

let subscriber = tracing_subscriber::registry().with(
    tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("app")),
);
tracing::subscriber::set_global_default(subscriber)?;

let engine = Engine::open(
    OpenOptions::local("data")
        .otel_meter(meter_provider.meter("app.storage"))
        .build()?,
)?;
```

Omit `otel_meter` to use the host's global provider under the
`cntryl-midge` instrumentation scope, with the crate version as the scope
version. Applications can continue to read per-engine snapshots through
`Engine::metrics()`. To export separate metrics for multiple engines in one
process, supply a meter with a distinct, stable scope for each engine.

## Spans

| Span | Attributes |
| --- | --- |
| `midge.commit` | `midge.durability`, `midge.batch.operations`, `midge.batch.bytes` |
| `midge.flush` | `midge.column_family.id`, `midge.flush.bytes`, `midge.sst.files_written` |
| `midge.compaction` | `midge.compaction.job_id`, `midge.column_family.id`, `midge.compaction.target_level`, `midge.compaction.input_files`, `midge.compaction.bytes_read`, `midge.compaction.bytes_written`, `midge.compaction.trivial_move` |
| `midge.write.stall` | `midge.stall.reason` |
| `midge.recovery` | Engine startup and recovery |
| `midge.checkpoint` | A manifest checkpoint |
| `midge.cloud.upload` | `midge.cloud.object_kind`, `midge.cloud.bytes` |

Commits run under the host's current span. Background work can link to the
request that triggered it. A successful synchronous persistent write emits
`midge.wal.fsync` after the caller receives its sync acknowledgment.
Admission delays emit `midge.write.stall.wait` with `midge.wait_ns`.
Failed work records Error status and an
`error.type` category. Attributes use numeric IDs, sizes, and bounded
categories. The instrumentation excludes keys, values, storage paths, and
credentials.

## Metrics

| Instrument | Kind | Unit | Attributes |
| --- | --- | --- | --- |
| `midge.commit.duration` | Histogram | `s` | `midge.durability` |
| `midge.read.duration` | Histogram | `s` | `midge.read.kind` |
| `midge.read.sst_probes` | Histogram | `{probe}` | |
| `midge.flush.duration` | Histogram | `s` | |
| `midge.flush.bytes` | Counter | `By` | |
| `midge.compaction.duration` | Histogram | `s` | |
| `midge.compaction.bytes_rewritten` | Counter | `By` | |
| `midge.compaction.failures` | Counter | `{failure}` | |
| `midge.compaction.pending_bytes` | Gauge | `By` | |
| `midge.cache.requests` | Counter | `{request}` | `midge.cache.result` |
| `midge.write.stalls` | Counter | `{stall}` | `midge.stall.reason` |
| `midge.write.stall.duration` | Histogram | `s` | `midge.stall.reason` |
| `midge.memory.usage`, `midge.memory.limit` | Gauge | `By` | `midge.memory.pool` |
| `midge.wal.fsync.duration` | Histogram | `s` | |
| `midge.wal.bytes` | Counter | `By` | |
| `midge.wal.backpressure.waits` | Counter | `{wait}` | |
| `midge.cloud.upload.duration` | Histogram | `s` | |
| `midge.cloud.pending_uploads` | Gauge | `{upload}` | |
| `midge.cloud.bytes` | Counter | `By` | `midge.cloud.direction` |
| `midge.transaction.conflicts` | Counter | `{conflict}` | `midge.conflict.kind` |

- `midge.durability` uses `sync`, `buffered`, `best_effort`, `cloud_async`, or `cloud_strict`.
- `midge.read.kind` uses `point` or `scan`, and `midge.cache.result` uses `hit` or `miss`.
- `midge.stall.reason` uses `memory`, `compaction`, `cloud`, or `no_space`.
- `midge.memory.pool` uses `memtable`, `block_cache`, or `write_buffer` when the pool exists.
- `midge.cloud.direction` uses `upload` or `download`, and `midge.conflict.kind` uses `point` or `range`.
