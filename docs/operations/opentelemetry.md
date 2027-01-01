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
| `midge.cloud.upload` | `midge.cloud.object_kind`, `midge.cloud.bytes`, `midge.cloud.commits` |

Commits run under the host's current span. Background work can link to the
request that triggered it. `midge.flush` has an OpenTelemetry span link to the
latest request that could trigger a flush of its column family, such as a commit
or an explicit flush, on local and cloud storage. Midge keeps that request's
span context, not its span, so waiting for a flush does not delay the export of
the span or its ancestors. As with upload links below, there is no link without
the OpenTelemetry context of the current span, and a sampler does not see it. A
successful synchronous persistent write emits
`midge.wal.fsync` after the caller receives its sync acknowledgment.
Admission delays emit `midge.write.stall.wait` with `midge.wait_ns`.
Failed work records Error status and an
`error.type` category. Attributes use numeric IDs, sizes, and bounded
categories. IDs, sizes, counts and `midge.wait_ns` are exported as 64-bit
integers. The instrumentation excludes keys, values, storage paths, and
credentials.

`midge.commit` covers a commit made with `Transaction::submit` from the call
until the engine answers it, whether or not its handle is kept. `tracing` keeps
a span open until its children have closed, so the caller's span is exported
after that answer too.

### Cloud upload links

`midge.cloud.upload` is a root span, opened once per attempt to upload a WAL
segment. It has an OpenTelemetry span link to the `midge.commit` span of each
commit whose records the segment holds, so a commit's trace and the upload that made
it durable can be found from each other. Every retry carries the same links.
Commits that fail, write nothing, or use `best_effort` are not linked.
`midge.cloud.commits` counts the traced commits in the segment; when it exceeds
the number of links, the list was truncated by one of these bounds:

- 128 links per segment, which is the OpenTelemetry SDK's default link limit.
  A host that lowers its span link limit sees fewer.
- 1024 commit links retained per engine, across all segments not yet published.
  Once it is reached, further commits are counted but not linked until earlier
  segments are published.

The earliest commits are the ones kept. Midge keeps each commit's span context,
not its span, so an upload that is waiting, or a cloud outage, does not delay
the export of a commit span or its ancestors. If the engine stops before an
upload, only the links are lost.

Upload links need the OpenTelemetry context of the current span at commit time
and on the upload worker. `tracing-opentelemetry` provides it by default; a
host that turns off its context activation gets `midge.cloud.commits` without
links. Because the links are added after `midge.cloud.upload` starts, a sampler
does not see them.

The span goes to the subscriber of the segment's first commit that had an
OpenTelemetry context. When none had, or that subscriber filters the span out,
it goes to the process's global subscriber.

Uploads of segments recovered at startup have no links and no
`midge.cloud.commits`, as do uploads whose commits had no enabled span. SST and
manifest uploads do not have spans.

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
- `midge.compaction.pending_bytes` is computed when the host collects, with or
  without a write backpressure limit.
- `midge.memory.pool` uses `memtable`, `block_cache`, or `write_buffer` when the pool exists.
- `midge.cloud.direction` uses `upload` or `download`, and `midge.conflict.kind` uses `point` or `range`.
- `midge.cloud.bytes` with `upload` counts the body bytes that the running engine
  sends: WAL segments, SSTs, metadata and the WAL catalog. Each attempt counts,
  also one that fails or is repeated, because it uses bandwidth too. The small
  leader lease and metadata pointer records are not counted. `download` counts the
  bytes of remote SST range reads.
