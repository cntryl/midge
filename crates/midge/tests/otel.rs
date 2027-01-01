#![cfg(feature = "otel")]

#[path = "support/otel_harness.rs"]
mod otel_harness;

use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use opentelemetry::trace::Status;
use otel_harness::{attribute, MetricsHost, TraceHost};
use std::sync::OnceLock;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);
const PRIVATE_KEY: &str = "otel-private-key-2ebb5";
const PRIVATE_VALUE: &str = "otel-private-value-e6122";

fn traces() -> &'static TraceHost {
    static HOST: OnceLock<TraceHost> = OnceLock::new();
    HOST.get_or_init(|| {
        let engine = Engine::open(OpenOptions::in_memory().build().expect("memory options"))
            .expect("open before the host installs its subscriber");
        let host = TraceHost::install();
        drop(engine);
        host
    })
}

fn put(engine: &Engine, cf: u32, key: &[u8], value: Vec<u8>) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value, None)?;
    tx.commit(WriteOptions::strict())
}

fn seed_compaction(engine: &Engine) -> MidgeResult<()> {
    let cf = engine.get_column_family("default").expect("default family");
    for version in 1_u8..=3 {
        put(engine, cf.id(), b"overlap", vec![version])?;
        engine.flush_cf(&cf)?;
    }
    Ok(())
}

#[test]
fn should_use_the_host_meter_provider_when_opening_without_an_explicit_meter() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let metrics = MetricsHost::new();
    opentelemetry::global::set_meter_provider(metrics.provider());
    let before = opentelemetry::global::meter("test-host")
        .u64_counter("host.before")
        .build();
    before.add(1, &[]);
    let engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let cf = engine.get_column_family("default").expect("default family");

    // Act
    tracing::info_span!("host.after_open").in_scope(|| tracing::info!("host still owns tracing"));
    put(&engine, cf.id(), b"key", b"value".to_vec())?;
    opentelemetry::global::meter("test-host")
        .u64_counter("host.after")
        .build()
        .add(1, &[]);

    // Assert
    let points = metrics.collect();
    for name in ["host.before", "host.after", "midge.commit.duration"] {
        assert!(
            points
                .iter()
                .any(|point| point.name == name && point.value > 0.0),
            "{name}"
        );
    }
    assert!(trace
        .finished()
        .iter()
        .any(|span| span.name == "host.after_open"));
    Ok(())
}

#[test]
fn should_link_the_automatic_flush_to_the_commit_inside_a_host_span() -> MidgeResult<()> {
    // Arrange
    let (trace, dispatch) = TraceHost::new();
    let _host = tracing::dispatcher::set_default(&dispatch);
    let metrics = MetricsHost::new();
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .with_memtable_size_limit(64 * 1024)
            .otel_meter(metrics.meter())
            .build()?,
    )?;
    let cf = engine.get_column_family("default").expect("default family");

    // Act
    tracing::info_span!("host.flush_origin")
        .in_scope(|| put(&engine, cf.id(), b"automatic-flush", vec![7; 96 * 1024]))?;
    engine.flush_cf(&cf)?;
    engine.shutdown(WAIT)?;

    // Assert
    let spans = trace.finished();
    let host = spans
        .iter()
        .find(|span| span.name == "host.flush_origin")
        .expect("host span");
    let commit = spans
        .iter()
        .find(|span| {
            span.name == "midge.commit" && span.parent_span_id == host.span_context.span_id()
        })
        .expect("commit child of host span");
    let flush = spans
        .iter()
        .find(|span| {
            span.name == "midge.flush"
                && span.links.links.iter().any(|link| {
                    link.span_context.span_id() == commit.span_context.span_id()
                        && link.span_context.trace_id() == commit.span_context.trace_id()
                })
        })
        .expect("automatic flush linked to its commit");
    assert!(commit
        .events
        .events
        .iter()
        .any(|event| event.name == "midge.wal.fsync"));
    assert_eq!(
        attribute(commit, "midge.durability").as_deref(),
        Some("strict")
    );
    assert_eq!(
        attribute(flush, "midge.sst.files_written").as_deref(),
        Some("1")
    );
    Ok(())
}

#[test]
fn should_export_the_commit_span_when_the_commit_returns_without_a_flush() -> MidgeResult<()> {
    // Arrange
    let (trace, dispatch) = TraceHost::new();
    let _host = tracing::dispatcher::set_default(&dispatch);
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let cf = engine.get_column_family("default").expect("default family");

    // Act
    tracing::info_span!("host.request").in_scope(|| put(&engine, cf.id(), b"key", vec![1]))?;
    let exported: Vec<_> = trace.finished().into_iter().map(|span| span.name).collect();

    // Assert
    for name in ["midge.commit", "host.request"] {
        assert!(
            exported.iter().any(|exported| exported == name),
            "{name} is held after its commit returned: {exported:?}"
        );
    }
    Ok(())
}

#[test]
fn should_link_an_explicit_flush_when_the_caller_has_a_span() -> MidgeResult<()> {
    // Arrange
    let (trace, dispatch) = TraceHost::new();
    let _host = tracing::dispatcher::set_default(&dispatch);
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let cf = engine.get_column_family("default").expect("default family");
    put(&engine, cf.id(), b"key", vec![1])?;

    // Act
    tracing::info_span!("host.flush_request").in_scope(|| engine.flush_cf(&cf))?;
    engine.shutdown(WAIT)?;

    // Assert: the flush links to the engine call inside the host's span.
    let spans = trace.finished();
    let host = spans
        .iter()
        .find(|span| span.name == "host.flush_request")
        .expect("host span");
    let call = spans
        .iter()
        .find(|span| span.parent_span_id == host.span_context.span_id())
        .expect("flush call inside the host span");
    assert!(
        spans.iter().any(|span| {
            span.name == "midge.flush"
                && span
                    .links
                    .links
                    .iter()
                    .any(|link| link.span_context.span_id() == call.span_context.span_id())
        }),
        "{spans:?}"
    );
    Ok(())
}

#[test]
fn should_export_memory_pressure_when_a_write_stalls() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let metrics = MetricsHost::new();
    let engine = Engine::open(
        OpenOptions::in_memory()
            .with_memtable_size_limit(64 * 1024)
            .otel_meter(metrics.meter())
            .build()?,
    )?;
    let pressure = engine.create_column_family("pressure")?;
    let other = engine.get_column_family("default").expect("default family");
    put(&engine, pressure.id(), b"pressure", vec![9; 256 * 1024])?;

    // Act
    let stalled = !engine.wait_for_write_stall_clear(other.id(), Duration::from_millis(20))?;
    engine.drop_column_family_discarding_unflushed(pressure.id())?;
    assert!(engine.wait_for_write_stall_clear(other.id(), WAIT)?);

    // Assert
    assert!(stalled, "the oversized transaction must stall admission");
    assert!(metrics
        .points("midge.write.stalls")
        .iter()
        .any(|point| { point.has("midge.stall.reason", "memory") && point.value > 0.0 }));
    assert!(trace.finished().iter().any(|span| {
        span.name == "midge.write.stall"
            && attribute(span, "midge.stall.reason").as_deref() == Some("memory")
    }));
    Ok(())
}

#[test]
fn should_export_compaction_work_when_local_ssts_are_rewritten() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let metrics = MetricsHost::new();
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .otel_meter(metrics.meter())
            .build()?,
    )?;
    seed_compaction(&engine)?;

    // Act
    engine.compact_all()?;
    let points = metrics.collect();

    // Assert
    assert!(points
        .iter()
        .any(|point| point.name == "midge.compaction.duration" && point.count > 0));
    assert!(points
        .iter()
        .any(|point| point.name == "midge.compaction.bytes_rewritten" && point.value > 0.0));
    let spans = trace.finished();
    assert!(
        spans.iter().any(|span| {
            span.name == "midge.compaction"
                && attribute(span, "midge.compaction.trivial_move").as_deref() == Some("false")
                && attribute(span, "midge.compaction.bytes_written")
                    .and_then(|bytes| bytes.parse::<u64>().ok())
                    .is_some_and(|bytes| bytes > 0)
        }),
        "the compaction span must include its published output"
    );
    Ok(())
}

#[test]
fn should_export_sizes_as_numbers_when_a_commit_completes() -> MidgeResult<()> {
    // Arrange
    let (trace, dispatch) = TraceHost::new();
    let _host = tracing::dispatcher::set_default(&dispatch);
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let cf = engine.get_column_family("default").expect("default").id();

    // Act
    put(&engine, cf, b"key", b"value".to_vec())?;
    engine.shutdown(WAIT)?;

    // Assert
    let spans = trace.finished();
    let commit = spans
        .iter()
        .find(|span| span.name == "midge.commit")
        .expect("commit span");
    let bytes = commit
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == "midge.batch.bytes")
        .expect("batch size");
    assert!(
        matches!(bytes.value, opentelemetry::Value::I64(_)),
        "{:?}",
        bytes.value
    );
    Ok(())
}

#[cfg(feature = "cloud-common")]
#[test]
fn should_export_every_numeric_attribute_as_a_number_when_work_completes() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "numbers")
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let cf = engine.get_column_family("default").expect("default family");

    // Act
    for version in 1_u8..=3 {
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        tx.put(b"overlap".to_vec(), vec![version], None)?;
        tx.commit(WriteOptions::strict())?;
        engine.flush_cf(&cf)?;
    }
    engine.compact_all()?;
    engine.shutdown(WAIT)?;

    // Assert
    let spans = trace.finished();
    let attributes = || spans.iter().flat_map(|span| &span.attributes);
    for name in [
        "midge.batch.operations",
        "midge.batch.bytes",
        "midge.column_family.id",
        "midge.flush.bytes",
        "midge.sst.files_written",
        "midge.compaction.job_id",
        "midge.compaction.target_level",
        "midge.compaction.input_files",
        "midge.compaction.bytes_read",
        "midge.compaction.bytes_written",
        "midge.cloud.bytes",
        "midge.cloud.commits",
    ] {
        assert!(
            attributes().any(|kv| kv.key.as_str() == name),
            "{name} is not exported"
        );
    }
    let strings: Vec<_> = attributes()
        .filter(|kv| matches!(&kv.value, opentelemetry::Value::String(text) if text.as_str().parse::<f64>().is_ok()))
        .collect();
    assert!(
        strings.is_empty(),
        "numbers exported as strings: {strings:?}"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_mark_the_compaction_span_when_manifest_publication_fails() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    seed_compaction(&engine)?;
    let scenario = fail::FailScenario::setup();
    fail::cfg(
        "midge::compaction::inject_failure_after_manifest_batch",
        "return",
    )
    .expect("inject failure after the manifest batch");

    // Act
    let result = engine.compact_all();
    scenario.teardown();
    // The runtime answers the caller before it lets go of the job's span.
    engine.shutdown(WAIT)?;

    // Assert
    assert!(matches!(result, Err(MidgeError::NoSpace(_))), "{result:?}");
    assert!(trace.finished().iter().any(|span| {
        span.name == "midge.compaction"
            && matches!(span.status, Status::Error { .. })
            && attribute(span, "error.type").as_deref() == Some("no_space")
    }));
    Ok(())
}

#[cfg(feature = "cloud-common")]
#[test]
fn should_export_wal_upload_when_a_strict_cloud_commit_completes() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let metrics = MetricsHost::new();
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "otel")
            .otel_meter(metrics.meter())
            .build()?,
    )?;
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"value".to_vec(), None)?;

    // Act
    tx.commit(WriteOptions::strict())?;

    // Assert
    assert!(metrics
        .points("midge.commit.duration")
        .iter()
        .any(|point| { point.has("midge.durability", "strict") && point.count > 0 }));
    assert!(metrics
        .points("midge.cloud.upload.duration")
        .iter()
        .any(|point| point.count > 0));
    assert!(trace.finished().iter().any(|span| {
        span.name == "midge.cloud.upload"
            && attribute(span, "midge.cloud.object_kind").as_deref() == Some("wal")
            && attribute(span, "midge.cloud.bytes")
                .and_then(|bytes| bytes.parse::<u64>().ok())
                .is_some_and(|bytes| bytes > 0)
    }));
    Ok(())
}

#[test]
fn should_export_cold_sst_probes_without_exposing_user_data() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let metrics = MetricsHost::new();
    let directory = tempfile::tempdir()?;
    let open = || {
        Engine::open(
            OpenOptions::local(directory.path())
                .otel_meter(metrics.meter())
                .build()?,
        )
    };
    let mut writer = open()?;
    let cf = writer.get_column_family("default").expect("default family");
    put(
        &writer,
        cf.id(),
        PRIVATE_KEY.as_bytes(),
        PRIVATE_VALUE.as_bytes().to_vec(),
    )?;
    writer.flush_cf(&cf)?;
    writer.shutdown(WAIT)?;
    let engine = open()?;
    let cf = engine.get_column_family("default").expect("default family");

    // Act
    let result = tracing::info_span!("host.private_read").in_scope(|| {
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        read.get(PRIVATE_KEY.as_bytes())
    })?;
    let points = metrics.collect();

    // Assert
    assert_eq!(result.as_deref(), Some(PRIVATE_VALUE.as_bytes()));
    assert!(points
        .iter()
        .any(|point| point.name == "midge.read.sst_probes"
            && point.count > 0
            && point.value > 0.0));
    assert!(points
        .iter()
        .any(|point| point.name == "midge.cache.requests"
            && point.has("midge.cache.result", "miss")
            && point.value > 0.0));
    let spans = trace.finished();
    let logs = trace.events.lines();
    for secret in [PRIVATE_KEY, PRIVATE_VALUE] {
        assert!(!format!("{spans:?}").contains(secret));
        assert!(!format!("{points:?}").contains(secret));
        assert!(logs.iter().all(|line| !line.contains(secret)));
    }
    Ok(())
}

#[test]
fn should_export_the_error_category_when_a_commit_assertion_fails() -> MidgeResult<()> {
    // Arrange
    let (trace, dispatch) = TraceHost::new();
    let _host = tracing::dispatcher::set_default(&dispatch);
    let engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let cf = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.assert_value(
        PRIVATE_KEY.as_bytes().to_vec(),
        Some(PRIVATE_VALUE.as_bytes().to_vec()),
    )?;

    // Act
    let result = tx.commit(WriteOptions::strict());

    // Assert
    assert!(
        matches!(result, Err(MidgeError::WriteConflict(_))),
        "{result:?}"
    );
    let spans = trace.finished();
    let span = spans
        .iter()
        .find(|span| span.name == "midge.commit")
        .expect("failed commit span");
    assert!(matches!(span.status, Status::Error { .. }));
    assert_eq!(
        attribute(span, "error.type").as_deref(),
        Some("write_conflict")
    );
    let exported = format!("{span:?}");
    assert!(!exported.contains(PRIVATE_KEY) && !exported.contains(PRIVATE_VALUE));
    Ok(())
}

#[cfg(feature = "cloud-common")]
mod upload_links {
    use super::*;
    #[cfg(feature = "failpoints")]
    use cntryl_midge::__internal::simulation::SimulatedClock;
    use cntryl_midge::__internal::simulation::{
        Failure, Fate, Operation, Schedule, SimulatedObjectStore,
    };
    use cntryl_midge::{CloudWritePolicy, ConflictPolicy};
    use opentelemetry::trace::SpanId;
    use opentelemetry_sdk::trace::SpanData;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::{Instant, SystemTime};
    use tracing_subscriber::layer::SubscriberExt as _;

    const LINKS_PER_SEGMENT: usize = 128;
    const RETAINED_COMMITS: usize = 1024;
    #[cfg(feature = "failpoints")]
    const LEASE_TTL: Duration = Duration::from_secs(30);
    /// How long a test waits on durability that cannot arrive. A caller's
    /// timeout also bounds the seal it starts, so it must not be tight.
    const OUTAGE_WAIT: Duration = Duration::from_secs(2);

    /// A simulated-cloud engine that seals a WAL segment only when a caller
    /// waits for cloud durability, so a test decides what each segment holds.
    fn options_sealing_on_demand(root: &Path) -> cntryl_midge::OpenOptionsBuilder {
        OpenOptions::cloud_simulated(root, "bucket", "otel-link").cloud_write_policy_for_testing(
            CloudWritePolicy {
                wal_seal_min_segment_bytes: usize::MAX,
                wal_seal_max_flush_delay: Duration::from_secs(3600),
                wal_seal_max_pending_writes: usize::MAX,
                ..CloudWritePolicy::default()
            },
        )
    }

    fn open_sealing_on_demand(root: &Path) -> MidgeResult<Engine> {
        Engine::open(options_sealing_on_demand(root).build()?)
    }

    /// The same engine, whose objects `store` holds.
    fn options_on(root: &Path, store: &SimulatedObjectStore) -> cntryl_midge::OpenOptionsBuilder {
        options_sealing_on_demand(root).object_store_for_testing(Arc::new(store.process()))
    }

    /// The store refuses every write of an object under `prefix`. Setting a
    /// schedule is one step, so a retry meets either the outage or its end.
    fn refuse_writes_under(prefix: &str) -> Schedule {
        Schedule::Seeded {
            seed: 0,
            fates: vec![Fate::FailBefore(Failure::Server)],
            scope: vec![prefix.to_string()],
            operations: vec![Operation::Put],
        }
    }

    fn default_family(engine: &Engine) -> u32 {
        engine
            .get_column_family("default")
            .expect("default family")
            .id()
    }

    fn commit_async(engine: &Engine, key: &[u8]) -> MidgeResult<u64> {
        let mut tx = engine.begin_tx(default_family(engine), TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), b"value".to_vec(), None)?;
        tx.commit_with_sequence(WriteOptions::buffered())
    }

    /// Commit, waiting out the stall while a sealed segment is still being
    /// handed to the upload queue.
    fn commit_when_admitted(engine: &Engine, key: &[u8]) -> MidgeResult<u64> {
        let deadline = Instant::now() + WAIT;
        loop {
            match commit_async(engine, key) {
                Err(MidgeError::WriteStall(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                result => return result,
            }
        }
    }

    fn wait_until_durable(engine: &Engine, sequence: u64) -> MidgeResult<()> {
        let deadline = Instant::now() + WAIT * 4;
        while !engine.wait_cloud_durable(sequence, WAIT)? {
            assert!(Instant::now() < deadline, "cloud durability stalled");
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    fn named(trace: &TraceHost, name: &str) -> Vec<SpanData> {
        trace
            .finished()
            .into_iter()
            .filter(|span| span.name == name)
            .collect()
    }

    fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT * 4;
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn links_to(upload: &SpanData, commit: &SpanData) -> bool {
        upload.links.links.iter().any(|link| {
            link.span_context.span_id() == commit.span_context.span_id()
                && link.span_context.trace_id() == commit.span_context.trace_id()
        })
    }

    fn linked_spans(upload: &SpanData) -> Vec<SpanId> {
        upload
            .links
            .links
            .iter()
            .map(|link| link.span_context.span_id())
            .collect()
    }

    fn succeeded(span: &SpanData) -> bool {
        !matches!(span.status, Status::Error { .. })
    }

    fn covered(upload: &SpanData) -> usize {
        attribute(upload, "midge.cloud.commits")
            .map_or(0, |count| count.parse().expect("numeric commit count"))
    }

    #[test]
    fn should_link_the_wal_upload_to_the_strict_cloud_commit_inside_a_host_span() -> MidgeResult<()>
    {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let mut engine = Engine::open(
            OpenOptions::cloud_simulated(directory.path(), "bucket", "otel-link").build()?,
        )?;
        let cf = default_family(&engine);
        let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        tx.put(b"key".to_vec(), b"value".to_vec(), None)?;

        // Act
        tracing::info_span!("host.cloud_request").in_scope(|| tx.commit(WriteOptions::strict()))?;
        engine.shutdown(WAIT)?;

        // Assert
        let commit = named(&trace, "midge.commit").remove(0);
        let uploads = named(&trace, "midge.cloud.upload");
        let upload = uploads
            .iter()
            .find(|upload| links_to(upload, &commit))
            .expect("WAL upload linked to the commit it makes durable");
        assert_eq!(upload.parent_span_id, SpanId::INVALID);
        assert_ne!(
            upload.span_context.trace_id(),
            commit.span_context.trace_id()
        );
        assert_eq!(covered(upload), 1);
        Ok(())
    }

    #[test]
    fn should_link_the_upload_when_it_starts_after_a_buffered_commit_returns() -> MidgeResult<()> {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let mut engine = open_sealing_on_demand(directory.path())?;

        // Act
        let sequence = commit_async(&engine, b"async")?;
        let returned = SystemTime::now();
        let uploads_at_return = named(&trace, "midge.cloud.upload").len();
        wait_until_durable(&engine, sequence)?;
        engine.shutdown(WAIT)?;

        // Assert
        assert_eq!(uploads_at_return, 0);
        let commit = named(&trace, "midge.commit").remove(0);
        let upload = named(&trace, "midge.cloud.upload").remove(0);
        assert!(links_to(&upload, &commit));
        assert!(upload.start_time >= returned);
        assert!(
            commit.end_time <= returned,
            "the commit's duration must not reach the upload"
        );
        Ok(())
    }

    #[test]
    fn should_link_the_upload_to_the_submitted_commit_when_its_handle_is_dropped() -> MidgeResult<()>
    {
        // Arrange: the commit cannot be answered before its upload succeeds.
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let mut engine = Engine::open(options_on(directory.path(), &store).build()?)?;
        store.set_schedule(refuse_writes_under("wal/"));
        let mut tx = engine.begin_tx(default_family(&engine), TransactionMode::ReadWrite)?;
        tx.put(b"submitted".to_vec(), b"value".to_vec(), None)?;

        // Act
        tracing::info_span!("host.request")
            .in_scope(|| tx.submit(WriteOptions::strict()).map(drop))?;
        wait_for("a failed attempt", || {
            !named(&trace, "midge.cloud.upload").is_empty()
        });
        let ended_early = named(&trace, "midge.commit").len();
        store.set_schedule(Schedule::Eager);
        wait_for("the submitted commit", || {
            !named(&trace, "midge.commit").is_empty()
        });
        engine.shutdown(WAIT)?;

        // Assert
        assert_eq!(ended_early, 0, "the span ends with the answer");
        let commits = named(&trace, "midge.commit");
        assert_eq!(commits.len(), 1);
        let host = named(&trace, "host.request").remove(0);
        assert_eq!(commits[0].parent_span_id, host.span_context.span_id());
        let uploads = named(&trace, "midge.cloud.upload");
        assert!(uploads.iter().any(|upload| links_to(upload, &commits[0])));
        Ok(())
    }

    #[test]
    fn should_mark_the_submitted_commit_span_when_the_engine_refuses_it() -> MidgeResult<()> {
        // Arrange: the key does not have the asserted value.
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let engine = Engine::open(OpenOptions::in_memory().build()?)?;
        let mut tx = engine.begin_tx(default_family(&engine), TransactionMode::ReadWrite)?;
        put(&engine, default_family(&engine), b"key", b"new".to_vec())?;
        let committed = named(&trace, "midge.commit").len();
        tx.assert_value(b"key".to_vec(), None)?;
        tx.put(b"other".to_vec(), b"value".to_vec(), None)?;

        // Act
        let refused = tx
            .submit(WriteOptions::buffered())
            .and_then(|mut handle| handle.wait(WAIT).expect("answered"));

        // Assert
        assert!(refused.is_err());
        let commits = named(&trace, "midge.commit");
        assert_eq!(commits.len(), committed + 1);
        assert!(attribute(&commits[committed], "error.type").is_some());
        Ok(())
    }

    #[test]
    fn should_export_the_caller_span_while_its_segment_upload_is_still_pending() -> MidgeResult<()>
    {
        // Arrange: nothing seals the segment, so its upload cannot start.
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let engine = open_sealing_on_demand(directory.path())?;

        // Act
        let sequence =
            tracing::info_span!("host.request").in_scope(|| commit_async(&engine, b"first"))?;
        wait_for("the caller's spans", || {
            !named(&trace, "host.request").is_empty()
        });
        let uploads_while_pending = named(&trace, "midge.cloud.upload").len();
        let request = named(&trace, "host.request").remove(0);
        let commit = named(&trace, "midge.commit")
            .into_iter()
            .find(|span| span.parent_span_id == request.span_context.span_id())
            .expect("commit exported with its request");
        wait_until_durable(&engine, sequence)?;
        wait_for("the upload span", || {
            !named(&trace, "midge.cloud.upload").is_empty()
        });

        // Assert
        assert_eq!(uploads_while_pending, 0);
        assert!(links_to(&named(&trace, "midge.cloud.upload")[0], &commit));
        Ok(())
    }

    #[test]
    fn should_report_every_commit_when_a_segment_holds_more_than_the_link_bound() -> MidgeResult<()>
    {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let engine = open_sealing_on_demand(directory.path())?;
        let total = LINKS_PER_SEGMENT + 3;

        // Act
        let mut sequence = 0;
        for index in 0..total {
            sequence = commit_async(&engine, &index.to_be_bytes())?;
        }
        wait_until_durable(&engine, sequence)?;
        wait_for("the upload span", || {
            !named(&trace, "midge.cloud.upload").is_empty()
        });

        // Assert
        let uploads = named(&trace, "midge.cloud.upload");
        assert_eq!(uploads.len(), 1);
        assert_eq!(covered(&uploads[0]), total);
        assert_eq!(uploads[0].links.links.len(), LINKS_PER_SEGMENT);
        let commits = named(&trace, "midge.commit");
        let linked = commits
            .iter()
            .filter(|commit| links_to(&uploads[0], commit))
            .count();
        assert!(
            linked >= LINKS_PER_SEGMENT - 1,
            "exported linked commits: {linked}"
        );
        Ok(())
    }

    #[test]
    fn should_carry_the_same_links_when_a_failed_upload_is_retried() -> MidgeResult<()> {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let engine = Engine::open(options_on(directory.path(), &store).build()?)?;
        store.set_schedule(refuse_writes_under("wal/"));
        commit_async(&engine, b"first")?;
        let sequence = commit_async(&engine, b"second")?;

        // Act
        assert!(!engine.wait_cloud_durable(sequence, OUTAGE_WAIT)?);
        wait_for("failed attempts", || {
            named(&trace, "midge.cloud.upload").len() >= 2
        });
        store.set_schedule(Schedule::Eager);
        wait_until_durable(&engine, sequence)?;
        wait_for("a successful attempt", || {
            named(&trace, "midge.cloud.upload").iter().any(succeeded)
        });
        wait_for("the first commit span", || {
            !named(&trace, "midge.commit").is_empty()
        });

        // Assert
        let uploads = named(&trace, "midge.cloud.upload");
        assert!(uploads.iter().any(|span| !succeeded(span)));
        assert_eq!(linked_spans(&uploads[0]).len(), 2);
        for upload in &uploads {
            assert_eq!(linked_spans(upload), linked_spans(&uploads[0]));
            assert_eq!(covered(upload), 2);
        }
        assert!(links_to(&uploads[0], &named(&trace, "midge.commit")[0]));
        Ok(())
    }

    #[test]
    fn should_retain_a_bounded_number_of_commits_when_the_cloud_store_is_unavailable(
    ) -> MidgeResult<()> {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let engine = Engine::open(options_on(directory.path(), &store).build()?)?;
        store.set_schedule(refuse_writes_under("wal/"));
        let segments = RETAINED_COMMITS / LINKS_PER_SEGMENT + 1;
        let total = segments * LINKS_PER_SEGMENT;

        // Act
        let mut sequence = 0;
        for segment in 0..segments {
            for index in 0..LINKS_PER_SEGMENT {
                let key = [segment, index].map(|n| n.to_le_bytes()[0]);
                sequence = commit_when_admitted(&engine, &key)?;
            }
            assert!(!engine.wait_cloud_durable(sequence, OUTAGE_WAIT)?);
        }
        let committed = named(&trace, "midge.commit")
            .iter()
            .filter(|span| succeeded(span))
            .count();
        let held_during_outage = total - committed;
        store.set_schedule(Schedule::Eager);
        wait_until_durable(&engine, sequence)?;
        let uploads = named(&trace, "midge.cloud.upload");
        let after = commit_when_admitted(&engine, b"after the outage")?;
        wait_until_durable(&engine, after)?;
        wait_for("the upload after the outage", || {
            named(&trace, "midge.cloud.upload")
                .iter()
                .any(|upload| covered(upload) == 1)
        });

        // Assert
        assert!(
            held_during_outage <= 1,
            "only the flush origin holds a commit: {held_during_outage}"
        );
        // One sealed segment waits for its upload. Every later commit joins
        // the open segment behind it.
        let mut segments = std::collections::BTreeMap::new();
        for upload in &uploads {
            let ids = linked_spans(upload);
            assert_eq!(ids.len(), LINKS_PER_SEGMENT);
            segments.insert(format!("{ids:?}"), covered(upload));
        }
        assert_eq!(segments.len(), 2);
        assert_eq!(segments.values().sum::<usize>(), total);
        let resumed = named(&trace, "midge.cloud.upload")
            .into_iter()
            .find(|upload| covered(upload) == 1)
            .expect("the upload after the outage");
        assert_eq!(
            linked_spans(&resumed).len(),
            1,
            "publication must free the links of the segments it covers"
        );
        Ok(())
    }

    #[test]
    fn should_link_each_commit_once_when_concurrent_commits_race_segment_seals() -> MidgeResult<()>
    {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let mut engine = Engine::open(
            OpenOptions::cloud_simulated(directory.path(), "bucket", "otel-link").build()?,
        )?;
        let cf = default_family(&engine);
        let (writers, rounds) = (6_u8, 12_u8);

        // Act
        std::thread::scope(|scope| {
            for writer in 0..writers {
                let (engine, dispatch) = (&engine, dispatch.clone());
                scope.spawn(move || {
                    let _host = tracing::dispatcher::set_default(&dispatch);
                    for round in 0..rounds {
                        let mut tx = engine
                            .begin_tx(cf, TransactionMode::ReadWrite)
                            .expect("begin");
                        tx.put(vec![writer, round], vec![round], None).expect("put");
                        tx.commit(WriteOptions::strict()).expect("commit");
                    }
                });
            }
        });
        engine.shutdown(WAIT)?;

        // Assert
        let commits = named(&trace, "midge.commit");
        let uploads = named(&trace, "midge.cloud.upload");
        let total = usize::from(writers) * usize::from(rounds);
        assert_eq!(commits.len(), total);
        assert!(uploads.len() > 1, "the commits must span several segments");
        assert_eq!(uploads.iter().map(covered).sum::<usize>(), total);
        for commit in &commits {
            let linking = uploads.iter().filter(|u| links_to(u, commit)).count();
            assert_eq!(linking, 1);
        }
        Ok(())
    }

    #[test]
    fn should_not_link_commits_that_fail_or_log_nothing() -> MidgeResult<()> {
        // Arrange
        let (trace, dispatch) = TraceHost::new();
        let _host = tracing::dispatcher::set_default(&dispatch);
        let directory = tempfile::tempdir()?;
        let engine = open_sealing_on_demand(directory.path())?;
        let cf = default_family(&engine);
        let mut loser = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        loser.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
        loser.put(PRIVATE_KEY.as_bytes().to_vec(), b"loser".to_vec(), None)?;
        let winner = commit_async(&engine, PRIVATE_KEY.as_bytes())?;

        // Act
        let rejected = loser.commit(WriteOptions::buffered());
        let mut unlogged = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        unlogged.put(b"unlogged".to_vec(), b"value".to_vec(), None)?;
        unlogged.commit(WriteOptions::best_effort())?;
        let mut assertion = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        assertion.assert_value(b"absent".to_vec(), None)?;
        assertion.commit(WriteOptions::buffered())?;
        wait_until_durable(&engine, winner)?;
        wait_for("the upload and commit spans", || {
            !named(&trace, "midge.cloud.upload").is_empty()
                && named(&trace, "midge.commit").len() >= 3
        });

        // Assert
        assert!(
            matches!(rejected, Err(MidgeError::WriteConflict(_))),
            "{rejected:?}"
        );
        let uploads = named(&trace, "midge.cloud.upload");
        assert_eq!(uploads.len(), 1);
        assert_eq!(uploads[0].links.links.len(), 1);
        assert_eq!(covered(&uploads[0]), 1);
        assert!(named(&trace, "midge.commit")
            .iter()
            .filter(|commit| links_to(&uploads[0], commit))
            .all(|commit| !matches!(commit.status, Status::Error { .. })));
        let exported = format!("{:?}", trace.finished());
        let path = directory.path().to_string_lossy().into_owned();
        for private in [PRIVATE_KEY, path.as_str(), "cloud_store", ".wal"] {
            assert!(!format!("{uploads:?}").contains(private));
        }
        assert!(!exported.contains(PRIVATE_KEY));
        Ok(())
    }

    #[test]
    fn should_export_the_upload_span_when_a_commit_without_opentelemetry_comes_first(
    ) -> MidgeResult<()> {
        // Arrange: the host exports through its global subscriber, and one
        // thread commits under a scoped subscriber without OpenTelemetry.
        let trace = traces();
        let directory = tempfile::tempdir()?;
        let mut engine = open_sealing_on_demand(directory.path())?;
        let logs_only = tracing::Dispatch::new(
            tracing_subscriber::registry().with(otel_harness::EventLog::default()),
        );
        tracing::dispatcher::with_default(&logs_only, || commit_async(&engine, b"scoped"))?;

        // Act
        let sequence = tracing::info_span!("host.scoped_first")
            .in_scope(|| commit_async(&engine, b"global"))?;
        wait_until_durable(&engine, sequence)?;
        engine.shutdown(WAIT)?;

        // Assert
        let request = named(trace, "host.scoped_first").remove(0);
        let commit = named(trace, "midge.commit")
            .into_iter()
            .find(|span| span.parent_span_id == request.span_context.span_id())
            .expect("the global exporter has the commit");
        let uploads = named(trace, "midge.cloud.upload");
        let upload = uploads
            .iter()
            .find(|upload| links_to(upload, &commit))
            .expect("the global exporter has the upload that covers its commit");
        assert_eq!(covered(upload), 2);
        Ok(())
    }

    #[test]
    fn should_export_the_upload_span_when_the_commit_subscriber_filters_it_out() -> MidgeResult<()>
    {
        // Arrange: the host exports through its global subscriber, and one
        // thread commits under an OpenTelemetry subscriber that takes only
        // commit spans.
        let trace = traces();
        let (_commits, commits_only) =
            TraceHost::taking(|metadata| metadata.name() == "midge.commit");
        let directory = tempfile::tempdir()?;
        let mut engine = open_sealing_on_demand(directory.path())?;
        tracing::dispatcher::with_default(&commits_only, || commit_async(&engine, b"scoped"))?;

        // Act
        let sequence = tracing::info_span!("host.filtered_first")
            .in_scope(|| commit_async(&engine, b"global"))?;
        wait_until_durable(&engine, sequence)?;
        engine.shutdown(WAIT)?;

        // Assert
        let request = named(trace, "host.filtered_first").remove(0);
        let commit = named(trace, "midge.commit")
            .into_iter()
            .find(|span| span.parent_span_id == request.span_context.span_id())
            .expect("the global exporter has the commit");
        let uploads = named(trace, "midge.cloud.upload");
        assert_eq!(
            uploads
                .iter()
                .filter(|upload| links_to(upload, &commit))
                .count(),
            1,
            "the global exporter must receive the upload that covers its commit"
        );
        Ok(())
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_upload_recovered_segments_without_links_when_restarted() -> MidgeResult<()> {
        // Arrange: recovery uploads have no caller, so only a global
        // subscriber sees their spans from the upload workers.
        let trace = traces();
        let directory = tempfile::tempdir()?;
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let options = || {
            options_on(directory.path(), &store)
                .lease_ttl(LEASE_TTL)
                .lease_clock_for_testing(Arc::new(clock.clone()))
        };
        let mut engine = Engine::open(
            options()
                .shutdown_cloud_drain_timeout_for_testing(Duration::from_millis(200))
                .build()?,
        )?;
        store.set_schedule(refuse_writes_under("wal/"));
        let sequence = tracing::info_span!("host.before_restart")
            .in_scope(|| commit_async(&engine, b"recovered"))?;
        assert!(!engine.wait_cloud_durable(sequence, OUTAGE_WAIT)?);
        let drained = engine.shutdown(WAIT);
        drop(engine);
        store.set_schedule(Schedule::Eager);
        // A writer that still owes an upload keeps its lease until it expires.
        clock.advance(LEASE_TTL * 2);
        let restarted = SystemTime::now();

        // Act
        let engine = Engine::open(options().build()?)?;
        wait_until_durable(&engine, sequence)?;

        // Assert
        assert!(drained.is_err(), "the segment must still owe its upload");
        let host = named(trace, "host.before_restart").remove(0);
        let commit = named(trace, "midge.commit")
            .into_iter()
            .find(|span| span.parent_span_id == host.span_context.span_id())
            .expect("the shutdown releases the commit span");
        for upload in named(trace, "midge.cloud.upload") {
            if upload.start_time >= restarted {
                assert!(!links_to(&upload, &commit));
            }
        }
        Ok(())
    }
}

#[test]
fn should_export_compaction_debt_when_no_backpressure_limit_is_configured() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let host = MetricsHost::new();
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .goal(cntryl_midge::Goal::Economy)
            .background_compaction_for_testing(false)
            .otel_meter(host.meter())
            .build()?,
    )?;

    // Act: enough L0 files that a compaction is due.
    seed_compaction(&engine)?;
    seed_compaction(&engine)?;

    // Assert
    let metrics = engine.metrics().get_runtime_metrics()?;
    let exported: f64 = host
        .points("midge.compaction.pending_bytes")
        .iter()
        .map(|point| point.value)
        .sum();
    assert!(
        exported > 0.0 && metrics.estimated_pending_compaction_bytes > 0,
        "{} SSTs wait for compaction, but the gauge is {exported} and the snapshot {}",
        metrics.sst_count,
        metrics.estimated_pending_compaction_bytes
    );
    engine.compact_all()?;
    let cleared: Vec<f64> = host
        .points("midge.compaction.pending_bytes")
        .iter()
        .map(|point| point.value)
        .collect();
    assert_eq!(cleared, [0.0], "the gauge follows the debt down again");
    let metrics = engine.metrics().get_runtime_metrics()?;
    assert_eq!(metrics.estimated_pending_compaction_bytes, 0);
    Ok(())
}

#[cfg(feature = "cloud-common")]
#[test]
fn should_count_uploaded_sst_bytes_when_a_cloud_flush_completes() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let host = MetricsHost::new();
    let engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "bytes")
            .otel_meter(host.meter())
            .build()?,
    )?;
    let uploaded = || -> f64 {
        host.points("midge.cloud.bytes")
            .iter()
            .filter(|point| point.has("midge.cloud.direction", "upload"))
            .map(|point| point.value)
            .sum()
    };
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let mut seed = 1_u64;
    for row in 0..64_u32 {
        let value: Vec<u8> = std::iter::repeat_with(|| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.to_le_bytes()
        })
        .take(2048)
        .flatten()
        .collect();
        tx.put(row.to_be_bytes().to_vec(), value, None)?;
    }
    tx.commit(WriteOptions::strict())?;
    let after_wal = uploaded();

    // Act
    engine.flush_cf(&engine.get_column_family("default").expect("default family"))?;

    // Assert
    let sst_bytes = engine.metrics().get_runtime_metrics()?.sst_bytes;
    let after_flush = uploaded();
    assert!(after_wal > 0.0, "control: WAL uploads are counted");
    assert!(
        sst_bytes > 1024 * 1024,
        "control: the SST has {sst_bytes} bytes"
    );
    let sst_bytes = f64::from(u32::try_from(sst_bytes).expect("small test SST"));
    assert!(
        after_flush - after_wal > sst_bytes,
        "an SST of {sst_bytes} bytes and its metadata were uploaded, but the upload counter went from {after_wal} to {after_flush}"
    );
    Ok(())
}
