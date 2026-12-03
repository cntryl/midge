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
    tx.commit(WriteOptions::sync())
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
        Some("sync")
    );
    assert_eq!(
        attribute(flush, "midge.sst.files_written").as_deref(),
        Some("1")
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
            .background_compaction(false)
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

#[cfg(feature = "failpoints")]
#[test]
fn should_mark_the_compaction_span_when_manifest_publication_fails() -> MidgeResult<()> {
    // Arrange
    let trace = traces();
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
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

    // Assert
    assert!(matches!(result, Err(MidgeError::Internal(_))), "{result:?}");
    assert!(trace.finished().iter().any(|span| {
        span.name == "midge.compaction"
            && matches!(span.status, Status::Error { .. })
            && attribute(span, "error.type").as_deref() == Some("internal")
    }));
    Ok(())
}

#[cfg(feature = "cloud-common")]
#[test]
fn should_export_wal_upload_when_a_cloud_strict_commit_completes() -> MidgeResult<()> {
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
    tx.commit(WriteOptions::cloud_strict())?;

    // Assert
    assert!(metrics
        .points("midge.commit.duration")
        .iter()
        .any(|point| { point.has("midge.durability", "cloud_strict") && point.count > 0 }));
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
    let result = tx.commit(WriteOptions::sync());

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
