use super::super::super::super::{RangeTrace, RangeTransfer};
use super::super::flush::flush;
use super::*;
use crate::diagnostics::ReadPathDiagnosticsSnapshot;
use std::collections::HashSet;

mod batching;

#[test]
fn should_attribute_cloud_compaction_input_ranges_to_the_owning_engine() -> MidgeResult<()> {
    // Arrange: two overlapping inputs force a rewrite. The compaction reads
    // cold pins even though the flushes already installed snapshot readers.
    let fixture = Fixture::new(Dialect::GcsXml);
    let (arm, armed) = bounded(1);
    let (server, held) = paused_writer(&fixture, Pause::Control(armed));
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    let idle = Fixture::new(Dialect::GcsXml);
    let (_idle_runtime, idle_handle) = start_writer(&idle, &idle.server)?;
    let idle_before = idle_handle.read_path_diagnostics_snapshot();
    strict(&handle, b"overlap")?;
    flush(&handle, 0)?;
    strict(&handle, b"overlap")?;
    strict(&handle, b"second")?;
    flush(&handle, 0)?;
    let (_, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    let inputs: HashSet<_> = snapshot
        .pinned_sst_names()
        .iter()
        .map(|name| fixture.dialect.path(&format!("sst/{name}")))
        .collect();
    assert_eq!(inputs.len(), 2);
    let before = handle.read_path_diagnostics_snapshot();
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace {
        reject_next: true,
        ..RangeTrace::default()
    });

    // Act: refuse a conditional input GET once, then retry the compaction.
    let failed = compact(&handle)?.recv_timeout(TIMEOUT).unwrap();
    let after_failure = handle.read_path_diagnostics_snapshot();
    let failed_reads = take_ranges(&fixture);
    assert!(
        matches!(
            &failed,
            RuntimeResponse::Error {
                error: MidgeError::Corruption(_),
                ..
            }
        ),
        "{failed:?}"
    );
    assert!(failed_reads.iter().all(|read| inputs.contains(&read.path)));
    assert_eq!(failed_reads.iter().filter(|read| read.failed).count(), 1);

    // Stop before selecting the output. Its upload readback has already run,
    // while the normal snapshot open of the replacement has yet to happen.
    arm.send(PauseAt::Request).unwrap();
    let completion = compact(&handle)?;
    let (_, release) = held.recv_timeout(TIMEOUT).unwrap();
    let after_compute = handle.read_path_diagnostics_snapshot();
    let reads = take_ranges(&fixture);
    release.send(()).unwrap();
    let result = completion.recv_timeout(TIMEOUT).unwrap();

    // Assert: input GETs are fully attributed before publication. Output
    // readback and other provider traffic do not enter that measurement.
    assert!(matches!(result, RuntimeResponse::Ok { .. }), "{result:?}");
    let (input_reads, other_reads): (Vec<_>, Vec<_>) = reads
        .into_iter()
        .partition(|read| inputs.contains(&read.path));
    assert!(inputs
        .iter()
        .all(|path| input_reads.iter().any(|read| &read.path == path)));
    assert!(input_reads
        .iter()
        .all(|read| !read.failed && read.bytes > 0));
    let prefix = fixture.dialect.path("sst/");
    assert!(other_reads
        .iter()
        .any(|read| read.path.starts_with(&prefix) && read.bytes > 0));
    assert_range_deltas(before, after_failure, &failed_reads);
    assert_range_deltas(after_failure, after_compute, &input_reads);
    assert_eq!(idle_handle.read_path_diagnostics_snapshot(), idle_before);
    handle.shutdown(TIMEOUT)?;
    idle_handle.shutdown(TIMEOUT)
}

fn compact(handle: &RuntimeHandle) -> MidgeResult<Receiver<RuntimeResponse>> {
    let request_id = next_request_id()?;
    let message = RuntimeMsg::CompactAll { request_id };
    let response = handle.router.register(request_id, message.kind_name());
    handle.send(message)?;
    Ok(response)
}

fn take_ranges(fixture: &Fixture) -> Vec<RangeTransfer> {
    let mut state = fixture.state.lock().unwrap();
    std::mem::take(&mut state.range_trace.as_mut().unwrap().transfers)
}

fn assert_range_deltas(
    before: ReadPathDiagnosticsSnapshot,
    after: ReadPathDiagnosticsSnapshot,
    ranges: &[RangeTransfer],
) {
    assert_eq!(
        after.remote_range_requests_total - before.remote_range_requests_total,
        ranges.len() as u64
    );
    assert_eq!(
        after.remote_range_bytes_total - before.remote_range_bytes_total,
        ranges.iter().map(|range| range.bytes).sum::<u64>()
    );
    assert_eq!(
        after.remote_range_failures_total - before.remote_range_failures_total,
        ranges.iter().filter(|range| range.failed).count() as u64
    );
    assert!(after.remote_range_latency_ns_total > before.remote_range_latency_ns_total);
}
