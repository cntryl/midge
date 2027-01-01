use super::super::super::flush::{flush, start_tables};
use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{open_persistent_handle, FsError, FsPath, OpenOptions, RealFs};
use cntryl_midge_core::types::RangeTombstone;
use cntryl_midge_table::sst::traits::RawSstVersion;
use cntryl_midge_table::sst::v12::{Boundary, Reader, TAIL_BYTES};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::collections::HashMap;

const KEYS: u32 = 144;
const VALUE_BYTES: usize = 8 * 1024;
const WINDOW: usize = 512 * 1024;

fn write_run(handle: &RuntimeHandle, run: u64) -> MidgeResult<()> {
    let mut random = StdRng::seed_from_u64(run);
    for keys in (0..KEYS).step_by(12) {
        let ops = (keys..keys + 12)
            .map(|key| {
                let mut value = vec![0; VALUE_BYTES];
                random.fill(value.as_mut_slice());
                TransactionOp::Put {
                    cf_id: 0,
                    key: key.to_be_bytes().to_vec().into(),
                    value: value.into(),
                    ttl_seconds: None,
                    insert_only: false,
                }
            })
            .collect();
        apply(handle, ops)?;
    }
    let start = 16 + u32::try_from(run).unwrap();
    apply(
        handle,
        vec![TransactionOp::DeleteRange {
            cf_id: 0,
            start_key: start.to_be_bytes().to_vec().into(),
            end_key: (start + 16).to_be_bytes().to_vec().into(),
        }],
    )?;
    flush(handle, 0)
}

fn apply(handle: &RuntimeHandle, ops: Vec<TransactionOp>) -> MidgeResult<()> {
    let txn = TransactionSubmission {
        ops,
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
        charge: None,
        admission_timeout: None,
    };
    match handle.send_apply_transaction_and_wait(next_request_id()?, txn)? {
        RuntimeResponse::TransactionApplied { .. } => Ok(()),
        RuntimeResponse::Error { error, .. } => Err(error),
        response => panic!("unexpected write response {response:?}"),
    }
}

fn memory(fixture: &Fixture) -> MidgeResult<EngineMemory> {
    let mut memory =
        EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    memory.compaction = memory.foreground.child(8 * 1024 * 1024);
    Ok(memory)
}

fn read_object(fixture: &Fixture, name: &str) -> MidgeResult<(Reader<'static>, u64)> {
    let (bytes, _) = fixture.object(&format!("sst/{name}"));
    let tail_start = bytes.len().saturating_sub(TAIL_BYTES) as u64;
    std::fs::write(fixture.directory.path().join(name), bytes)?;
    let fs = RealFs::new(fixture.directory.path()).map_err(FsError::into_midge)?;
    let file = open_persistent_handle(&fs, &FsPath::new(name), OpenOptions::READ_ONLY)
        .map_err(FsError::into_midge)?;
    let mut id = [0; 16];
    let stem = name.strip_suffix(".sst").unwrap();
    hex::decode_to_slice(stem.rsplit('-').next().unwrap(), &mut id).unwrap();
    let reader = Reader::open(file, id, 0, ResourceBudget::new(WINDOW).into())?;
    Ok((reader, tail_start))
}

fn point_frames(fixture: &Fixture, name: &str) -> MidgeResult<HashMap<u64, u64>> {
    let (reader, tail_start) = read_object(fixture, name)?;
    let mut points = HashMap::new();
    reader.visit_index(|entry| {
        if matches!(entry.boundary, Boundary::Point { .. }) {
            let handle = entry.handle();
            if handle.offset < tail_start {
                points.insert(handle.offset, handle.size);
            }
        }
        Ok(true)
    })?;
    Ok(points)
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

struct Outcome {
    expected: Rows,
    actual: Rows,
    versions: Vec<RawSstVersion>,
    ranges: Vec<RangeTombstone>,
    point_reads: Vec<(u64, u64)>,
    exact_requests: usize,
}

fn compact_runs(fixture: &Fixture, under_pressure: bool) -> MidgeResult<Outcome> {
    let memory = memory(fixture)?;
    let (_store, _runtime, handle) = start_tables(fixture, &CrashDevice::new(), &memory)?;
    write_run(&handle, 0)?;
    write_run(&handle, 1)?;
    let (cut, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    let expected = snapshot.range_scan(b"", b"", cut)?;
    let inputs = snapshot.sst_view.pinned_sst_names();
    assert_eq!(inputs.len(), 2);
    let mut frames = HashMap::new();
    for name in inputs.iter() {
        frames.insert(
            fixture.dialect.path(&format!("sst/{name}")),
            point_frames(fixture, name)?,
        );
    }
    // Model other compaction requests whose transport callbacks still own
    // the entire speculative allowance. Mandatory merge and upload memory
    // remains available and every point GET must take the exact path.
    let pressure = if under_pressure {
        vec![
            memory.compaction.reserve_read_ahead(WINDOW)?,
            memory.compaction.reserve_read_ahead(WINDOW)?,
        ]
    } else {
        Vec::new()
    };

    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
    let result = compact(&handle)?.recv_timeout(TIMEOUT).unwrap();
    let reads = take_ranges(fixture);
    drop(pressure);
    assert!(matches!(result, RuntimeResponse::Ok { .. }), "{result:?}");
    let (_, installed) = handle.snapshot_cache.load_family(0).unwrap();
    let outputs = installed.sst_view.pinned_sst_names();
    assert_eq!(outputs.len(), 1);
    assert!(inputs.is_disjoint(&outputs));
    let actual = installed.range_scan(b"", b"", cut)?;
    let (reader, _) = read_object(fixture, outputs.iter().next().unwrap())?;
    let output = reader.compaction_cursors()?;
    let point_reads = reads
        .into_iter()
        .filter_map(|read| {
            let exact = *frames.get(&read.path)?.get(&read.start)?;
            Some((read.requested_bytes, exact))
        })
        .collect();
    handle.shutdown(TIMEOUT)?;
    Ok(Outcome {
        expected,
        actual,
        versions: output.versions.collect::<MidgeResult<_>>()?,
        ranges: output.ranges.collect::<MidgeResult<_>>()?,
        point_reads,
        exact_requests: frames.values().map(HashMap::len).sum(),
    })
}

#[test]
fn should_preserve_cloud_compaction_output_when_point_reads_fall_back() -> MidgeResult<()> {
    // Arrange
    let normal = Fixture::new(Dialect::GcsXml);
    let pressured = Fixture::new(Dialect::GcsXml);

    // Act
    let normal = compact_runs(&normal, false)?;
    let pressured = compact_runs(&pressured, true)?;

    // Assert complete, ordered output and the exact-read fallback on both inputs.
    assert_eq!(normal.expected.len(), KEYS as usize - 16);
    assert_eq!(normal.actual, normal.expected);
    assert_eq!(pressured.actual, normal.actual);
    assert_eq!(pressured.versions, normal.versions);
    assert_eq!(pressured.ranges, normal.ranges);
    assert!(normal
        .point_reads
        .iter()
        .any(|(requested, exact)| requested > exact));
    assert_eq!(pressured.point_reads.len(), normal.exact_requests);
    assert!(pressured
        .point_reads
        .iter()
        .all(|(requested, exact)| requested == exact));
    assert!(
        normal.point_reads.len() * 4 <= pressured.point_reads.len(),
        "{} batched versus {} exact point requests",
        normal.point_reads.len(),
        pressured.point_reads.len()
    );
    Ok(())
}

#[test]
fn should_keep_cloud_compaction_inputs_selected_when_a_point_range_generation_changes(
) -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let memory = memory(&fixture)?;
    let (_store, _runtime, handle) = start_tables(&fixture, &CrashDevice::new(), &memory)?;
    write_run(&handle, 0)?;
    write_run(&handle, 1)?;
    let (_, snapshot) = handle.snapshot_cache.load_family(0).unwrap();
    let inputs = snapshot.sst_view.pinned_sst_names();
    let changed = fixture
        .dialect
        .path(&format!("sst/{}", inputs.iter().next().unwrap()));
    let root = fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY);
    {
        let mut state = fixture.state.lock().unwrap();
        state.requests.clear();
        state.range_trace = Some(RangeTrace {
            replace_after: Some((changed.clone(), 0)),
            ..RangeTrace::default()
        });
    }

    // Act: the provider changes the generation after answering the first point GET.
    let result = compact(&handle)?.recv_timeout(TIMEOUT).unwrap();
    let reads = take_ranges(&fixture);
    let (_, selected) = handle.snapshot_cache.load_family(0).unwrap();

    // Assert
    assert!(
        matches!(
            result,
            RuntimeResponse::Error {
                error: MidgeError::Corruption(_),
                ..
            }
        ),
        "{result:?}"
    );
    assert!(reads
        .iter()
        .any(|read| read.path == changed && read.start == 0 && !read.failed));
    assert!(reads.iter().any(|read| read.path == changed
        && read.start > 0
        && read.failed
        && read.requested_bytes > crate::config::SST_BLOCK_SIZE as u64));
    assert_eq!(selected.sst_view.pinned_sst_names(), inputs);
    assert_eq!(fixture.object(CloudObjectLayout::LEASE_OBJECT_KEY), root);
    let state = fixture.state.lock().unwrap();
    let prefix = fixture.dialect.path("sst/");
    assert!(!state
        .requests
        .iter()
        .any(|(method, path)| path.starts_with(&prefix)
            && matches!(method.as_str(), "PUT" | "DELETE")));
    for name in inputs.iter() {
        assert!(state
            .objects
            .contains_key(&fixture.dialect.path(&format!("sst/{name}"))));
    }
    drop(state);
    handle.shutdown(TIMEOUT)
}
