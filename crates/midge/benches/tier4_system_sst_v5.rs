//! Tier 4 — SST point decode work and physical footprint.
//!
//! Records production point-lookup work and the flushed SST footprint for
//! small key/value pairs. Compare this row across the preregistered base and
//! candidate source revisions; it does not infer a format delta in-run. The
//! target keeps its historical name because the benchmark workflow runs it.

use cntryl_midge::{Bytes, Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::{
    common::resource_budget::ResourceBudget,
    io::{FsPath, ReadFs, RealFs},
    types::{EntryType, KeyState},
};
use cntryl_midge_table::sst::v12;
use cntryl_stress::{
    stress, stress_main, LogicalUnit, ObservationDirection, ObservationUnit, OperationOutcome,
    StressContext,
};
use std::hint::black_box;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const UNIQUE_KEYS: u64 = 8_192;
const REPEATED_VERSIONS: usize = 128;
const VALUE_BYTES: usize = 32;
const MAX_EXACT_F64_INTEGER: u64 = 1_u64 << 53;
const LOOKUPS_PER_BATCH: usize = 64;
const PROBES: usize = 3;

struct PreparedFixture {
    _directory: TempDir,
    engine: Engine,
    files_count: usize,
    total_sst_bytes: u64,
    target: [u8; 16],
    repeated_key: [u8; 16],
    fs: RealFs,
    family: u32,
    unique_table: String,
    repeated_table: String,
    old_snapshot: u64,
}

fn open_table<'a>(fs: &'a RealFs, name: &str, family: u32) -> v12::Reader<'a> {
    let file = fs
        .open_read(&FsPath::new(format!("sst/{name}")))
        .expect("open published SST");
    // The footer records the identity the reader must be opened with.
    let length = file.len().expect("SST length");
    let footer = file
        .read_at(length - v12::FOOTER_SIZE as u64, v12::FOOTER_SIZE as u64)
        .expect("read SST footer");
    let table = footer[64..80].try_into().expect("table identity");
    let memory = ResourceBudget::new(16 * 1024 * 1024);
    v12::Reader::open(file, table, family, memory.into()).expect("open SST reader")
}

/// Look `key` up and return the index and data pages the lookup visited.
fn blocks_visited(reader: &v12::Reader<'_>, key: &[u8], snapshot: u64) -> u64 {
    let (state, _, blocks) = reader
        .raw_state_at_with_stats(key, snapshot)
        .expect("point lookup");
    assert!(matches!(state, KeyState::Value(..)), "{state:?}");
    blocks
}

struct ReadMetrics {
    unique: u64,
    repeated: u64,
    old_snapshot: u64,
}

#[derive(Clone, Copy, Default)]
struct ProbeTiming {
    elapsed: Duration,
    completed: u64,
}

impl ProbeTiming {
    fn record(self, ctx: &mut StressContext, name: &str) {
        ctx.record_external_outcome(
            name,
            self.elapsed,
            LogicalUnit::new("point_lookup"),
            OperationOutcome::success(self.completed),
        );
    }
}

fn measure_lookup_rotation(
    ctx: &mut StressContext,
    mut run_batch: impl FnMut(usize),
) -> [ProbeTiming; PROBES] {
    ctx.parameter("logical_unit", "point_lookup");
    let mut timings = [ProbeTiming::default(); PROBES];
    let batch_operations = LOOKUPS_PER_BATCH as u64;
    let completed = ctx.measure_batch(
        "point_lookup_rotation",
        batch_operations * PROBES as u64,
        || {
            for (probe, timing) in timings.iter_mut().enumerate() {
                let started = Instant::now();
                run_batch(probe);
                timing.elapsed += started.elapsed();
                timing.completed += batch_operations;
            }
        },
    );
    assert_eq!(
        timings.iter().map(|timing| timing.completed).sum::<u64>(),
        completed
    );
    timings
}

fn key(index: u64) -> [u8; 16] {
    let mut key = *b"sst-v5-bench0000";
    key[8..].copy_from_slice(&index.to_be_bytes());
    key
}

fn value(seed: u64) -> [u8; VALUE_BYTES] {
    let mut state = seed ^ 0x9180_2026_1006;
    let mut value = [0; VALUE_BYTES];
    // VALUE_BYTES is fixed at 48, so the 8-byte view has no remainder.
    let chunks = value.as_chunks_mut::<8>().0;
    for chunk in chunks {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut word = state;
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        chunk.copy_from_slice(&(word ^ (word >> 31)).to_le_bytes());
    }
    value
}

fn put(engine: &Engine, cf_id: u32, key: &[u8], value: &[u8]) {
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin SST V12 fixture write");
    tx.put(key.to_vec(), value.to_vec(), None)
        .expect("stage SST V12 fixture value");
    tx.commit(WriteOptions::best_effort())
        .expect("commit SST V12 fixture value");
}

fn write_fixture(engine: &Engine, cf_id: u32) {
    for index in 0..UNIQUE_KEYS {
        put(engine, cf_id, &key(index), &value(index));
    }
    let repeated_key = key(UNIQUE_KEYS);
    for version in 0..REPEATED_VERSIONS {
        put(
            engine,
            cf_id,
            &repeated_key,
            &value(UNIQUE_KEYS + u64::try_from(version).expect("version fits in u64")),
        );
    }
}

fn prepare_fixture() -> PreparedFixture {
    let directory = TempDir::new().expect("create SST V12 database");
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .build()
            .expect("build SST V12 benchmark options"),
    )
    .expect("open SST V12 benchmark database");
    let cf = engine
        .create_column_family("sst-v5-qualification")
        .expect("create SST V12 benchmark column family");
    write_fixture(&engine, cf.id());
    let repeated_key = key(UNIQUE_KEYS);
    engine.flush_cf(&cf).expect("flush SST V12 fixture");

    let layout = engine
        .metrics()
        .get_storage_layout()
        .expect("capture SST V12 fixture layout");
    let files: Vec<_> = layout
        .levels
        .iter()
        .flat_map(|level| level.files.iter())
        .filter(|file| file.cf_id == cf.id())
        .collect();
    assert!(!files.is_empty(), "fixture must publish an SST");
    let total_sst_bytes: u64 = files.iter().map(|file| file.size_bytes).sum();
    let target = key(UNIQUE_KEYS / 2);
    let target_file = files
        .iter()
        .find(|file| {
            file.smallest_key
                .as_deref()
                .is_some_and(|smallest| smallest <= target.as_slice())
                && file
                    .largest_key
                    .as_deref()
                    .is_some_and(|largest| largest >= target.as_slice())
        })
        .expect("find SST containing unique-key probe");
    let repeated_file = files
        .iter()
        .find(|file| {
            file.smallest_key
                .as_deref()
                .is_some_and(|smallest| smallest <= repeated_key.as_slice())
                && file
                    .largest_key
                    .as_deref()
                    .is_some_and(|largest| largest >= repeated_key.as_slice())
        })
        .expect("find SST containing repeated-version probe");
    let unique_table = target_file.name.clone();
    let repeated_table = repeated_file.name.clone();
    let latest_sequence = engine
        .metrics()
        .get_runtime_metrics()
        .expect("read latest sequence after flush")
        .current_sequence;
    let old_snapshot = latest_sequence
        .checked_sub(u64::try_from(REPEATED_VERSIONS / 2).expect("version count fits in u64"))
        .expect("old snapshot remains nonnegative");
    PreparedFixture {
        fs: RealFs::new(directory.path()).expect("open database root"),
        family: cf.id(),
        _directory: directory,
        engine,
        files_count: files.len(),
        total_sst_bytes,
        target,
        repeated_key,
        unique_table,
        repeated_table,
        old_snapshot,
    }
}

fn measure_reads(ctx: &mut StressContext, fixture: &PreparedFixture) -> ReadMetrics {
    let unique = open_table(&fixture.fs, &fixture.unique_table, fixture.family);
    let repeated = open_table(&fixture.fs, &fixture.repeated_table, fixture.family);
    let probes = [
        (&unique, &fixture.target, u64::MAX),
        (&repeated, &fixture.repeated_key, u64::MAX),
        (&repeated, &fixture.repeated_key, fixture.old_snapshot),
    ];
    let [unique_blocks, repeated_blocks, old_snapshot_blocks] =
        probes.map(|(reader, key, snapshot)| blocks_visited(reader, key, snapshot));
    // One index page and one data page, plus one page of slack for a
    // version run that crosses a page boundary.
    for blocks in [unique_blocks, repeated_blocks, old_snapshot_blocks] {
        assert!(blocks <= 3, "point lookup visited {blocks} pages");
    }
    let timings = measure_lookup_rotation(ctx, |probe| {
        let (reader, key, snapshot) = black_box(probes[probe]);
        for _ in 0..LOOKUPS_PER_BATCH {
            black_box(blocks_visited(reader, key, snapshot));
        }
    });
    for (name, timing) in [
        "unique_key_point_lookup",
        "repeated_version_point_lookup",
        "repeated_version_old_snapshot_point_lookup",
    ]
    .into_iter()
    .zip(timings)
    {
        timing.record(ctx, name);
    }
    ReadMetrics {
        unique: unique_blocks,
        repeated: repeated_blocks,
        old_snapshot: old_snapshot_blocks,
    }
}

fn exact_metric_value(value: u64) -> f64 {
    assert!(
        value <= MAX_EXACT_F64_INTEGER,
        "metric value {value} exceeds exact f64 integer range"
    );
    let high = u32::try_from(value >> 32).expect("high metric word fits in u32");
    let low = u32::try_from(value & u64::from(u32::MAX)).expect("low metric word fits in u32");
    f64::from(high) * 4_294_967_296.0 + f64::from(low)
}

fn exact_metric_count(value: usize) -> f64 {
    exact_metric_value(u64::try_from(value).expect("metric count fits in u64"))
}

fn record_metrics(ctx: &mut StressContext, fixture: &PreparedFixture, reads: &ReadMetrics) {
    ctx.record_observation(
        "sst_files",
        exact_metric_count(fixture.files_count),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "sst_footprint_bytes",
        exact_metric_value(fixture.total_sst_bytes),
        ObservationUnit::Bytes,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "unique_key_blocks_visited",
        exact_metric_value(reads.unique),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "repeated_version_blocks_visited",
        exact_metric_value(reads.repeated),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "repeated_old_snapshot_blocks_visited",
        exact_metric_value(reads.old_snapshot),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
}

fn run(ctx: &mut StressContext) {
    ctx.parameter("format", "SST_V12");
    ctx.parameter("unique_keys", UNIQUE_KEYS);
    ctx.parameter("repeated_versions", REPEATED_VERSIONS);
    ctx.parameter("key_bytes", 16);
    ctx.parameter("value_bytes", VALUE_BYTES);
    let mut fixture = prepare_fixture();
    let reads = measure_reads(ctx, &fixture);
    record_metrics(ctx, &fixture, &reads);
    fixture
        .engine
        .shutdown(Duration::from_secs(30))
        .expect("shutdown SST V12 benchmark database");
}

#[stress(
    tier = 4,
    role = "diagnostic",
    metadata(component = "sst_format", scenario = "v12_decode_and_footprint")
)]
fn tier4_system_sst_v5(ctx: &mut StressContext) {
    run(ctx);
}

const BLOCK_LOOKUPS: usize = LOOKUPS_PER_BATCH;
const BLOCK_REPEATED_KEY: u64 = BLOCK_LOOKUPS as u64;
const BLOCK_LATEST_SEQ: u64 = BLOCK_REPEATED_KEY + REPEATED_VERSIONS as u64;

#[derive(Clone, Copy)]
struct BlockProbe {
    key: [u8; 16],
    snapshot: u64,
    sequence: u64,
}

/// One data page holding the unique keys and the whole version run, taken
/// from a table written by the production encoder.
fn prepare_data_block() -> Bytes {
    let version = |key: [u8; 16], sequence: u64| v12::Point {
        key: key.to_vec(),
        sequence,
        value: Some(value(sequence).to_vec()),
        op_type: EntryType::Put,
        expiration: None,
    };
    let repeated_key = key(BLOCK_REPEATED_KEY);
    let rows = (0..BLOCK_REPEATED_KEY)
        .map(|index| version(key(index), index + 1))
        .chain(
            (BLOCK_REPEATED_KEY + 1..=BLOCK_LATEST_SEQ)
                .rev()
                .map(|sequence| version(repeated_key, sequence)),
        );
    let mut table = Vec::new();
    v12::Builder {
        table: [5; 16],
        family: 0,
        page_bytes: 64 * 1024,
        compression: cntryl_midge_core::codec::CompressionPolicy::None,
    }
    .write(&mut table, rows, &[])
    .expect("write fixture table");
    let stored = u32::from_le_bytes(table[..4].try_into().expect("frame length"));
    let frame = v12::FRAME_OVERHEAD + usize::try_from(stored).expect("frame length fits");
    let memory = ResourceBudget::new(1024 * 1024);
    let page = v12::decode_frame(&table[..frame], v12::Kind::Points, Some(0), &memory.into())
        .expect("decode the first data page");
    Bytes::copy_from_slice(page.data())
}

fn validate_block_probes(block: &Bytes, probes: &[BlockProbe; BLOCK_LOOKUPS]) -> u64 {
    let mut decoded = 0;
    for probe in probes {
        let (state, entries) = v12::point_in_page(block, &probe.key, probe.snapshot)
            .expect("validate in-memory point probe");
        assert_eq!(
            state,
            KeyState::Value(
                Bytes::copy_from_slice(&value(probe.sequence)),
                probe.sequence,
                None,
                EntryType::Put
            )
        );
        decoded += entries;
    }
    decoded
}

#[stress(
    tier = 4,
    role = "diagnostic",
    metadata(component = "sst_format", scenario = "v12_in_memory_point_decode")
)]
fn sst_v5_in_memory_point_lookups(ctx: &mut StressContext) {
    let block = prepare_data_block();
    let unique = std::array::from_fn(|index| {
        let index = u64::try_from(index).expect("fixture key fits in u64");
        BlockProbe {
            key: key(index),
            snapshot: u64::MAX,
            sequence: index + 1,
        }
    });
    let repeated_key = key(BLOCK_REPEATED_KEY);
    let latest = [BlockProbe {
        key: repeated_key,
        snapshot: u64::MAX,
        sequence: BLOCK_LATEST_SEQ,
    }; BLOCK_LOOKUPS];
    let old = std::array::from_fn(|index| {
        let sequence = BLOCK_REPEATED_KEY + 1 + u64::try_from(index).expect("snapshot fits in u64");
        BlockProbe {
            key: repeated_key,
            snapshot: sequence,
            sequence,
        }
    });
    let probes = [&unique, &latest, &old];
    let decoded = probes.map(|batch| validate_block_probes(&block, batch));
    let timings = measure_lookup_rotation(ctx, |probe| {
        for query in black_box(probes[probe]) {
            black_box(
                v12::point_in_page(&block, &query.key, query.snapshot)
                    .expect("decode in-memory point probe"),
            );
        }
    });
    for ((name, timing), entries) in [
        "in_memory_unique_key",
        "in_memory_latest_version",
        "in_memory_old_snapshot",
    ]
    .into_iter()
    .zip(timings)
    .zip(decoded)
    {
        timing.record(ctx, name);
        ctx.record_observation(
            "entries_decoded_per_batch",
            exact_metric_value(entries),
            ObservationUnit::Count,
            ObservationDirection::Informational,
        );
    }
}

stress_main!();
