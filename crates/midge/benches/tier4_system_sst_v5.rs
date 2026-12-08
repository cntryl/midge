//! Tier 4 — SST V5 decode work and physical footprint.
//!
//! Records production point-lookup decoder work and the flushed SST footprint
//! for small key/value pairs. Compare this row across the preregistered base
//! and candidate source revisions; it does not infer a format delta in-run.

use cntryl_midge::{
    __internal::sst::PointLookupReaderForBenchmarks, Bytes, Engine, OpenOptions, TransactionMode,
    WriteOptions,
};
use cntryl_midge_core::{
    io::RealFs,
    types::{EntryType, KeyState},
};
use cntryl_midge_table::sst::{
    fs::finish_writer_to_path, fs::SstFileIo, FsSstFactoryIo, SstFactory,
};
use cntryl_stress::{
    stress, stress_main, LogicalUnit, ObservationDirection, ObservationUnit, OperationOutcome,
    StressContext,
};
use std::hint::black_box;
use std::sync::Arc;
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
    unique_reader: PointLookupReaderForBenchmarks,
    repeated_reader: PointLookupReaderForBenchmarks,
    old_snapshot: u64,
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
        .expect("begin SST V5 fixture write");
    tx.put(key.to_vec(), value.to_vec(), None)
        .expect("stage SST V5 fixture value");
    tx.commit(WriteOptions::best_effort())
        .expect("commit SST V5 fixture value");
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
    let directory = TempDir::new().expect("create SST V5 database");
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .build()
            .expect("build SST V5 benchmark options"),
    )
    .expect("open SST V5 benchmark database");
    let cf = engine
        .create_column_family("sst-v5-qualification")
        .expect("create SST V5 benchmark column family");
    write_fixture(&engine, cf.id());
    let repeated_key = key(UNIQUE_KEYS);
    engine.flush_cf(&cf).expect("flush SST V5 fixture");

    let layout = engine
        .metrics()
        .get_storage_layout()
        .expect("capture SST V5 fixture layout");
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
    let unique_reader = PointLookupReaderForBenchmarks::open(directory.path(), &target_file.name)
        .expect("open unique-key SST reader");
    let repeated_reader =
        PointLookupReaderForBenchmarks::open(directory.path(), &repeated_file.name)
            .expect("open repeated-version SST reader");
    let latest_sequence = engine
        .metrics()
        .get_runtime_metrics()
        .expect("read latest sequence after flush")
        .current_sequence;
    let old_snapshot = latest_sequence
        .checked_sub(u64::try_from(REPEATED_VERSIONS / 2).expect("version count fits in u64"))
        .expect("old snapshot remains nonnegative");
    PreparedFixture {
        _directory: directory,
        engine,
        files_count: files.len(),
        total_sst_bytes,
        target,
        repeated_key,
        unique_reader,
        repeated_reader,
        old_snapshot,
    }
}

fn measure_reads(ctx: &mut StressContext, fixture: &PreparedFixture) -> ReadMetrics {
    let probes = [
        (&fixture.unique_reader, &fixture.target, u64::MAX),
        (&fixture.repeated_reader, &fixture.repeated_key, u64::MAX),
        (
            &fixture.repeated_reader,
            &fixture.repeated_key,
            fixture.old_snapshot,
        ),
    ];
    let [unique_decoded, repeated_decoded, repeated_old_snapshot_decoded] =
        probes.map(|(reader, key, snapshot)| {
            reader
                .entries_decoded(key, snapshot)
                .expect("validate decoder work")
        });
    assert!(
        unique_decoded <= 23,
        "unique lookup decoded {unique_decoded} entries"
    );
    assert!(
        repeated_decoded <= 150,
        "repeated-version lookup decoded {repeated_decoded} entries"
    );
    assert!(
        repeated_old_snapshot_decoded <= 150,
        "old-snapshot lookup decoded {repeated_old_snapshot_decoded} entries"
    );
    let timings = measure_lookup_rotation(ctx, |probe| {
        let (reader, key, snapshot) = black_box(probes[probe]);
        for _ in 0..LOOKUPS_PER_BATCH {
            black_box(
                reader
                    .entries_decoded(key, snapshot)
                    .expect("measure decoder work"),
            );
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
        unique: unique_decoded,
        repeated: repeated_decoded,
        old_snapshot: repeated_old_snapshot_decoded,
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
        "unique_key_entries_decoded",
        exact_metric_value(reads.unique),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "repeated_version_entries_decoded",
        exact_metric_value(reads.repeated),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    ctx.record_observation(
        "repeated_old_snapshot_entries_decoded",
        exact_metric_value(reads.old_snapshot),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
}

fn run(ctx: &mut StressContext) {
    ctx.parameter("format", "SST_V5");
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
        .expect("shutdown SST V5 benchmark database");
}

#[stress(
    tier = 4,
    role = "diagnostic",
    metadata(component = "sst_format", scenario = "v5_decode_and_footprint")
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

fn prepare_data_block(directory: &TempDir) -> (SstFileIo, Bytes) {
    let fs = Arc::new(RealFs::new(directory.path()).expect("open fixture root"));
    let factory = FsSstFactoryIo::new(fs.clone(), 64 * 1024);
    let mut writer = factory.create().expect("create fixture SST");
    for index in 0..BLOCK_REPEATED_KEY {
        let sequence = index + 1;
        writer
            .add_sorted_with_meta(
                &key(index),
                Some(&value(sequence)),
                sequence,
                EntryType::Put,
                None,
            )
            .expect("add unique fixture key");
    }
    let repeated_key = key(BLOCK_REPEATED_KEY);
    for sequence in (BLOCK_REPEATED_KEY + 1..=BLOCK_LATEST_SEQ).rev() {
        writer
            .add_sorted_with_meta(
                &repeated_key,
                Some(&value(sequence)),
                sequence,
                EntryType::Put,
                None,
            )
            .expect("add repeated fixture version");
    }
    writer
        .add_range_tombstone(b"zrange/start", b"zrange/stop", 1)
        .expect("add fixture range metadata outside the probe keys");
    let filename = "point-decoder.sst";
    finish_writer_to_path(writer, &directory.path().join(filename)).expect("finish fixture SST");
    let reader = SstFileIo::open(filename, fs).expect("open fixture SST");
    let block = reader
        .decoder_fixture_blocks()
        .expect("preload fixture block")
        .data;
    (reader, block)
}

fn validate_block_probes(
    reader: &SstFileIo,
    block: &Bytes,
    probes: &[BlockProbe; BLOCK_LOOKUPS],
) -> u64 {
    let mut decoded = 0;
    for probe in probes {
        let (state, entries) = reader
            .key_state_from_encoded_block_with_stats(block, &probe.key, probe.snapshot)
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
    metadata(component = "sst_format", scenario = "v5_in_memory_point_decode")
)]
fn sst_v5_in_memory_point_lookups(ctx: &mut StressContext) {
    let directory = TempDir::new().expect("create SST block fixture directory");
    let (reader, block) = prepare_data_block(&directory);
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
    let decoded = probes.map(|batch| validate_block_probes(&reader, &block, batch));
    let timings = measure_lookup_rotation(ctx, |probe| {
        for query in black_box(probes[probe]) {
            black_box(
                reader
                    .key_state_from_encoded_block_with_stats(&block, &query.key, query.snapshot)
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
