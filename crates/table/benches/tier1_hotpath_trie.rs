//! Tier 1 — point index hot paths on a resident SST V12 table
//!
//! Covers exact key lookup, prefix scans, and key-shape sensitivity. The
//! target keeps its historical name because the benchmark workflow runs it.

use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_table::sst::v12;
use cntryl_stress::{black_box, stress, stress_main, StressContext};

const FIND_BLOCK_BATCH_SIZE: usize = 4096;
const TRIE_FINDS_PER_LOGICAL_OPERATION: usize = 32;
const PREFIX_RANGE_BATCH_SIZE: usize = 256;
const TRIE_PREFIX_RANGES_PER_LOGICAL_OPERATION: usize = 32;
const TRIE_NOISY_SAMPLE_COUNT: usize = 12;
const TABLE: [u8; 16] = [1; 16];

/// A key and the sequence its row was written with, when it is present.
type FindCase = (Vec<u8>, Option<u64>);

struct Table {
    _directory: tempfile::TempDir,
    fs: RealFs,
}

impl Table {
    /// Write `keys` with increasing sequences starting at one.
    fn new(mut keys: Vec<Vec<u8>>) -> Self {
        keys.sort_unstable();
        let directory = tempfile::tempdir().expect("table directory");
        let fs = RealFs::new(directory.path()).expect("open table directory");
        let mut file = std::fs::File::create(directory.path().join("table.sst")).expect("table");
        let rows = keys
            .into_iter()
            .zip(1_u64..)
            .map(|(key, sequence)| v12::Point {
                key,
                sequence,
                value: Some(b"value".to_vec()),
                op_type: EntryType::Put,
                expiration: None,
            });
        v12::Builder {
            table: TABLE,
            family: 0,
            page_bytes: 4096,
            compression: CompressionPolicy::None,
        }
        .write(&mut file, rows, &[])
        .expect("write table");
        Self {
            _directory: directory,
            fs,
        }
    }

    fn reader(&self) -> v12::Reader<'_> {
        let file = self.fs.open_read(&FsPath::new("table.sst")).expect("table");
        let budget = ResourceBudget::new(16 * 1024 * 1024);
        v12::Reader::open(file, TABLE, 0, budget.into()).expect("open table")
    }
}

fn find(reader: &v12::Reader<'_>, key: &[u8]) -> Option<u64> {
    match reader.get(key, u64::MAX, 0).expect("point lookup") {
        KeyState::Value(_, sequence, ..) | KeyState::Tombstone(sequence) => Some(sequence),
        KeyState::Absent => None,
    }
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).expect("benchmark count fits in u64")
}

fn find_logical_operation_count() -> u64 {
    usize_to_u64(FIND_BLOCK_BATCH_SIZE / TRIE_FINDS_PER_LOGICAL_OPERATION)
}

fn prefix_logical_operation_count() -> u64 {
    usize_to_u64(PREFIX_RANGE_BATCH_SIZE / TRIE_PREFIX_RANGES_PER_LOGICAL_OPERATION)
}

fn profile_table() -> Table {
    Table::new(
        (0_u32..100)
            .map(|i| format!("user:{i:03}:profile").into_bytes())
            .collect(),
    )
}

fn measure_find_block(
    ctx: &mut StressContext,
    scenario: &'static str,
    reader: &v12::Reader<'_>,
    cases: &[FindCase],
) {
    for (key, expected) in cases {
        assert_eq!(find(reader, key), *expected);
    }
    ctx.parameter("lookup_key_count", cases.len());
    ctx.parameter("finds_per_batch", TRIE_FINDS_PER_LOGICAL_OPERATION);
    ctx.parameter("logical_unit", "point_find_batch");
    ctx.parameter("batch_per_logical_operation", 1);

    let _completed = ctx.measure_batch(scenario, find_logical_operation_count(), || {
        let mut found = 0u64;
        for i in 0..FIND_BLOCK_BATCH_SIZE {
            let (key, _) = &cases[i % cases.len()];
            found = found.wrapping_add(find(reader, black_box(key)).unwrap_or(u64::MAX));
        }
        black_box(found);
    });
}

fn measure_find_block_stable(
    ctx: &mut StressContext,
    scenario: &'static str,
    reader: &v12::Reader<'_>,
    key: &[u8],
    expected: Option<u64>,
) {
    assert_eq!(find(reader, key), expected);
    ctx.parameter("lookup_key_count", 1);
    ctx.parameter("finds_per_batch", TRIE_FINDS_PER_LOGICAL_OPERATION);
    ctx.parameter("logical_unit", "point_find_batch");
    ctx.parameter("batch_per_logical_operation", 1);

    ctx.benchmark(scenario)
        .samples(TRIE_NOISY_SAMPLE_COUNT)
        .measure_batch(find_logical_operation_count(), || {
            let mut found = 0u64;
            for _ in 0..FIND_BLOCK_BATCH_SIZE {
                found = found.wrapping_add(find(reader, black_box(key)).unwrap_or(u64::MAX));
            }
            black_box(found);
        });
}

fn run_find_block(ctx: &mut StressContext, scenario: &'static str, cases: &[FindCase]) {
    let table = profile_table();
    let reader = table.reader();
    ctx.parameter("scenario", scenario);
    measure_find_block(ctx, scenario, &reader, cases);
}

fn profile_hit_cases() -> Vec<FindCase> {
    (0_u32..100)
        .map(|i| {
            let key = format!("user:{i:03}:profile").into_bytes();
            (key, Some(u64::from(i) + 1))
        })
        .collect()
}

fn profile_miss_cases(suffix: &'static str) -> Vec<FindCase> {
    (0_u32..100)
        .map(|i| (format!("user:{i:03}:{suffix}").into_bytes(), None))
        .collect()
}

#[stress(tier = 1, metadata(component = "point_index", scenario = "find_hit"))]
fn find_hit(ctx: &mut StressContext) {
    let cases = profile_hit_cases();
    run_find_block(ctx, "find_hit", &cases);
}

#[stress(tier = 1, metadata(component = "point_index", scenario = "find_miss"))]
fn find_miss(ctx: &mut StressContext) {
    let cases = profile_miss_cases("profily");
    run_find_block(ctx, "find_miss", &cases);
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "find_partial_match")
)]
fn find_partial_match(ctx: &mut StressContext) {
    let cases = profile_miss_cases("prof");
    run_find_block(ctx, "find_partial_match", &cases);
}

fn hierarchical_table() -> Table {
    let keys = (0_u32..10).flat_map(|user_id| {
        ["prefs", "profile", "settings"]
            .map(|resource| format!("user:{user_id:02}:{resource}").into_bytes())
    });
    Table::new(keys.collect())
}

fn run_prefix_range(ctx: &mut StressContext, scenario: &'static str, prefixes: &[Vec<u8>]) {
    let table = hierarchical_table();
    let reader = table.reader();
    ctx.parameter("scenario", scenario);
    ctx.parameter("prefix_key_count", prefixes.len());
    ctx.parameter(
        "prefix_ranges_per_batch",
        TRIE_PREFIX_RANGES_PER_LOGICAL_OPERATION,
    );
    ctx.parameter("logical_unit", "prefix_scan_batch");
    ctx.parameter("batch_per_logical_operation", 1);

    let _completed = ctx.measure_batch(scenario, prefix_logical_operation_count(), || {
        let mut total = 0usize;
        for i in 0..PREFIX_RANGE_BATCH_SIZE {
            let prefix = &prefixes[i % prefixes.len()];
            let mut end = black_box(prefix).clone();
            *end.last_mut().expect("nonempty prefix") += 1;
            let scan = reader
                .state_scan(Some(prefix.clone()), Some(end), false, u64::MAX, 0)
                .expect("prefix scan");
            for row in scan {
                black_box(row.expect("row"));
                total = total.wrapping_add(1);
            }
        }
        black_box(total);
    });
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "prefix_single_user")
)]
fn prefix_single_user(ctx: &mut StressContext) {
    let prefixes: Vec<Vec<u8>> = (0_u32..10)
        .map(|user_id| format!("user:{user_id:02}:").into_bytes())
        .collect();
    run_prefix_range(ctx, "prefix_single_user", &prefixes);
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "prefix_all_users")
)]
fn prefix_all_users(ctx: &mut StressContext) {
    let prefixes = vec![b"user:".to_vec()];
    run_prefix_range(ctx, "prefix_all_users", &prefixes);
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "prefix_no_match")
)]
fn prefix_no_match(ctx: &mut StressContext) {
    let prefixes: Vec<Vec<u8>> = (0_u32..10)
        .map(|user_id| format!("user:{user_id:02}:zzzz").into_bytes())
        .collect();
    run_prefix_range(ctx, "prefix_no_match", &prefixes);
}

fn long_key(i: u32) -> Vec<u8> {
    format!("very_long_shared_prefix_key_{i:010}").into_bytes()
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "short_keys_high_branch")
)]
fn short_keys_high_branch(ctx: &mut StressContext) {
    let table = Table::new(
        (0_u32..100)
            .map(|i| format!("k{i:03}").into_bytes())
            .collect(),
    );
    let reader = table.reader();
    measure_find_block_stable(ctx, "short_keys_high_branch", &reader, b"k042", Some(43));
}

#[stress(
    tier = 1,
    metadata(component = "point_index", scenario = "long_keys_shared_prefix")
)]
fn long_keys_shared_prefix(ctx: &mut StressContext) {
    let table = Table::new((0_u32..100).map(long_key).collect());
    let reader = table.reader();
    let cases: Vec<FindCase> = (0_u32..100)
        .map(|i| (long_key(i), Some(u64::from(i) + 1)))
        .collect();
    measure_find_block(ctx, "long_keys_shared_prefix", &reader, &cases);
}

stress_main!();
