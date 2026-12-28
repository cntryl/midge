//! SST reader work with no engine block cache. The OS page cache may be warm.
//! Compare first access and a batch of dispersed keys on a freshly opened SST.
mod sst_layout;

use bytes::Bytes;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::types::{KeyState, RangeTombstone};
use cntryl_midge_table::memtable::max_covering_seq;
use cntryl_stress::{black_box, stress, stress_main, LogicalUnit, StressContext};
use sst_layout::{key, Fixture, Reader, KEYS};
use std::sync::Arc;

fn run(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    ctx.parameter("page_bytes", page_bytes);
    ctx.parameter("logical_unit", "point_lookup");
    for (partitioned, name) in [(false, "v5_flat"), (true, "v6_partitioned")] {
        let mut probe = 0;
        ctx.benchmark(format!("{name}_first_{page_bytes}"))
            .operations_per_sample(256)
            .measure_batch(1, || {
                let reader = fixture.open(partitioned);
                black_box(reader.get(&fixture.probes[probe], u64::MAX));
                probe = (probe + 2) % fixture.probes.len();
            });
        fixture.record_size(ctx, partitioned);
        ctx.benchmark(format!("{name}_mixed_{page_bytes}"))
            .operations_per_sample(128)
            .measure_batch(32, || {
                let reader = fixture.open(partitioned);
                for key in &fixture.probes[..32] {
                    black_box(reader.get(key, u64::MAX));
                }
            });
        ctx.benchmark(format!("{name}_oldest_{page_bytes}"))
            .operations_per_sample(128)
            .measure_batch(1, || {
                let reader = fixture.open(partitioned);
                black_box(reader.get(&fixture.history, 1));
            });
    }
    measure_scan_geometry(ctx, &fixture, page_bytes);
}

// Raw compaction work has a different unit from a snapshot scan.
fn measure_scan_geometry(ctx: &mut StressContext, fixture: &Fixture, page_bytes: usize) {
    let v6 = fixture.v6().without_cache();
    ctx.benchmark(format!("v6_raw_scan_{page_bytes}"))
        .logical_unit(LogicalUnit::new("raw_point_version"))
        .operations_per_sample(8)
        .measure_batch(KEYS, || {
            let mut count = 0;
            v6.visit_points(false, |key, state| {
                black_box((key, state));
                count += 1;
                Ok(count < KEYS)
            })
            .expect("scan V6 points");
            assert_eq!(count, KEYS);
        });
    let Reader::V5(v5) = fixture.open(false) else {
        unreachable!()
    };
    let v5 = Arc::new(v5);
    let mut ranges = Vec::new();
    v6.visit_ranges(false, |range| {
        ranges.push(range.clone());
        Ok(true)
    })
    .expect("load V6 range events");
    assert_eq!(ranges, v5.range_tombstones_ref());
    let cases = [
        (
            "short",
            Some(key(KEYS)),
            Some(key(KEYS + 64)),
            u64::MAX,
            32,
            512,
        ),
        ("full", None, None, u64::MAX, KEYS + 3, 8),
        ("history", Some(fixture.history), None, 9, 3, 8),
    ];
    for (name, start, end, snapshot, rows, repeats) in cases {
        for reverse in [false, true] {
            let direction = if reverse { "reverse" } else { "forward" };
            let control = || {
                let scan = v5.state_scan(
                    start.map(Vec::from),
                    end.map(Vec::from),
                    reverse,
                    snapshot,
                    20,
                );
                visible_states(scan, v5.range_tombstones_ref(), snapshot)
            };
            let trial = || {
                let scan = v6
                    .state_scan(
                        start.map(Vec::from),
                        end.map(Vec::from),
                        reverse,
                        snapshot,
                        20,
                    )
                    .expect("open V6 snapshot scan");
                visible_states(scan, &ranges, snapshot)
            };
            assert!(
                control().eq(trial()),
                "{name} {direction} snapshot mismatch"
            );
            assert_eq!(control().count() as u64, rows);
            let scenario = format!("{name}_{direction}_scan_{page_bytes}");
            measure_scan(ctx, &format!("v5_{scenario}"), rows, repeats, control);
            measure_scan(ctx, &format!("v6_{scenario}"), rows, repeats, trial);
        }
    }
}

// Both point cursors leave range deletes to the merge. Include that work
// for both, and count a tombstone as one state just like a value.
fn visible_states<'a>(
    scan: impl Iterator<Item = MidgeResult<(Bytes, KeyState)>> + 'a,
    ranges: &'a [RangeTombstone],
    snapshot: u64,
) -> impl Iterator<Item = (Bytes, KeyState)> + 'a {
    scan.map(move |row| {
        let (key, mut state) = row.expect("read scan row");
        let sequence = match &state {
            KeyState::Value(_, seq, ..) | KeyState::Tombstone(seq) => *seq,
            KeyState::Absent => unreachable!("a scan only emits visible states"),
        };
        if let Some(cover) = max_covering_seq(ranges, &key, snapshot) {
            if cover >= sequence {
                state = KeyState::Tombstone(cover);
            }
        }
        (key, state)
    })
}

fn measure_scan<I: Iterator<Item = (Bytes, KeyState)>>(
    ctx: &mut StressContext,
    name: &str,
    rows: u64,
    repeats: u64,
    scan: impl Fn() -> I,
) {
    ctx.benchmark(name)
        .logical_unit(LogicalUnit::new("scan_row"))
        .operations_per_sample(repeats)
        .measure_batch(rows, || {
            let mut count = 0;
            for row in scan() {
                black_box(row);
                count += 1;
            }
            assert_eq!(count, rows);
        });
}

#[stress(tier = 2, metadata(component = "sst_layout", scenario = "reader_8k"))]
fn reader_8k(ctx: &mut StressContext) {
    run(ctx, 8 * 1024);
}

#[stress(tier = 2, metadata(component = "sst_layout", scenario = "reader_16k"))]
fn reader_16k(ctx: &mut StressContext) {
    run(ctx, 16 * 1024);
}

#[stress(tier = 2, metadata(component = "sst_layout", scenario = "reader_32k"))]
fn reader_32k(ctx: &mut StressContext) {
    run(ctx, 32 * 1024);
}

#[stress(tier = 2, metadata(component = "sst_layout", scenario = "reader_64k"))]
fn reader_64k(ctx: &mut StressContext) {
    run(ctx, 64 * 1024);
}

stress_main!();
