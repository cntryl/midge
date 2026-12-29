//! Point lookup with preloaded data pages. Compare routing separately from
//! the cost of reading and decompressing a page.
#[path = "../tests/fixtures/raw_points.rs"]
mod raw_points;
mod sst_layout;

use cntryl_stress::{black_box, stress, stress_main, StressContext};
use raw_points::raw_point_rows::{Rows, DATA_CACHE_BYTES, PAGE_BYTES, READ_BUDGET_BYTES, SNAPSHOT};
use sst_layout::{point, Fixture};

fn run(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    ctx.parameter("page_bytes", page_bytes);
    ctx.parameter("logical_unit", "point_lookup");
    let reader = fixture.v12();
    for key in &fixture.probes {
        black_box(point(&reader, key, u64::MAX));
    }
    black_box(point(&reader, &fixture.history, 1));
    let before = reader.read_counts().1;
    let count = u64::try_from(fixture.probes.len()).unwrap();
    ctx.measure_batch(format!("v12_partitioned_mixed_{page_bytes}"), count, || {
        for key in &fixture.probes {
            black_box(point(&reader, black_box(key), u64::MAX));
        }
    });
    fixture.record_size(ctx);
    ctx.measure_batch(format!("v12_partitioned_oldest_{page_bytes}"), 1, || {
        black_box(point(&reader, black_box(&fixture.history), 1));
    });
    assert_eq!(
        reader.read_counts().1,
        before,
        "data pages must stay resident"
    );
}

#[stress(tier = 1, metadata(component = "sst_layout", scenario = "warm_8k"))]
fn warm_8k(ctx: &mut StressContext) {
    run(ctx, 8 * 1024);
}

#[stress(tier = 1, metadata(component = "sst_layout", scenario = "warm_16k"))]
fn warm_16k(ctx: &mut StressContext) {
    run(ctx, 16 * 1024);
}

#[stress(tier = 1, metadata(component = "sst_layout", scenario = "warm_32k"))]
fn warm_32k(ctx: &mut StressContext) {
    run(ctx, 32 * 1024);
}

#[stress(tier = 1, metadata(component = "sst_layout", scenario = "warm_64k"))]
fn warm_64k(ctx: &mut StressContext) {
    run(ctx, 64 * 1024);
}

#[stress(
    tier = 1,
    metadata(component = "sst_layout", scenario = "warm_raw_mixed_64k")
)]
fn warm_raw_mixed_64k(ctx: &mut StressContext) {
    ctx.parameter("format", "V12");
    ctx.parameter("page_bytes", PAGE_BYTES);
    ctx.parameter("read_budget_bytes", READ_BUDGET_BYTES);
    ctx.parameter("data_cache_bytes", DATA_CACHE_BYTES);
    ctx.parameter("snapshot", SNAPSHOT);
    ctx.parameter("logical_unit", "point_lookup");
    let rows = Rows::new();
    let (_directory, fs) = raw_points::write(&rows);
    let reader = raw_points::open(&fs);
    let probes = rows.warm(|key| raw_points::lookup(&reader, key));
    drop(rows);
    let before = reader.read_counts();
    assert!(before.1 > 0, "warmup must read the data pages");
    let count = u64::try_from(probes.len()).unwrap();
    ctx.measure_batch("raw_mixed_65536", count, || {
        for key in &probes {
            black_box(raw_points::lookup(&reader, black_box(key)));
        }
    });
    assert_eq!(reader.read_counts(), before, "all pages must stay resident");
}

stress_main!();
