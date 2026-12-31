//! Point lookup with warm data pages or a fresh reader for each hit.
#[path = "../tests/fixtures/raw_points.rs"]
mod raw_points;
mod sst_layout;

use cntryl_stress::{black_box, stress, stress_main, ObservationUnit, StressContext};
use raw_points::raw_point_rows::{
    Rows, COLD_PROBES, DATA_CACHE_BYTES, PAGE_BYTES, READ_BUDGET_BYTES, SNAPSHOT,
};
use sst_layout::{observation, point, Fixture};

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
    raw_parameters(ctx, PAGE_BYTES);
    let rows = Rows::new();
    let (_directory, fs) = raw_points::write(&rows, PAGE_BYTES);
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

fn raw_parameters(ctx: &mut StressContext, page_bytes: usize) {
    ctx.parameter("format", "V12");
    ctx.parameter("page_bytes", page_bytes);
    ctx.parameter("read_budget_bytes", READ_BUDGET_BYTES);
    ctx.parameter("data_cache_bytes", DATA_CACHE_BYTES);
    ctx.parameter("snapshot", SNAPSHOT);
    ctx.parameter("logical_unit", "point_lookup");
}

fn cold_raw(ctx: &mut StressContext, page_bytes: usize) {
    raw_parameters(ctx, page_bytes);
    ctx.parameter("cold_probes", COLD_PROBES);
    let rows = Rows::new();
    let (_directory, fs) = raw_points::write(&rows, page_bytes);
    let probes = rows.cold_probes();
    drop(rows);

    // Collect byte counts and check the exact hit outside the timed operation.
    let mut payload = Vec::with_capacity(COLD_PROBES);
    let mut metadata = Vec::with_capacity(COLD_PROBES);
    for probe in &probes {
        let reader = raw_points::open(&fs);
        let before = reader.read_counts();
        let result = raw_points::lookup(&reader, &probe.key);
        let (decoded, routing) = raw_points::check_cold_hit(&reader, probe, &result, before);
        payload.push(decoded);
        metadata.push(routing);
    }
    payload.sort_unstable();
    metadata.sort_unstable();
    observation(
        ctx,
        "decoded_data_page_bytes_p50",
        payload[COLD_PROBES / 2],
        ObservationUnit::Bytes,
    );
    observation(
        ctx,
        "decoded_data_page_bytes_max",
        payload[COLD_PROBES - 1],
        ObservationUnit::Bytes,
    );
    observation(
        ctx,
        "v12_open_tail_read_bytes",
        raw_points::open(&fs).read_counts().0,
        ObservationUnit::Bytes,
    );
    observation(
        ctx,
        "v12_first_hit_metadata_read_bytes_p50",
        metadata[COLD_PROBES / 2],
        ObservationUnit::Bytes,
    );
    observation(
        ctx,
        "v12_first_hit_metadata_read_bytes_max",
        metadata[COLD_PROBES - 1],
        ObservationUnit::Bytes,
    );

    let mut next = probes.iter().cycle();
    let (case, probe, result) = ctx
        .benchmark(format!("raw_first_hit_{page_bytes}"))
        .measure_with_setup(
            || {
                let reader = raw_points::open(&fs);
                let before = reader.read_counts();
                (Box::new((reader, before)), next.next().unwrap())
            },
            |(case, probe)| {
                let result = black_box(raw_points::lookup(&case.0, black_box(&probe.key)));
                (case, probe, result)
            },
        );
    raw_points::check_cold_hit(&case.0, probe, &result, case.1);
}

#[stress(
    tier = 1,
    metadata(component = "sst_layout", scenario = "cold_raw_64k")
)]
fn cold_raw_64k(ctx: &mut StressContext) {
    cold_raw(ctx, PAGE_BYTES);
}

#[stress(
    tier = 1,
    metadata(component = "sst_layout", scenario = "cold_raw_32k")
)]
fn cold_raw_32k(ctx: &mut StressContext) {
    cold_raw(ctx, 32 * 1024);
}

stress_main!();
