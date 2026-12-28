//! SST reader work with no engine block cache. The OS page cache may be warm.
//! Compare first access and a batch of dispersed keys on a freshly opened SST.
mod sst_layout;

use cntryl_stress::{black_box, stress, stress_main, LogicalUnit, StressContext};
use sst_layout::{key, Fixture, Reader, KEYS};
use std::sync::Arc;

fn run(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    ctx.parameter("page_bytes", page_bytes);
    ctx.parameter("logical_unit", "point_lookup");
    for (partitioned, name) in [(false, "flat"), (true, "partitioned")] {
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

// The trial changes only point routing. Use the production scan cursor for
// every geometry to isolate the cost of changing the data page size.
fn measure_scan_geometry(ctx: &mut StressContext, fixture: &Fixture, page_bytes: usize) {
    let Reader::V5(reader) = fixture.open(false) else {
        unreachable!()
    };
    let reader = Arc::new(reader);
    for (name, rows, repeats) in [("short", 32, 512), ("full", KEYS, 8)] {
        let start = if rows == KEYS { 0 } else { KEYS / 2 };
        let end = key((start + rows) * 2);
        ctx.benchmark(format!("v5_{name}_scan_{page_bytes}"))
            .logical_unit(LogicalUnit::new("scan_row"))
            .operations_per_sample(repeats)
            .measure_batch(rows, || {
                let scan = reader.state_scan(
                    Some(key(start * 2).to_vec()),
                    Some(end.to_vec()),
                    false,
                    u64::MAX,
                    0,
                );
                let mut count = 0;
                for item in scan {
                    black_box(item.expect("read scan row"));
                    count += 1;
                }
                assert_eq!(count, rows);
            });
    }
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
