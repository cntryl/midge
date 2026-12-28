//! Point lookup with preloaded data pages. Compare routing separately from
//! the cost of reading and decompressing a page.
mod sst_layout;

use cntryl_midge_table::sst::cache::BlockCache;
use cntryl_stress::{black_box, stress, stress_main, StressContext};
use sst_layout::{Fixture, Reader};
use std::sync::Arc;

fn run(ctx: &mut StressContext, page_bytes: usize) {
    let fixture = Fixture::new(page_bytes);
    ctx.parameter("page_bytes", page_bytes);
    ctx.parameter("logical_unit", "point_lookup");
    for (partitioned, name) in [(false, "v5_flat"), (true, "v6_partitioned")] {
        let cache = Arc::new(BlockCache::new_default(16 * 1024 * 1024));
        let reader = match fixture.open(partitioned) {
            Reader::V5(reader) => Reader::V5(reader.with_block_cache(cache.clone(), 1)),
            Reader::Partitioned(_) => Reader::Partitioned(fixture.v6()),
        };
        for key in &fixture.probes {
            black_box(reader.get(key, u64::MAX));
        }
        black_box(reader.get(&fixture.history, 1));
        let misses = || match &reader {
            Reader::V5(_) => cache.metrics().miss_count(),
            Reader::Partitioned(reader) => reader.read_counts().1,
        };
        let before = misses();
        let count = u64::try_from(fixture.probes.len()).unwrap();
        ctx.measure_batch(format!("{name}_mixed_{page_bytes}"), count, || {
            for key in &fixture.probes {
                black_box(reader.get(black_box(key), u64::MAX));
            }
        });
        fixture.record_size(ctx, partitioned);
        ctx.measure_batch(format!("{name}_oldest_{page_bytes}"), 1, || {
            black_box(reader.get(black_box(&fixture.history), 1));
        });
        assert_eq!(misses(), before, "data pages must stay resident");
    }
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

stress_main!();
