use cntryl_stress::{stress, stress_main, StressContext};
use peak_alloc::PeakAlloc;

mod campaign;

#[global_allocator]
static HEAP: PeakAlloc = PeakAlloc;

#[stress(tier = 4)]
fn beam_of_light(ctx: &mut StressContext) {
    campaign::run(ctx);
}

#[stress(tier = 4)]
fn placement_overlap(ctx: &mut StressContext) {
    campaign::overlap::run(ctx);
}

stress_main!();
