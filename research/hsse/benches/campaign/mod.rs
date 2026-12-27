mod baseline;
mod files;
pub mod overlap;
mod provider;
mod workload;

use cntryl_stress::{
    LogicalUnit, ObservationDirection, ObservationUnit, OperationOutcome, StressContext,
};
use hsse::{Config, Engine, Layout, Learning, Metrics, Router, Trainer};
use std::time::{Duration, Instant};
use workload::{Read, Workload};

const MEMORY: usize = 512 << 20;
const WINDOW: usize = 96;

fn scalar(value: u64) -> f64 {
    // Every count, byte total and latency in the campaign is below 2^53.
    assert!(value < 1 << 53);
    #[allow(clippy::cast_precision_loss)]
    {
        value as f64
    }
}

struct Sample {
    elapsed: Duration,
    latencies: Vec<u64>,
    heads: u64,
    gets: u64,
    retries: u64,
    fetched: u64,
    written: u64,
    copy_bytes: u64,
    failed_writes: u64,
    peak: usize,
}

impl Sample {
    fn requests(&self) -> u64 {
        self.heads + self.gets
    }

    fn p95(&self) -> u64 {
        self.latencies[(self.latencies.len() * 95).div_ceil(100) - 1]
    }

    fn wins(&self, baseline: &Self) -> bool {
        baseline.requests() > 0
            && baseline.p95() > 0
            && self.requests() * 2 <= baseline.requests()
            && self.p95() * 10 <= baseline.p95() * 7
            && self.written <= baseline.written
    }

    fn report(&self, ctx: &mut StressContext, label: &str, baseline: Option<&Self>) {
        use ObservationUnit::{Bytes, Count, Nanoseconds, Ratio};
        let reads = self.latencies.len() as u64;
        ctx.record_external_outcome(
            label,
            self.elapsed,
            LogicalUnit::new("query"),
            OperationOutcome::success(reads),
        );
        for &ns in &self.latencies {
            ctx.record_latency(Duration::from_nanos(ns.max(1)));
        }
        for (name, value, unit) in [
            ("heads", scalar(self.heads), Count),
            ("gets", scalar(self.gets), Count),
            ("retries_included", scalar(self.retries), Count),
            ("requests", scalar(self.requests()), Count),
            (
                "requests_per_read",
                scalar(self.requests()) / scalar(reads),
                Count,
            ),
            ("simulated_p95_ns", scalar(self.p95()), Nanoseconds),
            ("fetched", scalar(self.fetched), Bytes),
            ("peak_heap", scalar(self.peak as u64), Bytes),
            ("total_written", scalar(self.written), Bytes),
            ("copy_bytes", scalar(self.copy_bytes), Bytes),
            ("failed_writes", scalar(self.failed_writes), Bytes),
            (
                "written_per_useful_read",
                scalar(self.written) / scalar(reads),
                Bytes,
            ),
        ] {
            ctx.record_observation(name, value, unit, ObservationDirection::Informational);
        }
        if let Some(baseline) = baseline {
            ctx.record_observation(
                "passes",
                f64::from(self.wins(baseline)),
                Ratio,
                ObservationDirection::Informational,
            );
        }
    }
}

fn measure(
    reads: &[Read],
    metrics: impl Fn() -> Metrics,
    mut run: impl FnMut(usize, Read),
) -> Sample {
    let start = metrics();
    let mut prev = start;
    let mut latencies = Vec::with_capacity(reads.len());
    let started = Instant::now();
    for (i, &read) in reads.iter().enumerate() {
        run(i, read);
        let now = metrics();
        // Serial service, 1 ms per remote request plus 100 MB/s transfer.
        // Retries are already counted as attempts in heads and gets.
        let calls = now.heads - prev.heads + now.gets - prev.gets;
        latencies.push(calls * 1_000_000 + (now.fetched - prev.fetched) * 10);
        prev = now;
    }
    let elapsed = started.elapsed();
    latencies.sort_unstable();
    let peak = crate::HEAP.peak_usage();
    assert!(peak <= MEMORY, "heap {peak} exceeds the shared ceiling");
    Sample {
        elapsed,
        latencies,
        peak,
        heads: prev.heads - start.heads,
        gets: prev.gets - start.gets,
        retries: prev.retries - start.retries,
        fetched: prev.fetched - start.fetched,
        written: prev.written,
        copy_bytes: prev.copies,
        failed_writes: prev.failed_writes,
    }
}

fn candidate(
    workload: Workload,
    layout: Layout,
    learning: Learning,
    baseline: &baseline::Baseline,
    training: &[Read],
    held: &[Read],
) -> Vec<[[Sample; 2]; 2]> {
    crate::HEAP.reset_peak_usage();
    let mut engine = Engine::new(Config {
        partition: workload.partition(),
        cache_bytes: baseline.cache_bytes,
    })
    .unwrap();
    let mut field = Trainer::new(learning, workload::SEED, WINDOW, MEMORY / 2).unwrap();
    let mut samples = Vec::new();
    for stage in 0..workload.stages() {
        for batch in workload.batches(stage) {
            engine.commit(0, batch).unwrap();
        }
        if stage == 0 {
            let snapshot = engine.snapshot(0);
            for (&read, expected) in training.iter().zip(&baseline.train) {
                let result = snapshot.train(&mut field, |q| Ok(read.run(q))).unwrap();
                assert_eq!(&result, expected, "{workload:?} training {read:?}");
            }
        }
        engine.compact(layout, &field).unwrap();
        let snapshot = engine.snapshot(0);
        let results = [Router::Directory, Router::Optical].map(|router| {
            engine.clear_cache();
            let pass = || {
                measure(
                    held,
                    || engine.metrics(),
                    |i, read| {
                        let actual = snapshot.query(router, |q| Ok(read.run(q))).unwrap();
                        assert_eq!(actual, baseline.held_out[stage][i],
                    "{workload:?} {layout:?} {learning:?} {router:?} stage {stage} {read:?}");
                    },
                )
            };
            [pass(), pass()]
        });
        samples.push(results);
    }
    samples
}

/// Number of queries at the measured mean fetch cost needed to offset
/// the extra bytes written up front. A zero saving has no finite crossover.
fn reads_to_repay(reference: &Sample, candidate: &Sample) -> Option<u64> {
    let extra = candidate.written.saturating_sub(reference.written);
    if extra == 0 {
        return Some(0);
    }
    let saved = reference.fetched.saturating_sub(candidate.fetched);
    (saved != 0).then(|| (extra * candidate.latencies.len() as u64).div_ceil(saved))
}

/// Break-even in total bytes, holding the measured read mix fixed.
fn report_crossover(ctx: &mut StressContext, single: &Sample, dual: &Sample) {
    let reads = dual.latencies.len() as u64;
    let (win_from, lose_after) = if dual.written > single.written {
        (reads_to_repay(single, dual), None)
    } else {
        let saved = single.written - dual.written;
        let extra = dual.fetched.saturating_sub(single.fetched);
        (Some(0), (extra != 0).then(|| saved * reads / extra))
    };
    for (name, threshold) in [
        ("crossover_reads", win_from),
        ("last_break_even_read", lose_after),
    ] {
        ctx.record_observation(
            name,
            threshold.map_or(-1.0, scalar),
            ObservationUnit::Count,
            ObservationDirection::Informational,
        );
    }
}

pub fn run(ctx: &mut StressContext) {
    ctx.parameter("seed", workload::SEED);
    ctx.parameter("memory_bytes", MEMORY);
    ctx.parameter("training_window", WINDOW);
    ctx.parameter("baseline", "eaf30c8d");
    let mut wins = [[[true; 2]; 2]; 6];
    for workload in [Workload::Fitz, Workload::Cassie] {
        let training = workload.train();
        let held = workload.held_out();
        crate::HEAP.reset_peak_usage();
        let baseline = baseline::run(workload, &training, &held);
        ctx.parameter("cache_bytes", baseline.cache_bytes);
        for (stage, pair) in baseline.samples.iter().enumerate() {
            for (sample, temp) in pair.iter().zip(["cold", "warm"]) {
                let updates = [0, 1, 5][stage];
                sample.report(
                    ctx,
                    &format!("{workload:?}_{updates}pct_Midge_{temp}"),
                    Some(sample),
                );
            }
        }
        for (i, learning) in [Learning::Fixed, Learning::Exact, Learning::Gold]
            .into_iter()
            .enumerate()
        {
            let single = candidate(
                workload,
                Layout::Single,
                learning,
                &baseline,
                &training,
                &held,
            );
            let dual = candidate(
                workload,
                Layout::Dual,
                learning,
                &baseline,
                &training,
                &held,
            );
            for (j, layout) in [Layout::Single, Layout::Dual].into_iter().enumerate() {
                let arms = if j == 0 { &single } else { &dual };
                for (k, router) in [Router::Directory, Router::Optical].into_iter().enumerate() {
                    let label = format!("{layout:?}_{learning:?}_{router:?}");
                    for (stage, arm) in arms.iter().enumerate() {
                        let pair = &arm[k];
                        for (t, temp) in ["cold", "warm"].iter().enumerate() {
                            let updates = [0, 1, 5][stage];
                            pair[t].report(
                                ctx,
                                &format!("{workload:?}_{updates}pct_{label}_{temp}"),
                                Some(&baseline.samples[stage][t]),
                            );
                            wins[2 * i + j][k][t] &= pair[t].wins(&baseline.samples[stage][t]);
                            if j == 1 {
                                report_crossover(ctx, &single[stage][k][t], &pair[t]);
                            }
                        }
                    }
                }
            }
            ctx.progress_handle().advance();
        }
    }
    for (i, results) in wins.iter().enumerate() {
        let learner = ["Fixed", "Exact", "Gold"][i / 2];
        let layout = ["Single", "Dual"][i % 2];
        for (k, router) in ["Directory", "Optical"].iter().enumerate() {
            for (t, temp) in ["cold", "warm"].iter().enumerate() {
                println!(
                    "{layout} {learner} {router} {temp} passes both workloads = {}",
                    results[k][t]
                );
            }
        }
    }
}
