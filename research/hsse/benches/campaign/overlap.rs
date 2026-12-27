//! Freeze placement after training. Match each held-out query with an
//! equally sized query over a disjoint key set in the same workload.
use super::workload::{Answer, Read, Workload, SEED};
use super::{baseline, measure, reads_to_repay, scalar, Sample, MEMORY, WINDOW};
use cntryl_stress::{ObservationDirection, ObservationUnit, StressContext};
use hsse::{Config, Engine, Layout, Learning, Router, Trainer};
use std::collections::HashMap;

struct Experiment {
    workload: Workload,
    training: Vec<Read>,
    // Each pair contains an unseen query followed by a query whose keys
    // were all observed. Neither query is identical to a training query.
    pairs: Vec<[Read; 2]>,
}

impl Experiment {
    fn fitz() -> Self {
        let mut training = Vec::new();
        let mut pairs = Vec::new();
        for stream in 0..24 {
            for page in 0..4 {
                let replay = |from, limit| Read::Replay {
                    scope: 0,
                    stream,
                    from,
                    limit,
                };
                let offset = page * 8;
                training.push(replay(offset, 8));
                pairs.push([replay(offset + 33, 3), replay(offset + 1, 3)]);
            }
        }
        Self {
            workload: Workload::Fitz,
            training,
            pairs,
        }
    }

    fn cassie() -> Self {
        let training = (0..4).map(Read::Equality).collect();
        let mut pairs = Vec::new();
        for band in 0..4 {
            // 48 whole partitions, 1536 rows per title in each band.
            let start = band * 48 * 512;
            let end = start + 48 * 512;
            for title in 0..4 {
                let range = |title| Read::IndexedRange { title, start, end };
                pairs.push([range(title + 8), range(title)]);
            }
        }
        Self {
            workload: Workload::Cassie,
            training,
            pairs,
        }
    }

    fn mix(&self, quarters: usize) -> Vec<Read> {
        // Rotate the selected quarter across streams of each payload size,
        // or across row bands, to avoid favoring an offset or a title.
        let mut reads = Vec::new();
        let (groups, []) = self.pairs.as_chunks::<4>() else {
            panic!("overlap requires complete sets of four pairs");
        };
        for (i, group) in groups.iter().enumerate() {
            let rotation = if self.workload == Workload::Fitz {
                i / 2
            } else {
                i
            };
            for (j, pair) in group.iter().enumerate() {
                let matched = (j + rotation) % 4 < quarters;
                reads.push(pair[usize::from(matched)]);
            }
        }
        reads
    }

    fn measure_layout(
        &self,
        learning: Learning,
        cache_bytes: usize,
        answers: &HashMap<Read, Answer>,
    ) -> Vec<Sample> {
        crate::HEAP.reset_peak_usage();
        let mut engine = Engine::new(Config {
            partition: self.workload.partition(),
            cache_bytes,
        })
        .unwrap();
        for batch in self.workload.batches(0) {
            engine.commit(0, batch).unwrap();
        }
        let mut field = Trainer::new(learning, SEED, WINDOW, MEMORY / 2).unwrap();
        let source = engine.snapshot(0);
        for &read in &self.training {
            let result = source.train(&mut field, |q| Ok(read.run(q))).unwrap();
            assert_eq!(result, answers[&read], "training {read:?}");
        }
        engine.compact(Layout::Single, &field).unwrap();
        drop(source);
        let snapshot = engine.snapshot(0);
        (0..=4)
            .map(|quarters| {
                measure(
                    &self.mix(quarters),
                    || engine.metrics(),
                    |_, read| {
                        // Isolate physical co-location. A query can reuse a strip
                        // internally, but an earlier query cannot warm its cache.
                        engine.clear_cache();
                        let result = snapshot
                            .query(Router::Directory, |q| Ok(read.run(q)))
                            .unwrap();
                        assert_eq!(result, answers[&read], "{learning:?} {read:?}");
                    },
                )
            })
            .collect()
    }

    fn run(&self, ctx: &mut StressContext) {
        let reads = self
            .training
            .iter()
            .copied()
            .chain(self.pairs.iter().flatten().copied());
        let (cache_bytes, answers) = baseline::oracle(self.workload, reads);
        ctx.parameter("cache_bytes", cache_bytes);
        let fixed = self.measure_layout(Learning::Fixed, cache_bytes, &answers);
        for learning in [Learning::Fixed, Learning::Exact, Learning::Gold] {
            let samples = if learning == Learning::Fixed {
                &fixed
            } else {
                &self.measure_layout(learning, cache_bytes, &answers)
            };
            for (quarters, (sample, reference)) in samples.iter().zip(&fixed).enumerate() {
                let overlap = quarters * 25;
                sample.report(
                    ctx,
                    &format!("{:?}_{learning:?}_{overlap}pct", self.workload),
                    None,
                );
                ctx.record_observation(
                    "request_reduction",
                    1.0 - scalar(sample.requests()) / scalar(reference.requests()),
                    ObservationUnit::Ratio,
                    ObservationDirection::Informational,
                );
                ctx.record_observation(
                    "overlap",
                    scalar(quarters as u64) / 4.0,
                    ObservationUnit::Ratio,
                    ObservationDirection::Informational,
                );
                ctx.record_observation(
                    "reads_to_repay",
                    reads_to_repay(reference, sample).map_or(-1.0, scalar),
                    ObservationUnit::Count,
                    ObservationDirection::Informational,
                );
            }
            ctx.progress_handle().advance();
        }
    }
}

pub fn run(ctx: &mut StressContext) {
    ctx.parameter("baseline", "eaf30c8d");
    ctx.parameter("seed", SEED);
    ctx.parameter("memory_bytes", MEMORY);
    ctx.parameter("training_window", WINDOW);
    ctx.parameter("cache_condition", "cold_per_query");
    for experiment in [Experiment::fitz(), Experiment::cassie()] {
        experiment.run(ctx);
    }
}
