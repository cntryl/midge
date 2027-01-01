use cntryl_midge::{
    Bytes, Engine, MemoryBudget, OpenOptions, OpenOptionsBuilder, Transaction, TransactionMode,
    WriteOptions,
};
use cntryl_stress::{
    black_box, LogicalUnit, ObservationDirection, ObservationUnit, OperationOutcome, StressContext,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::time::{Duration, Instant};

const SIZES: [u16; 4] = [1, 8, 32, 128];
const ROWS_PER_PAGE: u16 = 4;
const SCATTER_STRIDE: u16 = ROWS_PER_PAGE * 2;
const ROWS: u16 = 128 * SCATTER_STRIDE;

pub fn run(ctx: &mut StressContext, profile: &str, builder: OpenOptionsBuilder, scattered: bool) {
    let cold = profile == "simulated_cloud_cold";
    let persistent = profile != "memory_warm";
    let options = builder
        .memory_budget(MemoryBudget::Bytes(256 * 1024 * 1024))
        .background_compaction_for_testing(false)
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    seed(
        &engine,
        options.derived_for_testing().block,
        persistent,
        cold,
    );
    if cold {
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        measure_matrix(ctx, profile, scattered, None, &options);
    } else {
        measure_matrix(ctx, profile, scattered, Some(&engine), &options);
    }
}

fn seed(engine: &Engine, page_bytes: usize, persistent: bool, cloud: bool) {
    let commit = if cloud {
        WriteOptions::strict()
    } else {
        WriteOptions::buffered()
    };
    let block_payload = page_bytes / usize::from(ROWS_PER_PAGE) - 256;
    let value_bytes = if persistent { block_payload } else { 64 };
    for start in (0..ROWS).step_by(64) {
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        for index in start..(start + 64).min(ROWS) {
            tx.put(
                index.to_be_bytes().to_vec(),
                vec![index.to_le_bytes()[0]; value_bytes],
                None,
            )
            .unwrap();
        }
        tx.commit(commit).unwrap();
    }
    if persistent {
        // Keep all measured data frames outside the cached tail. The normal
        // point directories fit after this final, uncompressible singleton.
        let mut sentinel = vec![0; page_bytes * 2];
        StdRng::seed_from_u64(17).fill(sentinel.as_mut_slice());
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"tail".to_vec(), sentinel, None).unwrap();
        tx.commit(commit).unwrap();
        engine
            .flush_cf(&engine.get_column_family("default").unwrap())
            .unwrap();
    }
}

fn measure_matrix(
    ctx: &mut StressContext,
    profile: &str,
    scattered: bool,
    warm: Option<&Engine>,
    options: &OpenOptions,
) {
    ctx.parameter("storage_profile", profile);
    ctx.parameter("layout", if scattered { "scattered" } else { "clustered" });
    for size in SIZES {
        let keys: Vec<_> = (0..size)
            .map(|index| {
                if scattered {
                    index * SCATTER_STRIDE
                } else {
                    index
                }
            })
            .map(u16::to_be_bytes)
            .collect();
        let workload = Workload {
            keys: keys.iter().map(<[u8; 2]>::as_slice).collect(),
            scattered,
        };
        for batch in [false, true] {
            let name = format!("{}_{size}", if batch { "batch_get" } else { "get" });
            let samples = if warm.is_some() { 512 } else { 32 };
            let mut measurements = Measurements::default();
            if let Some(engine) = warm {
                let tx = engine.begin_tx(0, TransactionMode::ReadOnly).unwrap();
                workload.check(&workload.read(&tx, batch));
                let before = counters(engine);
                for _ in 0..samples {
                    measurements.time(&workload, &tx, batch);
                }
                assert_eq!(
                    counters(engine),
                    before,
                    "the warm fixture must stay resident"
                );
            } else {
                for _ in 0..samples {
                    let sample = cold_sample(options, &workload, batch, &mut measurements);
                    measurements.requests += sample.0;
                    measurements.bytes += sample.1;
                    measurements.decodes += sample.2;
                }
            }
            measurements.report(ctx, name, u64::from(size) * samples);
            ctx.parameter("batch_size", size);
        }
    }
}

fn cold_sample(
    options: &OpenOptions,
    workload: &Workload<'_>,
    batch: bool,
    measurements: &mut Measurements,
) -> (u64, u64, u64) {
    let mut engine = Engine::open(options.clone()).unwrap();
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    let before = counters(&engine);
    let result = measurements.time(workload, &tx, batch);
    let after = counters(&engine);
    workload.check(&result);
    let pages = if workload.scattered {
        workload.keys.len()
    } else {
        workload.keys.len().div_ceil(usize::from(ROWS_PER_PAGE))
    } as u64;
    let expected_requests = if batch && !workload.scattered {
        1
    } else {
        pages
    };
    let sample = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    assert_eq!(sample.0, expected_requests, "cold provider range requests");
    assert_eq!(sample.2, pages, "cold physical data-page decodes");
    drop((result, tx));
    engine.shutdown(Duration::from_secs(30)).unwrap();
    sample
}

fn counters(engine: &Engine) -> (u64, u64, u64) {
    let snapshot = engine.read_path_diagnostics_snapshot_for_benchmarks();
    (
        snapshot.remote_range_requests_total,
        snapshot.remote_range_bytes_total,
        snapshot.data_blocks_read,
    )
}

struct Workload<'a> {
    keys: Vec<&'a [u8]>,
    scattered: bool,
}

impl Workload<'_> {
    fn read(&self, tx: &Transaction, batch: bool) -> Vec<Option<Bytes>> {
        if batch {
            tx.batch_get(black_box(&self.keys)).unwrap()
        } else {
            black_box(&self.keys)
                .iter()
                .map(|key| tx.get(key).unwrap())
                .collect()
        }
    }

    fn check(&self, result: &[Option<Bytes>]) {
        assert_eq!(result.len(), self.keys.len());
        for (value, key) in result.iter().zip(&self.keys) {
            assert_eq!(value.as_ref().unwrap()[0], key[1]);
        }
    }
}

#[derive(Default)]
struct Measurements {
    latencies: Vec<Duration>,
    requests: u64,
    bytes: u64,
    decodes: u64,
}

impl Measurements {
    fn time(
        &mut self,
        workload: &Workload<'_>,
        tx: &Transaction,
        batch: bool,
    ) -> Vec<Option<Bytes>> {
        let started = Instant::now();
        let result = black_box(workload.read(tx, batch));
        self.latencies.push(started.elapsed());
        result
    }

    fn report(mut self, ctx: &mut StressContext, name: String, keys: u64) {
        self.latencies.sort_unstable();
        let quantile =
            |percent: usize| self.latencies[(self.latencies.len() * percent).div_ceil(100) - 1];
        ctx.record_external_outcome(
            name,
            self.latencies.iter().sum(),
            LogicalUnit::new("key"),
            OperationOutcome::success(keys),
        );
        for latency in &self.latencies {
            ctx.record_latency(*latency);
        }
        for (name, value, unit) in [
            (
                "batch_p50",
                quantile(50).as_secs_f64() * 1e6,
                ObservationUnit::Microseconds,
            ),
            (
                "batch_p99",
                quantile(99).as_secs_f64() * 1e6,
                ObservationUnit::Microseconds,
            ),
            (
                "provider_requests",
                counter(self.requests),
                ObservationUnit::Count,
            ),
            (
                "provider_bytes",
                counter(self.bytes),
                ObservationUnit::Bytes,
            ),
            (
                "physical_page_decodes",
                counter(self.decodes),
                ObservationUnit::Count,
            ),
        ] {
            ctx.record_observation(name, value, unit, ObservationDirection::Informational);
        }
    }
}

fn counter(value: u64) -> f64 {
    f64::from(u32::try_from(value).expect("fixture counts fit in u32"))
}
