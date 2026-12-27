use super::files::Files;
use super::provider::Provider;
use super::workload::{Answer, Read, Workload};
use super::{measure, Sample, MEMORY};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MemoryBudget, OpenOptions, TransactionMode,
    WriteOptions,
};
use cntryl_midge_core::io::RealFs;
use hsse::{Metrics, Mutation};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

pub struct Baseline {
    pub cache_bytes: usize,
    pub train: Vec<Answer>,
    pub held_out: Vec<Vec<Answer>>,
    pub samples: Vec<[Sample; 2]>,
}

/// The placement comparison needs only an answer oracle. All measured
/// requests come from the HSSE engines under identical cache conditions.
pub fn oracle(
    workload: Workload,
    reads: impl Iterator<Item = Read>,
) -> (usize, HashMap<Read, Answer>) {
    let root = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(root.path())
        .memory_budget(MemoryBudget::Bytes(MEMORY))
        .background_compaction(false)
        .build()
        .unwrap();
    let cache_bytes = options.block_cache_size();
    let mut engine = Engine::open(options).unwrap();
    let cf = engine.create_column_family("data").unwrap();
    apply(&engine, workload, 0, WriteOptions::sync());
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    let mut answers = HashMap::new();
    for read in reads {
        answers.entry(read).or_insert_with(|| read.run(&mut &tx));
    }
    drop(tx);
    engine.shutdown(Duration::from_secs(60)).unwrap();
    (cache_bytes, answers)
}

struct Cloud {
    store: Arc<Provider>,
    written: Arc<AtomicU64>,
    root: tempfile::TempDir,
}

impl Cloud {
    fn open(&self, generation: usize) -> (Engine, usize) {
        let path = self.root.path().join(generation.to_string());
        let files = Files {
            fs: RealFs::new(&path).unwrap(),
            written: self.written.clone(),
        };
        let options = OpenOptions::cloud(
            &path,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "beam/",
            ),
        )
        .memory_budget(MemoryBudget::Bytes(MEMORY))
        .background_compaction(false)
        .filesystem_for_testing(Arc::new(files))
        .object_store_for_testing(self.store.clone())
        .build()
        .unwrap();
        let cache_bytes = options.block_cache_size();
        (Engine::open(options).unwrap(), cache_bytes)
    }

    fn metrics(&self) -> Metrics {
        let mut metrics = self.store.metrics();
        metrics.written += self.written.load(Ordering::Relaxed);
        metrics
    }
}

fn apply(engine: &Engine, workload: Workload, stage: usize, options: WriteOptions) {
    let cf = engine.get_column_family("data").unwrap();
    for batch in workload.batches(stage) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        for mutation in batch {
            match mutation {
                Mutation::Put(key, value, ttl) => tx.put(key, value, ttl),
                Mutation::Delete(key) => tx.delete(key),
                Mutation::DeleteRange(start, end) => tx.delete_range(start, end),
            }
            .unwrap();
        }
        tx.commit(options).unwrap();
    }
    engine.flush_cf(&cf).unwrap();
}

pub fn run(workload: Workload, training: &[Read], held: &[Read]) -> Baseline {
    let cloud = Cloud {
        root: tempfile::tempdir().unwrap(),
        store: Arc::new(Provider::new()),
        written: Arc::default(),
    };
    let (mut engine, cache_bytes) = cloud.open(0);
    let cf = engine.create_column_family("data").unwrap();
    let mut baseline = Baseline {
        cache_bytes,
        train: Vec::new(),
        held_out: Vec::new(),
        samples: Vec::new(),
    };
    for stage in 0..workload.stages() {
        apply(&engine, workload, stage, WriteOptions::cloud_strict());
        if stage == 0 {
            let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
            baseline.train = training.iter().map(|read| read.run(&mut &tx)).collect();
        }
        engine.shutdown(Duration::from_secs(60)).unwrap();
        drop(engine);
        // A fresh cache path guarantees a cold provider pass even after training.
        engine = cloud.open(stage + 1).0;
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        let mut answers = Vec::new();
        let cold = measure(
            held,
            || cloud.metrics(),
            |_, read| {
                answers.push(read.run(&mut &tx));
            },
        );
        let warm = measure(
            held,
            || cloud.metrics(),
            |i, read| {
                assert_eq!(read.run(&mut &tx), answers[i], "Midge {read:?}");
            },
        );
        drop(tx);
        baseline.held_out.push(answers);
        baseline.samples.push([cold, warm]);
    }
    engine.shutdown(Duration::from_secs(60)).unwrap();
    cloud.store.verify_counts();
    baseline
}
