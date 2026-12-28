//! Shared input and correctness checks for the SST layout comparisons.
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, FsPath, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_table::sst::{
    fs::{finish_writer_to_path, SstFileIo},
    v6, FsSstFactoryIo, SstFactory,
};
use cntryl_stress::{ObservationDirection, ObservationUnit, StressContext};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::sync::Arc;
use tempfile::TempDir;

pub const KEYS: u64 = 65_536;
const VERSIONS: u64 = 8_192;
const VALUE_LEN: usize = 100;
const V5: &str = "control.sst";
const V6: &str = "partitioned-v6.sst";
const TABLE: [u8; 16] = [6; 16];

pub struct Fixture {
    directory: TempDir,
    fs: Arc<dyn Fs>,
    pub probes: Vec<[u8; 16]>,
    pub history: [u8; 16],
}

pub fn key(id: u64) -> [u8; 16] {
    let mut key = *b"customer00000000";
    key[8..].copy_from_slice(&id.to_be_bytes());
    key
}

impl Fixture {
    pub fn new(block_size: usize) -> Self {
        let directory = tempfile::tempdir().expect("SST directory");
        let fs = Arc::new(RealFs::new(directory.path()).expect("open SST directory"));
        let factory = FsSstFactoryIo::new(fs.clone(), block_size);
        let mut writer = factory.create().expect("SST writer");
        let mut rng = StdRng::seed_from_u64(0x5e11_0001);
        let history = key(KEYS * 2);
        let rows = (0..KEYS)
            .map(|id| (key(id * 2), id + 1))
            .chain((1..=VERSIONS).rev().map(|seq| (history, seq)))
            .map(|(key, sequence)| {
                let mut value = vec![0; VALUE_LEN];
                rng.fill_bytes(&mut value);
                writer
                    .add_sorted_with_meta(&key, Some(&value), sequence, EntryType::Put, None)
                    .expect("write V5 control");
                v6::Point {
                    key: key.to_vec(),
                    sequence,
                    value: Some(value),
                    op_type: EntryType::Put,
                    expiration: None,
                }
            });
        let mut sink = std::fs::File::create(directory.path().join(V6)).expect("V6 fixture");
        v6::Builder {
            table: TABLE,
            family: 0,
            page_bytes: block_size,
            compression: cntryl_midge_core::codec::CompressionPolicy::default(),
        }
        .write(&mut sink, rows, &[])
        .expect("write V6");
        drop(sink);
        finish_writer_to_path(writer, &directory.path().join(V5)).expect("finalize SST");
        let probes = (0..512_u64)
            .map(|i| key((i * 7_919 % KEYS) * 2 + i % 2))
            .collect();
        let fixture = Self {
            directory,
            fs,
            probes,
            history,
        };
        let v5 = fixture.open(false);
        fixture.v6().verify().expect("verify all V6 frames");
        let trial = fixture.open(true);
        for (i, key) in fixture.probes.iter().enumerate() {
            let control = v5.get(key, u64::MAX).0;
            assert_eq!(matches!(control, KeyState::Absent), i % 2 == 1);
            assert_eq!(trial.get(key, u64::MAX).0, control);
        }
        for snapshot in [1, VERSIONS / 2, VERSIONS, u64::MAX] {
            assert_eq!(
                trial.get(&history, snapshot).0,
                v5.get(&history, snapshot).0
            );
        }
        drop((v5, trial));
        fixture
    }

    pub fn v6(&self) -> v6::Reader<'_> {
        let file = self.fs.open_read(&FsPath::new(V6)).expect("open V6 file");
        v6::Reader::open(file, TABLE, 0, ResourceBudget::new(48 * 1024 * 1024).into())
            .expect("open V6")
    }

    pub fn open(&self, partitioned: bool) -> Reader<'_> {
        if partitioned {
            Reader::Partitioned(self.v6().without_cache())
        } else {
            Reader::V5(SstFileIo::open(V5, self.fs.clone()).expect("open V5 reader"))
        }
    }

    pub fn record_size(&self, ctx: &mut StressContext, partitioned: bool) {
        let file = if partitioned { V6 } else { V5 };
        let size = std::fs::metadata(self.directory.path().join(file))
            .unwrap()
            .len();
        let reader = self.open(partitioned);
        observation(ctx, "sst_bytes", size, ObservationUnit::Bytes);
        observation(
            ctx,
            "metadata_on_open",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        reader.get(&self.probes[0], u64::MAX);
        if let Reader::Partitioned(reader) = &reader {
            observation(
                ctx,
                "v6_first_decoded_data_bytes",
                reader.read_counts().2,
                ObservationUnit::Bytes,
            );
        }
        observation(
            ctx,
            "metadata_after_first",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        for key in &self.probes[1..32] {
            reader.get(key, u64::MAX);
        }
        observation(
            ctx,
            "metadata_after_mixed",
            reader.metadata_bytes(),
            ObservationUnit::Bytes,
        );
        let (_, pages) = reader.get(&self.history, 1);
        observation(
            ctx,
            "oldest_snapshot_data_pages",
            pages,
            ObservationUnit::Count,
        );
    }
}

fn observation(ctx: &mut StressContext, name: &str, value: u64, unit: ObservationUnit) {
    ctx.record_observation(
        name,
        f64::from(u32::try_from(value).unwrap()),
        unit,
        ObservationDirection::Informational,
    );
}

pub enum Reader<'a> {
    V5(SstFileIo),
    Partitioned(v6::Reader<'a>),
}

impl Reader<'_> {
    pub fn get(&self, key: &[u8], snapshot: u64) -> (KeyState, u64) {
        match self {
            Self::V5(reader) => {
                let (state, work) = reader.get_raw_state_at_with_stats(key, snapshot).unwrap();
                // V5 counts the index as a block even when it was already resident.
                (state, work.blocks_read.saturating_sub(1))
            }
            Self::Partitioned(reader) => {
                let before = reader.read_counts().1;
                let result = reader.get(key, snapshot, 0).unwrap();
                (result, reader.read_counts().1 - before)
            }
        }
    }

    pub fn metadata_bytes(&self) -> u64 {
        match self {
            Self::V5(reader) => reader.point_metadata_bytes().unwrap(),
            Self::Partitioned(reader) => reader.read_counts().0,
        }
    }
}
