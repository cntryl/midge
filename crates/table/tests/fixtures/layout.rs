//! Shared input and correctness checks for the SST layout comparisons.
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, FsPath, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use cntryl_midge_table::sst::{
    fs::{finish_writer_to_path, SstFileIo},
    v6, FsSstFactoryIo, SstFactory,
};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::sync::Arc;
use tempfile::TempDir;

pub const KEYS: u64 = 65_536;
const VERSIONS: u64 = 8_192;
const VALUE_LEN: usize = 100;
pub const V5: &str = "control.sst";
pub const V6: &str = "partitioned-v6.sst";
pub const TABLE: [u8; 16] = [6; 16];

pub struct Fixture {
    pub directory: TempDir,
    pub fs: Arc<dyn Fs>,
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
        let covered = key(KEYS * 2 + 1);
        let expires = key(KEYS * 2 + 2);
        let deletion = RangeTombstone::new(covered.to_vec(), expires.to_vec(), 9);
        let rows = (0..KEYS)
            .map(|id| (key(id * 2), id + 1))
            .chain((1..=VERSIONS).rev().map(|seq| (history, seq)))
            .chain([(covered, 7), (expires, 8), (expires, 3)])
            .map(|(key, sequence)| {
                let expiration = (key == expires && sequence == 8).then_some(20);
                let mut value = vec![0; VALUE_LEN];
                rng.fill_bytes(&mut value);
                writer
                    .add_sorted_with_meta(&key, Some(&value), sequence, EntryType::Put, expiration)
                    .expect("write V5 control");
                v6::Point {
                    key: key.to_vec(),
                    sequence,
                    value: Some(value),
                    op_type: EntryType::Put,
                    expiration,
                }
            });
        let mut sink = std::fs::File::create(directory.path().join(V6)).expect("V6 fixture");
        v6::Builder {
            table: TABLE,
            family: 0,
            page_bytes: block_size,
            compression: cntryl_midge_core::codec::CompressionPolicy::default(),
        }
        .write(&mut sink, rows, &[deletion])
        .expect("write V6");
        drop(sink);
        writer
            .add_range_tombstone(&covered, &expires, 9)
            .expect("write V5 range");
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
        let checked = fixture.v6();
        checked.verify().expect("verify all V6 frames");
        assert_eq!(
            checked.get(&covered, 9, 20).unwrap(),
            KeyState::Tombstone(9)
        );
        assert_eq!(
            checked.get(&expires, 9, 20).unwrap(),
            KeyState::Tombstone(8)
        );
        assert!(matches!(
            checked.get(&covered, 8, 20).unwrap(),
            KeyState::Value(_, 7, ..)
        ));
        assert!(matches!(
            checked.get(&expires, 9, 19).unwrap(),
            KeyState::Value(_, 8, ..)
        ));
        drop(checked);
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
        self.with_budget(ResourceBudget::new(48 * 1024 * 1024))
    }

    pub fn with_budget(&self, budget: ResourceBudget) -> v6::Reader<'_> {
        let file = self.fs.open_read(&FsPath::new(V6)).expect("open V6 file");
        v6::Reader::open(file, TABLE, 0, budget.into()).expect("open V6")
    }

    pub fn open(&self, partitioned: bool) -> Reader<'_> {
        if partitioned {
            Reader::Partitioned(self.v6().without_cache())
        } else {
            Reader::V5(SstFileIo::open(V5, self.fs.clone()).expect("open V5 reader"))
        }
    }

    pub fn size(&self, partitioned: bool) -> u64 {
        let file = if partitioned { V6 } else { V5 };
        std::fs::metadata(self.directory.path().join(file))
            .unwrap()
            .len()
    }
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
