//! Shared input and correctness checks for the SST layout comparisons.
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, FsPath, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use cntryl_midge_table::sst::v12;
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::TempDir;

pub const KEYS: u64 = 65_536;
const VERSIONS: u64 = 8_192;
const VALUE_LEN: usize = 100;
pub const V12: &str = "partitioned-v12.sst";
pub const TABLE: [u8; 16] = [6; 16];

pub struct Fixture {
    pub directory: TempDir,
    pub fs: Arc<dyn Fs>,
    pub probes: Vec<[u8; 16]>,
    pub history: [u8; 16],
    /// Every written version by key, newest first: the rows a reader must
    /// return, kept independently of the table.
    written: BTreeMap<[u8; 16], Vec<Version>>,
}

struct Version {
    sequence: u64,
    value: Vec<u8>,
    expiration: Option<u64>,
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
        let mut rng = StdRng::seed_from_u64(0x5e11_0001);
        let history = key(KEYS * 2);
        let covered = key(KEYS * 2 + 1);
        let expires = key(KEYS * 2 + 2);
        let deletion = RangeTombstone::new(covered.to_vec(), expires.to_vec(), 9);
        let mut written = BTreeMap::<_, Vec<Version>>::new();
        let rows = (0..KEYS)
            .map(|id| (key(id * 2), id + 1))
            .chain((1..=VERSIONS).rev().map(|seq| (history, seq)))
            .chain([(covered, 7), (expires, 8), (expires, 3)])
            .map(|(key, sequence)| {
                let expiration = (key == expires && sequence == 8).then_some(20);
                let mut value = vec![0; VALUE_LEN];
                rng.fill_bytes(&mut value);
                written.entry(key).or_default().push(Version {
                    sequence,
                    value: value.clone(),
                    expiration,
                });
                v12::Point {
                    key: key.to_vec(),
                    sequence,
                    value: Some(value),
                    op_type: EntryType::Put,
                    expiration,
                }
            });
        let mut sink = std::fs::File::create(directory.path().join(V12)).expect("V12 fixture");
        v12::Builder {
            table: TABLE,
            family: 0,
            page_bytes: block_size,
            compression: cntryl_midge_core::codec::CompressionPolicy::default(),
        }
        .write(&mut sink, rows, &[deletion])
        .expect("write V12");
        drop(sink);
        let probes = (0..512_u64)
            .map(|i| key((i * 7_919 % KEYS) * 2 + i % 2))
            .collect();
        let fixture = Self {
            directory,
            fs,
            probes,
            history,
            written,
        };
        let checked = fixture.v12();
        checked.verify().expect("verify all V12 frames");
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
        let scanned = checked
            .state_scan(None, Some(key(64).to_vec()), false, u64::MAX, 20)
            .expect("scan the first rows")
            .map(|row| row.expect("row"));
        assert!(scanned.eq(fixture.rows(None, Some(&key(64)), false, u64::MAX, 20)));
        drop(checked);
        let trial = fixture.open();
        for (i, key) in fixture.probes.iter().enumerate() {
            let expected = fixture.state(key, u64::MAX);
            assert_eq!(matches!(expected, KeyState::Absent), i % 2 == 1);
            assert_eq!(point(&trial, key, u64::MAX).0, expected);
        }
        for snapshot in [1, VERSIONS / 2, VERSIONS, u64::MAX] {
            assert_eq!(
                point(&trial, &history, snapshot).0,
                fixture.state(&history, snapshot)
            );
        }
        drop(trial);
        fixture
    }

    pub fn v12(&self) -> v12::Reader<'_> {
        self.with_budget(ResourceBudget::new(48 * 1024 * 1024))
    }

    pub fn with_budget(&self, budget: ResourceBudget) -> v12::Reader<'_> {
        let file = self.fs.open_read(&FsPath::new(V12)).expect("open V12 file");
        v12::Reader::open(file, TABLE, 0, budget.into()).expect("open V12")
    }

    /// A reader that keeps no pages between lookups.
    pub fn open(&self) -> v12::Reader<'_> {
        self.v12().without_cache()
    }

    pub fn size(&self) -> u64 {
        std::fs::metadata(self.directory.path().join(V12))
            .unwrap()
            .len()
    }

    /// The point state a lookup at `snapshot` must see, before TTL and range
    /// deletes are applied.
    pub fn state(&self, key: &[u8], snapshot: u64) -> KeyState {
        let visible = <[u8; 16]>::try_from(key)
            .ok()
            .and_then(|key| self.written.get(&key))
            .and_then(|versions| versions.iter().find(|v| v.sequence <= snapshot));
        visible.map_or(KeyState::Absent, |version| {
            KeyState::Value(
                version.value.clone().into(),
                version.sequence,
                version.expiration,
                EntryType::Put,
            )
        })
    }

    /// The rows a snapshot scan of `[start, end)` must return at `now`.
    pub fn rows(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        reverse: bool,
        snapshot: u64,
        now: u64,
    ) -> Vec<(bytes::Bytes, KeyState)> {
        let mut rows = self
            .written
            .keys()
            .filter(|key| start.is_none_or(|start| key.as_slice() >= start))
            .filter(|key| end.is_none_or(|end| key.as_slice() < end))
            .filter_map(|key| {
                let state = match self.state(key, snapshot) {
                    KeyState::Absent => return None,
                    KeyState::Value(_, sequence, Some(expiry), _) if expiry <= now => {
                        KeyState::Tombstone(sequence)
                    }
                    state => state,
                };
                Some((bytes::Bytes::copy_from_slice(key), state))
            })
            .collect::<Vec<_>>();
        if reverse {
            rows.reverse();
        }
        rows
    }
}

/// One lookup and the data pages it had to read.
pub fn point(reader: &v12::Reader<'_>, key: &[u8], snapshot: u64) -> (KeyState, u64) {
    let before = reader.read_counts().1;
    let state = reader.get(key, snapshot, 0).unwrap();
    (state, reader.read_counts().1 - before)
}
