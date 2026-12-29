//! Deterministic point-only input shared by both sides of the warm lookup comparison.
use cntryl_midge_core::types::{EntryType, KeyState};
use rand::{rngs::StdRng, Rng, SeedableRng};

pub const PAGE_BYTES: usize = 64 * 1024;
pub const DATA_CACHE_BYTES: usize = 12 * 1024 * 1024;
pub const READ_BUDGET_BYTES: usize = DATA_CACHE_BYTES * 4;
pub const SNAPSHOT: u64 = u64::MAX;
const KEYS: u64 = 65_536;
const VALUE_LEN: usize = 100;

pub struct Rows(Vec<[u8; VALUE_LEN]>);

impl Rows {
    pub fn new() -> Self {
        let mut rng = StdRng::seed_from_u64(0x5e11_0001);
        Self(
            (0..KEYS)
                .map(|_| {
                    let mut value = [0; VALUE_LEN];
                    rng.fill_bytes(&mut value);
                    value
                })
                .collect(),
        )
    }

    pub fn written(&self) -> impl Iterator<Item = ([u8; 16], u64, &[u8; VALUE_LEN])> {
        (0..KEYS)
            .zip(&self.0)
            .map(|(id, value)| (key(id * 2), id + 1, value))
    }

    /// Warm the full mixed batch and check its state against the input rows.
    pub fn warm(&self, lookup: impl Fn(&[u8]) -> (KeyState, u64)) -> Vec<[u8; 16]> {
        (0..512)
            .map(|index| {
                let id = index * 7_919 % KEYS;
                let probe = key(id * 2 + index % 2);
                let (state, blocks) = lookup(&probe);
                if index % 2 == 0 {
                    let expected = &self.0[usize::try_from(id).unwrap()];
                    assert!(
                        matches!(state, KeyState::Value(bytes, sequence, None, EntryType::Put)
                            if bytes.as_ref() == expected && sequence == id + 1),
                        "wrong point state for key {id}"
                    );
                    assert!(blocks > 0, "a hit must visit a logical block");
                } else {
                    assert_eq!(state, KeyState::Absent, "odd key for row {id} is absent");
                }
                probe
            })
            .collect()
    }
}

fn key(id: u64) -> [u8; 16] {
    let mut key = *b"customer00000000";
    key[8..].copy_from_slice(&id.to_be_bytes());
    key
}
