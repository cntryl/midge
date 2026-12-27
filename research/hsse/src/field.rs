use crate::{gold, Error, Key, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Learning {
    Fixed,
    Exact,
    Gold,
}

enum Signal {
    Exact(u128),
    Gold(Box<[i8; gold::SPECTRUM_LANES]>),
}

struct Group {
    frequency: u8,
    signal: Signal,
}

struct Observation {
    slot: u128,
    code: [i8; gold::SPECTRUM_LANES],
    keys: Vec<Key>,
    bytes: usize,
}

/// One record key is a group. A page contributes once per distinct group.
/// A 127-page maximum keeps every signed lane in [-127, 127] even on collision.
pub struct Trainer {
    learning: Learning,
    seed: u64,
    next: u64,
    window: usize,
    budget: usize,
    used: usize,
    groups: BTreeMap<Key, Group>,
    pages: VecDeque<Observation>,
}

impl Trainer {
    /// # Errors
    /// The window must hold between 1 and 127 completed pages.
    pub fn new(learning: Learning, seed: u64, window: usize, budget: usize) -> Result<Self> {
        if !(1..=127).contains(&window) {
            return Err(Error::Invalid("window must be in 1..=127"));
        }
        Ok(Self {
            learning,
            seed,
            window,
            budget,
            next: 0,
            used: 0,
            groups: BTreeMap::new(),
            pages: VecDeque::new(),
        })
    }

    #[must_use]
    pub fn used_bytes(&self) -> usize {
        self.used
    }

    #[must_use]
    pub fn frequency(&self, key: &[u8]) -> u8 {
        self.groups.get(key).map_or(0, |group| group.frequency)
    }

    #[must_use]
    pub fn affinity(&self, a: &[u8], b: &[u8]) -> i32 {
        let (Some(a), Some(b)) = (self.groups.get(a), self.groups.get(b)) else {
            return 0;
        };
        match (&a.signal, &b.signal) {
            (Signal::Exact(a), Signal::Exact(b)) => (a & b).count_ones().cast_signed(),
            (Signal::Gold(a), Signal::Gold(b)) => gold::dot(a, b),
            _ => unreachable!("one representation per field"),
        }
    }

    // Charge each retained key for the log, a group, its lanes and tree
    // overhead, even if the key already has a group. Both learners get the
    // same window under memory pressure.
    fn charge(keys: &BTreeSet<Key>) -> usize {
        2 * size_of::<Observation>()
            + keys
                .iter()
                .map(|key| gold::SPECTRUM_LANES + 256 + 2 * key.len())
                .sum::<usize>()
    }

    pub(crate) fn observe(&mut self, keys: BTreeSet<Key>) -> Result<()> {
        let bytes = Self::charge(&keys);
        if bytes > self.budget {
            return Err(Error::Budget);
        }
        let next = self.next.checked_add(1).ok_or(Error::Overflow)?;
        while self.pages.len() == self.window || self.used > self.budget - bytes {
            self.expire();
        }
        let mut id = [0; 16];
        id[..8].copy_from_slice(&self.seed.to_le_bytes());
        id[8..].copy_from_slice(&self.next.to_le_bytes());
        let page = Observation {
            slot: 1 << (self.next % self.window as u64),
            code: gold::code(&id),
            keys: keys.into_iter().collect(),
            bytes,
        };
        self.next = next;
        for key in &page.keys {
            let group = self.groups.entry(key.clone()).or_insert_with(|| Group {
                frequency: 0,
                signal: match self.learning {
                    Learning::Gold => Signal::Gold(Box::new([0; gold::SPECTRUM_LANES])),
                    Learning::Exact | Learning::Fixed => Signal::Exact(0),
                },
            });
            group.frequency += 1;
            match &mut group.signal {
                Signal::Exact(bits) => *bits |= page.slot,
                Signal::Gold(lanes) => {
                    for (lane, chip) in lanes.iter_mut().zip(page.code) {
                        *lane += chip;
                    }
                }
            }
        }
        self.used += bytes;
        self.pages.push_back(page);
        Ok(())
    }

    fn expire(&mut self) {
        let page = self
            .pages
            .pop_front()
            .expect("a page is available to retire");
        self.used -= page.bytes;
        for key in page.keys {
            let group = self.groups.get_mut(&key).expect("retained group");
            group.frequency -= 1;
            if group.frequency == 0 {
                self.groups.remove(&key);
                continue;
            }
            match &mut group.signal {
                Signal::Exact(bits) => *bits &= !page.slot,
                Signal::Gold(lanes) => {
                    for (lane, chip) in lanes.iter_mut().zip(page.code) {
                        *lane -= chip;
                    }
                }
            }
        }
    }

    pub(crate) fn adaptive(&self) -> bool {
        self.learning != Learning::Fixed
    }
}
