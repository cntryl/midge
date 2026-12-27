use super::{Location, Record, Store, Strip, View};
use crate::{Error, Key, Result, Trainer};
use std::collections::BTreeMap;

const TARGET: usize = 64 * 1024;
const TRAILER: usize = size_of::<u32>();

pub(super) fn partition(
    records: impl Iterator<Item = Record>,
    partition: fn(&[u8]) -> u32,
) -> BTreeMap<u32, Vec<Record>> {
    let mut parts = BTreeMap::<_, Vec<_>>::new();
    for record in records {
        parts
            .entry(partition(&record.key))
            .or_default()
            .push(record);
    }
    parts
}

struct Group {
    key: Key,
    seq: u64,
    bytes: Vec<u8>,
}

impl Group {
    fn encode(record: Record) -> Result<Self> {
        let bytes = rmp_serde::to_vec(&record)?;
        Ok(Self {
            key: record.key,
            seq: record.seq,
            bytes,
        })
    }
}

#[derive(Default)]
pub(super) struct Slab {
    bytes: Vec<u8>,
    pending: Vec<Pending>,
    reused: u64,
}

struct Pending {
    offset: usize,
    len: usize,
    checksum: u32,
    keys: Vec<(Key, u64)>,
    purpose: Purpose,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Append,
    Replace,
    Copy,
}

impl Slab {
    pub fn pack(
        &mut self,
        records: Vec<Record>,
        trainer: Option<&Trainer>,
        view: &View,
        purpose: Purpose,
    ) -> Result<()> {
        let mut groups = records
            .into_iter()
            .map(Group::encode)
            .collect::<Result<Vec<_>>>()?;
        let trainer = trainer.filter(|field| field.adaptive());
        while !groups.is_empty() {
            let mut selected = select(&mut groups, trainer);
            // Order within a strip is independent of the seed that selected it.
            selected.sort_unstable_by(|a, b| a.key.cmp(&b.key));
            if purpose != Purpose::Append && reusable(&selected, view, purpose == Purpose::Copy) {
                self.reused += 1;
            } else {
                self.append(selected, purpose);
            }
        }
        Ok(())
    }

    fn append(&mut self, groups: Vec<Group>, purpose: Purpose) {
        let offset = self.bytes.len();
        let mut keys = Vec::with_capacity(groups.len());
        for group in groups {
            self.bytes.extend_from_slice(&group.bytes);
            keys.push((group.key, group.seq));
        }
        let checksum = crc32c::crc32c(&self.bytes[offset..]);
        self.bytes.extend_from_slice(&checksum.to_le_bytes());
        let len = self.bytes.len() - offset;
        self.pending.push(Pending {
            offset,
            len,
            checksum,
            keys,
            purpose,
        });
    }

    pub fn attach(self, view: &mut View, store: &mut Store, next_strip: &mut u64) -> Result<()> {
        store.metrics.reused_strips += self.reused;
        if self.pending.is_empty() {
            return Ok(());
        }
        let file = store.put(&self.bytes, false)?;
        let object = file.object;
        view.files.insert(object.id, file);
        for pending in self.pending {
            let id = *next_strip;
            *next_strip = id.checked_add(1).ok_or(Error::Overflow)?;
            let seqs = pending.keys.iter().map(|(_, seq)| *seq);
            let strip = Strip {
                object,
                offset: pending.offset as u64,
                len: pending.len,
                checksum: pending.checksum,
                low: pending.keys.first().unwrap().0.clone(),
                high: pending.keys.last().unwrap().0.clone(),
                first_seq: seqs.clone().min().unwrap(),
                last_seq: seqs.max().unwrap(),
                records: pending.keys.len(),
            };
            view.strips.insert(id, strip);
            if pending.purpose == Purpose::Copy {
                store.metrics.copies += pending.len as u64;
            }
            for (slot, (key, seq)) in pending.keys.into_iter().enumerate() {
                let entry = view.directory.get_mut(&key).expect("directory key");
                let location = Location {
                    strip: id,
                    slot,
                    seq,
                };
                if pending.purpose == Purpose::Copy {
                    entry.copy = Some(location);
                } else {
                    if pending.purpose == Purpose::Replace {
                        entry.versions.clear();
                    }
                    entry.versions.push(location);
                }
            }
        }
        Ok(())
    }
}

fn select(groups: &mut Vec<Group>, trainer: Option<&Trainer>) -> Vec<Group> {
    let seed = trainer.map_or(0, |field| {
        groups
            .iter()
            .enumerate()
            .max_by_key(|(i, group)| (field.frequency(&group.key), std::cmp::Reverse(*i)))
            .unwrap()
            .0
    });
    let first = groups.remove(seed);
    let mut remaining = TARGET.saturating_sub(TRAILER + first.bytes.len());
    let mut selected = vec![first];
    if remaining == 0 {
        return selected;
    }
    let mut candidates: Vec<_> = groups
        .iter()
        .enumerate()
        .filter_map(|(i, group)| {
            let score = match trainer {
                Some(field) if field.frequency(&selected[0].key) != 0 => {
                    let score = field.affinity(&selected[0].key, &group.key);
                    if score <= 0 && field.frequency(&group.key) != 0 {
                        return None;
                    }
                    score
                }
                _ => 0,
            };
            Some((std::cmp::Reverse(score), i))
        })
        .collect();
    candidates.sort_unstable();
    let mut take = vec![false; groups.len()];
    for (_, i) in candidates {
        if groups[i].bytes.len() <= remaining {
            take[i] = true;
            remaining -= groups[i].bytes.len();
        }
    }
    let mut i = 0;
    selected.extend(groups.extract_if(.., |_| {
        let include = take[i];
        i += 1;
        include
    }));
    selected
}

// Reuse requires the entire strip in the same order, with exactly the same
// source generations. A stale or partially invalidated copy cannot qualify.
fn reusable(groups: &[Group], view: &View, copy: bool) -> bool {
    let location = |key: &[u8]| {
        let entry = view.directory.get(key)?;
        if copy {
            entry.valid_copy()
        } else {
            entry
                .versions
                .first()
                .copied()
                .filter(|_| entry.versions.len() == 1)
        }
    };
    let Some(first) = location(&groups[0].key) else {
        return false;
    };
    view.strips[&first.strip].records == groups.len()
        && groups.iter().enumerate().all(|(slot, group)| {
            location(&group.key).is_some_and(|loc| {
                loc.strip == first.strip && loc.slot == slot && loc.seq == group.seq
            })
        })
}
