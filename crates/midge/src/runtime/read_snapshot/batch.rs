use super::point_read::{selected_candidate_order, Observe, PointReadWalk};
use super::{FileMeta, MidgeError, MidgeResult, ReadSnapshot};
use bytes::Bytes;
use cntryl_midge_table::sst::read_memory::ReadMemory;

pub(crate) const BATCH_GET_CHUNK: usize = 128;

struct Lookup<'a> {
    walk: PointReadWalk,
    candidates: Vec<&'a FileMeta>,
    next: usize,
}

impl<'a> Lookup<'a> {
    fn next_table(&self) -> Option<&'a FileMeta> {
        // Every later candidate has a bound at most this one's. Strictness
        // keeps equal-sequence candidates in the normal conflict check.
        self.candidates
            .get(self.next)
            .copied()
            .filter(|file| !self.walk.skips(file))
    }
}

impl ReadSnapshot {
    pub(crate) fn batch_get_bytes(
        &self,
        keys: &[&[u8]],
        seq: u64,
        values: &mut [Option<Bytes>],
    ) -> MidgeResult<()> {
        if let Some(tables) = &self.sst_view.selected {
            if keys.len() > 1
                && !self.memory_mode
                && self.sst_view.file_count() != 0
                && self.try_batch_get(keys, seq, values, &tables.memory)?
            {
                return Ok(());
            }
        }
        for (key, value) in keys.iter().zip(values) {
            *value = self.get_bytes(key, seq)?;
        }
        Ok(())
    }

    fn try_batch_get(
        &self,
        keys: &[&[u8]],
        seq: u64,
        values: &mut [Option<Bytes>],
        memory: &ReadMemory,
    ) -> MidgeResult<bool> {
        let bytes = keys.len() * size_of::<Lookup<'_>>()
            + BATCH_GET_CHUNK * (size_of::<&[u8]>() + size_of::<usize>());
        let Ok(mut charge) = memory.reserve_spare(bytes, "batch SST candidates") else {
            return Ok(false);
        };
        let mut lookups = Vec::new();
        if lookups.try_reserve_exact(keys.len()).is_err() {
            return Ok(false);
        }
        for key in keys {
            let mut walk = PointReadWalk::new(seq, Observe::Reads);
            walk.visit_memtable(&self.memtable, key)?;
            for imm in self.immutable_memtables.iter().rev() {
                walk.visit_memtable(imm, key)?;
            }
            let candidates = || {
                self.sst_view
                    .point_candidate_refs(key)
                    .map(AsRef::as_ref)
                    .filter(|file| !walk.skips(file))
            };
            let count = candidates().count();
            let bytes = charge
                .bytes()
                .saturating_add(count.saturating_mul(size_of::<&FileMeta>()));
            let mut files = Vec::new();
            if charge.resize(bytes, "batch SST candidates").is_err()
                || files.try_reserve_exact(count).is_err()
            {
                return Ok(false);
            }
            files.extend(candidates());
            files.sort_unstable_by_key(|file| selected_candidate_order(file));
            lookups.push(Lookup {
                walk,
                candidates: files,
                next: 0,
            });
        }
        match self.walk_batch_tables(keys, seq, &mut lookups) {
            Ok(true) => (),
            Ok(false) | Err(MidgeError::ResourceLimit(_)) => return Ok(false),
            Err(error) => return Err(error),
        }
        for (value, lookup) in values.iter_mut().zip(lookups) {
            self.record_point_walk(&lookup.walk);
            *value = lookup.walk.resolve(self.read_time_millis);
        }
        Ok(true)
    }

    fn walk_batch_tables(
        &self,
        keys: &[&[u8]],
        seq: u64,
        lookups: &mut [Lookup<'_>],
    ) -> MidgeResult<bool> {
        let mut group_keys = [b"".as_slice(); BATCH_GET_CHUNK];
        let mut group_slots = [0; BATCH_GET_CHUNK];
        // All keys use the same total order, so each table is visited at
        // most once, with only the keys that still need data from it.
        while let Some(table) = lookups
            .iter()
            .filter_map(Lookup::next_table)
            .min_by_key(|table| selected_candidate_order(table))
        {
            let mut count = 0;
            for (slot, lookup) in lookups.iter_mut().enumerate() {
                if lookup
                    .next_table()
                    .is_some_and(|next| std::ptr::eq(next, table))
                {
                    group_keys[count] = keys[slot];
                    group_slots[count] = slot;
                    lookup.walk.record_sst_candidate(self, table);
                    lookup.next += 1;
                    count += 1;
                }
            }
            let reader = self.scan_reader(table)?;
            let mut merge = |index: usize, state, cover, blocks| {
                lookups[group_slots[index]]
                    .walk
                    .merge_sst(self, table, state, cover, blocks)
            };
            if count == 1 {
                let (state, cover, blocks) = reader.raw_state_at_with_stats(group_keys[0], seq)?;
                merge(0, state, cover, blocks)?;
            } else if !reader.try_batch_raw_states(&group_keys[..count], seq, merge)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
