use super::runs::{Item, Merge, Run, ScratchFiles, FAN_IN};
use super::{check_cancelled, reserve_record, OrderedScratchRecord};
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::atomic::AtomicBool;

// Each group of four runs becomes one in the next level. A u64 input
// ordinal bounds the number of levels even when each run holds one record.
const MAX_LIVE_RUNS: usize = (FAN_IN - 1) * (u64::BITS as usize / 2) + 1;

#[derive(Default)]
struct Buffer {
    items: Vec<Item>,
    memory: Option<ResourceReservation>,
}

impl Buffer {
    fn append(
        &mut self,
        key: &[u8],
        value: &[u8],
        ordinal: u64,
        memory: &ResourceBudget,
    ) -> MidgeResult<()> {
        let len = key.len().checked_add(value.len()).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "ordered scratch record length overflow".into(),
            )
        })?;
        let charge = reserve_record(memory, len)?;
        if self.items.len() == self.items.capacity() {
            let slots_for_one_more = self.items.len() + 1;
            let slot_bytes = size_of::<Item>();
            let available_slots = memory.limit().saturating_sub(memory.used()) / slot_bytes;
            let preferred_slots = self
                .items
                .capacity()
                .saturating_mul(2)
                .min(available_slots)
                .max(slots_for_one_more);
            // Charge the full replacement while the old vector is still live.
            let reserve_slots = |slots: usize| {
                memory.reserve(
                    slots.saturating_mul(slot_bytes),
                    "ordered scratch sort slots",
                )
            };
            let next = match reserve_slots(preferred_slots) {
                // The shared budget may have less space than the owner's limit.
                Err(_) if preferred_slots > slots_for_one_more => {
                    reserve_slots(slots_for_one_more)?
                }
                result => result?,
            };
            self.items
                .try_reserve_exact(next.bytes() / slot_bytes - self.items.len())
                .map_err(|error| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::Memory,
                        format!("ordered scratch sort slots: {error}"),
                    )
                })?;
            self.memory = Some(next);
        }
        let mut data = Vec::new();
        data.try_reserve_exact(len).map_err(|error| {
            MidgeError::resource_limit(
                ResourceLimitReason::Memory,
                format!("ordered scratch record: {error}"),
            )
        })?;
        data.extend_from_slice(key);
        data.extend_from_slice(value);
        let record = OrderedScratchRecord {
            data: Bytes::from(data),
            key_len: key.len(),
            _memory: charge,
        };
        self.items.push(Item::new(record, ordinal));
        Ok(())
    }
}

#[derive(Default)]
struct RunList {
    runs: Vec<Run>,
    memory: Option<ResourceReservation>,
    #[cfg(test)]
    peak_runs: usize,
}

impl RunList {
    fn push(&mut self, run: Run, memory: &ResourceBudget) -> MidgeResult<()> {
        if self.memory.is_none() {
            let charge = memory.reserve(
                MAX_LIVE_RUNS * size_of::<Run>(),
                "ordered scratch run metadata",
            )?;
            self.runs
                .try_reserve_exact(MAX_LIVE_RUNS)
                .map_err(|error| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::Memory,
                        format!("ordered scratch run metadata: {error}"),
                    )
                })?;
            self.memory = Some(charge);
        }
        assert!(
            self.runs.len() < MAX_LIVE_RUNS,
            "ordered scratch run bound exceeded"
        );
        self.runs.push(run);
        #[cfg(test)]
        {
            self.peak_runs = self.peak_runs.max(self.runs.len());
        }
        Ok(())
    }

    fn equal_tail_level(&self) -> Option<u8> {
        let size = self.runs.len();
        let tail = self.runs.get(size.checked_sub(FAN_IN)?..size)?;
        let level = tail[0].level;
        tail.iter().all(|run| run.level == level).then_some(level)
    }
}

enum Reader {
    Memory {
        items: std::vec::IntoIter<Item>,
        _slots: Option<ResourceReservation>,
    },
    Runs {
        merge: Box<Merge>,
        _slots: ResourceReservation,
    },
}

pub(super) struct ScratchSort {
    buffer: Buffer,
    reader: Option<Reader>,
    runs: RunList,
    // Field order closes cursors before deleting the owner directory.
    files: ScratchFiles,
    memory: ResourceBudget,
    next_ordinal: u64,
    _workspace: ResourceReservation,
    #[cfg(test)]
    peak_readers: usize,
}

impl ScratchSort {
    pub(super) fn new(
        memory: ResourceBudget,
        files: ScratchFiles,
        workspace: ResourceReservation,
    ) -> Self {
        Self {
            buffer: Buffer::default(),
            reader: None,
            runs: RunList::default(),
            files,
            memory,
            next_ordinal: 0,
            _workspace: workspace,
            #[cfg(test)]
            peak_readers: 0,
        }
    }

    pub(super) fn push(
        &mut self,
        key: &[u8],
        value: &[u8],
        cancelled: &AtomicBool,
    ) -> MidgeResult<()> {
        let next = self.next_ordinal.checked_add(1).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "ordered scratch input ordinal exhausted".into(),
            )
        })?;
        let result = self
            .buffer
            .append(key, value, self.next_ordinal, &self.memory);
        match result {
            Err(MidgeError::ResourceLimit(_)) if !self.buffer.items.is_empty() => {
                self.spill_buffer(cancelled)?;
                self.buffer
                    .append(key, value, self.next_ordinal, &self.memory)?;
            }
            result => result?,
        }
        self.next_ordinal = next;
        Ok(())
    }

    fn spill_buffer(&mut self, cancelled: &AtomicBool) -> MidgeResult<()> {
        let Buffer { mut items, memory } = std::mem::take(&mut self.buffer);
        if items.is_empty() {
            return Ok(());
        }
        items.sort_unstable_by(Item::compare);
        let bytes = total_bytes(items.iter().map(Item::encoded_len))?;
        let mut items = items.into_iter();
        let run = self
            .files
            .write_run(bytes, 0, cancelled, || Ok(items.next()))?;
        drop(items);
        drop(memory);
        self.runs.push(run, &self.memory)?;
        while let Some(level) = self.runs.equal_tail_level() {
            self.merge_tail(level + 1, cancelled)?;
        }
        Ok(())
    }

    fn merge_tail(&mut self, level: u8, cancelled: &AtomicBool) -> MidgeResult<()> {
        let start = self.runs.runs.len() - FAN_IN;
        let inputs: [Run; FAN_IN] = self.runs.runs[start..]
            .try_into()
            .expect("four scratch merge inputs");
        let bytes = total_bytes(inputs.iter().map(|run| run.bytes))?;
        let mut merge = Merge::open(&self.files, &inputs, &self.memory, cancelled)?;
        #[cfg(test)]
        {
            self.peak_readers = self.peak_readers.max(merge.reader_count());
        }
        let output = self.files.write_run(bytes, level, cancelled, || {
            #[cfg(feature = "failpoints")]
            cntryl_midge_core::failpoints::evaluate_owned_callback("midge::ordered_scratch::merge");
            check_cancelled(cancelled)?;
            merge.next(&self.memory, cancelled)
        })?;
        #[cfg(test)]
        {
            self.runs.peak_runs = self.runs.peak_runs.max(self.runs.runs.len() + 1);
        }
        drop(merge);
        for run in inputs {
            self.files.unlink(run)?;
        }
        self.runs.runs.truncate(start);
        self.runs.push(output, &self.memory)
    }

    pub(super) fn finish(&mut self, cancelled: &AtomicBool) -> MidgeResult<()> {
        let reader = if self.runs.runs.is_empty() {
            let Buffer { mut items, memory } = std::mem::take(&mut self.buffer);
            items.sort_unstable_by(Item::compare);
            Reader::Memory {
                items: items.into_iter(),
                _slots: memory,
            }
        } else {
            self.spill_buffer(cancelled)?;
            while self.runs.runs.len() > FAN_IN {
                self.merge_tail(u8::MAX, cancelled)?;
            }
            let slots = self
                .memory
                .reserve(size_of::<Merge>(), "ordered scratch forward merge")?;
            let merge = Merge::open(&self.files, &self.runs.runs, &self.memory, cancelled)?;
            #[cfg(test)]
            {
                self.peak_readers = self.peak_readers.max(merge.reader_count());
            }
            Reader::Runs {
                merge: Box::new(merge),
                _slots: slots,
            }
        };
        self.reader = Some(reader);
        Ok(())
    }

    pub(super) fn next_record(
        &mut self,
        cancelled: &AtomicBool,
    ) -> MidgeResult<Option<OrderedScratchRecord>> {
        #[cfg(feature = "failpoints")]
        cntryl_midge_core::failpoints::evaluate_owned_callback("midge::ordered_scratch::iteration");
        check_cancelled(cancelled)?;
        let item = match self.reader.as_mut().expect("finished scratch has a reader") {
            Reader::Memory { items, .. } => items.next(),
            Reader::Runs { merge, .. } => merge.next(&self.memory, cancelled)?,
        };
        Ok(item.map(|item| item.record))
    }

    #[cfg(test)]
    pub(super) fn observed_bounds(&self) -> (ResourceBudget, u64, usize, usize) {
        (
            self.memory.clone(),
            self.files.peak_bytes,
            self.runs.peak_runs,
            self.peak_readers,
        )
    }
}

fn total_bytes(mut sizes: impl Iterator<Item = u64>) -> MidgeResult<u64> {
    sizes
        .try_fold(0u64, u64::checked_add)
        .ok_or_else(|| MidgeError::NoSpace("ordered scratch run size overflow".into()))
}
