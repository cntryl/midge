//! The data page row grammar: one decoder shared by point lookups, scans,
//! compaction cursors and verification.

use crate::sst::data_block::DataBlockLayout;
use crate::sst::encoding;
use crate::sst::read_memory::ReadMemory;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::{EntryType, KeyState};

mod scan;
pub(crate) use scan::{ScanEntry, ScanIntervalScratch};

/// Exercise the same restart/entry decoder used by point and streaming reads.
///
/// # Errors
/// Returns the production decoder error for malformed data or restart entries.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub fn validate_data_block(data: &[u8]) -> MidgeResult<()> {
    let layout = crate::sst::data_block::DataBlockLayout::parse(data)?;
    let block = Bytes::copy_from_slice(data);
    let mut decoder = BlockEntryDecoder::default();
    while decoder.next(&block, None, "fuzz data key")?.is_some() {}
    for key in [
        b"".as_slice(),
        &data[..data.len().min(32)],
        &data[data.len().saturating_sub(32)..],
    ] {
        let _ = layout.seek_interval(key)?;
    }
    for reverse in [false, true] {
        let mut cursor =
            BlockEntryCursor::new(block.clone(), reverse, None, ScanIntervalScratch::default())?;
        while cursor.next()?.is_some() {}
    }
    Ok(())
}

/// Walks one decoded block's entries in either direction without copying.
pub(crate) struct BlockEntryCursor {
    encoded: Bytes,
    data_budget: Option<ReadMemory>,
    block: Option<scan::DecodedScanBlock>,
    /// Entries handed out so far, counted from the walk's starting end.
    taken: usize,
    reverse: bool,
    next_interval: usize,
    remaining_intervals: usize,
    scratch: ScanIntervalScratch,
}

impl BlockEntryCursor {
    pub(crate) fn new(
        encoded: Bytes,
        reverse: bool,
        data_budget: Option<ReadMemory>,
        mut scratch: ScanIntervalScratch,
    ) -> MidgeResult<Self> {
        let count = scratch.attach(&encoded)?;
        Ok(Self {
            encoded,
            data_budget,
            block: None,
            taken: 0,
            reverse,
            next_interval: if reverse { count - 1 } else { 0 },
            remaining_intervals: count,
            scratch,
        })
    }

    /// Ends the walk, keeping its scratch for the next block.
    pub(crate) fn into_scratch(mut self) -> ScanIntervalScratch {
        if let Some(consumed) = self.block.take() {
            self.scratch.recycle(consumed);
        }
        self.scratch
    }

    pub(crate) fn next(&mut self) -> MidgeResult<Option<ScanEntry>> {
        let remaining = self
            .block
            .as_ref()
            .map_or(0, |block| block.len().saturating_sub(self.taken));
        if remaining == 0 {
            if let Some(consumed) = self.block.take() {
                self.scratch.recycle(consumed);
            }
            if self.remaining_intervals == 0 {
                return Ok(None);
            }
            self.block = Some(scan::decode_scan_interval(
                &self.encoded,
                self.next_interval,
                self.reverse,
                self.data_budget.as_ref(),
                &mut self.scratch,
            )?);
            self.remaining_intervals -= 1;
            self.next_interval = if self.reverse {
                self.next_interval.saturating_sub(1)
            } else {
                self.next_interval + 1
            };
            self.taken = 0;
        }
        let block = self.block.as_ref().expect("decoded restart interval");
        let remaining = block.len() - self.taken;
        let index = if self.reverse {
            remaining - 1
        } else {
            self.taken
        };
        self.taken += 1;
        Ok(Some(block.entry(index)))
    }
}

/// Shared restart cursor for formats with the same row grammar.
pub(crate) fn visit_point_page(
    bytes: &Bytes,
    reverse: bool,
    memory: ReadMemory,
    mut visit: impl FnMut(Bytes, KeyState) -> MidgeResult<bool>,
) -> MidgeResult<bool> {
    crate::sst::data_block::DataBlockLayout::parse(bytes)?;
    let mut cursor = BlockEntryCursor::new(
        bytes.clone(),
        reverse,
        Some(memory),
        ScanIntervalScratch::default(),
    )?;
    while let Some(row) = cursor.next()? {
        let state = match row.value {
            Some(value) => KeyState::Value(value, row.sequence, row.expiration, row.entry_type),
            None => KeyState::Tombstone(row.sequence),
        };
        if !visit(row.key, state)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reconstructs prefix-compressed keys once for point, range, and raw scans.
#[derive(Default)]
struct BlockEntryDecoder {
    offset: usize,
    previous_key: Vec<u8>,
    key_reservation: Option<ResourceReservation>,
    data_end: Option<usize>,
    restart_count: usize,
    next_restart: usize,
    entries_in_interval: usize,
    skip_initial_continuation: bool,
    /// `(next_restart, offset, continued)`: the directory word `next` checks
    /// each entry against, read once each time `next_restart` moves.
    upcoming_restart: Option<(usize, usize, bool)>,
}

impl BlockEntryDecoder {
    fn at_restart(block: &Bytes, restart: usize) -> MidgeResult<Self> {
        let layout = crate::sst::data_block::DataBlockLayout::read(block)?;
        Self::at_layout_restart(&layout, restart)
    }

    fn at_layout_restart(
        layout: &crate::sst::data_block::DataBlockLayout<'_>,
        restart: usize,
    ) -> MidgeResult<Self> {
        let (offset, _) = layout.restart(restart)?;
        Ok(Self {
            offset,
            data_end: Some(layout.data_end),
            restart_count: layout.restart_count,
            next_restart: restart,
            skip_initial_continuation: restart > 0,
            ..Self::default()
        })
    }

    /// Switches to a new block, keeping the key buffer and its reservation.
    /// Call `seek_restart` before decoding.
    fn attach(&mut self, layout: &crate::sst::data_block::DataBlockLayout<'_>) {
        self.data_end = Some(layout.data_end);
        self.restart_count = layout.restart_count;
        self.offset = layout.data_end;
        self.next_restart = layout.restart_count;
        self.entries_in_interval = 0;
        self.skip_initial_continuation = false;
        self.upcoming_restart = None;
        self.previous_key.clear();
    }

    /// A forward scan keeps the previous key so `next` checks the link on
    /// entry. Reverse scans check the link after decoding the earlier interval.
    fn seek_restart(&mut self, block: &Bytes, restart: usize, reverse: bool) -> MidgeResult<usize> {
        if restart >= self.restart_count {
            return Err(MidgeError::Corruption(
                "restart ordinal exceeds directory".into(),
            ));
        }
        let (offset, _) = self.restart_at(block, restart)?;
        let end = if restart + 1 == self.restart_count {
            self.data_end.expect("attached layout")
        } else {
            self.restart_at(block, restart + 1)?.0
        };
        self.offset = offset;
        self.next_restart = restart;
        self.entries_in_interval = 0;
        self.skip_initial_continuation = reverse && restart > 0;
        self.upcoming_restart = None;
        if reverse {
            self.previous_key.clear();
        }
        Ok(end)
    }

    /// The directory word at `next_restart`, read once per position.
    fn upcoming_restart(&mut self, block: &Bytes) -> MidgeResult<(usize, bool)> {
        if let Some((index, offset, continued)) = self.upcoming_restart {
            if index == self.next_restart {
                return Ok((offset, continued));
            }
        }
        let (offset, continued) = self.restart_at(block, self.next_restart)?;
        self.upcoming_restart = Some((self.next_restart, offset, continued));
        Ok((offset, continued))
    }

    fn restart_at(&self, block: &Bytes, index: usize) -> MidgeResult<(usize, bool)> {
        let start = self.data_end.expect("initialized layout") + index * 4;
        let bytes = block
            .get(start..start + 4)
            .ok_or_else(|| MidgeError::Corruption("truncated restart offset".into()))?;
        let raw = u32::from_le_bytes(bytes.try_into().expect("restart word"));
        Ok((
            (raw & !crate::sst::data_block::CONTINUED_KEY) as usize,
            raw & crate::sst::data_block::CONTINUED_KEY != 0,
        ))
    }

    fn next<'a>(
        &mut self,
        block: &'a Bytes,
        budget: Option<&ReadMemory>,
        resource: &'static str,
    ) -> MidgeResult<Option<encoding::EntryView<'a>>> {
        if self.data_end.is_none() {
            *self = Self::at_restart(block, 0)?;
        }
        let data_end = self.data_end.expect("initialized layout");
        if self.offset >= data_end {
            return Ok(None);
        }
        let restart = if self.next_restart < self.restart_count {
            let (offset, continued) = self.upcoming_restart(block)?;
            if self.offset > offset {
                return Err(MidgeError::Corruption(
                    "restart offset is inside an SST entry".into(),
                ));
            }
            (self.offset == offset).then_some(continued)
        } else {
            None
        };
        if restart.is_some() {
            if self.entries_in_interval != 0
                && self.entries_in_interval != crate::sst::data_block::RESTART_INTERVAL
            {
                return Err(MidgeError::Corruption(
                    "incorrect SST restart interval".into(),
                ));
            }
            self.entries_in_interval = 0;
            self.next_restart += 1;
        } else if self.entries_in_interval == crate::sst::data_block::RESTART_INTERVAL {
            return Err(MidgeError::Corruption("missing SST restart entry".into()));
        }
        let (entry, next_offset) = encoding::decode(&block[..data_end], self.offset)?;
        if let Some(continued) = restart {
            if entry.shared_len != 0
                || (!self.skip_initial_continuation
                    && continued != (self.offset > 0 && self.previous_key == entry.key_delta))
            {
                return Err(MidgeError::Corruption(
                    "invalid independent SST restart key".into(),
                ));
            }
            self.skip_initial_continuation = false;
        }
        if self.next_restart < self.restart_count && next_offset > self.upcoming_restart(block)?.0 {
            return Err(MidgeError::Corruption(
                "SST entry crosses a restart offset".into(),
            ));
        }
        let shared_len = shared_prefix_len(usize::from(entry.shared_len), self.previous_key.len())?;
        let key_len = shared_len
            .checked_add(entry.key_delta.len())
            .ok_or_else(|| {
                MidgeError::Corruption("SST reconstructed key length overflow".into())
            })?;
        if let Some(budget) = budget.filter(|_| key_len > self.previous_key.capacity()) {
            let reservation = budget.reserve(key_len, resource)?;
            let mut key = Vec::with_capacity(key_len);
            key.extend_from_slice(&self.previous_key[..shared_len]);
            key.extend_from_slice(entry.key_delta);
            self.previous_key = key;
            self.key_reservation = Some(reservation);
        } else {
            self.previous_key.truncate(shared_len);
            self.previous_key.extend_from_slice(entry.key_delta);
        }
        self.offset = next_offset;
        self.entries_in_interval += 1;
        Ok(Some(entry))
    }

    fn key(&self) -> &[u8] {
        &self.previous_key
    }
}

/// Shared raw row decoder. A cursor keeps only the current block, its key
/// scratch and the reservation for the last version handed to the merge.
#[derive(Default)]
pub(crate) struct RawRows {
    decoder: BlockEntryDecoder,
    yielded: Option<ResourceReservation>,
}

impl RawRows {
    pub(crate) fn exhausted(&self) -> bool {
        self.decoder.data_end == Some(self.decoder.offset)
    }

    pub(crate) fn next(
        &mut self,
        block: &Bytes,
        memory: Option<&ReadMemory>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> MidgeResult<Option<crate::sst::traits::RawSstVersion>> {
        use crate::sst::traits::RawSstVersion;
        self.yielded = None;
        while let Some(entry) = self.decoder.next(block, memory, "raw cursor decoder key")? {
            let key = self.decoder.key();
            if start.is_some_and(|bound| key < bound) || end.is_some_and(|bound| key >= bound) {
                continue;
            }
            let size = std::mem::size_of::<RawSstVersion>()
                .saturating_add(key.len())
                .saturating_add(entry.value.map_or(0, <[u8]>::len));
            self.yielded = memory
                .map(|pool| pool.reserve(size, "raw cursor yielded version"))
                .transpose()?;
            return Ok(Some(RawSstVersion {
                key: key.to_vec(),
                seq: entry.sequence,
                is_tombstone: entry.entry_type == EntryType::Delete,
                value: entry.value.map(<[u8]>::to_vec),
                expiration: entry.expiration,
            }));
        }
        Ok(None)
    }
}

/// A request for another version of the same key may stop at a proven page
/// boundary. Asking for a new key must advance past that boundary.
pub(crate) fn next_snapshot_state(
    pending: &mut Option<ScanEntry>,
    snapshot: u64,
    now: Option<u64>,
    mut next: impl FnMut(Option<&[u8]>) -> MidgeResult<Option<ScanEntry>>,
) -> MidgeResult<Option<(Bytes, KeyState)>> {
    loop {
        let Some(mut entry) = pending
            .take()
            .map_or_else(|| next(None), |entry| Ok(Some(entry)))?
        else {
            return Ok(None);
        };
        let key = entry.key.clone();
        let mut best = KeyState::Absent;
        loop {
            if entry.sequence <= snapshot {
                merge_newer_state(&mut best, state_from_scan_entry(entry))?;
            }
            let Some(following) = next(Some(&key))? else {
                break;
            };
            if following.key != key {
                *pending = Some(following);
                break;
            }
            entry = following;
        }
        match best {
            KeyState::Absent => {}
            KeyState::Value(_, seq, Some(expiry), _) if now.is_some_and(|time| expiry <= time) => {
                return Ok(Some((key, KeyState::Tombstone(seq))));
            }
            state => return Ok(Some((key, state))),
        }
    }
}

fn state_from_scan_entry(entry: ScanEntry) -> KeyState {
    if entry.entry_type == EntryType::Delete {
        KeyState::Tombstone(entry.sequence)
    } else if let Some(value) = entry.value {
        KeyState::Value(value, entry.sequence, entry.expiration, entry.entry_type)
    } else {
        KeyState::Absent
    }
}

fn state_from_entry_view(block_data: &Bytes, entry: encoding::EntryView<'_>) -> KeyState {
    if matches!(entry.entry_type, EntryType::Delete) {
        return KeyState::Tombstone(entry.sequence);
    }

    let Some(value_offset) = entry.value_offset else {
        return KeyState::Absent;
    };
    let value_len = entry.value.map_or(0, <[u8]>::len);
    let value_end = value_offset.saturating_add(value_len);
    KeyState::Value(
        block_data.slice(value_offset..value_end),
        entry.sequence,
        entry.expiration,
        entry.entry_type,
    )
}

fn state_sequence(state: &KeyState) -> u64 {
    match state {
        KeyState::Absent => 0,
        KeyState::Tombstone(sequence) | KeyState::Value(_, sequence, _, _) => *sequence,
    }
}

fn merge_newer_state(best_state: &mut KeyState, candidate: KeyState) -> MidgeResult<()> {
    let candidate_sequence = state_sequence(&candidate);
    let best_sequence = state_sequence(best_state);
    if !matches!(best_state, KeyState::Absent)
        && !matches!(candidate, KeyState::Absent)
        && candidate_sequence == best_sequence
    {
        cntryl_midge_core::types::resolve_same_sequence(
            cntryl_midge_core::types::VersionContent::from_state(best_state)
                .expect("present state"),
            cntryl_midge_core::types::VersionContent::from_state(&candidate)
                .expect("present state"),
        )
        .map_err(|_| {
            MidgeError::Corruption(format!(
                "conflicting SST versions at sequence {candidate_sequence}"
            ))
        })?;
    }
    if matches!(best_state, KeyState::Absent) || candidate_sequence > best_sequence {
        *best_state = candidate;
    }
    Ok(())
}

pub(crate) fn merge_point_run(
    block_data: &Bytes,
    key: &[u8],
    snapshot_seq: u64,
    best_state: &mut KeyState,
    budget: Option<&ReadMemory>,
) -> MidgeResult<(u64, bool)> {
    let layout = DataBlockLayout::read(block_data)?;
    merge_point_run_in_layout(block_data, &layout, key, snapshot_seq, best_state, budget)
}

pub(crate) fn merge_point_run_in_layout(
    block_data: &Bytes,
    layout: &DataBlockLayout<'_>,
    key: &[u8],
    snapshot_seq: u64,
    best_state: &mut KeyState,
    budget: Option<&ReadMemory>,
) -> MidgeResult<(u64, bool)> {
    let (restart, probes) = layout.seek_interval(key)?;
    let mut decoder = BlockEntryDecoder::at_layout_restart(layout, restart)?;
    let mut interval = restart;
    let mut interval_end = layout.interval_end(interval)?;
    let mut entries_decoded = probes as u64;
    loop {
        if decoder.offset == interval_end {
            let next_interval = interval + 1;
            if next_interval == layout.restart_count {
                return Ok((entries_decoded, false));
            }
            let next_key = layout.validate_restart_link(next_interval, decoder.key())?;
            if next_key != key {
                return Ok((entries_decoded, true));
            }
            interval = next_interval;
            interval_end = layout.interval_end(interval)?;
        }
        let Some(entry) = decoder.next(block_data, budget, "point decoder key")? else {
            return Ok((entries_decoded, false));
        };
        entries_decoded += 1;
        match decoder.key().cmp(key) {
            std::cmp::Ordering::Less => {}
            std::cmp::Ordering::Greater => return Ok((entries_decoded, true)),
            std::cmp::Ordering::Equal => {
                if !matches!(best_state, KeyState::Absent)
                    && entry.sequence < state_sequence(best_state)
                {
                    return Ok((entries_decoded, true));
                }
                if snapshot_seq == u64::MAX || entry.sequence <= snapshot_seq {
                    let candidate = state_from_entry_view(block_data, entry);
                    merge_newer_state(best_state, candidate)?;
                }
            }
        }
    }
}

/// The number of leading bytes an entry shares with the previous key,
/// checked against that key. Every entry decoder goes through this.
fn shared_prefix_len(shared_len: usize, previous_key_len: usize) -> MidgeResult<usize> {
    if shared_len > previous_key_len {
        return Err(MidgeError::Corruption(
            "Invalid shared prefix length in SST entry".into(),
        ));
    }
    Ok(shared_len)
}

#[cfg(test)]
mod tests;
