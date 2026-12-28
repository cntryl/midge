use super::{BlockEntryDecoder, KeyState, SstFileIo};
use crate::sst::bloom::writer::BloomTestResult;
use crate::sst::encoding;
use crate::sst::read_memory::ReadMemory;
use bytes::Bytes;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::EntryType;

/// A data block decoded for a lazy scan: one key arena plus per-entry
/// positions into it and into the block's value bytes.
pub(super) struct DecodedScanBlock {
    /// The encoded block; values are sliced from it only when handed out.
    block: Bytes,
    keys: Bytes,
    entries: Vec<ScanEntryMeta>,
    entries_charge: Option<super::ResourceReservation>,
}

struct ScanEntryMeta {
    key_start: usize,
    key_end: usize,
    /// Start and length of the value within the encoded block.
    value: Option<(usize, usize)>,
    sequence: u64,
    entry_type: EntryType,
    expiration: Option<u64>,
}

/// One entry handed to the scan; `key` and `value` share their block's
/// buffers, so cloning either is a reference count.
pub(crate) struct ScanEntry {
    pub(crate) key: Bytes,
    pub(super) value: Option<Bytes>,
    pub(super) sequence: u64,
    pub(super) entry_type: EntryType,
    pub(super) expiration: Option<u64>,
}

impl DecodedScanBlock {
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn entry(&self, index: usize) -> ScanEntry {
        let meta = &self.entries[index];
        ScanEntry {
            key: self.keys.slice(meta.key_start..meta.key_end),
            value: meta
                .value
                .map(|(start, len)| self.block.slice(start..start + len)),
            sequence: meta.sequence,
            entry_type: meta.entry_type,
            expiration: meta.expiration,
        }
    }
}

/// What a streaming scan carries from one restart interval to the next, and
/// from one block to the next: the key decoder, with its key buffer and that
/// buffer's reservation, and the entry vector of the interval just consumed,
/// with its reservation. The key arena is not carried: keys handed out are
/// slices of it (#945).
#[derive(Default)]
pub(crate) struct ScanIntervalScratch {
    decoder: BlockEntryDecoder,
    entries: Vec<ScanEntryMeta>,
    entries_charge: Option<super::ResourceReservation>,
}

impl ScanIntervalScratch {
    /// Points the decoder at `block`'s restart directory, read once per
    /// block, and returns its restart count.
    pub(super) fn attach(&mut self, block: &Bytes) -> MidgeResult<usize> {
        let layout = crate::sst::data_block::DataBlockLayout::read(block)?;
        self.decoder.attach(&layout);
        Ok(layout.restart_count)
    }

    /// Takes back a consumed interval's entry vector and its reservation.
    pub(super) fn recycle(&mut self, consumed: DecodedScanBlock) {
        let DecodedScanBlock {
            mut entries,
            entries_charge,
            ..
        } = consumed;
        entries.clear();
        self.entries = entries;
        self.entries_charge = entries_charge;
    }
}

impl SstFileIo {
    /// Decode a data block for a lazy scan. Every reconstructed key is appended
    /// to one arena and the entries index into it, so handing a key to the
    /// scan is a slice of the shared arena rather than a copy per key (#945).
    pub(super) fn decode_scan_block(block_data: &Bytes) -> MidgeResult<DecodedScanBlock> {
        let mut scratch = ScanIntervalScratch {
            decoder: BlockEntryDecoder::at_restart(block_data, 0)?,
            ..ScanIntervalScratch::default()
        };
        Self::decode_scan_extent(block_data, None, None, &mut scratch)
    }

    /// Decode one restart interval of the block `scratch` is attached to.
    pub(super) fn decode_scan_interval(
        block_data: &Bytes,
        restart: usize,
        reverse: bool,
        budget: Option<&ReadMemory>,
        scratch: &mut ScanIntervalScratch,
    ) -> MidgeResult<DecodedScanBlock> {
        let stop = scratch.decoder.seek_restart(block_data, restart, reverse)?;
        let decoded = Self::decode_scan_extent(block_data, Some(stop), budget, scratch)?;
        // A seek resets the sequential decoder's entry count. Check the
        // interval here so independent scans enforce the same restart rules.
        if decoded.len() == 0
            || (restart + 1 < scratch.decoder.restart_count
                && decoded.len() != crate::sst::data_block::RESTART_INTERVAL)
        {
            return Err(MidgeError::Corruption(
                "invalid SST restart interval length".into(),
            ));
        }
        // Each interval is decoded in key order even for a reverse scan.
        // Its last key can validate the following restart without retaining
        // keys across seeks or relying on the order of interval visits.
        if reverse && restart + 1 < scratch.decoder.restart_count {
            crate::sst::data_block::DataBlockLayout::read(block_data)?
                .validate_restart_link(restart + 1, scratch.decoder.key())?;
        }
        Ok(decoded)
    }

    fn decode_scan_extent(
        block_data: &Bytes,
        stop: Option<usize>,
        budget: Option<&ReadMemory>,
        scratch: &mut ScanIntervalScratch,
    ) -> MidgeResult<DecodedScanBlock> {
        // Values are sliced from the block as they are handed out; cloning it
        // first promotes the buffer to a shared one so every later slice is a
        // reference count.
        let block = block_data.clone();
        let mut keys = Vec::new();
        let interval_entries = crate::sst::data_block::RESTART_INTERVAL;
        let mut entries = std::mem::take(&mut scratch.entries);
        let mut entries_charge = scratch.entries_charge.take();
        if let Some(budget) = budget.filter(|_| entries_charge.is_none()) {
            entries_charge = Some(budget.reserve(
                interval_entries * std::mem::size_of::<ScanEntryMeta>(),
                "SST scan entries",
            )?);
            entries = Vec::with_capacity(interval_entries);
        }
        let mut keys_charge = None;
        let decoder = &mut scratch.decoder;

        while stop.is_none_or(|stop| decoder.offset < stop) {
            let Some(entry) = decoder.next(&block, budget, "range decoder key")? else {
                break;
            };
            let value = match (entry.value_offset, entry.value) {
                (Some(offset), Some(value)) => Some((offset, value.len())),
                (Some(_), None) => {
                    return Err(MidgeError::Corruption(
                        "value offset present without value".into(),
                    ))
                }
                (None, _) => None,
            };
            let key_start = keys.len();
            let required = key_start.saturating_add(decoder.key().len());
            if let Some(budget) = budget.filter(|_| required > keys.capacity()) {
                // Size the arena for the whole interval from its first key, so
                // same-length keys need one reservation, not a doubling series.
                let interval_estimate = if keys.capacity() == 0 {
                    required.saturating_mul(interval_entries)
                } else {
                    0
                };
                let target = required
                    .max(128)
                    .max(keys.capacity().saturating_mul(2))
                    .max(interval_estimate);
                let charge = budget
                    .reserve_spare(target.saturating_add(64), "SST scan keys")
                    .or_else(|_| budget.reserve(required.saturating_add(64), "SST scan keys"))?;
                let mut grown = Vec::with_capacity(charge.bytes() - 64);
                grown.extend_from_slice(&keys);
                keys = grown;
                keys_charge = Some(charge);
            }
            keys.extend_from_slice(decoder.key());
            entries.push(ScanEntryMeta {
                key_start,
                key_end: keys.len(),
                value,
                sequence: entry.sequence,
                entry_type: entry.entry_type,
                expiration: entry.expiration,
            });
        }

        Ok(DecodedScanBlock {
            block,
            keys: Self::retain_data_bytes(Bytes::from(keys), keys_charge),
            entries,
            entries_charge,
        })
    }

    pub(super) fn state_from_scan_entry(entry: ScanEntry) -> KeyState {
        if entry.entry_type == EntryType::Delete {
            KeyState::Tombstone(entry.sequence)
        } else if let Some(value) = entry.value {
            KeyState::Value(value, entry.sequence, entry.expiration, entry.entry_type)
        } else {
            KeyState::Absent
        }
    }

    pub(super) fn state_from_entry_view(
        block_data: &Bytes,
        entry: encoding::EntryView<'_>,
    ) -> KeyState {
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

    pub(super) fn merge_newer_state(
        best_state: &mut KeyState,
        candidate: KeyState,
    ) -> MidgeResult<()> {
        let candidate_sequence = Self::state_sequence(&candidate);
        let best_sequence = Self::state_sequence(best_state);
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
                cntryl_midge_core::common::MidgeError::Corruption(format!(
                    "conflicting SST versions at sequence {candidate_sequence}"
                ))
            })?;
        }
        if matches!(best_state, KeyState::Absent) || candidate_sequence > best_sequence {
            *best_state = candidate;
        }
        Ok(())
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub(super) fn key_state_from_encoded_block(
        &self,
        block_data: &Bytes,
        key: &[u8],
        snapshot_seq: u64,
    ) -> MidgeResult<KeyState> {
        self.key_state_from_encoded_block_with_stats(block_data, key, snapshot_seq)
            .map(|(state, _)| state)
    }

    /// Read a key from a preloaded data block and report the entries decoded.
    ///
    /// # Errors
    /// Returns an error if the block cannot be decoded or versions disagree.
    #[cfg(any(test, feature = "internal-testing"))]
    #[doc(hidden)]
    pub fn key_state_from_encoded_block_with_stats(
        &self,
        block_data: &Bytes,
        key: &[u8],
        snapshot_seq: u64,
    ) -> MidgeResult<(KeyState, u64)> {
        let mut best_state = KeyState::Absent;
        let (entries_decoded, _) =
            self.merge_key_run_from_block(block_data, key, snapshot_seq, &mut best_state)?;
        Ok((best_state, entries_decoded))
    }

    /// Merge `key`'s visible versions in one block into `best_state`.
    ///
    /// Versions of a key are written newest first, so once a visible version
    /// is known only equal-sequence duplicates can still matter: they must
    /// agree, or the SST is corrupt. Returns the entries decoded and whether
    /// the key's run is complete, meaning later blocks cannot change the
    /// result: a lower sequence or a different key followed the winner.
    pub(super) fn merge_key_run_from_block(
        &self,
        block_data: &Bytes,
        key: &[u8],
        snapshot_seq: u64,
        best_state: &mut KeyState,
    ) -> MidgeResult<(u64, bool)> {
        Self::merge_point_run(
            block_data,
            key,
            snapshot_seq,
            best_state,
            self.data_budget.as_ref(),
        )
    }

    pub(crate) fn merge_point_run(
        block_data: &Bytes,
        key: &[u8],
        snapshot_seq: u64,
        best_state: &mut KeyState,
        budget: Option<&ReadMemory>,
    ) -> MidgeResult<(u64, bool)> {
        let layout = crate::sst::data_block::DataBlockLayout::read(block_data)?;
        let (restart, probes) = layout.seek_interval(key)?;
        let mut decoder = BlockEntryDecoder::at_restart(block_data, restart)?;
        let mut interval = restart;
        let mut entries_decoded = probes as u64;
        loop {
            if decoder.offset == layout.interval_end(interval)? {
                let next_interval = interval + 1;
                if next_interval == layout.restart_count {
                    return Ok((entries_decoded, false));
                }
                let next_key = layout.validate_restart_link(next_interval, decoder.key())?;
                if next_key != key {
                    return Ok((entries_decoded, true));
                }
                interval = next_interval;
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
                        && entry.sequence < Self::state_sequence(best_state)
                    {
                        return Ok((entries_decoded, true));
                    }
                    if snapshot_seq == u64::MAX || entry.sequence <= snapshot_seq {
                        let candidate = Self::state_from_entry_view(block_data, entry);
                        Self::merge_newer_state(best_state, candidate)?;
                    }
                }
            }
        }
    }

    /// Check block bloom filter with proper metrics and failure-safe semantics
    pub(super) fn check_block_bloom(&self, block_idx: usize, key: &[u8]) -> bool {
        if let Some(ref block_bloom) = self.block_bloom_filter {
            self.diagnostics.sst_metrics().record_bloom_check();

            match block_bloom.might_contain_in_block(block_idx, key) {
                BloomTestResult::DefinitelyNotPresent => {
                    self.diagnostics.sst_metrics().record_bloom_reject();
                    false
                }
                BloomTestResult::MightBePresent => true,
            }
        } else {
            // No bloom filter - default to MAYBE (safe)
            true
        }
    }
}
