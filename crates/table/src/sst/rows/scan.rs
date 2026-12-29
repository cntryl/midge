//! Decodes one restart interval into a shared key arena for lazy scans.

use super::BlockEntryDecoder;
use crate::sst::read_memory::ReadMemory;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::EntryType;

/// A data block decoded for a lazy scan: one key arena plus per-entry
/// positions into it and into the block's value bytes.
pub(crate) struct DecodedScanBlock {
    /// The encoded block; values are sliced from it only when handed out.
    block: Bytes,
    keys: Bytes,
    entries: Vec<ScanEntryMeta>,
    entries_charge: Option<ResourceReservation>,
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
    pub(crate) value: Option<Bytes>,
    pub(crate) sequence: u64,
    pub(crate) entry_type: EntryType,
    pub(crate) expiration: Option<u64>,
}

impl DecodedScanBlock {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn entry(&self, index: usize) -> ScanEntry {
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
    entries_charge: Option<ResourceReservation>,
}

impl ScanIntervalScratch {
    /// Points the decoder at `block`'s restart directory, read once per
    /// block, and returns its restart count.
    pub(crate) fn attach(&mut self, block: &Bytes) -> MidgeResult<usize> {
        let layout = crate::sst::data_block::DataBlockLayout::read(block)?;
        self.decoder.attach(&layout);
        Ok(layout.restart_count)
    }

    /// Takes back a consumed interval's entry vector and its reservation.
    pub(crate) fn recycle(&mut self, consumed: DecodedScanBlock) {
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

/// Decode one restart interval of the block `scratch` is attached to.
pub(crate) fn decode_scan_interval(
    block_data: &Bytes,
    restart: usize,
    reverse: bool,
    budget: Option<&ReadMemory>,
    scratch: &mut ScanIntervalScratch,
) -> MidgeResult<DecodedScanBlock> {
    let stop = scratch.decoder.seek_restart(block_data, restart, reverse)?;
    let decoded = decode_scan_extent(block_data, Some(stop), budget, scratch)?;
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
        keys: retain_data_bytes(Bytes::from(keys), keys_charge),
        entries,
        entries_charge,
    })
}

fn retain_data_bytes(bytes: bytes::Bytes, charge: Option<ResourceReservation>) -> bytes::Bytes {
    if let Some(charge) = charge {
        bytes::Bytes::from_owner(ChargedBytes {
            bytes,
            _charge: charge,
        })
    } else {
        bytes
    }
}

struct ChargedBytes {
    bytes: bytes::Bytes,
    _charge: ResourceReservation,
}

impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}
