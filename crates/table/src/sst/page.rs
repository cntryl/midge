//! Cuts sorted rows into prefix-compressed data pages with restart points.

use crate::sst::encoding;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::types::EntryType;

/// One physical version waiting to be written.
#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub sequence: u64,
    pub op_type: EntryType,
    pub expiration: Option<u64>,
}

/// The distinct keys of one page, in order, in one reused allocation.
#[derive(Default)]
pub(crate) struct PageKeys {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl PageKeys {
    /// Versions of one key are adjacent, so only the previous key can repeat.
    fn push(&mut self, key: &[u8]) {
        if self.last() != Some(key) {
            self.bytes.extend_from_slice(key);
            self.ends.push(self.bytes.len());
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.ends.len()
    }

    pub(crate) fn last(&self) -> Option<&[u8]> {
        let start = self
            .ends
            .len()
            .checked_sub(2)
            .map_or(0, |index| self.ends[index]);
        self.ends.last().map(|end| &self.bytes[start..*end])
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |end| {
            let key = &self.bytes[start..*end];
            start = *end;
            key
        })
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }
}

/// The page being filled, and the ordering state carried across pages.
#[derive(Default)]
pub(crate) struct PageBuilder {
    current_block: Vec<u8>,
    current_block_keys: PageKeys,
    current_block_rows: usize,
    previous_key: Vec<u8>,
    restart_offsets: Vec<u32>,
    last_key: Option<Vec<u8>>,
    last_sequence: u64,
}

impl PageBuilder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn append_row(
        &mut self,
        entry: &PendingEntry,
        block_size: usize,
        flush: impl FnOnce(&mut Self, bool) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        if let Some(last_key) = &self.last_key {
            match entry.key.cmp(last_key) {
                std::cmp::Ordering::Less => {
                    return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                        "sorted SST writer received keys out of order".to_string(),
                    ));
                }
                std::cmp::Ordering::Equal if entry.sequence > self.last_sequence => {
                    return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                        "sorted SST writer received sequences out of descending order".to_string(),
                    ));
                }
                _ => {}
            }
        }

        let target_block_size = Self::clamp_block_size(block_size);
        let restart = self
            .current_block_rows
            .is_multiple_of(crate::sst::data_block::RESTART_INTERVAL);
        let mut continued =
            restart && !self.current_block.is_empty() && self.previous_key == entry.key;
        if restart {
            self.previous_key.clear();
        }
        let mut prepared = Self::prepare_pending_entry(&self.previous_key, entry)?;
        if !self.current_block.is_empty()
            && self
                .current_block
                .len()
                .saturating_add(prepared.encoded_len())
                .saturating_add((self.restart_offsets.len() + usize::from(restart) + 1) * 4)
                > target_block_size
        {
            let duplicate = self.last_key.as_deref() == Some(entry.key.as_slice())
                && self.last_sequence == entry.sequence;
            flush(self, duplicate)?;
            self.previous_key.clear();
            continued = false;
            prepared = Self::prepare_pending_entry(&self.previous_key, entry)?;
        }

        if self
            .current_block_rows
            .is_multiple_of(crate::sst::data_block::RESTART_INTERVAL)
        {
            let offset = u32::try_from(self.current_block.len()).map_err(|_| {
                cntryl_midge_core::common::MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "SST restart offset exceeds u32".into(),
                )
            })?;
            self.restart_offsets.push(
                offset
                    | if continued {
                        crate::sst::data_block::CONTINUED_KEY
                    } else {
                        0
                    },
            );
        }

        if prepared.encoded_len() > target_block_size {
            // A singleton page needs exactly one restart offset and count.
            // Include both now so appending them cannot double a large Vec.
            self.current_block.reserve_exact(prepared.encoded_len() + 8);
        }
        prepared.append_to(&mut self.current_block);
        self.current_block_keys.push(&entry.key);
        self.current_block_rows += 1;
        self.previous_key.clone_from(&entry.key);
        self.last_sequence = entry.sequence;
        match &mut self.last_key {
            Some(last_key) => last_key.clone_from(&entry.key),
            None => self.last_key = Some(entry.key.clone()),
        }
        Ok(())
    }

    pub(crate) fn drain_page(
        &mut self,
        emit: impl FnOnce(&[u8], &PageKeys, u64) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        if self.current_block.is_empty() {
            return Ok(());
        }
        crate::sst::data_block::append_restart_directory(
            &mut self.current_block,
            &self.restart_offsets,
        )?;
        emit(
            &self.current_block,
            &self.current_block_keys,
            self.last_sequence,
        )?;
        self.current_block_keys.clear();
        self.current_block_rows = 0;
        self.current_block.clear();
        self.restart_offsets.clear();
        Ok(())
    }

    fn clamp_block_size(block_size: usize) -> usize {
        block_size.clamp(
            4 * 1024,
            cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE,
        )
    }

    fn shared_prefix_len(previous_key: &[u8], key: &[u8]) -> u16 {
        let shared = previous_key
            .iter()
            .zip(key.iter())
            .take_while(|(left, right)| left == right)
            .count();
        u16::try_from(shared.min(encoding::MAX_SHARED_PREFIX_LEN)).unwrap_or(u16::MAX)
    }

    /// Reject entry types SST writers must never emit.
    ///
    /// lsm-spec sst.md §3.2 forbids writers from emitting `EntryType::Merge`.
    fn writable_entry_type(entry_type: EntryType) -> MidgeResult<EntryType> {
        match entry_type {
            EntryType::Merge => Err(cntryl_midge_core::common::MidgeError::InvalidArgument(format!(
                "SST writers must not emit entry type {entry_type:?}; only Put, Insert, and Delete are writable"
            ))),
            other => Ok(other),
        }
    }

    fn prepare_pending_entry<'a>(
        previous_key: &[u8],
        entry: &'a PendingEntry,
    ) -> MidgeResult<encoding::PreparedEntry<'a>> {
        let entry_type = Self::writable_entry_type(entry.op_type)?;
        let shared_len = Self::shared_prefix_len(previous_key, &entry.key);
        let key_delta = &entry.key[shared_len as usize..];
        encoding::prepare_entry(
            key_delta,
            shared_len,
            entry.value.as_deref(),
            entry.sequence,
            entry_type,
            entry.expiration,
        )
    }
}
