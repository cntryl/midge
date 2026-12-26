use super::{BlockHandle, SstFileIo, SstSummaryProgress, SstVerificationStats};
use crate::memtable::range_tombstone_index::FragmentedRangeTombstones;
use crate::sst::bloom::BlockBloomFilter;
use crate::sst::index::tuner::IndexKind;
use crate::sst::trie::TrieReader;
use crate::sst::types::{
    decode_range_tombstones, range_tombstone_memory_bound, Footer, SstMetadata, SST_FOOTER_MAGIC,
    SST_FOOTER_SIZE,
};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::File;
use cntryl_midge_core::io::FsError;
use std::convert::TryFrom;
use std::sync::Arc;

impl SstFileIo {
    /// Read, checksum, and decode every block referenced by this SST.
    ///
    /// Opening an SST validates only its footer and metadata. Authoritative
    /// verification must also validate the index, optional accelerators, and
    /// every data block so late corruption cannot hide behind intact metadata.
    pub fn verify_all_blocks(&self) -> MidgeResult<SstVerificationStats> {
        self.verify_all_blocks_until(None)
    }

    pub fn verify_all_blocks_until(
        &self,
        deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
    ) -> MidgeResult<SstVerificationStats> {
        let file_size = self
            .fs
            .metadata(&self.path)
            .map_err(FsError::into_midge)?
            .len;
        let footer = self
            .footer
            .as_ref()
            .ok_or_else(|| MidgeError::Corruption("SST footer is missing".into()))?;
        let index = self.parse_index_entries()?;

        Self::validate_block_handle(footer.meta_index_handle, self.block_region_end, "metadata")?;
        Self::validate_block_handle(footer.index_handle, self.block_region_end, "index")?;
        let _ = self.read_block(&footer.meta_index_handle)?;
        let _ = self.read_block(&footer.index_handle)?;

        if let Some(handle) = footer.trie_handle {
            Self::validate_block_handle(handle, self.block_region_end, "trie")?;
            let trie = self.read_block(&handle)?;
            let _ = TrieReader::new(&trie)?;
        }
        if let Some(handle) = footer.block_bloom_handle {
            Self::validate_block_handle(handle, self.block_region_end, "block bloom")?;
            let bloom = self.read_block(&handle)?;
            let _ = BlockBloomFilter::deserialize(&bloom)?;
        }

        let mut summary = SstSummaryProgress::default();
        for tombstone in &self.range_tombstones {
            if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
                return Err(MidgeError::Timeout(
                    "SST verification deadline expired".into(),
                ));
            }
            summary.observe(file_size, &tombstone.start, tombstone.seq, None)?;
            summary.observe(file_size, &tombstone.end, tombstone.seq, None)?;
        }
        for (_, handle) in index.iter() {
            if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
                return Err(MidgeError::Timeout(
                    "SST verification deadline expired".into(),
                ));
            }
            Self::validate_block_handle(handle, self.block_region_end, "data")?;
            let block = self.read_block(&handle)?;
            let decoded = self.decode_scan_block(&block)?;
            for index in 0..decoded.len() {
                if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
                    return Err(MidgeError::Timeout(
                        "SST verification deadline expired".into(),
                    ));
                }
                let entry = decoded.entry(index);
                summary.observe(file_size, &entry.key, entry.sequence, None)?;
                summary.observe_expiration(entry.expiration);
            }
        }

        if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
            return Err(MidgeError::Timeout(
                "SST verification deadline expired".into(),
            ));
        }
        let summary = summary
            .summary
            .ok_or_else(|| MidgeError::Corruption("SST contains no publishable entries".into()))?;
        if self
            .smallest_key
            .as_ref()
            .is_some_and(|key| summary.smallest_key.as_slice() < key.as_slice())
            || self
                .largest_key
                .as_ref()
                .is_some_and(|key| summary.largest_key.as_slice() > key.as_slice())
        {
            return Err(MidgeError::Corruption(
                "SST persisted key range hides decoded entries".into(),
            ));
        }

        Ok(SstVerificationStats {
            size_bytes: file_size,
            data_blocks: u64::try_from(index.len()).unwrap_or(u64::MAX),
            summary,
        })
    }

    pub(super) fn validate_block_handle(
        handle: BlockHandle,
        block_region_end: u64,
        kind: &str,
    ) -> MidgeResult<()> {
        let end = handle.offset.checked_add(handle.size).ok_or_else(|| {
            MidgeError::Corruption(format!("SST {kind} block handle overflows file offsets"))
        })?;
        let minimum_size = 4_u64.saturating_add(
            u64::try_from(cntryl_midge_core::codec::BLOCK_TRAILER_SIZE).unwrap_or(u64::MAX),
        );
        if handle.size < minimum_size || end > block_region_end {
            return Err(MidgeError::Corruption(format!(
                "SST {kind} block [{}, {}) exceeds block region ending at {block_region_end}",
                handle.offset, end
            )));
        }
        Ok(())
    }

    pub(super) fn load_metadata(&mut self, load_accelerators: bool) -> MidgeResult<()> {
        // Open file in read-only mode
        // Get file size
        let metadata = self.fs.metadata(&self.path).map_err(FsError::into_midge)?;
        let file_size = metadata.len;

        let footer_size = u64::try_from(SST_FOOTER_SIZE).expect("V5 footer size fits u64");
        let read_only = cntryl_midge_core::io::OpenOptions {
            mode: cntryl_midge_core::io::OpenMode::ReadOnly,
            create: false,
            create_new: false,
            truncate: false,
        };
        // One owned handle serves this reader for its lifetime (#919); a
        // backend without owned handles falls back to opening per read.
        self.handle = match cntryl_midge_core::io::open_persistent_handle(
            self.fs.as_ref(),
            &self.path,
            read_only,
        ) {
            Ok(handle) => Some(handle),
            Err(FsError::Unsupported(_)) => None,
            Err(error) => return Err(error.into_midge()),
        };
        let footer = {
            let transient;
            let file: &dyn File = if let Some(handle) = &self.handle {
                handle.as_ref()
            } else {
                transient = self
                    .fs
                    .open(&self.path, read_only)
                    .map_err(FsError::into_midge)?;
                transient.as_ref()
            };
            Self::read_footer(file, file_size, footer_size)?
        };
        let footer_offset = file_size - footer_size;
        self.block_region_end = footer_offset;
        Self::validate_block_handle(footer.meta_index_handle, footer_offset, "metadata")?;
        Self::validate_block_handle(footer.index_handle, footer_offset, "index")?;
        if let Some(handle) = footer.trie_handle {
            Self::validate_block_handle(handle, footer_offset, "trie")?;
        }
        if let Some(handle) = footer.block_bloom_handle {
            Self::validate_block_handle(handle, footer_offset, "block bloom")?;
        }
        self.footer = Some(footer);
        // Correct reads need the bounds, the range tombstones and the index.
        self.load_sst_metadata()?;
        drop(self.ephemeral_index_entries_from(None)?);
        // The rest only makes them faster, and is left out when the memory
        // for file metadata has no room for it.
        if load_accelerators {
            self.load_trie()?;
            self.load_block_bloom()?;
            self.index_range_tombstones()?;
        }
        self.settle_metadata();

        Ok(())
    }

    /// Load the trie of an SST that was written with one. Without it a lookup
    /// searches the whole block index.
    fn load_trie(&mut self) -> MidgeResult<()> {
        let trie_handle = self.footer.as_ref().and_then(|footer| footer.trie_handle);
        let handle = match (self.index_kind, trie_handle) {
            (IndexKind::Trie, Some(handle)) => handle,
            (IndexKind::Trie, None) => {
                return Err(MidgeError::Corruption(
                    "Trie-selected SST metadata is missing trie footer handle".into(),
                ));
            }
            (IndexKind::Sparse, Some(_handle)) => {
                return Err(MidgeError::Corruption(
                    "Sparse-selected SST metadata should not carry trie footer handle".into(),
                ));
            }
            (IndexKind::Sparse, None) => return Ok(()),
        };
        let trie = self.load_accelerator(
            handle,
            "SST trie",
            |decoded| decoded.saturating_mul(3).saturating_add(256),
            |decoded| {
                let trie = TrieReader::new(decoded)?;
                let retained = trie.memory_usage();
                Ok((trie, retained))
            },
        )?;
        self.trie_reader = trie.map(Arc::new);
        Ok(())
    }

    /// Load the block filters. Without them a lookup reads every candidate
    /// block, so a missing filter costs time but never hides a key.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter block cannot be read or decoded.
    fn load_block_bloom(&mut self) -> MidgeResult<()> {
        let Some(handle) = self
            .footer
            .as_ref()
            .and_then(|footer| footer.block_bloom_handle)
        else {
            return Ok(());
        };
        self.block_bloom_filter = self.load_accelerator(
            handle,
            "SST block bloom",
            BlockBloomFilter::memory_bound,
            |decoded| {
                let filter = BlockBloomFilter::deserialize(decoded)?;
                let retained = filter.memory_usage();
                Ok((filter, retained))
            },
        )?;
        Ok(())
    }

    /// Decode the V5 footer at the end of `file`, naming legacy formats.
    fn read_footer(file: &dyn File, file_size: u64, footer_size: u64) -> MidgeResult<Footer> {
        if file_size < footer_size {
            if file_size >= 8
                && file
                    .read_at(file_size - 8, 8)
                    .map_err(FsError::into_midge)?
                    .as_ref()
                    .eq(&SST_FOOTER_MAGIC.to_le_bytes())
            {
                return Err(MidgeError::CompatibilityError(
                    "legacy SST V1-V4 is unsupported; this build requires V5".into(),
                ));
            }
            return Err(MidgeError::Corruption(format!(
                "SST is too short for the {SST_FOOTER_SIZE}-byte V5 footer"
            )));
        }
        let footer_data = file
            .read_at(file_size - footer_size, footer_size)
            .map_err(FsError::into_midge)?;
        match Footer::decode(&footer_data) {
            Ok(footer) => Ok(footer),
            Err(error) => {
                let trailing_magic = file
                    .read_at(file_size.saturating_sub(8), 8)
                    .map_err(FsError::into_midge)?;
                if trailing_magic.as_ref() == SST_FOOTER_MAGIC.to_le_bytes() {
                    return Err(MidgeError::CompatibilityError(
                        "legacy SST V1-V4 is unsupported; this build requires V5".into(),
                    ));
                }
                Err(error)
            }
        }
    }

    fn load_sst_metadata(&mut self) -> MidgeResult<()> {
        let Some(footer) = self.footer.clone() else {
            return Ok(());
        };

        let metadata_block = self.read_metadata_block(&footer.meta_index_handle, "SST metadata")?;
        if metadata_block.bytes.is_empty() {
            return Err(MidgeError::Corruption(
                "SST V5 metadata block is empty".into(),
            ));
        }

        let parsed = self.reserve_metadata(
            metadata_block.bytes.len().saturating_add(256),
            "SST metadata",
            Need::Required,
        )?;
        let metadata = SstMetadata::decode(&metadata_block.bytes)?;
        drop(metadata_block);
        self.format_version = metadata.format_version;
        self.index_kind = metadata.index_kind;
        self.smallest_key = metadata
            .key_range
            .as_ref()
            .map(|range| range.smallest_key.clone());
        self.largest_key = metadata
            .key_range
            .as_ref()
            .map(|range| range.largest_key.clone());
        self.range_tombstone_handle = metadata.range_tombstone_handle;
        let key_bytes = [&self.smallest_key, &self.largest_key]
            .into_iter()
            .flatten()
            .map(Vec::capacity)
            .sum();
        self.retain_metadata(parsed, key_bytes, "SST metadata", Need::Required)?;
        self.load_range_tombstones(metadata.range_tombstone_handle)
    }

    /// Range tombstones hide keys, so an SST that has them never opens
    /// without all of them.
    fn load_range_tombstones(&mut self, handle: Option<BlockHandle>) -> MidgeResult<()> {
        self.range_tombstones = Vec::new();
        let Some(handle) = handle else {
            return Ok(());
        };
        let resource = "SST range tombstones";
        Self::validate_block_handle(handle, self.block_region_end, "range tombstone")?;
        let block = self.read_metadata_block(&handle, resource)?;
        let parsed = self.reserve_metadata(
            range_tombstone_memory_bound(&block.bytes),
            resource,
            Need::Required,
        )?;
        self.range_tombstones = decode_range_tombstones(&block.bytes)?;
        drop(block);
        let retained = self.range_tombstones.iter().fold(
            self.range_tombstones
                .capacity()
                .saturating_mul(std::mem::size_of::<cntryl_midge_core::types::RangeTombstone>()),
            |total, range| {
                total
                    .saturating_add(range.start.capacity())
                    .saturating_add(range.end.capacity())
            },
        );
        self.retain_metadata(parsed, retained, resource, Need::Required)
    }

    /// Build the lookup index over the range tombstones. Without it a lookup
    /// compares its key with every tombstone.
    fn index_range_tombstones(&mut self) -> MidgeResult<()> {
        let resource = "SST range tombstone index";
        if self.range_tombstones.is_empty() {
            return Ok(());
        }
        let built = {
            let reserve = |bytes| self.reserve_metadata(bytes, resource, Need::Optional);
            FragmentedRangeTombstones::build_charged(&self.range_tombstones, reserve)
        };
        match built {
            Ok(Some((index, charge))) => {
                let retained = index.memory_usage();
                self.range_tombstone_index = Some(index);
                self.retain_metadata(charge, retained, resource, Need::Optional)
            }
            Ok(None) => Ok(()),
            Err(MidgeError::ResourceLimit(_)) => {
                self.note_missing_accelerator(FragmentedRangeTombstones::memory_bound(
                    &self.range_tombstones,
                ));
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Remember that a part was left out although its `needed` bytes fit the
    /// share for file metadata beside what this reader holds. Only other
    /// readers were in the way then, and a later open can have it.
    fn note_missing_accelerator(&mut self, needed: usize) {
        let needed = needed.saturating_add(self.metadata_bytes());
        self.accelerator_postponed |= self
            .metadata_budget
            .as_ref()
            .is_some_and(|memory| needed <= memory.share().limit());
    }

    pub(super) fn validate_nonoverlapping_references(
        &self,
        index: &super::block_index::BlockIndex,
    ) -> MidgeResult<()> {
        let footer = self
            .footer
            .as_ref()
            .ok_or_else(|| MidgeError::Corruption("SST footer is missing".into()))?;
        let mut handles = vec![
            ("metadata", footer.meta_index_handle),
            ("index", footer.index_handle),
        ];
        if let Some(handle) = footer.trie_handle {
            handles.push(("trie", handle));
        }
        if let Some(handle) = footer.block_bloom_handle {
            handles.push(("block bloom", handle));
        }
        if let Some(handle) = self.range_tombstone_handle {
            handles.push(("range tombstone", handle));
        }
        handles.extend(index.iter().map(|(_, handle)| ("data", handle)));
        handles.sort_unstable_by_key(|(_, handle)| handle.offset);

        if handles
            .first()
            .is_some_and(|(_, handle)| handle.offset != 0)
        {
            return Err(MidgeError::Corruption(
                "SST block references leave unreferenced bytes at the start of the file".into(),
            ));
        }

        for pair in handles.windows(2) {
            let (left_kind, left) = pair[0];
            let (right_kind, right) = pair[1];
            let left_end = left.offset.checked_add(left.size).ok_or_else(|| {
                MidgeError::Corruption(format!(
                    "SST {left_kind} block handle overflows file offsets"
                ))
            })?;
            if left_end > right.offset {
                return Err(MidgeError::Corruption(format!(
                    "SST {left_kind} block overlaps {right_kind} block"
                )));
            }
            if left_end < right.offset {
                return Err(MidgeError::Corruption(format!(
                    "SST {left_kind} and {right_kind} blocks leave unreferenced bytes"
                )));
            }
        }
        if handles.last().is_some_and(|(_, handle)| {
            handle.offset.checked_add(handle.size) != Some(self.block_region_end)
        }) {
            return Err(MidgeError::Corruption(
                "SST block references do not exactly reach the V5 footer".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn read_block(&self, handle: &BlockHandle) -> MidgeResult<bytes::Bytes> {
        Self::validate_block_handle(*handle, self.block_region_end, "referenced")?;
        self.with_block_file(None, |file| self.read_block_from(file, handle))
    }

    pub(super) fn with_block_file<T>(
        &self,
        file: Option<&dyn File>,
        read: impl FnOnce(&dyn File) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        if let Some(file) = file {
            return read(file);
        }
        if let Some(file) = &self.handle {
            return read(file.as_ref());
        }
        let file = self
            .fs
            .open(
                &self.path,
                cntryl_midge_core::io::OpenOptions {
                    mode: cntryl_midge_core::io::OpenMode::ReadOnly,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .map_err(FsError::into_midge)?;

        read(file.as_ref())
    }

    /// Read one data block, charged for as long as its bytes are held. The
    /// flag tells whether the cache may keep it: a block in borrowed memory
    /// belongs to its read alone.
    pub(super) fn read_data_block(
        &self,
        handle: &BlockHandle,
        file: Option<&dyn File>,
    ) -> MidgeResult<(bytes::Bytes, bool)> {
        self.with_block_file(file, |file| {
            let (bytes, charge) = self.read_framed_block(
                file,
                handle,
                |size| {
                    self.data_budget
                        .as_ref()
                        .map(|budget| budget.reserve(size, "SST block frame"))
                        .transpose()
                },
                |size| self.reserve_decoded_data(size),
            )?;
            // The stored frame is gone, so the block may fit read memory now.
            let charge = self
                .data_budget
                .as_ref()
                .zip(charge)
                .map(|(budget, charge)| budget.settle(charge));
            let cacheable = self
                .data_budget
                .as_ref()
                .zip(charge.as_ref())
                .is_none_or(|(budget, charge)| !budget.is_borrowed(charge));
            Ok((Self::retain_data_bytes(bytes, charge), cacheable))
        })
    }

    pub(super) fn reserve_decoded_data(
        &self,
        size: usize,
    ) -> MidgeResult<Option<super::ResourceReservation>> {
        self.data_budget
            .as_ref()
            .map(|budget| {
                budget.reserve(
                    crate::sst::cache::CacheValue::charged_bytes(size),
                    "decoded SST block",
                )
            })
            .transpose()
    }

    pub(super) fn retain_data_bytes(
        bytes: bytes::Bytes,
        charge: Option<super::ResourceReservation>,
    ) -> bytes::Bytes {
        if let Some(charge) = charge {
            bytes::Bytes::from_owner(ChargedBytes {
                bytes,
                _charge: charge,
            })
        } else {
            bytes
        }
    }

    /// Read one metadata block that correct reads need. Its stored form is
    /// charged while it is decoded, its decoded form until the returned block
    /// is dropped.
    pub(super) fn read_metadata_block(
        &self,
        handle: &BlockHandle,
        resource: &'static str,
    ) -> MidgeResult<MetadataBlock> {
        let reserve = |bytes| self.reserve_metadata(bytes, resource, Need::Required);
        let (bytes, charge) = self.with_block_file(None, |file| {
            self.read_framed_block(file, handle, reserve, reserve)
        })?;
        Ok(MetadataBlock {
            bytes,
            _charge: charge,
        })
    }

    /// Charge file metadata before it is allocated. A reader without a
    /// budget is not charged.
    fn reserve_metadata(
        &self,
        bytes: usize,
        resource: &'static str,
        need: Need,
    ) -> MidgeResult<Option<super::ResourceReservation>> {
        self.metadata_budget
            .as_ref()
            .map(|memory| match need {
                Need::Required => memory.reserve(bytes, resource),
                Need::Optional => memory.reserve_optional(bytes, resource),
            })
            .transpose()
    }

    pub(super) fn reserve_required_metadata(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<Option<super::ResourceReservation>> {
        self.reserve_metadata(bytes, resource, Need::Required)
    }

    pub(super) fn reserve_scan_plan(
        &self,
        bytes: usize,
    ) -> MidgeResult<Option<super::ResourceReservation>> {
        Ok(self.settle_required_metadata(
            self.reserve_required_metadata(bytes, "SST scan block plan")?,
        ))
    }

    pub(super) fn settle_required_metadata(
        &self,
        reservation: Option<super::ResourceReservation>,
    ) -> Option<super::ResourceReservation> {
        match (reservation, self.metadata_budget.as_ref()) {
            (Some(reservation), Some(memory)) => Some(memory.settle(reservation)),
            (reservation, _) => reservation,
        }
    }

    /// Keep `retained` bytes of a parse charge with the reader for the
    /// structure that was parsed, and release the rest.
    fn retain_metadata(
        &mut self,
        parsed: Option<super::ResourceReservation>,
        retained: usize,
        resource: &'static str,
        need: Need,
    ) -> MidgeResult<()> {
        if let Some(mut charge) = parsed {
            charge.resize(retained, resource)?;
            match need {
                Need::Required => self.metadata_reservations.push(charge),
                Need::Optional => self.accelerator_reservations.push(charge),
            }
        }
        Ok(())
    }

    /// Load a part that only makes reads faster, or `None` when there is no
    /// room for it. Damage is still an error.
    fn load_accelerator<T>(
        &mut self,
        handle: BlockHandle,
        resource: &'static str,
        memory_bound: impl Fn(usize) -> usize,
        parse: impl FnOnce(&[u8]) -> MidgeResult<(T, usize)>,
    ) -> MidgeResult<Option<T>> {
        let stored = usize::try_from(handle.size).unwrap_or(usize::MAX);
        // All three forms of the block at once. The decoded size is a guess
        // until the stored block has been read.
        let needed = std::cell::Cell::new(stored.saturating_mul(3));
        let load = |reader: &Self| {
            let (bytes, _decoded) = reader.with_block_file(None, |file| {
                reader.read_framed_block(
                    file,
                    &handle,
                    |stored| reader.reserve_metadata(stored, resource, Need::Optional),
                    |decoded| {
                        needed.set(
                            stored
                                .saturating_add(decoded)
                                .saturating_add(memory_bound(decoded)),
                        );
                        reader.reserve_metadata(decoded, resource, Need::Optional)
                    },
                )
            })?;
            let charge =
                reader.reserve_metadata(memory_bound(bytes.len()), resource, Need::Optional)?;
            let (part, retained) = parse(&bytes)?;
            Ok((part, retained, charge))
        };
        let loaded = load(self).and_then(|(part, retained, charge)| {
            self.retain_metadata(charge, retained, resource, Need::Optional)?;
            Ok(part)
        });
        match loaded {
            Ok(part) => Ok(Some(part)),
            Err(MidgeError::ResourceLimit(reason)) if self.metadata_budget.is_some() => {
                tracing::debug!(path = %self.path.0, resource, %reason, "reading an SST without an accelerator");
                self.note_missing_accelerator(needed.get());
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Move what was borrowed while the temporary buffers existed back into
    /// the read pool, as far as it fits.
    fn settle_metadata(&mut self) {
        if let Some(memory) = &self.metadata_budget {
            self.metadata_reservations = std::mem::take(&mut self.metadata_reservations)
                .into_iter()
                .map(|charge| memory.settle(charge))
                .collect();
        }
    }

    pub(super) fn read_block_from(
        &self,
        file: &dyn File,
        handle: &BlockHandle,
    ) -> MidgeResult<bytes::Bytes> {
        self.read_framed_block(file, handle, |_| Ok(()), |_| Ok(()))
            .map(|(block, ())| block)
    }

    /// Read and decode one handle through the same checked framing as all
    /// other SST readers. The caller reserves its retained decoded form before
    /// decompression so metadata and recovery can keep different lifetimes.
    pub(super) fn read_framed_block<S, R>(
        &self,
        file: &dyn File,
        handle: &BlockHandle,
        reserve_stored: impl FnOnce(usize) -> MidgeResult<S>,
        reserve_decoded: impl FnOnce(usize) -> MidgeResult<R>,
    ) -> MidgeResult<(bytes::Bytes, R)> {
        Self::validate_block_handle(*handle, self.block_region_end, "referenced")?;
        let stored_size = usize::try_from(handle.size).map_err(|_| {
            MidgeError::ResourceLimit("stored SST block exceeds addressable memory".into())
        })?;
        let compressed_reservation = reserve_stored(stored_size)?;
        let buffer = file
            .read_at(handle.offset, handle.size)
            .map_err(FsError::into_midge)?;
        let result = Self::decode_framed_block(&buffer, reserve_decoded);
        drop(buffer);
        drop(compressed_reservation);
        result
    }

    pub(super) fn decode_framed_block<R>(
        buffer: &[u8],
        reserve_decoded: impl FnOnce(usize) -> MidgeResult<R>,
    ) -> MidgeResult<(bytes::Bytes, R)> {
        let raw = Self::split_block_frame(buffer)?;
        let block = cntryl_midge_core::codec::VerifiedBlock::verify(raw)?;
        let declared = block.decompressed_size()?;
        let reservation = reserve_decoded(declared)?;
        let decoded = block.decompress()?;
        if decoded.len() > declared {
            return Err(MidgeError::Corruption(
                "decoded SST block exceeded its declared size".into(),
            ));
        }
        Ok((decoded, reservation))
    }

    /// Split a block frame read from its handle: a `u32` length prefix that
    /// covers the rest exactly, then the payload with its trailer. Every
    /// block reader goes through this (#510).
    pub(super) fn split_block_frame(buffer: &[u8]) -> MidgeResult<&[u8]> {
        let prefix: [u8; 4] = buffer
            .get(..4)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| MidgeError::Corruption("Block too short".into()))?;
        let payload_len = u32::from_le_bytes(prefix) as usize;
        if payload_len.checked_add(4) != Some(buffer.len()) {
            return Err(MidgeError::Corruption(
                "SST block length prefix does not exactly match its handle".into(),
            ));
        }
        let payload = &buffer[4..];
        if payload.len() < cntryl_midge_core::codec::BLOCK_TRAILER_SIZE {
            return Err(MidgeError::Corruption(
                "SST V5 block is too short for its mandatory trailer".into(),
            ));
        }
        Ok(payload)
    }

    /// The number of leading bytes an entry shares with the previous key,
    /// checked against that key. Every entry decoder goes through this.
    pub(super) fn shared_prefix_len(
        shared_len: usize,
        previous_key_len: usize,
    ) -> MidgeResult<usize> {
        if shared_len > previous_key_len {
            return Err(MidgeError::Corruption(
                "Invalid shared prefix length in SST entry".into(),
            ));
        }
        Ok(shared_len)
    }
}

struct ChargedBytes {
    bytes: bytes::Bytes,
    _charge: super::ResourceReservation,
}

impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

/// A decoded metadata block and the charge for its bytes.
pub(super) struct MetadataBlock {
    pub(super) bytes: bytes::Bytes,
    pub(super) _charge: Option<super::ResourceReservation>,
}

/// Whether reads would be wrong without a part of the file's metadata, or
/// only slower.
#[derive(Clone, Copy)]
enum Need {
    Required,
    Optional,
}
