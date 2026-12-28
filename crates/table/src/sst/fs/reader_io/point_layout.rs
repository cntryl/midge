//! Point-only layout experiment for the SST benchmarks. Repack actual V5
//! data frames unchanged so that geometry and routing can be varied separately.
//! Trial files use their own magic and are never published by the engine.

use super::{block_index::BlockIndex, BlockHandle, SstFileIo};
use crate::sst::bloom::{BlockBloomFilter, BloomWriter};
use crate::sst::fs::factory_io::FsSstWriter;
use bytes::Bytes;
use cntryl_midge_core::codec::{compress_block_with_trailer, CompressionPolicy};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{File, Fs, FsError, FsPath, OpenMode, OpenOptions};
use cntryl_midge_core::types::KeyState;
use std::sync::{Arc, OnceLock};

const MAGIC: &[u8; 8] = b"MDGEPIDX";
const FOOTER_BYTES: usize = 32;
const FOOTER_SIZE: u64 = FOOTER_BYTES as u64;
const LEAF_TARGET: usize = 32 * 1024;

/// Upper fences are the last internal keys in the child. Sequence order is
/// descending within an equal user key, including across leaf boundaries.
#[derive(Default)]
struct Fences {
    entries: Vec<(Vec<u8>, BlockHandle)>,
    sequences: Vec<u64>,
    size: usize,
}

impl Fences {
    fn push(&mut self, key: &[u8], sequence: u64, handle: BlockHandle) {
        self.size += key.len() + 28;
        self.entries.push((key.to_vec(), handle));
        self.sequences.push(sequence);
    }

    fn encode(&self) -> MidgeResult<Vec<u8>> {
        let index = FsSstWriter::serialize_index(&self.entries)?;
        let mut bytes = Vec::with_capacity(4 + self.size);
        let length = u32::try_from(index.len())
            .map_err(|_| MidgeError::ResourceLimit("trial index is too large".into()))?;
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(&index);
        for sequence in &self.sequences {
            bytes.extend_from_slice(&sequence.to_le_bytes());
        }
        Ok(bytes)
    }
}

struct Directory {
    index: BlockIndex,
    sequences: Vec<u64>,
}

impl Directory {
    fn decode(bytes: &[u8], region_end: u64) -> MidgeResult<(Self, &[u8])> {
        let invalid = || MidgeError::Corruption("invalid point directory extent".into());
        let length = u32::from_le_bytes(*bytes.first_chunk::<4>().ok_or_else(invalid)?) as usize;
        let (keys, tail) = bytes[4..].split_at_checked(length).ok_or_else(invalid)?;
        let index = BlockIndex::decode(keys, region_end)?;
        let size = index.len().checked_mul(8).ok_or_else(invalid)?;
        let (encoded, rest) = tail.split_at_checked(size).ok_or_else(invalid)?;
        let sequences: Vec<_> = encoded
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes)
            .collect();
        if index.is_empty()
            || (1..index.len())
                .any(|i| index.key(i - 1) == index.key(i) && sequences[i - 1] < sequences[i])
        {
            return Err(MidgeError::Corruption("invalid point fence order".into()));
        }
        Ok((Self { index, sequences }, rest))
    }

    fn seek(&self, key: &[u8], snapshot: u64) -> usize {
        let mut lo = 0;
        let mut hi = self.index.len();
        while lo < hi {
            let mid = usize::midpoint(lo, hi);
            let upper = self.index.key(mid);
            if upper < key || (upper == key && self.sequences[mid] > snapshot) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

struct Leaf {
    pages: Directory,
    filters: BlockBloomFilter,
}

#[derive(Default)]
struct LeafBuilder {
    fences: Fences,
    filters: BlockBloomFilter,
}

impl LeafBuilder {
    fn add(&mut self, source: &SstFileIo, page: BlockHandle) -> MidgeResult<()> {
        let block = source.read_block(&page)?;
        let entries = source.decode_scan_block(&block)?;
        let last = entries
            .len()
            .checked_sub(1)
            .ok_or_else(|| MidgeError::Corruption("empty trial data page".into()))?;
        let fence = entries.entry(last);
        self.fences.push(&fence.key, fence.sequence, page);
        let mut bloom = BloomWriter::for_data_block(entries.len());
        for i in 0..entries.len() {
            bloom.insert(&entries.entry(i).key);
        }
        self.filters.add_block_bloom(&bloom);
        Ok(())
    }

    fn finish(self, file: &mut dyn File, root: &mut Fences) -> MidgeResult<()> {
        let mut bytes = self.fences.encode()?;
        bytes.extend_from_slice(&self.filters.serialize());
        let handle = append_frame(file, &bytes)?;
        let (key, _) = self.fences.entries.last().expect("nonempty leaf");
        root.push(
            key,
            *self.fences.sequences.last().expect("leaf fence"),
            handle,
        );
        Ok(())
    }
}

fn append_frame(file: &mut dyn File, bytes: &[u8]) -> MidgeResult<BlockHandle> {
    let encoded = compress_block_with_trailer(bytes, &CompressionPolicy::default())?;
    let length = u32::try_from(encoded.len())
        .map_err(|_| MidgeError::ResourceLimit("trial frame too large".into()))?;
    let offset = file.len().map_err(FsError::into_midge)?;
    file.append(Bytes::copy_from_slice(&length.to_le_bytes()))
        .map_err(FsError::into_midge)?;
    file.append(encoded).map_err(FsError::into_midge)?;
    Ok(BlockHandle::new(offset, u64::from(length) + 4))
}

/// Build a point-only trial file from a validated V5 table.
pub fn repack(source: &SstFileIo, name: &str) -> MidgeResult<()> {
    if !source.range_tombstones.is_empty() {
        return Err(MidgeError::NotSupported(
            "the point layout trial excludes range deletions".into(),
        ));
    }
    let index = source.index_entries()?;
    let mut file = source
        .fs
        .open(
            &FsPath::new(name),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: true,
                truncate: false,
            },
        )
        .map_err(FsError::into_midge)?;
    let mut leaves = Vec::new();
    let mut leaf = LeafBuilder::default();
    for (_, page) in index.iter() {
        if file.len().map_err(FsError::into_midge)? != page.offset {
            return Err(MidgeError::Corruption("noncontiguous point pages".into()));
        }
        let bytes = source.with_block_file(None, |original| {
            original
                .read_at(page.offset, page.size)
                .map_err(FsError::into_midge)
        })?;
        file.append(bytes).map_err(FsError::into_midge)?;
        leaf.add(source, page)?;
        if leaf.fences.size + leaf.filters.size_bytes() >= LEAF_TARGET {
            leaves.push(std::mem::take(&mut leaf));
        }
    }
    if !leaf.fences.entries.is_empty() {
        leaves.push(leaf);
    }
    if leaves.is_empty() {
        return Err(MidgeError::InvalidArgument("empty point trial".into()));
    }
    let data_end = file.len().map_err(FsError::into_midge)?;
    let mut root = Fences::default();
    for partition in leaves {
        partition.finish(file.as_mut(), &mut root)?;
    }
    let directory = append_frame(file.as_mut(), &root.encode()?)?;
    let mut footer = Vec::with_capacity(FOOTER_BYTES);
    footer.extend_from_slice(MAGIC);
    footer.extend_from_slice(&data_end.to_le_bytes());
    footer.extend_from_slice(&directory.offset.to_le_bytes());
    footer.extend_from_slice(
        &u32::try_from(directory.size)
            .map_err(|_| MidgeError::ResourceLimit("trial root too large".into()))?
            .to_le_bytes(),
    );
    footer.extend_from_slice(&crc32c::crc32c(&footer).to_le_bytes());
    file.append(footer.into()).map_err(FsError::into_midge)?;
    Ok(())
}

/// Point-only reader for experiments. It uses the production block cache,
/// compression, restart decoder and MVCC resolution of the V5 reader.
pub struct PartitionedReader {
    data: SstFileIo,
    root: Directory,
    leaves: Vec<OnceLock<Leaf>>,
    root_bytes: u64,
}

impl PartitionedReader {
    pub fn open(name: &str, fs: Arc<dyn Fs>) -> MidgeResult<Self> {
        let mut data = SstFileIo::new(name, fs);
        data.handle = Some(
            cntryl_midge_core::io::open_persistent_handle(
                data.fs.as_ref(),
                &data.path,
                OpenOptions::READ_ONLY,
            )
            .map_err(FsError::into_midge)?,
        );
        let invalid = || MidgeError::Corruption("invalid trial footer".into());
        let file = data.handle.as_deref().expect("open file");
        let end = file
            .len()
            .map_err(FsError::into_midge)?
            .checked_sub(FOOTER_SIZE)
            .ok_or_else(invalid)?;
        let footer = file
            .read_at(end, FOOTER_SIZE)
            .map_err(FsError::into_midge)?;
        if footer.len() != FOOTER_BYTES
            || &footer[..8] != MAGIC
            || crc32c::crc32c(&footer[..28])
                != u32::from_le_bytes(footer[28..].try_into().map_err(|_| invalid())?)
        {
            return Err(invalid());
        }
        let data_end = u64::from_le_bytes(footer[8..16].try_into().map_err(|_| invalid())?);
        let offset = u64::from_le_bytes(footer[16..24].try_into().map_err(|_| invalid())?);
        let size = u64::from(u32::from_le_bytes(
            footer[24..28].try_into().map_err(|_| invalid())?,
        ));
        if data_end >= offset || offset.checked_add(size) != Some(end) {
            return Err(invalid());
        }
        data.block_region_end = end;
        let bytes = data.read_block(&BlockHandle::new(offset, size))?;
        let (root, rest) = Directory::decode(&bytes, offset)?;
        if !rest.is_empty() || root.index.handle(0).offset != data_end {
            return Err(invalid());
        }
        data.block_region_end = data_end;
        let leaves = (0..root.index.len()).map(|_| OnceLock::new()).collect();
        Ok(Self {
            data,
            root,
            leaves,
            root_bytes: size + FOOTER_SIZE,
        })
    }

    #[must_use]
    pub fn with_cache(mut self, cache: Arc<crate::sst::cache::BlockCache>) -> Self {
        self.data = self.data.with_block_cache(cache, 1);
        self
    }

    pub fn loaded_metadata_bytes(&self) -> u64 {
        self.root_bytes
            + self
                .leaves
                .iter()
                .enumerate()
                .filter(|(_, leaf)| leaf.get().is_some())
                .map(|(index, _)| self.root.index.handle(index).size)
                .sum::<u64>()
    }

    fn leaf(&self, slot: usize) -> MidgeResult<&Leaf> {
        let cell = &self.leaves[slot];
        if let Some(leaf) = cell.get() {
            return Ok(leaf);
        }
        let handle = self.root.index.handle(slot);
        let bytes = self.data.with_block_file(None, |file| {
            file.read_at(handle.offset, handle.size)
                .map_err(FsError::into_midge)
        })?;
        let (payload, ()) = SstFileIo::decode_framed_block(&bytes, |_| Ok(()))?;
        let (pages, rest) = Directory::decode(&payload, self.data.block_region_end)?;
        let filters = BlockBloomFilter::deserialize(rest)?;
        let last = pages.index.len() - 1;
        if filters.num_blocks() != pages.index.len()
            || pages.index.key(last) != self.root.index.key(slot)
            || pages.sequences[last] != self.root.sequences[slot]
        {
            return Err(MidgeError::Corruption(
                "trial leaf disagrees with its root".into(),
            ));
        }
        Ok(cell.get_or_init(|| Leaf { pages, filters }))
    }

    pub fn get(&self, key: &[u8], snapshot: u64) -> MidgeResult<(KeyState, u64)> {
        let mut best = KeyState::Absent;
        let mut reads = 0;
        for slot in self.root.seek(key, snapshot)..self.root.index.len() {
            let leaf = self.leaf(slot)?;
            let start = leaf.pages.seek(key, snapshot);
            for page in start..leaf.pages.index.len() {
                if leaf
                    .filters
                    .might_contain_in_block(page, key)
                    .definitely_not_present()
                {
                    return Ok((best, reads));
                }
                let data = self
                    .data
                    .read_cached_data_block(&leaf.pages.index.handle(page))?;
                reads += 1;
                let (_, complete) = self
                    .data
                    .merge_key_run_from_block(&data, key, snapshot, &mut best)?;
                if complete || leaf.pages.index.key(page) != key {
                    return Ok((best, reads));
                }
            }
        }
        Ok((best, reads))
    }
}

/// Unique on-disk bytes used by V5 metadata, excluding point frames.
pub fn v5_metadata_bytes(reader: &SstFileIo) -> MidgeResult<u64> {
    let index = reader.index_entries()?;
    let last = index.handle(
        index
            .len()
            .checked_sub(1)
            .ok_or_else(|| MidgeError::InvalidArgument("empty point trial".into()))?,
    );
    Ok(reader.file_size() - (last.offset + last.size))
}
