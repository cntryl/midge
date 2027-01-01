use super::{invalid, Transaction};
use crate::wal::{
    encoding::{TxnBatchEncodeRecord, TxnBatchRecord},
    frame::{
        append_frame, append_frame_encoded, WAL_FRAME_HEADER_LEN, WAL_MAX_RECORD_LEN,
        WAL_MAX_VALUE_LEN,
    },
    sequenced::SequencedWalUnit,
    types::{WalOpKind, WalOpRole, WalRecord},
};
use bytes::{Buf, BufMut, Bytes};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::{
    codec::{
        compress_block, decompress_block, decompressed_len_hint, CompressionAlgo, CompressionPolicy,
    },
    common::{MidgeError, MidgeResult},
};
use sha2::{Digest, Sha256};

const CHUNK: &[u8; 4] = b"TX12";
const FIXED: usize = 4 + 4 + 8 * 3 + 4 * 2;
pub(super) const TRAILER: usize = 4 + 32;
const SEPARATE_COMMIT: u32 = 1 << 31;
const OP: usize = 2 + 4 + 4;
const TTL: u8 = 1;
const LZ4: u8 = 2;

fn parts(row: TxnBatchEncodeRecord<'_>) -> MidgeResult<&[u8]> {
    match row.op.role() {
        WalOpRole::ValueWrite if row.range_end.is_none() => row
            .value
            .filter(|v| v.len() <= WAL_MAX_VALUE_LEN)
            .ok_or_else(|| invalid("missing or oversized WAL value")),
        WalOpRole::PointDelete
            if row.value.is_none() && row.range_end.is_none() && row.expiration.is_none() =>
        {
            Ok(&[])
        }
        WalOpRole::RangeDelete if row.value.is_none() && row.expiration.is_none() => row
            .range_end
            .filter(|end| *end > row.key)
            .ok_or_else(|| invalid("invalid WAL range")),
        _ => Err(invalid("WAL operation and fields disagree")),
    }
}

fn member_len(key: usize, data: usize, ttl: bool) -> usize {
    OP.saturating_add(key)
        .saturating_add(data)
        .saturating_add(usize::from(ttl) * 8)
}

// Only values which cannot fit a WAL member on their own need compression.
// Preflight and append must make the same decision before the first write.
fn compressed_value(row: TxnBatchEncodeRecord<'_>, data: &[u8]) -> MidgeResult<Option<Bytes>> {
    let fits = |length| {
        member_len(row.key.len(), length, row.expiration.is_some()) <= WAL_MAX_RECORD_LEN - FIXED
    };
    if fits(data.len()) {
        return Ok(None);
    }
    if row.op.role() == WalOpRole::ValueWrite
        && row.key.len().saturating_add(data.len()) <= WAL_MAX_RECORD_LEN
    {
        let (encoded, algo) =
            compress_block(data, &CompressionPolicy::Fixed(CompressionAlgo::Lz4))?;
        if algo == CompressionAlgo::Lz4 && fits(encoded.len()) {
            return Ok(Some(encoded));
        }
    }
    Err(MidgeError::resource_limit(
        ResourceLimitReason::TransactionTooLarge {
            bytes: row.key.len().saturating_add(data.len()),
            limit: WAL_MAX_RECORD_LEN,
        },
        "entry exceeds the selected WAL frame limit".into(),
    ))
}

fn encoded_member_len(row: TxnBatchEncodeRecord<'_>) -> MidgeResult<usize> {
    let data = parts(row)?;
    let compressed = compressed_value(row, data)?;
    Ok(member_len(
        row.key.len(),
        compressed.as_deref().unwrap_or(data).len(),
        row.expiration.is_some(),
    ))
}

/// Size a one-member journal spill before any part of its transaction lands.
///
/// # Errors
/// Refuses invalid operations or entries that cannot fit a bounded frame.
pub fn spill_frame_len(row: &TxnBatchRecord, last: bool) -> MidgeResult<usize> {
    let body = FIXED + encoded_member_len(view(row, None))?;
    let mut bytes = WAL_FRAME_HEADER_LEN + body;
    if last {
        bytes += TRAILER;
        if body + TRAILER > WAL_MAX_RECORD_LEN {
            bytes += WAL_FRAME_HEADER_LEN;
        }
    }
    Ok(bytes)
}

fn put_row(out: &mut Vec<u8>, row: TxnBatchEncodeRecord<'_>, limit: usize) -> MidgeResult<()> {
    let data = parts(row)?;
    let compressed = compressed_value(row, data)?;
    let data = compressed.as_deref().unwrap_or(data);
    let size = member_len(row.key.len(), data.len(), row.expiration.is_some());
    if out.len().saturating_add(size) > limit {
        return Err(invalid("oversized WAL chunk"));
    }
    out.put_u8(row.op.to_wire_format());
    out.put_u8((u8::from(row.expiration.is_some()) * TTL) | (u8::from(compressed.is_some()) * LZ4));
    out.put_u32_le(u32::try_from(row.key.len()).map_err(|_| invalid("WAL key length"))?);
    out.put_u32_le(u32::try_from(data.len()).map_err(|_| invalid("WAL data length"))?);
    if let Some(ttl) = row.expiration {
        out.put_u64_le(ttl);
    }
    out.put_slice(row.key);
    out.put_slice(data);
    Ok(())
}

fn get_row(src: &mut Bytes, cf_id: u32, seq: u64, workspace: usize) -> MidgeResult<TxnBatchRecord> {
    if src.len() < OP {
        return Err(invalid("short WAL member"));
    }
    let op = WalOpKind::from_wire_format(src.get_u8())?;
    let flags = src.get_u8();
    let key = src.get_u32_le() as usize;
    let data = src.get_u32_le() as usize;
    let expiration = match flags & !LZ4 {
        0 => None,
        TTL if src.len() >= 8 => Some(src.get_u64_le()),
        _ => return Err(invalid("WAL operation flags or TTL")),
    };
    if key > src.len() || data > src.len() - key {
        return Err(invalid("short WAL key or value"));
    }
    let key = src.split_to(key);
    let mut data = src.split_to(data);
    if flags & LZ4 != 0 {
        let size = decompressed_len_hint(CompressionAlgo::Lz4, &data)?.reservation_limit;
        if op.role() != WalOpRole::ValueWrite
            || member_len(key.len(), size, expiration.is_some()) <= WAL_MAX_RECORD_LEN - FIXED
        {
            return Err(invalid("unexpected compressed WAL member"));
        }
        if key.len().saturating_add(size) > WAL_MAX_RECORD_LEN {
            return Err(invalid("oversized decoded WAL member"));
        }
        if key.len().saturating_add(size) > workspace {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "decoded WAL member exceeds recovery budget".into(),
            ));
        }
        data = decompress_block(&data, CompressionAlgo::Lz4)?;
        if data.len() != size {
            return Err(invalid("WAL decoded value length"));
        }
    }
    let (value, range_end) = match op.role() {
        WalOpRole::ValueWrite => (Some(data), None),
        WalOpRole::PointDelete if data.is_empty() => (None, None),
        WalOpRole::RangeDelete => (None, Some(data)),
        _ => return Err(invalid("unsupported WAL member")),
    };
    let row = TxnBatchRecord {
        cf_id,
        op,
        key,
        value,
        seq,
        expiration,
        range_end,
    };
    parts(view(&row, None))?;
    Ok(row)
}

fn view(row: &TxnBatchRecord, txn_id: Option<u64>) -> TxnBatchEncodeRecord<'_> {
    TxnBatchEncodeRecord {
        cf_id: row.cf_id,
        op: row.op,
        key: &row.key,
        value: row.value.as_deref(),
        seq: row.seq,
        expiration: row.expiration,
        range_end: row.range_end.as_deref(),
        txn_id,
    }
}

pub(super) struct Chunks {
    pub txn: Transaction,
    total: u32,
    written: u32,
    hash: Sha256,
}

impl Chunks {
    pub fn new(txn: Transaction, total: u32) -> Self {
        Self {
            txn,
            total,
            written: 0,
            hash: Sha256::new(),
        }
    }

    pub fn complete(&self) -> bool {
        self.written == self.total
    }

    fn advance(&mut self, start: u32, count: u32) -> MidgeResult<()> {
        if start != self.written || count == 0 || count > self.total - self.written {
            return Err(invalid("WAL chunk order or count"));
        }
        self.written += count;
        Ok(())
    }

    pub fn encode(&mut self, rows: &[TxnBatchRecord], out: &mut Vec<u8>) -> MidgeResult<()> {
        let id = self.txn.id;
        self.encode_views(rows.iter().map(|row| view(row, Some(id))), out)
    }

    pub fn encode_views<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = TxnBatchEncodeRecord<'a>>,
        out: &mut Vec<u8>,
    ) -> MidgeResult<()> {
        let mut detached = None;
        append_frame_encoded(out, |out| {
            detached = self.encode_body(rows, out)?;
            Ok(())
        })?;
        if let Some(trailer) = detached {
            append_frame(out, &trailer)?;
        }
        Ok(())
    }

    fn encode_body<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = TxnBatchEncodeRecord<'a>>,
        out: &mut Vec<u8>,
    ) -> MidgeResult<Option<[u8; TRAILER]>> {
        let start = self.written;
        let count = u32::try_from(rows.len()).map_err(|_| invalid("WAL member count"))?;
        if count & SEPARATE_COMMIT != 0 {
            return Err(invalid("WAL chunk member count"));
        }
        self.advance(start, count)?;
        let base = out.len();
        out.put_slice(CHUNK);
        out.put_u32_le(self.txn.family);
        out.put_u64_le(self.txn.id);
        out.put_u64_le(self.txn.begin);
        out.put_u64_le(self.txn.commit);
        out.put_u32_le(start);
        out.put_u32_le(count);
        let limit = base + WAL_MAX_RECORD_LEN;
        for (index, row) in (start..).zip(rows) {
            if row.cf_id != self.txn.family
                || row.txn_id != Some(self.txn.id)
                || row.seq != self.txn.begin + 1 + u64::from(index)
            {
                return Err(invalid("WAL family or sequence changed"));
            }
            put_row(out, row, limit)?;
        }
        let detached = self.complete() && out.len() > limit - TRAILER;
        if detached {
            out[base + FIXED - 4..base + FIXED]
                .copy_from_slice(&(count | SEPARATE_COMMIT).to_le_bytes());
        }
        self.hash.update(&out[base..]);
        if !self.complete() {
            return Ok(None);
        }
        let mut trailer = [0; TRAILER];
        trailer[..4].copy_from_slice(&self.total.to_le_bytes());
        trailer[4..].copy_from_slice(&self.hash.finalize_reset());
        if detached {
            return Ok(Some(trailer));
        }
        out.put_slice(&trailer);
        Ok(None)
    }

    pub fn transaction(mut bytes: &[u8]) -> MidgeResult<Transaction> {
        if bytes.len() < FIXED || !bytes.starts_with(CHUNK) {
            return Err(invalid("WAL chunk magic or header length"));
        }
        bytes.advance(CHUNK.len());
        Ok(Transaction {
            family: bytes.get_u32_le(),
            id: bytes.get_u64_le(),
            begin: bytes.get_u64_le(),
            commit: bytes.get_u64_le(),
        })
    }

    pub fn decode(
        &mut self,
        mut bytes: Bytes,
        workspace: usize,
        read_commit: impl FnOnce() -> MidgeResult<Bytes>,
        mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        if Self::transaction(&bytes)? != self.txn {
            return Err(invalid("interleaved WAL transactions"));
        }
        let mut head = &bytes[FIXED - 8..FIXED];
        let start = head.get_u32_le();
        let count = head.get_u32_le();
        self.advance(start, count & !SEPARATE_COMMIT)?;
        let detached = count & SEPARATE_COMMIT != 0;
        if detached && (!self.complete() || bytes.len() <= WAL_MAX_RECORD_LEN - TRAILER) {
            return Err(invalid("unexpected detached WAL commit"));
        }
        if self.complete() {
            let mut trailer = if detached {
                read_commit()?
            } else if bytes.len() >= FIXED + TRAILER {
                bytes.split_off(bytes.len() - TRAILER)
            } else {
                return Err(invalid("missing WAL commit"));
            };
            self.hash.update(&bytes);
            if trailer.len() != TRAILER
                || trailer.get_u32_le() != self.total
                || trailer[..] != self.hash.finalize_reset()[..]
            {
                return Err(invalid("WAL transaction count or digest"));
            }
        } else {
            self.hash.update(&bytes);
        }
        bytes.advance(FIXED);
        for index in start..self.written {
            let seq = self.txn.begin + 1 + u64::from(index);
            visit(
                self.txn,
                get_row(&mut bytes, self.txn.family, seq, workspace)?,
            )?;
        }
        if !bytes.is_empty() {
            return Err(invalid("trailing WAL bytes"));
        }
        Ok(())
    }
}

/// TX12 serializes directly into the output frame. Retain every queued
/// descriptor and payload, plus one frame for the largest transaction.
pub(in crate::selection) fn append_memory(units: &[SequencedWalUnit]) -> MidgeResult<usize> {
    let mut retained = std::mem::size_of_val(units);
    let mut peak = 0;
    for unit in units {
        retained = retained.saturating_add(
            unit.operations
                .capacity()
                .saturating_mul(std::mem::size_of::<WalRecord>()),
        );
        let mut frame = FIXED + TRAILER + 2 * WAL_FRAME_HEADER_LEN;
        let mut scratch = 0;
        for row in crate::wal::encoding::txn_batch_views(&unit.operations) {
            let data = parts(row)?;
            retained = retained
                .saturating_add(row.key.len())
                .saturating_add(data.len());
            let raw = member_len(row.key.len(), data.len(), row.expiration.is_some());
            if raw > WAL_MAX_RECORD_LEN - FIXED {
                // Only a member too large to fit uncompressed invokes LZ4.
                scratch = scratch.max(data.len().saturating_mul(2));
            }
            frame = frame.saturating_add(raw);
        }
        peak = peak.max(frame.saturating_add(scratch));
    }
    retained.checked_add(peak).ok_or_else(|| {
        MidgeError::resource_limit(
            ResourceLimitReason::OverCapacity,
            "journal memory overflow".into(),
        )
    })
}

pub(in crate::selection) fn check_unit(
    txn: Transaction,
    unit: &SequencedWalUnit,
) -> MidgeResult<usize> {
    if txn.count()? as usize != unit.operations.len() {
        return Err(invalid("WAL member count mismatch"));
    }
    let mut size = FIXED;
    for (index, row) in crate::wal::encoding::txn_batch_views(&unit.operations).enumerate() {
        if row.cf_id != txn.family
            || row.txn_id != Some(txn.id)
            || row.seq != txn.begin + 1 + index as u64
        {
            return Err(invalid("WAL member identity mismatch"));
        }
        size = size.saturating_add(encoded_member_len(row)?);
        if size > WAL_MAX_RECORD_LEN {
            return Err(invalid("oversized WAL transaction"));
        }
    }
    Ok(size + TRAILER + 2 * WAL_FRAME_HEADER_LEN)
}
