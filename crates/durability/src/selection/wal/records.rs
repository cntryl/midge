use super::{invalid, Transaction};
use crate::wal::{
    encoding::{TxnBatchEncodeRecord, TxnBatchRecord},
    frame::{WAL_MAX_RECORD_LEN, WAL_MAX_VALUE_LEN},
    types::{WalOpKind, WalOpRole},
};
use bytes::{Buf, BufMut, Bytes};
use cntryl_midge_core::common::MidgeResult;
use sha2::{Digest, Sha256};

const CHUNK: &[u8; 4] = b"TX11";
const FIXED: usize = 4 + 4 + 8 * 3 + 4 * 2;
const TRAILER: usize = 4 + 32;
const OP: usize = 2 + 4 + 4;
const TTL: u8 = 1;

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

fn row_size(row: TxnBatchEncodeRecord<'_>, data: &[u8]) -> usize {
    OP.saturating_add(row.key.len())
        .saturating_add(data.len())
        .saturating_add(usize::from(row.expiration.is_some()) * 8)
}

fn put_row(out: &mut Vec<u8>, row: TxnBatchEncodeRecord<'_>, limit: usize) -> MidgeResult<()> {
    let data = parts(row)?;
    let size = row_size(row, data);
    if out.len().saturating_add(size) > limit {
        return Err(invalid("oversized WAL chunk"));
    }
    out.put_u8(row.op.to_wire_format());
    out.put_u8(if row.expiration.is_some() { TTL } else { 0 });
    out.put_u32_le(u32::try_from(row.key.len()).map_err(|_| invalid("WAL key length"))?);
    out.put_u32_le(u32::try_from(data.len()).map_err(|_| invalid("WAL data length"))?);
    if let Some(ttl) = row.expiration {
        out.put_u64_le(ttl);
    }
    out.put_slice(row.key);
    out.put_slice(data);
    Ok(())
}

fn get_row(src: &mut Bytes, cf_id: u32, seq: u64) -> MidgeResult<TxnBatchRecord> {
    if src.len() < OP {
        return Err(invalid("short WAL member"));
    }
    let op = WalOpKind::from_wire_format(src.get_u8())?;
    let flags = src.get_u8();
    let key = src.get_u32_le() as usize;
    let data = src.get_u32_le() as usize;
    let expiration = match flags {
        0 => None,
        TTL if src.len() >= 8 => Some(src.get_u64_le()),
        _ => return Err(invalid("WAL operation flags or TTL")),
    };
    if key > src.len() || data > src.len() - key {
        return Err(invalid("short WAL key or value"));
    }
    let key = src.split_to(key);
    let data = src.split_to(data);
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
        let start = self.written;
        let count = u32::try_from(rows.len()).map_err(|_| invalid("WAL member count"))?;
        self.advance(start, count)?;
        let base = out.len();
        out.put_slice(CHUNK);
        out.put_u32_le(self.txn.family);
        out.put_u64_le(self.txn.id);
        out.put_u64_le(self.txn.begin);
        out.put_u64_le(self.txn.commit);
        out.put_u32_le(start);
        out.put_u32_le(count);
        let limit = base + WAL_MAX_RECORD_LEN - if self.complete() { TRAILER } else { 0 };
        for (index, row) in (start..).zip(rows) {
            if row.cf_id != self.txn.family
                || row.txn_id != Some(self.txn.id)
                || row.seq != self.txn.begin + 1 + u64::from(index)
            {
                return Err(invalid("WAL family or sequence changed"));
            }
            put_row(out, row, limit)?;
        }
        self.hash.update(&out[base..]);
        if self.complete() {
            out.put_u32_le(self.total);
            out.put_slice(&self.hash.finalize_reset());
        }
        Ok(())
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
        mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        if Self::transaction(&bytes)? != self.txn {
            return Err(invalid("interleaved WAL transactions"));
        }
        let mut head = &bytes[FIXED - 8..FIXED];
        let start = head.get_u32_le();
        let count = head.get_u32_le();
        self.advance(start, count)?;
        if self.complete() {
            if bytes.len() < FIXED + TRAILER {
                return Err(invalid("missing WAL commit"));
            }
            let mut trailer = bytes.split_off(bytes.len() - TRAILER);
            self.hash.update(&bytes);
            if trailer.get_u32_le() != self.total || trailer[..] != self.hash.finalize_reset()[..] {
                return Err(invalid("WAL transaction count or digest"));
            }
        } else {
            self.hash.update(&bytes);
        }
        bytes.advance(FIXED);
        for index in start..self.written {
            let seq = self.txn.begin + 1 + u64::from(index);
            visit(self.txn, get_row(&mut bytes, self.txn.family, seq)?)?;
        }
        if !bytes.is_empty() {
            return Err(invalid("trailing WAL bytes"));
        }
        Ok(())
    }
}

pub(in crate::selection) fn check_unit(
    txn: Transaction,
    unit: &crate::wal::sequenced::SequencedWalUnit,
) -> MidgeResult<()> {
    if txn.count()? as usize != unit.operations.len() {
        return Err(invalid("WAL member count mismatch"));
    }
    let mut size = FIXED + TRAILER;
    for (index, row) in crate::wal::encoding::txn_batch_views(&unit.operations).enumerate() {
        if row.cf_id != txn.family
            || row.txn_id != Some(txn.id)
            || row.seq != txn.begin + 1 + index as u64
        {
            return Err(invalid("WAL member identity mismatch"));
        }
        size = size.saturating_add(row_size(row, parts(row)?));
        if size > WAL_MAX_RECORD_LEN {
            return Err(invalid("oversized WAL transaction"));
        }
    }
    Ok(())
}
