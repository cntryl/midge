//! WAL record encoding/decoding
//!
//! v2 WAL payload format: magic + version + TLVs.
//!
//! Framing:
//! - WAL file stores records as: `<u32 len><payload bytes>` (handled by the WAL IO layer)
//! - This module encodes/decodes the *payload bytes*.
//!
//! Payload wire format:
//! - `MAGIC: [u8; 2]` (currently `b"MW"`)
//! - `VERSION: u8` (currently `2`; #843 dropped the per-record writer epoch,
//!   which the segment header carries)
//! - repeated TLV fields:
//!   - `tag: u8`
//!   - `len: u32` (little-endian)
//!   - `val: [u8; len]`
//!
//! Required fields:
//! - OP, `CF_ID`, SEQ, KEY
//!
//! Transaction frames (`TxnBegin`, `TxnCommit`, `TxnBatch`) carry the
//! transaction's column family in `CF_ID`; every operation in a batch
//! payload belongs to it.
//!
//! Optional fields:
//! - VALUE, EXPIRATION, `RANGE_END`, `TXN_ID`, COMPRESSION
//!
//! Unknown tags are skipped (forward-compatible). Duplicate tags are accepted; the
//! *last* occurrence wins.

use crate::wal::types::{WalOpKind, WalOpRole, WalRecord};
use bytes::{Buf, Bytes};
use cntryl_midge_core::common::{MidgeError, MidgeResult};

const MAGIC: [u8; 2] = *b"MW";
const VERSION: u8 = 2;
const TXN_BATCH_MAGIC: [u8; 2] = *b"TB";
const TXN_BATCH_VERSION: u8 = 1;
const PREFIX_LEN: usize = 3; // MAGIC (2) + VERSION (1)
const TLV_HEADER_LEN: usize = 1 + 4; // tag (1) + len (4)

/// WAL TLV tags.
pub mod tags {
    pub const OP: u8 = 1;
    pub const CF_ID: u8 = 2;
    pub const SEQ: u8 = 3;
    pub const KEY: u8 = 4;

    pub const VALUE: u8 = 5;
    pub const EXPIRATION: u8 = 6;
    pub const RANGE_END: u8 = 7;
    pub const TXN_ID: u8 = 8;
    pub const COMPRESSION: u8 = 9;
}

/// Borrowed zero-copy WAL record view.
///
/// This is the preferred decode representation for hot paths.
#[derive(Debug, Clone, Copy)]
pub struct WalRecordView<'a> {
    pub cf_id: u32,
    pub op: WalOpKind,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub seq: u64,
    pub expiration: Option<u64>,
    pub range_end: Option<&'a [u8]>,
    pub txn_id: Option<u64>,
    pub compression: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnBatchRecord {
    pub cf_id: u32,
    pub op: WalOpKind,
    pub key: Bytes,
    pub value: Option<Bytes>,
    pub seq: u64,
    pub expiration: Option<u64>,
    pub range_end: Option<Bytes>,
}

impl TxnBatchRecord {
    pub(crate) fn into_record(self, txn_id: Option<u64>) -> WalRecord {
        WalRecord {
            cf_id: self.cf_id,
            op: self.op,
            key: self.key,
            value: self.value,
            seq: self.seq,
            expiration: self.expiration,
            range_end: self.range_end,
            txn_id,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TxnBatchEncodeRecord<'a> {
    pub cf_id: u32,
    pub op: WalOpKind,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub seq: u64,
    pub expiration: Option<u64>,
    pub range_end: Option<&'a [u8]>,
    pub txn_id: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedTxnBatch {
    pub txn_id: u64,
    pub begin_seq: u64,
    pub commit_seq: u64,
    pub records: Vec<TxnBatchRecord>,
}

struct TxnBatchHeader {
    txn_id: u64,
    begin_seq: u64,
    commit_seq: u64,
    op_count: usize,
}

const TXN_BATCH_MIN_PREFIX_LEN: usize = 3 + (8 * 3) + 4;
// op + cf_id + seq + expiration flag + value flag + range-end flag
const TXN_BATCH_RECORD_ENCODE_FIXED_LEN: usize = 1 + 4 + 8 + 1 + 1 + 1;
// Every record also carries the mandatory key-length prefix, even for an empty key.
const TXN_BATCH_RECORD_MIN_LEN: usize = TXN_BATCH_RECORD_ENCODE_FIXED_LEN + 4;

/// What the record around a transaction batch adds to the batch payload: the
/// prefix, then OP, `CF_ID`, SEQ, the `txn` KEY, VALUE, `TXN_ID` and COMPRESSION.
const TXN_BATCH_OUTER_LEN: usize = PREFIX_LEN + TLV_HEADER_LEN * 7 + 1 + 4 + 8 + 3 + 8 + 1;

fn corruption(msg: impl Into<String>) -> MidgeError {
    MidgeError::Corruption(msg.into())
}

/// Whether `data` starts like a payload a v2 segment frame holds: a record
/// or the footer.
pub(super) fn has_segment_frame_prefix(data: &[u8]) -> bool {
    (data.len() >= PREFIX_LEN && data[..2] == MAGIC && data[2] == VERSION)
        || crate::wal::format::segment::is_footer_payload(data)
}

fn payload_capacity(record: &WalRecord) -> MidgeResult<usize> {
    // Use checked adds to avoid overflow on 32-bit systems or huge values.
    let mut capacity = PREFIX_LEN;
    capacity = add_capacity(capacity, TLV_HEADER_LEN + 1)?; // OP
    capacity = add_capacity(capacity, TLV_HEADER_LEN + 4)?; // CF_ID
    capacity = add_capacity(capacity, TLV_HEADER_LEN + 8)?; // SEQ
    capacity = add_capacity(capacity, TLV_HEADER_LEN + record.key.len())?;

    if let Some(v) = &record.value {
        capacity = add_capacity(capacity, TLV_HEADER_LEN + v.len())?;
    }

    if record.expiration.is_some() {
        capacity = add_capacity(capacity, TLV_HEADER_LEN + 8)?;
    }
    if let Some(r) = &record.range_end {
        capacity = add_capacity(capacity, TLV_HEADER_LEN + r.len())?;
    }
    if record.txn_id.is_some() {
        capacity = add_capacity(capacity, TLV_HEADER_LEN + 8)?;
    }

    Ok(capacity)
}

/// Conservative physical size before automatic value compression. Compression
/// only shrinks VALUE; it can introduce one additional compression TLV.
pub fn record_frame_size_bound(record: &WalRecord) -> MidgeResult<usize> {
    const EXTRA_COMPRESSION_TAG: usize = TLV_HEADER_LEN + 1;
    crate::wal::frame::encoded_frame_len(add_capacity(
        payload_capacity(record)?,
        EXTRA_COMPRESSION_TAG,
    )?)
}

#[inline]
fn push_tlv(buf: &mut Vec<u8>, tag: u8, val: &[u8]) -> MidgeResult<()> {
    let len = u32::try_from(val.len())
        .map_err(|_| MidgeError::InvalidArgument("TLV value exceeds u32::MAX".into()))?;
    buf.push(tag);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(val);
    Ok(())
}

#[inline]
fn push_u8(buf: &mut Vec<u8>, tag: u8, v: u8) -> MidgeResult<()> {
    push_tlv(buf, tag, &[v])
}

#[inline]
fn push_u32(buf: &mut Vec<u8>, tag: u8, v: u32) -> MidgeResult<()> {
    push_tlv(buf, tag, &v.to_le_bytes())
}

#[inline]
fn push_u64(buf: &mut Vec<u8>, tag: u8, v: u64) -> MidgeResult<()> {
    push_tlv(buf, tag, &v.to_le_bytes())
}

#[inline]
fn put_tlv(buf: &mut Vec<u8>, tag: u8, val: &[u8]) -> MidgeResult<()> {
    push_tlv(buf, tag, val)
}

#[inline]
fn put_u8(buf: &mut Vec<u8>, tag: u8, v: u8) -> MidgeResult<()> {
    push_u8(buf, tag, v)
}

#[inline]
fn put_u32(buf: &mut Vec<u8>, tag: u8, v: u32) -> MidgeResult<()> {
    push_u32(buf, tag, v)
}

#[inline]
fn put_u64(buf: &mut Vec<u8>, tag: u8, v: u64) -> MidgeResult<()> {
    push_u64(buf, tag, v)
}

#[inline]
fn scan_tlvs<'a>(
    mut data: &'a [u8],
    mut f: impl FnMut(u8, &'a [u8]) -> MidgeResult<()>,
) -> MidgeResult<()> {
    while !data.is_empty() {
        if data.len() < TLV_HEADER_LEN {
            return Err(corruption(format!(
                "truncated TLV header: need {}, have {}",
                TLV_HEADER_LEN,
                data.len()
            )));
        }

        let tag = data[0];
        let len = u32::from_le_bytes([data[1], data[2], data[3], data[4]]) as usize;
        data = &data[TLV_HEADER_LEN..];

        if data.len() < len {
            return Err(corruption(format!(
                "truncated TLV value for tag {}: need {}, have {}",
                tag,
                len,
                data.len()
            )));
        }

        let (val, rest) = data.split_at(len);
        data = rest;

        f(tag, val)?;
    }
    Ok(())
}

/// Helper: add to capacity or return error on overflow (avoids silent cap and potential OOM).
fn add_capacity(capacity: usize, delta: usize) -> MidgeResult<usize> {
    capacity
        .checked_add(delta)
        .ok_or_else(|| MidgeError::InvalidArgument("record size overflow".into()))
}

/// Encode a WAL record to bytes (v2 payload).
///
/// # Errors
///
/// Returns an error when record sizing overflows or value compression fails.
pub fn encode(record: &WalRecord) -> MidgeResult<Bytes> {
    let mut buf = Vec::with_capacity(payload_capacity(record)?);
    encode_into(record, &mut buf)?;
    Ok(Bytes::from(buf))
}

/// Encode a WAL record payload directly into an existing buffer.
///
/// # Errors
///
/// Returns an error when record sizing overflows or a TLV field exceeds `u32::MAX`.
pub fn encode_into(record: &WalRecord, buf: &mut Vec<u8>) -> MidgeResult<()> {
    let start_len = buf.len();
    if let Err(error) = encode_into_inner(record, buf) {
        buf.truncate(start_len);
        return Err(error);
    }
    Ok(())
}

fn encode_into_inner(record: &WalRecord, buf: &mut Vec<u8>) -> MidgeResult<()> {
    buf.reserve(payload_capacity(record)?);
    buf.extend_from_slice(&MAGIC);
    buf.push(VERSION);

    put_u8(buf, tags::OP, record.op.to_wire_format())?;
    put_u32(buf, tags::CF_ID, record.cf_id)?;
    put_u64(buf, tags::SEQ, record.seq)?;
    put_tlv(buf, tags::KEY, &record.key)?;

    if let Some(v) = &record.value {
        // Replay decompresses VALUE under a fixed ceiling. Compression can
        // shrink the frame below the frame limit, so check the uncompressed
        // length here or an acknowledged record fails every later replay.
        if v.len() > crate::wal::frame::WAL_MAX_VALUE_LEN {
            return Err(MidgeError::ResourceLimit(format!(
                "WAL record value is {} bytes; replay accepts at most {} bytes",
                v.len(),
                crate::wal::frame::WAL_MAX_VALUE_LEN
            )));
        }
        // Preserve Some(empty) distinctly from None by always emitting VALUE when present.
        let (write_val, comp_byte) = cntryl_midge_core::codec::compress_wal_value_borrowed(v);
        put_tlv(buf, tags::VALUE, write_val.as_ref())?;
        // COMPRESSION only ever describes what the compressor actually did to
        // this VALUE. It is never taken from the caller, so the tag cannot
        // claim a raw value is compressed and make the frame unreplayable.
        if let Some(cb) = comp_byte {
            put_u8(buf, tags::COMPRESSION, cb)?;
        }
    }

    if let Some(exp) = record.expiration {
        put_u64(buf, tags::EXPIRATION, exp)?;
    }
    if let Some(r) = &record.range_end {
        put_tlv(buf, tags::RANGE_END, r)?;
    }
    if let Some(txn_id) = record.txn_id {
        put_u64(buf, tags::TXN_ID, txn_id)?;
    }

    Ok(())
}

/// Reject WAL record shapes that decode successfully field-by-field but are
/// corrupt for a given operation. lsm-spec format/wal.md §5.1, §5.4.
///
/// Shared by top-level records and records nested in a `TxnBatch` payload so
/// both paths enforce the same role-driven shape.
fn reject_op_specific_corruption(
    op: WalOpKind,
    has_value: bool,
    has_range_end: bool,
) -> MidgeResult<()> {
    // A Put/Insert record without VALUE has nothing to apply. Replaying it
    // as a no-op would silently drop an acknowledged write, so it is corrupt.
    if op.role() == WalOpRole::ValueWrite && !has_value {
        return Err(corruption(format!(
            "{op:?} record is missing its VALUE tag"
        )));
    }

    // RANGE_END is required for DeleteRange (lsm-spec format/wal.md §5.1).
    if op.role() == WalOpRole::RangeDelete && !has_range_end {
        return Err(corruption(
            "DeleteRange record is missing its RANGE_END tag",
        ));
    }

    // A Delete (point-delete) record carries no payload: VALUE (and
    // therefore COMPRESSION, which only qualifies a VALUE) MUST NOT be
    // present. A record carrying either is corrupt, not a delete with an
    // ignorable extra field.
    if op.role() == WalOpRole::PointDelete && has_value {
        return Err(corruption("Delete record carries a VALUE tag"));
    }

    Ok(())
}

/// Zero-copy decode into a borrowed view.
///
/// # Errors
///
/// Returns `MidgeError::Corruption` when the payload prefix or any TLV field is malformed.
pub fn decode_view(data: &[u8]) -> MidgeResult<WalRecordView<'_>> {
    if data.len() < PREFIX_LEN {
        return Err(corruption("truncated WAL payload prefix"));
    }
    if data[0..2] != MAGIC {
        return Err(corruption("invalid WAL payload magic"));
    }
    if data[2] != VERSION {
        return Err(corruption("unsupported WAL payload version"));
    }

    let mut op = None;
    let mut cf_id = None;
    let mut seq = None;
    let mut key = None;

    let mut value = None;
    let mut expiration = None;
    let mut range_end = None;
    let mut txn_id = None;
    let mut compression = None;

    scan_tlvs(&data[PREFIX_LEN..], |tag, val| {
        match tag {
            tags::OP => {
                if val.len() != 1 {
                    return Err(corruption("bad OP length"));
                }
                op = Some(WalOpKind::from_wire_format(val[0])?);
            }
            tags::CF_ID => {
                if val.len() != 4 {
                    return Err(corruption(format!("bad CF_ID length: {}", val.len())));
                }
                cf_id = Some(u32::from_le_bytes([val[0], val[1], val[2], val[3]]));
            }
            tags::SEQ => {
                if val.len() != 8 {
                    return Err(corruption(format!("bad SEQ length: {}", val.len())));
                }
                seq = Some(u64::from_le_bytes([
                    val[0], val[1], val[2], val[3], val[4], val[5], val[6], val[7],
                ]));
            }
            tags::KEY => {
                key = Some(val);
            }
            tags::VALUE => {
                value = Some(val);
            }
            tags::EXPIRATION => {
                if val.len() != 8 {
                    return Err(corruption("bad EXPIRATION length"));
                }
                expiration = Some(u64::from_le_bytes([
                    val[0], val[1], val[2], val[3], val[4], val[5], val[6], val[7],
                ]));
            }
            tags::RANGE_END => {
                range_end = Some(val);
            }
            tags::TXN_ID => {
                if val.len() != 8 {
                    return Err(corruption("bad TXN_ID length"));
                }
                txn_id = Some(u64::from_le_bytes([
                    val[0], val[1], val[2], val[3], val[4], val[5], val[6], val[7],
                ]));
            }
            tags::COMPRESSION => {
                if val.len() != 1 {
                    return Err(corruption("bad COMPRESSION length"));
                }
                compression = Some(val[0]);
            }
            _ => {
                // forward compatible: skip unknown tags
            }
        }
        Ok(())
    })?;

    if compression.is_some() && value.is_none() {
        return Err(corruption("COMPRESSION tag is present without VALUE"));
    }

    let op = op.ok_or_else(|| corruption("missing OP"))?;
    reject_op_specific_corruption(op, value.is_some(), range_end.is_some())?;

    Ok(WalRecordView {
        op,
        cf_id: cf_id.ok_or_else(|| corruption("missing CF_ID"))?,
        seq: seq.ok_or_else(|| corruption("missing SEQ"))?,
        key: key.ok_or_else(|| corruption("missing KEY"))?,
        value,
        expiration,
        range_end,
        txn_id,
        compression,
    })
}

/// Compatibility adapter: decode into owned `WalRecord`.
///
/// This allocates for `key/value/range_end`. Prefer [`decode_view`] in hot paths.
///
/// If the record carries a `COMPRESSION` tag, the value is transparently
/// decompressed before being returned.
/// Decode an owned WAL record from a payload buffer.
///
/// # Errors
///
/// Returns an error when the payload is malformed or value decompression fails.
pub fn decode(mut bytes: impl Buf) -> MidgeResult<WalRecord> {
    // WAL frames must be contiguous; enforce this.
    let len = bytes.remaining();
    let data = bytes.chunk();
    if data.len() != len {
        return Err(corruption("non-contiguous WAL buffer"));
    }
    let record = decode_view(data).and_then(WalRecordView::into_owned);
    // As with the previous consuming decode, a contiguous malformed payload
    // still consumes its input when the caller passes a buffer by reference.
    bytes.advance(len);
    record
}

impl WalRecordView<'_> {
    pub(super) fn into_owned_from(self, source: &Bytes) -> MidgeResult<WalRecord> {
        let mut record = WalRecord {
            cf_id: self.cf_id,
            op: self.op,
            key: Bytes::copy_from_slice(self.key),
            value: None,
            seq: self.seq,
            expiration: self.expiration,
            range_end: self.range_end.map(Bytes::copy_from_slice),
            txn_id: self.txn_id,
        };
        record.value = match (self.op, self.compression, self.value) {
            (WalOpKind::TxnBatch, None, Some(raw)) => Some(source.slice_ref(raw)),
            (_, compression, Some(raw)) => Some(cntryl_midge_core::codec::decompress_wal_value(
                raw,
                compression,
            )?),
            (_, _, None) => None,
        };
        Ok(record)
    }

    /// Materialize fields without retaining the encoded frame's backing buffer.
    pub(super) fn into_owned(self) -> MidgeResult<WalRecord> {
        let value = self
            .value
            .map(|raw| cntryl_midge_core::codec::decompress_wal_value(raw, self.compression))
            .transpose()?;

        Ok(WalRecord {
            cf_id: self.cf_id,
            op: self.op,
            key: Bytes::copy_from_slice(self.key),
            value,
            seq: self.seq,
            expiration: self.expiration,
            range_end: self.range_end.map(Bytes::copy_from_slice),
            txn_id: self.txn_id,
        })
    }
}

fn push_len_prefixed_bytes(buf: &mut Vec<u8>, value: &[u8]) -> MidgeResult<()> {
    let len = u32::try_from(value.len()).map_err(|_| {
        MidgeError::InvalidArgument("transaction batch field exceeds u32::MAX".into())
    })?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(value);
    Ok(())
}

fn txn_batch_len_prefixed_field_len(value: &[u8]) -> MidgeResult<usize> {
    let _ = u32::try_from(value.len()).map_err(|_| {
        MidgeError::InvalidArgument("transaction batch field exceeds u32::MAX".into())
    })?;
    add_capacity(4, value.len())
}

pub(crate) fn txn_batch_views(
    records: &[WalRecord],
) -> impl ExactSizeIterator<Item = TxnBatchEncodeRecord<'_>> + Clone {
    records.iter().map(|record| TxnBatchEncodeRecord {
        cf_id: record.cf_id,
        op: record.op,
        key: record.key.as_ref(),
        value: record.value.as_deref(),
        seq: record.seq,
        expiration: record.expiration,
        range_end: record.range_end.as_deref(),
        txn_id: record.txn_id,
    })
}

pub(crate) fn txn_batch_payload_records_encoded_len<'a>(
    records: impl ExactSizeIterator<Item = TxnBatchEncodeRecord<'a>>,
) -> MidgeResult<usize> {
    let _ = u32::try_from(records.len()).map_err(|_| {
        MidgeError::InvalidArgument("transaction batch op_count exceeds u32::MAX".into())
    })?;

    let mut len = TXN_BATCH_MIN_PREFIX_LEN;
    for record in records {
        len = add_capacity(len, TXN_BATCH_RECORD_ENCODE_FIXED_LEN)?;
        if record.expiration.is_some() {
            len = add_capacity(len, 8)?;
        }
        len = add_capacity(len, txn_batch_len_prefixed_field_len(record.key)?)?;
        if let Some(value) = record.value {
            len = add_capacity(len, txn_batch_len_prefixed_field_len(value)?)?;
        }
        if let Some(range_end) = record.range_end {
            len = add_capacity(len, txn_batch_len_prefixed_field_len(range_end)?)?;
        }
    }
    Ok(len)
}

fn read_exact_slice<'a>(input: &mut &'a [u8], len: usize, field: &str) -> MidgeResult<&'a [u8]> {
    if input.len() < len {
        return Err(corruption(format!(
            "truncated transaction batch {field}: need {len}, have {}",
            input.len()
        )));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

fn read_u8(input: &mut &[u8], field: &str) -> MidgeResult<u8> {
    Ok(read_exact_slice(input, 1, field)?[0])
}

fn read_u32(input: &mut &[u8], field: &str) -> MidgeResult<u32> {
    let raw = read_exact_slice(input, 4, field)?;
    Ok(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

fn read_u64(input: &mut &[u8], field: &str) -> MidgeResult<u64> {
    let raw = read_exact_slice(input, 8, field)?;
    Ok(u64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
}

fn read_len_prefixed_bytes(input: &mut &[u8], field: &str) -> MidgeResult<Bytes> {
    let len = usize::try_from(read_u32(input, field)?).unwrap_or(usize::MAX);
    let raw = read_exact_slice(input, len, field)?;
    Ok(Bytes::copy_from_slice(raw))
}

/// Encode an owned set of WAL records as a nested transaction batch payload.
///
/// # Errors
///
/// Returns an error if the batch is empty, sequence metadata is inconsistent,
/// a record contains nested transaction markers, metadata does not match the
/// outer transaction, or encoded lengths exceed `u32::MAX`.
#[cfg(any(test, feature = "internal-testing"))]
pub fn encode_txn_batch_payload(
    txn_id: u64,
    begin_seq: u64,
    commit_seq: u64,
    cf_id: u32,
    records: &[WalRecord],
) -> MidgeResult<Bytes> {
    encode_txn_batch_payload_iter(
        txn_id,
        begin_seq,
        commit_seq,
        cf_id,
        txn_batch_views(records),
    )
}

/// Encode borrowed WAL record views as a nested transaction batch payload.
///
/// # Errors
///
/// Returns an error if the batch is empty, sequence metadata is inconsistent,
/// a record contains nested transaction markers, metadata does not match the
/// outer transaction, a record belongs to a family other than `cf_id`, or
/// encoded lengths exceed `u32::MAX`.
pub fn encode_txn_batch_payload_records(
    txn_id: u64,
    begin_seq: u64,
    commit_seq: u64,
    cf_id: u32,
    records: &[TxnBatchEncodeRecord<'_>],
) -> MidgeResult<Bytes> {
    encode_txn_batch_payload_iter(
        txn_id,
        begin_seq,
        commit_seq,
        cf_id,
        records.iter().copied(),
    )
}

pub(crate) fn encode_txn_batch_payload_iter<'a>(
    txn_id: u64,
    begin_seq: u64,
    commit_seq: u64,
    cf_id: u32,
    records: impl ExactSizeIterator<Item = TxnBatchEncodeRecord<'a>> + Clone,
) -> MidgeResult<Bytes> {
    let op_count = records.len();
    if op_count == 0 {
        return Err(MidgeError::InvalidArgument(
            "transaction batch must contain at least one operation".into(),
        ));
    }
    if commit_seq <= begin_seq {
        return Err(MidgeError::InvalidArgument(
            "transaction batch commit sequence must be greater than begin sequence".into(),
        ));
    }
    let expected_op_count = u64::try_from(op_count).unwrap_or(u64::MAX);
    if commit_seq - begin_seq - 1 != expected_op_count {
        return Err(MidgeError::InvalidArgument(
            "transaction batch sequence span does not match operation count".into(),
        ));
    }

    let expected_payload_len = txn_batch_payload_records_encoded_len(records.clone())?;
    let mut buf = Vec::with_capacity(expected_payload_len);
    buf.extend_from_slice(&TXN_BATCH_MAGIC);
    buf.push(TXN_BATCH_VERSION);
    buf.extend_from_slice(&txn_id.to_le_bytes());
    buf.extend_from_slice(&begin_seq.to_le_bytes());
    buf.extend_from_slice(&commit_seq.to_le_bytes());
    buf.extend_from_slice(
        &u32::try_from(op_count)
            .map_err(|_| {
                MidgeError::InvalidArgument("transaction batch op_count exceeds u32::MAX".into())
            })?
            .to_le_bytes(),
    );

    for (index, record) in records.enumerate() {
        if record.op.is_transaction_marker() {
            return Err(MidgeError::InvalidArgument(
                "transaction batch cannot contain nested transaction markers".into(),
            ));
        }
        let expected_seq = begin_seq + 1 + u64::try_from(index).unwrap_or(u64::MAX);
        if record.seq != expected_seq {
            return Err(MidgeError::InvalidArgument(format!(
                "transaction batch contains non-contiguous sequence {} at op index {index} (expected {expected_seq})",
                record.seq
            )));
        }
        if record.txn_id != Some(txn_id) {
            return Err(MidgeError::InvalidArgument(format!(
                "transaction batch record {index} has mismatched txn_id {:?} (expected {txn_id})",
                record.txn_id
            )));
        }
        if record.cf_id != cf_id {
            return Err(MidgeError::InvalidArgument(format!(
                "transaction batch record {index} belongs to column family {} (the transaction's is {cf_id})",
                record.cf_id
            )));
        }

        buf.push(record.op.to_wire_format());
        buf.extend_from_slice(&record.cf_id.to_le_bytes());
        buf.extend_from_slice(&record.seq.to_le_bytes());
        match record.expiration {
            Some(expiration) => {
                buf.push(1);
                buf.extend_from_slice(&expiration.to_le_bytes());
            }
            None => buf.push(0),
        }
        push_len_prefixed_bytes(&mut buf, record.key)?;
        match record.value {
            Some(value) => {
                buf.push(1);
                push_len_prefixed_bytes(&mut buf, value)?;
            }
            None => buf.push(0),
        }
        match record.range_end {
            Some(range_end) => {
                buf.push(1);
                push_len_prefixed_bytes(&mut buf, range_end)?;
            }
            None => buf.push(0),
        }
    }

    Ok(Bytes::from(buf))
}

/// Decode and validate a nested transaction batch payload.
///
/// # Errors
///
/// Returns corruption if the payload magic/version, outer metadata, operation
/// count, sequence range, per-operation fields, flags, or trailing bytes are
/// malformed.
pub fn decode_txn_batch_payload(
    outer_record: &WalRecord,
    payload: &[u8],
) -> MidgeResult<DecodedTxnBatch> {
    let (header, mut input) = decode_txn_batch_header(outer_record, payload)?;
    let records = decode_txn_batch_records(&mut input, header.begin_seq, header.op_count)?;
    if !input.is_empty() {
        return Err(corruption("transaction batch payload has trailing bytes"));
    }
    if let Some(member) = records
        .iter()
        .find(|record| record.cf_id != outer_record.cf_id)
    {
        return Err(corruption(format!(
            "transaction batch member at sequence {} belongs to column family {}, not the transaction's {}",
            member.seq, member.cf_id, outer_record.cf_id
        )));
    }

    Ok(DecodedTxnBatch {
        txn_id: header.txn_id,
        begin_seq: header.begin_seq,
        commit_seq: header.commit_seq,
        records,
    })
}

/// Allocation replay charges for decoding a transaction batch payload. The
/// writer uses the same bound so it never accepts a batch replay rejects.
#[must_use]
pub fn txn_batch_decoded_bound(payload_len: usize, op_count: usize) -> usize {
    let slots =
        size_of::<TxnBatchRecord>().saturating_add(size_of::<WalRecord>().saturating_mul(2));
    payload_len
        .saturating_mul(2)
        .saturating_add(op_count.saturating_mul(slots))
}

/// Size of a transaction batch whose operations are still being staged.
///
/// A transaction that stays in memory is logged as one record. Its owner asks
/// this before it keeps one more operation, so that a larger transaction can be
/// logged as separate records instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TxnBatchSize {
    operations: usize,
    encoded: usize,
}

impl TxnBatchSize {
    /// This batch with one more operation.
    #[must_use]
    pub fn with_operation(
        self,
        key_len: usize,
        value_len: Option<usize>,
        range_end_len: Option<usize>,
        expires: bool,
    ) -> Self {
        let field = |len: usize| len.saturating_add(4);
        Self {
            operations: self.operations.saturating_add(1),
            encoded: self
                .encoded
                .saturating_add(TXN_BATCH_RECORD_ENCODE_FIXED_LEN)
                .saturating_add(if expires { 8 } else { 0 })
                .saturating_add(field(key_len))
                .saturating_add(value_len.map_or(0, field))
                .saturating_add(range_end_len.map_or(0, field)),
        }
    }

    /// Whether the batch fits into one record even if nothing compresses.
    #[must_use]
    pub fn fits_one_record(self) -> bool {
        self.record_len() <= crate::wal::frame::WAL_MAX_RECORD_LEN
    }

    /// Bytes replay needs for the batch: its frame or its decoded operations,
    /// whichever is larger.
    #[must_use]
    pub fn replay_bound(self) -> usize {
        let frame = self
            .record_len()
            .saturating_add(crate::wal::frame::WAL_FRAME_HEADER_LEN);
        frame.max(txn_batch_decoded_bound(self.payload_len(), self.operations))
    }

    fn payload_len(self) -> usize {
        TXN_BATCH_MIN_PREFIX_LEN.saturating_add(self.encoded)
    }

    fn record_len(self) -> usize {
        self.payload_len().saturating_add(TXN_BATCH_OUTER_LEN)
    }
}

/// Validate decoded batch allocation before materializing its operation vector.
pub(crate) fn decode_txn_batch_payload_bounded(
    outer_record: &WalRecord,
    payload: &[u8],
    max_decoded_bytes: usize,
) -> MidgeResult<DecodedTxnBatch> {
    let bound = txn_batch_allocation_bound(outer_record, payload)?;
    if bound > max_decoded_bytes {
        return Err(MidgeError::ResourceLimit(format!(
            "transaction batch decoded allocation bound {bound} exceeds {max_decoded_bytes}-byte replay limit"
        )));
    }
    decode_txn_batch_payload(outer_record, payload)
}

pub(super) fn txn_batch_allocation_bound(
    outer_record: &WalRecord,
    payload: &[u8],
) -> MidgeResult<usize> {
    let (header, _) = decode_txn_batch_header(outer_record, payload)?;
    Ok(txn_batch_decoded_bound(payload.len(), header.op_count))
}

/// Stream one validated member at a time, with the sequence and family
/// checks shared by validation and the bounded recovery spool.
pub(super) fn visit_txn_batch(
    outer_record: &WalRecord,
    payload: &[u8],
    admit: impl FnOnce(u64) -> MidgeResult<()>,
    mut visit: impl FnMut(TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let (header, mut input) = decode_txn_batch_header(outer_record, payload)?;
    admit(header.begin_seq)?;
    if header.op_count > input.len() / TXN_BATCH_RECORD_MIN_LEN {
        return Err(corruption(
            "transaction batch payload op_count exceeds remaining bytes",
        ));
    }
    for index in 0..header.op_count {
        let member = decode_txn_batch_record(&mut input, header.begin_seq, index)?;
        if member.cf_id != outer_record.cf_id {
            return Err(corruption(format!(
                "transaction batch member at sequence {} belongs to column family {}, not the transaction's {}",
                member.seq, member.cf_id, outer_record.cf_id
            )));
        }
        visit(member)?;
    }
    if !input.is_empty() {
        return Err(corruption("transaction batch payload has trailing bytes"));
    }
    Ok(())
}

fn decode_txn_batch_header<'a>(
    outer_record: &WalRecord,
    payload: &'a [u8],
) -> MidgeResult<(TxnBatchHeader, &'a [u8])> {
    if payload.len() < TXN_BATCH_MIN_PREFIX_LEN {
        return Err(corruption("truncated transaction batch payload prefix"));
    }
    if payload[0..2] != TXN_BATCH_MAGIC {
        return Err(corruption("invalid transaction batch payload magic"));
    }
    if payload[2] != TXN_BATCH_VERSION {
        return Err(corruption("unsupported transaction batch payload version"));
    }

    let mut input = &payload[3..];
    let txn_id = read_u64(&mut input, "txn_id")?;
    let begin_seq = read_u64(&mut input, "begin_seq")?;
    let commit_seq = read_u64(&mut input, "commit_seq")?;
    let op_count = usize::try_from(read_u32(&mut input, "op_count")?).unwrap_or(usize::MAX);

    let header = TxnBatchHeader {
        txn_id,
        begin_seq,
        commit_seq,
        op_count,
    };
    validate_txn_batch_header(outer_record, &header)?;
    Ok((header, input))
}

fn validate_txn_batch_header(outer_record: &WalRecord, header: &TxnBatchHeader) -> MidgeResult<()> {
    if header.op_count == 0 {
        return Err(corruption("transaction batch payload has empty op_count"));
    }
    if outer_record.txn_id != Some(header.txn_id) {
        return Err(corruption(format!(
            "transaction batch outer txn_id {:?} does not match payload txn_id {}",
            outer_record.txn_id, header.txn_id
        )));
    }
    if outer_record.seq != header.commit_seq {
        return Err(corruption(format!(
            "transaction batch outer seq {} does not match payload commit_seq {}",
            outer_record.seq, header.commit_seq
        )));
    }
    if header.commit_seq <= header.begin_seq {
        return Err(corruption(
            "transaction batch payload commit_seq must be greater than begin_seq",
        ));
    }
    let expected_count =
        usize::try_from(header.commit_seq - header.begin_seq - 1).unwrap_or(usize::MAX);
    if header.op_count != expected_count {
        return Err(corruption(format!(
            "transaction batch payload op_count {} does not match sequence span {expected_count}",
            header.op_count
        )));
    }
    Ok(())
}

fn decode_txn_batch_records(
    input: &mut &[u8],
    begin_seq: u64,
    op_count: usize,
) -> MidgeResult<Vec<TxnBatchRecord>> {
    if op_count > input.len() / TXN_BATCH_RECORD_MIN_LEN {
        return Err(corruption(
            "transaction batch payload op_count exceeds remaining bytes",
        ));
    }
    let mut records = Vec::with_capacity(op_count);
    for index in 0..op_count {
        records.push(decode_txn_batch_record(input, begin_seq, index)?);
    }
    Ok(records)
}

fn decode_txn_batch_record(
    input: &mut &[u8],
    begin_seq: u64,
    index: usize,
) -> MidgeResult<TxnBatchRecord> {
    let op = WalOpKind::from_wire_format(read_u8(input, "op")?)?;
    if op.is_transaction_marker() {
        return Err(corruption(
            "transaction batch payload cannot contain nested transaction markers",
        ));
    }
    let cf_id = read_u32(input, "cf_id")?;
    let seq = read_u64(input, "seq")?;
    let expected_seq = begin_seq + 1 + u64::try_from(index).unwrap_or(u64::MAX);
    if seq != expected_seq {
        return Err(corruption(format!(
            "transaction batch payload sequence {seq} at op index {index} does not match expected {expected_seq}"
        )));
    }
    let expiration = read_optional_u64(input, "expiration")?;
    let key = read_len_prefixed_bytes(input, "key")?;
    let value = read_optional_bytes(input, "value")?;
    let range_end = read_optional_bytes(input, "range_end")?;
    reject_op_specific_corruption(op, value.is_some(), range_end.is_some())?;
    Ok(TxnBatchRecord {
        cf_id,
        op,
        key,
        value,
        seq,
        expiration,
        range_end,
    })
}

fn read_optional_u64(input: &mut &[u8], field: &str) -> MidgeResult<Option<u64>> {
    match read_u8(input, &format!("{field} flag"))? {
        0 => Ok(None),
        1 => Ok(Some(read_u64(input, field)?)),
        flag => Err(corruption(format!(
            "invalid transaction batch {field} flag {flag}"
        ))),
    }
}

fn read_optional_bytes(input: &mut &[u8], field: &str) -> MidgeResult<Option<Bytes>> {
    match read_u8(input, &format!("{field} flag"))? {
        0 => Ok(None),
        1 => Ok(Some(read_len_prefixed_bytes(input, field)?)),
        flag => Err(corruption(format!(
            "invalid transaction batch {field} flag {flag}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn legacy_value_payload(record: &WalRecord) -> MidgeResult<Vec<u8>> {
        let mut encoded = Vec::new();
        encoded.extend_from_slice(&MAGIC);
        encoded.push(VERSION);
        put_u8(&mut encoded, tags::OP, record.op.to_wire_format())?;
        put_u32(&mut encoded, tags::CF_ID, record.cf_id)?;
        put_u64(&mut encoded, tags::SEQ, record.seq)?;
        put_tlv(&mut encoded, tags::KEY, &record.key)?;
        let (value, marker) =
            cntryl_midge_core::codec::compress_wal_value(record.value.as_ref().unwrap());
        put_tlv(&mut encoded, tags::VALUE, &value)?;
        if let Some(marker) = marker {
            put_u8(&mut encoded, tags::COMPRESSION, marker)?;
        }
        put_u64(&mut encoded, tags::EXPIRATION, record.expiration.unwrap())?;
        put_u64(&mut encoded, tags::TXN_ID, record.txn_id.unwrap())?;
        Ok(encoded)
    }

    #[test]
    fn should_match_owned_value_frames_when_encoding_borrowed_raw_and_compressed_values(
    ) -> MidgeResult<()> {
        // Arrange: include both sides of the compression threshold and a
        // deterministic high-entropy input whose VALUE stays raw.
        for length in [0, 255, 256, 4096] {
            for repetitive in [false, true] {
                let value = (0..length)
                    .map(|index| {
                        if repetitive {
                            b'x'
                        } else {
                            u8::try_from(index % 251).expect("byte alphabet")
                        }
                    })
                    .collect::<Vec<_>>();
                let mut record = WalRecord::new_cf(
                    7,
                    WalOpKind::Put,
                    Bytes::from_static(b"key"),
                    Some(Bytes::from(value)),
                    19,
                );
                record.expiration = Some(123_456);
                record.txn_id = Some(42);
                let reference = legacy_value_payload(&record)?;
                let mut expected_frame = Vec::new();
                crate::wal::frame::append_frame_encoded(&mut expected_frame, |payload| {
                    payload.extend_from_slice(&reference);
                    Ok(())
                })?;

                // Act
                let mut frame = Vec::new();
                crate::wal::frame::append_frame_encoded(&mut frame, |payload| {
                    encode_into(&record, payload)
                })?;

                // Assert: payload, compression marker, CRC and framing stay
                // identical to the previous owned-value construction.
                assert_eq!(
                    frame, expected_frame,
                    "length={length}, repetitive={repetitive}"
                );
                assert_eq!(decode(reference.as_slice())?, record);
            }
        }
        Ok(())
    }

    #[test]
    fn should_reject_value_whose_uncompressed_size_exceeds_wal_decode_limit() {
        // Arrange: highly compressible, so the compressed frame would pass the
        // 64 MiB frame check while replay rejects the decompressed size.
        let oversized = crate::wal::frame::WAL_MAX_VALUE_LEN + 1;
        let record = WalRecord::new(
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(Bytes::from(vec![0_u8; oversized])),
            1,
        );

        // Act
        let result = encode(&record);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::ResourceLimit(_))),
            "a value replay cannot decode must be rejected before it is written: {:?}",
            result.map(|encoded| encoded.len())
        );
    }

    #[test]
    fn should_round_trip_compressible_value_at_wal_decode_limit() {
        // Arrange
        let record = WalRecord::new(
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(Bytes::from(vec![
                0_u8;
                crate::wal::frame::WAL_MAX_VALUE_LEN
            ])),
            1,
        );

        // Act
        let encoded = encode(&record).expect("encode at the limit");
        let decoded =
            decode(encoded.as_ref()).expect("anything the writer accepts must decode on replay");

        // Assert
        assert_eq!(decoded.value, record.value);
    }

    #[test]
    fn should_roundtrip_put_when_value_present() {
        // Arrange
        let record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"key"),
            Some(Bytes::from_static(b"value")),
            42,
        );

        // Act
        let encoded = encode(&record).unwrap();
        let decoded = decode(&encoded[..]).unwrap();

        // Assert
        assert_eq!(decoded.op, record.op);
        assert_eq!(decoded.cf_id, record.cf_id);
        assert_eq!(decoded.seq, record.seq);
        assert_eq!(decoded.key, record.key);
        assert_eq!(decoded.value, record.value);
    }

    #[test]
    fn should_roundtrip_delete_when_value_absent() {
        // Arrange
        let record = WalRecord::new(WalOpKind::Delete, Bytes::from_static(b"k"), None, 7);

        // Act
        let encoded = encode(&record).unwrap();
        let decoded = decode(&encoded[..]).unwrap();

        // Assert
        assert_eq!(decoded.op, WalOpKind::Delete);
        assert_eq!(decoded.value, None);
        assert_eq!(decoded.key, record.key);
    }

    #[test]
    fn should_reject_delete_record_carrying_a_value() {
        // Arrange
        let record = WalRecord::new(
            WalOpKind::Delete,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"unexpected")),
            7,
        );

        // Act
        let encoded = encode(&record).unwrap();
        let error = decode(&encoded[..]).unwrap_err();

        // Assert
        assert!(
            matches!(error, MidgeError::Corruption(ref msg) if msg.contains("VALUE")),
            "{error}"
        );
    }

    #[test]
    fn should_reject_put_record_missing_value_when_decoding() {
        // Arrange
        let record = WalRecord::new(WalOpKind::Put, Bytes::from_static(b"k"), None, 7);

        // Act
        let encoded = encode(&record).unwrap();
        let error = decode(&encoded[..]).unwrap_err();

        // Assert
        assert!(
            matches!(error, MidgeError::Corruption(ref msg) if msg.contains("VALUE")),
            "{error}"
        );
    }

    #[test]
    fn should_reject_delete_range_record_missing_range_end_when_decoding() {
        // Arrange
        let record = WalRecord::new(WalOpKind::DeleteRange, Bytes::from_static(b"a"), None, 7);

        // Act
        let encoded = encode(&record).unwrap();
        let error = decode(&encoded[..]).unwrap_err();

        // Assert
        assert!(
            matches!(error, MidgeError::Corruption(ref msg) if msg.contains("RANGE_END")),
            "{error}"
        );
    }

    #[test]
    fn should_reject_txn_batch_nested_put_missing_value_when_decoding() {
        // Arrange
        let mut put = WalRecord::new_cf(7, WalOpKind::Put, Bytes::from_static(b"k"), None, 11);
        put.txn_id = Some(42);
        let payload = encode_txn_batch_payload(42, 10, 12, 7, &[put]).unwrap();
        let mut outer = WalRecord::new_cf(
            7,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload.clone()),
            12,
        );
        outer.txn_id = Some(42);

        // Act
        let error = decode_txn_batch_payload(&outer, &payload).unwrap_err();

        // Assert
        assert!(
            matches!(error, MidgeError::Corruption(ref msg) if msg.contains("VALUE")),
            "{error}"
        );
    }

    #[test]
    fn should_reject_txn_batch_nested_delete_carrying_value_when_decoding() {
        // Arrange
        let mut delete = WalRecord::new_cf(
            7,
            WalOpKind::Delete,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"unexpected")),
            11,
        );
        delete.txn_id = Some(42);
        let payload = encode_txn_batch_payload(42, 10, 12, 7, &[delete]).unwrap();
        let mut outer = WalRecord::new_cf(
            7,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload.clone()),
            12,
        );
        outer.txn_id = Some(42);

        // Act
        let error = decode_txn_batch_payload(&outer, &payload).unwrap_err();

        // Assert
        assert!(
            matches!(error, MidgeError::Corruption(ref msg) if msg.contains("VALUE")),
            "{error}"
        );
    }

    #[test]
    fn should_roundtrip_empty_value_distinct_from_delete() {
        // Arrange
        let record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"")),
            8,
        );

        // Act
        let encoded = encode(&record).unwrap();
        let decoded = decode(&encoded[..]).unwrap();

        // Assert
        assert_eq!(decoded.op, WalOpKind::Put);
        assert_eq!(decoded.value, Some(Bytes::from_static(b"")));
    }

    #[test]
    fn should_not_encode_writer_epoch_tag() {
        // Arrange: tag 10 carried the writer epoch in record v1.
        let record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            99,
        );

        // Act
        let encoded = encode(&record).unwrap();
        let mut tags_seen = Vec::new();
        scan_tlvs(&encoded[PREFIX_LEN..], |tag, _| {
            tags_seen.push(tag);
            Ok(())
        })
        .unwrap();

        // Assert
        assert_eq!(encoded[2], 2, "records are MW version 2");
        assert!(!tags_seen.contains(&10), "{tags_seen:?}");
    }

    #[test]
    fn should_reject_record_v1_payload() {
        // Arrange: a v2 record relabelled as v1.
        let record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            99,
        );
        let mut encoded = encode(&record).unwrap().to_vec();
        encoded[2] = 1;

        // Act
        let result = decode(&encoded[..]);

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::Corruption(message)) if message.contains("version")),
            "{result:?}"
        );
    }

    #[test]
    fn should_reject_compression_tag_without_value_when_decoding() {
        // Arrange: transaction markers have no VALUE, so COMPRESSION cannot
        // describe any bytes even though the TLV itself is well formed.
        let mut record = WalRecord::new(WalOpKind::TxnBegin, Bytes::from_static(b"txn"), None, 1);
        record.txn_id = Some(7);
        let mut encoded = encode(&record).unwrap().to_vec();
        put_u8(&mut encoded, tags::COMPRESSION, 1).unwrap();

        // Act
        let view_result = decode_view(&encoded);
        let owned_result = decode(&encoded[..]);

        // Assert
        assert!(
            matches!(&view_result, Err(MidgeError::Corruption(message)) if message.contains("COMPRESSION")),
            "{view_result:?}"
        );
        assert!(
            matches!(&owned_result, Err(MidgeError::Corruption(message)) if message.contains("COMPRESSION")),
            "{owned_result:?}"
        );
    }

    #[test]
    fn should_reject_batch_member_from_another_family() {
        // Arrange: family 7's transaction holds an operation of family 3.
        let mut member = WalRecord::new_cf(
            3,
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            11,
        );
        member.txn_id = Some(42);
        let payload = encode_txn_batch_payload(42, 10, 12, 3, &[member]).unwrap();
        let mut outer = WalRecord::new_cf(
            7,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload.clone()),
            12,
        );
        outer.txn_id = Some(42);

        // Act
        let result = decode_txn_batch_payload(&outer, &payload);

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::Corruption(message)) if message.contains("column family 3")),
            "{result:?}"
        );
    }

    #[test]
    fn should_refuse_to_encode_batch_spanning_families() {
        // Arrange
        let mut first = WalRecord::new_cf(
            7,
            WalOpKind::Put,
            Bytes::from_static(b"a"),
            Some(Bytes::from_static(b"v")),
            11,
        );
        first.txn_id = Some(42);
        let mut second = first.clone();
        second.cf_id = 3;
        second.seq = 12;

        // Act
        let result = encode_txn_batch_payload(42, 10, 13, 7, &[first, second]);

        // Assert
        assert!(matches!(result, Err(MidgeError::InvalidArgument(_))));
    }

    #[test]
    fn should_skip_unknown_tags_when_decoding() {
        // Arrange
        let record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"key"),
            Some(Bytes::from_static(b"value")),
            1,
        );
        let mut encoded = encode(&record).unwrap().to_vec();

        // Inject an unknown tag (250) with 3 bytes of data.
        encoded.push(250);
        encoded.extend_from_slice(&3u32.to_le_bytes());
        encoded.extend_from_slice(b"xyz");

        // Act
        let decoded = decode(&encoded[..]).unwrap();

        // Assert
        assert_eq!(decoded.op, record.op);
        assert_eq!(decoded.key, record.key);
        assert_eq!(decoded.value, record.value);
    }

    #[test]
    fn should_error_when_magic_invalid() {
        // Arrange
        let bad = Bytes::from_static(b"ZZ\x01");

        // Act
        let err = decode(&bad[..]).unwrap_err();

        // Assert
        match err {
            MidgeError::Corruption(_) => {}
            other => panic!("expected corruption error, got: {other:?}"),
        }
    }

    #[test]
    fn should_error_when_required_fields_missing() {
        // Arrange
        let mut payload = Vec::new();
        payload.extend_from_slice(&MAGIC);
        payload.push(VERSION);

        // Act
        let err = decode(&payload[..]).unwrap_err();

        // Assert
        match err {
            MidgeError::Corruption(_) => {}
            other => panic!("expected corruption error, got: {other:?}"),
        }
    }

    #[test]
    fn should_error_when_tlv_header_truncated() {
        // Arrange
        let mut payload = Vec::new();
        payload.extend_from_slice(&MAGIC);
        payload.push(VERSION);
        payload.push(tags::OP); // tag only; missing 4-byte length

        // Act
        let err = decode(&payload[..]).unwrap_err();

        // Assert
        match err {
            MidgeError::Corruption(_) => {}
            other => panic!("expected corruption error, got: {other:?}"),
        }
    }

    #[test]
    fn should_roundtrip_transaction_batch_payload() {
        // Arrange
        let mut put = WalRecord::new_cf(
            7,
            WalOpKind::Insert,
            Bytes::from_static(b"k1"),
            Some(Bytes::from_static(b"v1")),
            11,
        );
        put.txn_id = Some(42);

        let mut delete_range = WalRecord::new_cf(
            7,
            WalOpKind::DeleteRange,
            Bytes::from_static(b"a"),
            None,
            12,
        );
        delete_range.txn_id = Some(42);
        delete_range.range_end = Some(Bytes::from_static(b"z"));

        let payload =
            encode_txn_batch_payload(42, 10, 13, 7, &[put.clone(), delete_range.clone()]).unwrap();
        let mut outer = WalRecord::new_cf(
            7,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload.clone()),
            13,
        );
        outer.txn_id = Some(42);

        let decoded = decode_txn_batch_payload(&outer, &payload).unwrap();

        // Act
        // Assert
        assert_eq!(decoded.txn_id, 42);
        assert_eq!(decoded.begin_seq, 10);
        assert_eq!(decoded.commit_seq, 13);
        assert_eq!(decoded.records.len(), 2);
        assert_eq!(decoded.records[0].op, WalOpKind::Insert);
        assert_eq!(decoded.records[0].seq, 11);
        assert_eq!(decoded.records[1].op, WalOpKind::DeleteRange);
        assert_eq!(decoded.records[1].range_end, Some(Bytes::from_static(b"z")));
    }

    #[test]
    fn should_estimate_transaction_batch_payload_encoded_length() {
        // Arrange
        let records = [
            TxnBatchEncodeRecord {
                cf_id: 7,
                op: WalOpKind::Put,
                key: b"alpha".as_ref(),
                value: Some(b"value".as_ref()),
                seq: 11,
                expiration: Some(123),
                range_end: None,
                txn_id: Some(42),
            },
            TxnBatchEncodeRecord {
                cf_id: 7,
                op: WalOpKind::DeleteRange,
                key: b"a".as_ref(),
                value: None,
                seq: 12,
                expiration: None,
                range_end: Some(b"z".as_ref()),
                txn_id: Some(42),
            },
        ];

        // Act
        let expected_len = txn_batch_payload_records_encoded_len(records.iter().copied()).unwrap();
        let payload = encode_txn_batch_payload_records(42, 10, 13, 7, &records).unwrap();

        // Assert
        assert_eq!(expected_len, payload.len());
    }

    #[test]
    fn should_reject_transaction_batch_payload_with_sequence_gap() {
        // Arrange
        let mut put = WalRecord::new_cf(
            0,
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            12,
        );
        put.txn_id = Some(77);

        let error = encode_txn_batch_payload(77, 10, 12, 0, &[put]).unwrap_err();
        // Act
        // Assert
        assert!(error.to_string().contains("non-contiguous sequence"));
    }

    #[test]
    fn should_reject_transaction_batch_payload_when_op_count_exceeds_remaining_bytes() {
        // Arrange: build a header that is internally consistent (op_count matches
        // commit_seq - begin_seq - 1) but claims far more records than the truncated
        // payload actually contains, to guard against an oversized upfront allocation.
        let txn_id: u64 = 7;
        let begin_seq: u64 = 0;
        let op_count: u32 = 10_000_000;
        let commit_seq: u64 = begin_seq + u64::from(op_count) + 1;

        let mut payload = Vec::new();
        payload.extend_from_slice(&TXN_BATCH_MAGIC);
        payload.push(TXN_BATCH_VERSION);
        payload.extend_from_slice(&txn_id.to_le_bytes());
        payload.extend_from_slice(&begin_seq.to_le_bytes());
        payload.extend_from_slice(&commit_seq.to_le_bytes());
        payload.extend_from_slice(&op_count.to_le_bytes());
        // No record bytes follow: the payload is truncated relative to op_count.

        let mut outer = WalRecord::new_cf(
            0,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(Bytes::from(payload.clone())),
            commit_seq,
        );
        outer.txn_id = Some(txn_id);

        // Act
        let error = decode_txn_batch_payload(&outer, &payload).unwrap_err();

        // Assert
        match error {
            MidgeError::Corruption(_) => {}
            other => panic!("expected corruption error, got: {other:?}"),
        }
    }

    #[test]
    fn should_reject_transaction_batch_op_count_given_payload_below_true_per_record_minimum() {
        // Arrange: one empty-key record needs 20 fixed bytes. This 19-byte
        // payload has every fixed field except the final range-end flag.
        let mut encoded_record = Vec::new();
        encoded_record.push(WalOpKind::Put.to_wire_format());
        encoded_record.extend_from_slice(&0_u32.to_le_bytes());
        encoded_record.extend_from_slice(&1_u64.to_le_bytes());
        encoded_record.push(0); // no expiration
        encoded_record.extend_from_slice(&0_u32.to_le_bytes()); // empty key
        encoded_record.push(0); // no value
        assert_eq!(encoded_record.len() + 1, TXN_BATCH_RECORD_MIN_LEN);
        let mut input = encoded_record.as_slice();

        // Act
        let error = decode_txn_batch_records(&mut input, 0, 1).unwrap_err();

        // Assert
        assert!(
            error
                .to_string()
                .contains("op_count exceeds remaining bytes"),
            "the allocation guard must reject below-minimum payloads before decoding: {error}"
        );
    }

    #[test]
    fn should_roundtrip_txn_batch_outer_record_carrying_compression_tag() {
        // Arrange: the outer TxnBatch VALUE is compressed by the same writer
        // path as any other value; nested operation values remain raw.
        let large_value = Bytes::from(vec![b'v'; 4096]); // large enough to trigger auto-compression
        let mut inner = WalRecord::new_cf(
            0,
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(large_value),
            11,
        );
        inner.txn_id = Some(42);
        let payload = encode_txn_batch_payload(42, 10, 12, 0, &[inner]).unwrap();
        let mut outer = WalRecord::new_cf(
            0,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload),
            12,
        );
        outer.txn_id = Some(42);

        // Act: encode() decides whether to compress the payload based on
        // size, same as any other record — no manual compression tag here.
        let encoded = encode(&outer).unwrap();
        let decoded = decode(&encoded[..]).unwrap();

        // Assert
        assert_eq!(decoded.op, WalOpKind::TxnBatch);
    }

    #[test]
    fn should_tag_compression_only_when_encoder_compressed_the_value() {
        // Arrange: one value below the compression threshold (stored raw) and
        // one highly compressible value above it. The COMPRESSION tag is
        // derived from the compressor's own result — a caller cannot supply
        // it — so a raw value must never be described as compressed.
        let raw_value = Bytes::from_static(b"v");
        assert!(raw_value.len() < cntryl_midge_core::codec::MIN_COMPRESSION_INPUT_BYTES);
        let compressible_value = Bytes::from(vec![b'v'; 8192]);
        let raw_record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"raw"),
            Some(raw_value.clone()),
            1,
        );
        let compressed_record = WalRecord::new(
            WalOpKind::Put,
            Bytes::from_static(b"big"),
            Some(compressible_value.clone()),
            2,
        );

        // Act
        let raw_encoded = encode(&raw_record).expect("encode raw-value record");
        let compressed_encoded = encode(&compressed_record).expect("encode compressible record");
        let raw_view = decode_view(&raw_encoded).expect("decode raw-value view");
        let compressed_view = decode_view(&compressed_encoded).expect("decode compressed view");

        // Assert: the raw frame carries no COMPRESSION tag at all, while the
        // compressed one does, and both replay back to the original bytes.
        assert_eq!(raw_view.compression, None);
        assert_eq!(raw_view.value, Some(raw_value.as_ref()));
        assert!(compressed_view.compression.is_some());
        assert_eq!(
            decode(&raw_encoded[..]).expect("replay raw record").value,
            Some(raw_value)
        );
        assert_eq!(
            decode(&compressed_encoded[..])
                .expect("replay compressed record")
                .value,
            Some(compressible_value)
        );
    }

    #[test]
    fn should_reject_transaction_batch_payload_when_outer_metadata_mismatches() {
        // Arrange
        let mut put = WalRecord::new_cf(
            0,
            WalOpKind::Put,
            Bytes::from_static(b"k"),
            Some(Bytes::from_static(b"v")),
            2,
        );
        put.txn_id = Some(5);
        let payload = encode_txn_batch_payload(5, 1, 3, 0, &[put]).unwrap();
        let mut outer = WalRecord::new_cf(
            0,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            Some(payload.clone()),
            99,
        );
        outer.txn_id = Some(6);

        let error = decode_txn_batch_payload(&outer, &payload).unwrap_err();
        // Act
        // Assert
        assert!(error.to_string().contains("outer txn_id"));
    }

    proptest! {
        #[test]
        fn should_roundtrip_arbitrary_put_records(
            cf_id in any::<u32>(),
            seq in any::<u64>(),
            key in proptest::collection::vec(any::<u8>(), 1..33),
            value in proptest::collection::vec(any::<u8>(), 0..65),
            expiration in proptest::option::of(any::<u64>()),
            txn_id in proptest::option::of(any::<u64>()),
        ) {
            // Arrange
            let mut record = WalRecord::new_cf(
                cf_id,
                WalOpKind::Put,
                Bytes::from(key.clone()),
                Some(Bytes::from(value.clone())),
                seq,
            );
            record.expiration = expiration;
            record.txn_id = txn_id;

            // Act
            let encoded = encode(&record).unwrap();
            let decoded = decode(&encoded[..]).unwrap();

            // Assert
            prop_assert_eq!(decoded.cf_id, cf_id);
            prop_assert_eq!(decoded.op, WalOpKind::Put);
            prop_assert_eq!(decoded.seq, seq);
            prop_assert_eq!(decoded.key, Bytes::from(key));
            prop_assert_eq!(decoded.value, Some(Bytes::from(value)));
            prop_assert_eq!(decoded.expiration, expiration);
            prop_assert_eq!(decoded.txn_id, txn_id);
        }
    }
}
