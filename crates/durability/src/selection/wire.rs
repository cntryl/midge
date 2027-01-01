//! The selector is a single canonical tuple. Bound the whole frame before
//! decoding. Re-encoding also rejects maps, duplicate fields, unknown fields,
//! nonminimal integers and trailing bytes accepted by a permissive decoder.

use super::{digest, invalid, Fingerprint, Identity, Root, MAX_ROOT_BYTES};
use bytes::BufMut;
use cntryl_midge_core::common::MidgeResult;
use serde::{de::DeserializeOwned, Serialize};

const ROOT_MAGIC: [u8; 8] = *b"MDGERT12";
const HEADER: usize = 12;
const TRAILER: usize = 4;

pub(super) fn encode<T: Serialize>(magic: [u8; 8], value: &T) -> MidgeResult<Vec<u8>> {
    encode_bounded(magic, value, MAX_ROOT_BYTES)
}

pub(super) fn encode_bounded<T: Serialize>(
    magic: [u8; 8],
    value: &T,
    limit: usize,
) -> MidgeResult<Vec<u8>> {
    let mut frame = Vec::from(magic);
    frame.extend_from_slice(&[0; 4]);
    let capacity = limit
        .checked_sub(HEADER + TRAILER)
        .ok_or_else(|| invalid("frame budget"))?;
    let mut out = (&mut frame).limit(capacity).writer();
    rmp_serde::encode::write(&mut out, value).map_err(|_| invalid("oversized or invalid frame"))?;
    let length = u32::try_from(frame.len() - HEADER).map_err(|_| invalid("length"))?;
    frame[8..HEADER].copy_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(&crc32c::crc32c(&frame).to_le_bytes());
    #[cfg(test)]
    FRAME_BYTES.with(|bytes| bytes.set(bytes.get() + frame.len()));
    Ok(frame)
}

#[cfg(test)]
thread_local! {
    static FRAME_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Frame bytes that `run` encodes on this thread. Decoding encodes a frame
/// again to compare it, so it counts as well.
#[cfg(test)]
pub(super) fn count_bytes<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = FRAME_BYTES.get();
    let value = run();
    (value, FRAME_BYTES.get() - before)
}

pub(super) fn decode<T: Serialize + DeserializeOwned>(
    magic: [u8; 8],
    bytes: &[u8],
) -> MidgeResult<T> {
    decode_bounded(magic, bytes, MAX_ROOT_BYTES)
}

pub(super) fn decode_bounded<T: Serialize + DeserializeOwned>(
    magic: [u8; 8],
    bytes: &[u8],
    limit: usize,
) -> MidgeResult<T> {
    let end = checked_frame_end(magic, bytes, limit)?;
    let value = rmp_serde::from_slice(&bytes[HEADER..end]).map_err(|_| invalid("payload"))?;
    if encode_bounded(magic, &value, bytes.len())? != bytes {
        return Err(invalid("noncanonical encoding"));
    }
    Ok(value)
}

pub(super) fn checked_frame_end(magic: [u8; 8], bytes: &[u8], limit: usize) -> MidgeResult<usize> {
    if !(HEADER + TRAILER..=limit).contains(&bytes.len()) || !bytes.starts_with(&magic) {
        return Err(invalid("frame kind, version or extent"));
    }
    let end = bytes.len() - TRAILER;
    let length = u32::from_le_bytes(bytes[8..HEADER].try_into().map_err(|_| invalid("header"))?);
    if length as usize != end - HEADER
        || bytes[end..] != crc32c::crc32c(&bytes[..end]).to_le_bytes()
    {
        return Err(invalid("frame length or checksum"));
    }
    Ok(end)
}

impl Root {
    /// # Errors
    /// Rejects inconsistent or oversized selections.
    pub fn encode(&self) -> MidgeResult<Vec<u8>> {
        self.validate()?;
        encode(ROOT_MAGIC, self)
    }

    /// # Errors
    /// Rejects damaged, noncanonical or foreign selections.
    pub fn decode(bytes: &[u8], database: Identity) -> MidgeResult<Self> {
        let root: Self = decode(ROOT_MAGIC, bytes)?;
        root.validate()?;
        if root.database != database {
            return Err(invalid("wrong database"));
        }
        Ok(root)
    }

    /// # Errors
    /// Only a valid, encodable selector has a publication identity.
    pub fn identity(&self) -> MidgeResult<Fingerprint> {
        self.encode().map(|bytes| digest(&bytes))
    }
}
