//! Root-selected WAL segments. A transaction occupies one frame or a sequence
//! of bounded chunks. Every chunk repeats its transaction identity. Only the
//! final chunk has the total count and the digest over all chunk bodies.
//! When just that trailer crosses the frame bound, the high bit of the
//! final member count requires it in the very next checksummed frame.
//! A segment's selected length is always a transaction boundary.
//!
//! The same prefix becomes immutable at rotation. The history entry holds its
//! digest, link and family maxima so sealing never rewrites selected bytes.

use super::{invalid, Fingerprint, Identity, Prefix, Root};
use bytes::{Buf, BufMut};
use cntryl_midge_core::common::MidgeResult;
use std::collections::BTreeMap;

mod reader;
mod records;
mod writer;
pub(super) use reader::scan_stream;
pub use reader::{RawRecord, SalvageReport};
pub use records::spill_frame_len;
pub(super) use records::{append_memory, check_unit};
pub use writer::SegmentWriter;

const MAGIC: &[u8; 8] = b"MDGEWL11";
pub(super) const HEADER: usize = 104;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct Link {
    pub segment: u64,
    pub last_sequence: u64,
    pub digest: Fingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct Summary {
    pub link: Link,
    pub maxima: BTreeMap<u32, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transaction {
    pub id: u64,
    pub family: u32,
    pub begin: u64,
    pub commit: u64,
}

impl Transaction {
    fn count(self) -> MidgeResult<u32> {
        self.commit
            .checked_sub(self.begin)
            .and_then(|n| n.checked_sub(1))
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&n| n != 0)
            .ok_or_else(|| invalid("empty or overflowing WAL transaction"))
    }
}

impl From<&crate::wal::sequenced::SequencedWalUnit> for Transaction {
    fn from(unit: &crate::wal::sequenced::SequencedWalUnit) -> Self {
        Self {
            family: unit.cf_id,
            begin: unit.begin_sequence,
            commit: unit.commit_sequence,
            id: unit.txn_id,
        }
    }
}

#[derive(Clone, Copy)]
struct Header {
    database: Identity,
    owner: Identity,
    epoch: u64,
    segment: u64,
    previous: Option<Link>,
}

impl Header {
    fn new(root: &Root, segment: u64, previous: Option<Link>) -> Self {
        Self {
            database: root.database,
            owner: root.owner,
            epoch: root.epoch,
            segment,
            previous,
        }
    }

    fn encode(self) -> [u8; HEADER] {
        let mut bytes = [0; HEADER];
        let mut out = &mut bytes[..];
        out.put_slice(MAGIC);
        out.put_slice(&self.database);
        out.put_slice(&self.owner);
        out.put_u64_le(self.epoch);
        out.put_u64_le(self.segment);
        if let Some(link) = self.previous {
            out.put_u64_le(link.segment);
            out.put_u64_le(link.last_sequence);
            out.put_slice(&link.digest);
        }
        bytes
    }

    fn decode(mut bytes: &[u8]) -> MidgeResult<Self> {
        if bytes.len() != HEADER || !bytes.starts_with(MAGIC) {
            return Err(invalid("WAL header"));
        }
        bytes.advance(MAGIC.len());
        let mut database = [0; 16];
        let mut owner = [0; 16];
        bytes.copy_to_slice(&mut database);
        bytes.copy_to_slice(&mut owner);
        let epoch = bytes.get_u64_le();
        let segment = bytes.get_u64_le();
        let previous = if bytes.iter().all(|&b| b == 0) {
            None
        } else {
            let segment = bytes.get_u64_le();
            let last_sequence = bytes.get_u64_le();
            let mut digest = [0; 32];
            bytes.copy_to_slice(&mut digest);
            Some(Link {
                segment,
                last_sequence,
                digest,
            })
        };
        Ok(Self {
            database,
            owner,
            epoch,
            segment,
            previous,
        })
    }

    fn validate(self, root: &Root, segment: u64, previous: Option<Link>) -> MidgeResult<()> {
        if self.database != root.database
            || self.owner == [0; 16]
            || self.epoch == 0
            || self.epoch > root.epoch
            || (self.epoch == root.epoch && self.owner != root.owner)
            || self.segment != segment
            || segment <= root.retired
            || segment > root.segment_limit
            || self.previous != previous
            || previous.is_none()
                && (root.retired != 0
                    || root.wal.is_some()
                        && root.active.is_some_and(|prefix| prefix.segment == segment))
            || previous.is_some_and(|p| {
                p.segment == 0
                    || p.segment >= segment
                    || p.digest == [0; 32]
                    || p.last_sequence > root.sequence_limit
                    || p.segment < root.retired
                    || p.segment == root.retired
                        && (p.digest != root.anchor || p.last_sequence != root.anchor_sequence)
            })
        {
            return Err(invalid("WAL identity, reservation or predecessor"));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct Progress {
    last: u64,
    maxima: BTreeMap<u32, u64>,
    limit: u64,
}

pub(super) fn initial_prefix(
    root: &Root,
    segment: u64,
    previous: Option<Link>,
) -> MidgeResult<Prefix> {
    let mut bytes = Vec::new();
    let header = Header::new(root, segment, previous);
    crate::wal::frame::append_frame(&mut bytes, &header.encode())?;
    Ok(Prefix {
        segment,
        end: bytes.len() as u64,
        digest: super::digest(&bytes),
    })
}

pub(super) fn check_writer(
    root: &Root,
    segment: u64,
    previous: Option<Link>,
    bytes: &[u8],
) -> MidgeResult<()> {
    let mut header = Vec::new();
    crate::wal::frame::append_frame(&mut header, &Header::new(root, segment, previous).encode())?;
    if !bytes.starts_with(&header) {
        return Err(invalid("upload belongs to a different WAL writer"));
    }
    Ok(())
}

impl Progress {
    fn new(previous: Option<Link>, limit: u64) -> Self {
        Self {
            last: previous.map_or(0, |p| p.last_sequence),
            maxima: BTreeMap::new(),
            limit,
        }
    }

    fn admit(&self, txn: Transaction) -> MidgeResult<u32> {
        if txn.begin <= self.last || txn.commit > self.limit {
            return Err(invalid("overlapping or unreserved WAL sequence"));
        }
        txn.count()
    }

    fn commit(&mut self, txn: Transaction) {
        self.last = txn.commit;
        self.maxima.insert(txn.family, txn.commit);
    }

    fn summary(self, prefix: Prefix) -> Summary {
        Summary {
            link: Link {
                segment: prefix.segment,
                digest: prefix.digest,
                last_sequence: self.last,
            },
            maxima: self.maxima,
        }
    }
}
