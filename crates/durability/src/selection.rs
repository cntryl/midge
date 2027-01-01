//! FORMAT 12 selection primitives for local and cloud storage.

use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;

mod cache_authority;
mod catalog;
mod checkpoints;
mod history;
pub use catalog::{Catalog, Genesis};
pub mod local;
pub mod namespace;
mod objects;
mod recovery;
pub use recovery::RecoveredWal;
pub mod remote;
pub mod table;
pub mod wal;
mod wire;

const ROOT: &str = "ROOT";
const STAGED_ROOT: &str = "ROOT.tmp";

/// Database format written and opened by the current selection implementation.
pub const FORMAT_VERSION: u32 = 12;
const LOCAL_FORMAT_MARKER: &[u8] = b"midge-format-version=12\n";

pub const MAX_ROOT_BYTES: usize = 64 * 1024;
const CONTROL_LIMIT: usize = 64 * 1024 * 1024;
const MAX_CONTROL_BYTES: u64 = CONTROL_LIMIT as u64;
pub type Identity = [u8; 16];
pub type Fingerprint = [u8; 32];

/// Fresh inclusive ranges. The caller can allocate within these only while
/// it still owns the lease. Takeover skips every unconsumed ID.
#[derive(Debug)]
pub struct Reservation {
    pub selection: Fingerprint,
    pub sequences: Option<std::ops::RangeInclusive<u64>>,
    pub segments: Option<std::ops::RangeInclusive<u64>>,
}

pub(super) fn digest(bytes: &[u8]) -> Fingerprint {
    Sha256::digest(bytes).into()
}

fn invalid(reason: &str) -> MidgeError {
    MidgeError::Corruption(format!("invalid FORMAT 12 selection: {reason}"))
}

/// A table is selected by an object version that can never name other bytes.
fn unversioned() -> MidgeError {
    MidgeError::NotSupported(
        "cloud table storage returned no immutable object version; enable object versioning on its bucket or container"
            .into(),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Manifest,
    Intents,
    WalHistory,
}

/// References point to the immutable head of each stream. The object name
/// is derived from its database, kind and identity, never from a listing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    pub kind: Kind,
    pub id: Identity,
    pub length: u64,
    pub digest: Fingerprint,
    pub version: Option<String>,
}

impl Reference {
    #[must_use]
    pub fn from_bytes(kind: Kind, id: Identity, bytes: &[u8], version: Option<String>) -> Self {
        Self {
            kind,
            id,
            length: bytes.len() as u64,
            digest: digest(bytes),
            version,
        }
    }

    fn validate(&self, kind: Kind, remote: bool) -> MidgeResult<()> {
        if self.kind != kind
            || self.id == [0; 16]
            || self.digest == [0; 32]
            || !(1..=MAX_CONTROL_BYTES).contains(&self.length)
            || self.version.is_some() != remote
            || self
                .version
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 1024)
        {
            return Err(invalid("stream identity, extent or version"));
        }
        Ok(())
    }

    /// # Errors
    /// Refuses a different provider version, extent or content.
    pub fn verify(&self, bytes: &[u8], version: Option<&str>) -> MidgeResult<()> {
        if self.version.as_deref() != version {
            return Err(invalid("object differs from selected reference"));
        }
        self.verify_contents(bytes)
    }

    fn verify_contents(&self, bytes: &[u8]) -> MidgeResult<()> {
        if self.length != bytes.len() as u64 || self.digest != digest(bytes) {
            return Err(invalid("object differs from selected reference"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prefix {
    pub segment: u64,
    pub end: u64,
    pub digest: Fingerprint,
}

impl Prefix {
    /// Check the exact selected prefix from offset zero. Bytes beyond the
    /// exclusive end may belong to a later unacknowledged append.
    ///
    /// # Errors
    /// Rejects a short or damaged prefix and propagates read failures.
    pub fn verify(self, source: impl Read) -> MidgeResult<()> {
        let mut hash = Sha256::new();
        let mut prefix = source.take(self.end);
        let mut buffer = [0; 8192];
        while prefix.limit() > 0 {
            let count = prefix.read(&mut buffer).map_err(MidgeError::Io)?;
            if count == 0 {
                return Err(invalid("short WAL prefix"));
            }
            hash.update(&buffer[..count]);
        }
        if self.end == 0 || self.digest != Fingerprint::from(hash.finalize()) {
            return Err(invalid("selected WAL prefix is short or damaged"));
        }
        Ok(())
    }
}

/// One atomic selection. Reservation limits are inclusive. A remote root
/// selects sealed history only. A private cache also pins a remote ancestor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Root {
    pub database: Identity,
    pub epoch: u64,
    pub owner: Identity,
    pub generation: u64,
    pub predecessor: Fingerprint,
    pub publication: Identity,
    pub sequence_limit: u64,
    pub segment_limit: u64,
    pub manifest: Reference,
    pub intents: Reference,
    pub wal: Option<Reference>,
    pub retired: u64,
    pub anchor_sequence: u64,
    pub anchor: Fingerprint,
    pub active: Option<Prefix>,
    pub remote_ancestor: Option<Fingerprint>,
}

impl Root {
    fn extend(&mut self, sequences: u64, segments: u64) -> MidgeResult<Reservation> {
        fn advance(
            limit: &mut u64,
            count: u64,
        ) -> MidgeResult<Option<std::ops::RangeInclusive<u64>>> {
            if count == 0 {
                return Ok(None);
            }
            let old = *limit;
            *limit = old.checked_add(count).ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::Exhausted,
                    "reservation exhausted".into(),
                )
            })?;
            Ok(Some(old + 1..=*limit))
        }
        if sequences == 0 && segments == 0 {
            return Err(MidgeError::InvalidArgument("empty reservation".into()));
        }
        Ok(Reservation {
            sequences: advance(&mut self.sequence_limit, sequences)?,
            segments: advance(&mut self.segment_limit, segments)?,
            selection: self.identity()?,
        })
    }

    fn validate(&self) -> MidgeResult<()> {
        if self.database == [0; 16]
            || self.owner == [0; 16]
            || self.publication == [0; 16]
            || self.epoch == 0
            || self.generation == 0
            || (self.generation == 1) != (self.predecessor == [0; 32])
            || self.retired > self.segment_limit
            || self.anchor_sequence > self.sequence_limit
            || self.retired == 0 && self.anchor_sequence != 0
            || (self.retired == 0) != (self.anchor == [0; 32])
            || self.remote_ancestor == Some([0; 32])
            || (self.active.is_none() && self.remote_ancestor.is_some())
        {
            return Err(invalid("identity, predecessor or retirement anchor"));
        }
        if let Some(prefix) = self.active {
            if prefix.segment <= self.retired
                || prefix.segment > self.segment_limit
                || prefix.end == 0
                || prefix.digest == [0; 32]
            {
                return Err(invalid("active segment or byte end"));
            }
        }
        let remote = self.active.is_none();
        self.manifest.validate(Kind::Manifest, remote)?;
        self.intents.validate(Kind::Intents, remote)?;
        let mut extent = self.manifest.length + self.intents.length;
        if let Some(wal) = &self.wal {
            wal.validate(Kind::WalHistory, remote)?;
            extent += wal.length;
        }
        if extent > MAX_CONTROL_BYTES {
            return Err(invalid("control metadata exceeds budget"));
        }
        Ok(())
    }

    /// Structural checks precede validation of the referenced stream edits.
    ///
    /// # Errors
    /// Refuses stale proposals, lost reservations and conflicting writer epochs.
    pub fn validate_after(&self, previous: &Self) -> MidgeResult<()> {
        self.validate()?;
        if self.database != previous.database
            || self.epoch < previous.epoch
            || (self.epoch == previous.epoch && self.owner != previous.owner)
            || self.publication == previous.publication
            || Some(self.generation) != previous.generation.checked_add(1)
            || self.predecessor != previous.identity()?
            || self.sequence_limit < previous.sequence_limit
            || self.segment_limit < previous.segment_limit
            || self.retired < previous.retired
            || self.anchor_sequence < previous.anchor_sequence
            || self.retired == previous.retired && self.anchor_sequence != previous.anchor_sequence
            || (self.retired == previous.retired && self.anchor != previous.anchor)
            || self.active.is_some() != previous.active.is_some()
            || self.remote_ancestor != previous.remote_ancestor
        {
            return Err(invalid("stale or divergent predecessor"));
        }
        if let (Some(old), Some(new)) = (previous.active, self.active) {
            if new.segment < old.segment
                || new.segment > previous.segment_limit
                || (new.segment == old.segment
                    && (new.end < old.end || (new.end == old.end && new.digest != old.digest)))
                || (new.segment != old.segment && self.wal == previous.wal)
            {
                return Err(invalid(
                    "active WAL regressed or rotation lacks a new history",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
