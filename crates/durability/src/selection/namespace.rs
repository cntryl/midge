//! Immutable ownership of one storage prefix. A claim can be retried only
//! with the same database, creation attempt and complete set of roles.
//! Claiming never creates or repairs a missing selected history.

use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::{Durability, Fs, FsError, FsPath, OpenMode, OpenOptions, ReadFs};
use cntryl_midge_storage::cloud::{BlockingCloud, CloudListPageRequest, CloudStorage};
use cntryl_midge_storage::StoragePrecondition;

pub(super) const NAMESPACE: &str = cntryl_midge_core::CloudObjectLayout::NAMESPACE_OBJECT_KEY;
const MAGIC: &[u8; 8] = b"MDGENS12";
const LENGTH: usize = 8 + 16 + 16 + 1 + 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roles(u8);

impl Roles {
    pub const CONTROL: Self = Self(1);
    pub const WAL: Self = Self(2);
    pub const SST: Self = Self(4);
    pub const ALL: Self = Self(7);
    pub const CACHE: Self = Self(8);
    pub(super) const BACKUP: Self = Self(16);
}

impl std::ops::BitOr for Roles {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Namespace {
    database: [u8; 16],
    attempt: [u8; 16],
    roles: Roles,
}

/// Consumed by first publication. Reading an existing namespace alone
/// cannot grant permission to manufacture an empty root.
#[derive(Debug)]
pub struct LocalClaim(Namespace);

impl LocalClaim {
    pub(super) fn namespace(&self) -> Namespace {
        self.0
    }
}

impl From<LocalClaim> for Namespace {
    fn from(claim: LocalClaim) -> Self {
        claim.0
    }
}

fn incompatible() -> MidgeError {
    MidgeError::CompatibilityError("occupied or incompatible FORMAT 12 namespace".into())
}

impl Namespace {
    pub(super) fn database(self) -> super::Identity {
        self.database
    }

    pub(super) fn require_empty_cloud(
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let page = BlockingCloud::new(cloud, deadline)
            .list_page(
                "",
                CloudListPageRequest {
                    continuation: None,
                    max_keys: 1,
                },
            )?
            .ok_or_else(|| MidgeError::NotSupported("bounded namespace listing required".into()))?;
        if page.continuation.is_some() || !page.keys.is_empty() {
            return Err(incompatible());
        }
        Ok(())
    }

    /// # Errors
    /// Rejects empty identities and an invalid combination of storage roles.
    pub fn new(database: [u8; 16], attempt: [u8; 16], roles: Roles) -> MidgeResult<Self> {
        // BACKUP alone covers a complete archive. A split archive adds the
        // subset of control, WAL and SST roles held by this particular prefix.
        if database == [0; 16] || attempt == [0; 16] || !matches!(roles.0, 1..=8 | 16..=22) {
            return Err(incompatible());
        }
        Ok(Self {
            database,
            attempt,
            roles,
        })
    }

    pub(super) fn encode(self) -> [u8; LENGTH] {
        let mut bytes = [0; LENGTH];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..24].copy_from_slice(&self.database);
        bytes[24..40].copy_from_slice(&self.attempt);
        bytes[40] = self.roles.0;
        let checksum = crc32c::crc32c(&bytes[..41]);
        bytes[41..].copy_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> MidgeResult<Self> {
        if bytes.len() != LENGTH || bytes[41..] != crc32c::crc32c(&bytes[..41]).to_le_bytes() {
            return Err(MidgeError::Corruption("invalid namespace claim".into()));
        }
        if !bytes.starts_with(MAGIC) {
            if bytes[..6] == MAGIC[..6] && bytes[6..8].iter().all(u8::is_ascii_digit) {
                return Err(incompatible());
            }
            return Err(MidgeError::Corruption("invalid namespace claim".into()));
        }
        Self::new(
            bytes[8..24].try_into().map_err(|_| incompatible())?,
            bytes[24..40].try_into().map_err(|_| incompatible())?,
            Roles(bytes[40]),
        )
    }

    /// # Errors
    /// Fails on unreadable or torn ownership records.
    pub fn read_local(fs: &dyn ReadFs) -> MidgeResult<Option<Self>> {
        let file = match fs.open_read(&FsPath::new(NAMESPACE)) {
            Err(FsError::NotFound(_)) => return Ok(None),
            result => result.map_err(FsError::into_midge)?,
        };
        if file.len().map_err(FsError::into_midge)? != LENGTH as u64 {
            return Err(MidgeError::Corruption("wrong namespace extent".into()));
        }
        let bytes = file
            .read_at(0, LENGTH as u64)
            .map_err(FsError::into_midge)?;
        Self::decode(&bytes).map(Some)
    }

    /// Claim an empty directory or finish syncing this same initialization.
    ///
    /// # Errors
    /// Refuses residue and conflicting claims. Propagates any I/O failure.
    pub fn claim_local(self, fs: &dyn Fs) -> MidgeResult<LocalClaim> {
        let dir = FsPath::new(".");
        let path = FsPath::new(NAMESPACE);
        let existing = Self::read_local(fs)?;
        if existing.is_some_and(|value| value != self) {
            return Err(incompatible());
        }
        let check = || {
            let entries = fs.list_dir(&dir).map_err(FsError::into_midge)?;
            if entries
                .iter()
                .any(|entry| entry.is_dir || entry.name != NAMESPACE)
            {
                return Err(incompatible());
            }
            Ok(())
        };
        check()?;
        let mut file = fs
            .open(
                &path,
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: existing.is_none(),
                    create_new: existing.is_none(),
                    truncate: false,
                },
            )
            .map_err(FsError::into_midge)?;
        if existing.is_none() {
            file.write_at(0, self.encode().to_vec().into())
                .map_err(FsError::into_midge)?;
        }
        file.sync(Durability::Durable)
            .map_err(FsError::into_midge)?;
        fs.sync_dir(&dir, Durability::Durable)
            .map_err(FsError::into_midge)?;
        check()?;
        if Self::read_local(fs)? != Some(self) {
            return Err(incompatible());
        }
        Ok(LocalClaim(self))
    }

    pub(super) fn local_database(self) -> MidgeResult<super::Identity> {
        if self.roles != Roles::ALL {
            return Err(incompatible());
        }
        Ok(self.database)
    }

    pub(super) fn matches_local(self, database: super::Identity, cache: bool) -> bool {
        self.database == database && self.roles == if cache { Roles::CACHE } else { Roles::ALL }
    }

    /// # Errors
    /// Rejects an ambiguous prefix, unreadable object or invalid claim.
    pub fn read_cloud(
        cloud: &CloudStorage,
        prefix: &str,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<Self>> {
        if !prefix.is_empty()
            && (!prefix.ends_with('/')
                || prefix.starts_with('/')
                || prefix[..prefix.len() - 1]
                    .split('/')
                    .any(|part| matches!(part, "" | "." | "..")))
        {
            return Err(MidgeError::InvalidArgument(
                "expected a canonical namespace prefix".into(),
            ));
        }
        BlockingCloud::new(cloud, deadline)
            .get_bounded(&format!("{prefix}{NAMESPACE}"), LENGTH as u64)?
            .as_deref()
            .map(Self::decode)
            .transpose()
    }

    /// Bind a previously empty object prefix with a conditional create.
    ///
    /// # Errors
    /// Refuses conflicting contents, unbounded listings and uncertain writes.
    pub fn claim_cloud(
        self,
        cloud: &CloudStorage,
        prefix: &str,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if self.preflight_cloud(cloud, prefix, deadline)? {
            return Ok(());
        }
        self.create_cloud(cloud, prefix, deadline)
    }

    /// A split store cannot adopt a marker by matching the caller's attempt.
    /// Another control prefix could already own that exact marker.
    pub(super) fn create_cloud(
        self,
        cloud: &CloudStorage,
        prefix: &str,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        BlockingCloud::new(cloud, deadline).put_with_precondition(
            &format!("{prefix}{NAMESPACE}"),
            self.encode().to_vec(),
            &StoragePrecondition::IfAbsent,
        )?;
        if !self.preflight_cloud(cloud, prefix, deadline)? {
            return Err(incompatible());
        }
        Ok(())
    }

    /// Whether the provider gave this claim an immutable version. Tables on
    /// the same prefix are selected by theirs.
    pub(super) fn is_versioned(
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
    ) -> MidgeResult<bool> {
        Ok(BlockingCloud::new(cloud, deadline)
            .range_identity(NAMESPACE)?
            .ok_or_else(incompatible)?
            .generation
            .is_some_and(|generation| generation.is_immutable()))
    }

    /// Take back a claim that never held a database, so that the same prefix
    /// can be used once its configuration is fixed. The attempt in the marker
    /// is random, so its `ETag` cannot name another claim.
    pub(super) fn withdraw_cloud(
        self,
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let io = BlockingCloud::new(cloud, deadline);
        let Some(metadata) = io.head_optional(NAMESPACE)? else {
            return Ok(());
        };
        if Self::read_cloud(cloud, "", deadline)? != Some(self) {
            return Ok(());
        }
        io.delete_matching(NAMESPACE, metadata)
    }

    /// Return true for a retry of our own claim, false for a vacant prefix.
    pub(super) fn preflight_cloud(
        self,
        cloud: &CloudStorage,
        prefix: &str,
        deadline: &OperationDeadline,
    ) -> MidgeResult<bool> {
        let existing = Self::read_cloud(cloud, prefix, deadline)?;
        if existing.is_some_and(|value| value != self) {
            return Err(incompatible());
        }
        let key = format!("{prefix}{NAMESPACE}");
        let page = BlockingCloud::new(cloud, deadline)
            .list_page(
                prefix,
                CloudListPageRequest {
                    continuation: None,
                    max_keys: 2,
                },
            )?
            .ok_or_else(|| MidgeError::NotSupported("bounded namespace listing required".into()))?;
        if page.continuation.is_some()
            || page
                .keys
                .iter()
                .any(|name| cloud.strip_namespace(name) != key)
        {
            return Err(incompatible());
        }
        Ok(existing.is_some())
    }
}

#[cfg(test)]
mod tests;
