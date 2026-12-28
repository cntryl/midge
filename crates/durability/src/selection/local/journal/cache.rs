//! A private cache may extend its own WAL under a remote reservation. It
//! cannot change the shared catalog, reserve new IDs or retire remote data.
use super::{
    create, initial_prefix, Fs, FsLeaderStore, Identity, Journal, LeaderStore, MidgeError,
    MidgeResult, Namespace, Root, Selector, Transaction, TxnBatchRecord,
};
use crate::lease::LeaseClock;
use crate::selection::{namespace::Roles, wal::Link, Catalog, Prefix};
use std::sync::Arc;

pub struct CacheJournal(Journal);

impl CacheJournal {
    pub(in crate::selection) fn create(
        fs: Arc<dyn Fs>,
        remote: &Root,
        catalog: &Catalog,
        attempt: Identity,
        previous: Option<Link>,
        segment: u64,
        sequence_floor: u64,
    ) -> MidgeResult<Self> {
        let mut initial = Root {
            generation: 1,
            predecessor: [0; 32],
            publication: attempt,
            remote_ancestor: Some(remote.identity()?),
            wal: None,
            retired: previous.map_or(0, |link| link.segment),
            anchor: previous.map_or([0; 32], |link| link.digest),
            anchor_sequence: previous.map_or(0, |link| link.last_sequence),
            ..remote.clone()
        };
        initial.active = Some(initial_prefix(&initial, segment, previous)?);
        let (catalog, bodies) = catalog.cache_metadata(&mut initial)?;
        let claim =
            Namespace::new(remote.database, attempt, Roles::CACHE)?.claim_local(fs.as_ref())?;
        let lease = Arc::new(FsLeaderStore::new(fs.clone(), LeaseClock::default()));
        let local = lease
            .acquire_leadership_with_minimum_epoch(&hex::encode(initial.owner), initial.epoch - 1)
            .map_err(|e| e.into_writer_effect_error("cache lease acquisition"))?;
        if local.epoch != initial.epoch {
            return Err(MidgeError::Fenced(
                "cache epoch differs from control".into(),
            ));
        }
        let log = create(fs.as_ref(), &lease, &initial, &bodies)?;
        let selector = Selector::initialize(fs, lease, claim, initial)?;
        Ok(Self(Journal {
            catalog,
            selector,
            log,
            sequence_floor,
        }))
    }

    /// Append a transaction under the reserved remote range.
    ///
    /// # Errors
    /// Refuses invalid transactions, revoked ownership or interrupted writes.
    pub fn append<C: AsRef<[TxnBatchRecord]>>(
        &mut self,
        txn: Transaction,
        chunks: impl IntoIterator<Item = MidgeResult<C>>,
    ) -> MidgeResult<()> {
        self.0.append(txn, chunks)
    }

    /// Select the exact locally durable prefix.
    ///
    /// # Errors
    /// Withholds success on an incomplete barrier.
    pub fn sync_group(&mut self, publication: Identity) -> MidgeResult<&Root> {
        self.0.sync_group(publication)
    }

    /// Select the sealed segment and start a new one under the same reservation.
    ///
    /// # Errors
    /// Refuses exhausted reservations, failed barriers and stale ownership.
    pub fn rotate(&mut self, publication: Identity) -> MidgeResult<Prefix> {
        let previous = self.0.log.prefix()?;
        self.0.rotate(publication)?;
        Ok(previous)
    }

    /// Inspect the selected prefix without changing the local or remote store.
    ///
    /// # Errors
    /// Fails if the cache has lost authority.
    pub fn selected(&self) -> MidgeResult<&Root> {
        self.0.ready()?;
        Ok(&self.0.selector.selected)
    }
}
