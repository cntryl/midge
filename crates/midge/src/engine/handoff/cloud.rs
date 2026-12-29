//! The mailbox coordinates a drain. Only the exact directed offer on the
//! selected control grants the successor permission to acquire its cache.

use super::{
    recovery::{self, Authority},
    remaining, Arc, Duration, Mailbox, MidgeError, MidgeResult, OpenOptions, OperationDeadline,
    Phase, Record, Revision,
};
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use cntryl_midge_durability::selection::{remote::ControlStore, Identity, Root};

pub(super) fn configured(opts: &OpenOptions) -> bool {
    matches!(
        opts.storage(),
        crate::Storage::Cloud { .. } | crate::Storage::CloudSimulated { .. }
    )
}

pub(in crate::engine) fn target(holder: &str) -> MidgeResult<Identity> {
    holder
        .rsplit_once('/')
        .filter(|_| super::writer_generation(holder).is_some())
        .and_then(|(_, id)| uuid::Uuid::parse_str(id).ok())
        .map(|id| *id.as_bytes())
        .ok_or_else(|| MidgeError::Corruption("invalid cloud handoff identity".into()))
}

pub(in crate::engine) fn authority(root: &Root) -> MidgeResult<Authority> {
    Ok(Authority {
        metadata: hex::encode(root.identity()?),
        tail: String::new(),
    })
}

pub(super) fn offer(
    parked: &crossbeam::channel::Sender<crate::runtime::CloudHandoff>,
    ready: &Record,
    through: u64,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    let (receipt, result) = crossbeam::channel::bounded(1);
    let decision = crate::runtime::CloudHandoff {
        target: target(&ready.candidate)?,
        through,
        receipt,
    };
    parked
        .send_timeout(decision, remaining(deadline)?)
        .map_err(|_| MidgeError::Busy("incumbent is no longer frozen".into()))?;
    let root = result
        .recv_timeout(remaining(deadline)?)
        .map_err(|_| MidgeError::LeaseIndeterminate("cloud offer receipt unavailable".into()))??;
    let confirmed = authority(&root)?;
    if !ready
        .point
        .as_ref()
        .is_some_and(|point| point.authority == confirmed && point.sequence == through)
    {
        return Err(MidgeError::Fenced(
            "cloud offer differs from confirmed cut".into(),
        ));
    }
    Ok(())
}

pub(super) struct Participant {
    store: ControlStore,
    fs: Arc<dyn Fs>,
    max_frame_bytes: usize,
}

impl Participant {
    pub(super) fn connect(
        opts: &mut OpenOptions,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Arc<Self>> {
        if let crate::Storage::Cloud { topology, .. } = opts.storage() {
            opts.handoff_cloud = Some(recovery::CloudStores::provider(opts, topology)?);
        }
        let admission = crate::engine::startup::resolve_cloud(opts, deadline)?;
        if admission.genesis.is_some() {
            return Err(MidgeError::LeaseUnavailable(
                "missing cloud handoff source".into(),
            ));
        }
        Ok(Arc::new(Self {
            store: admission.store,
            fs: admission.fs,
            max_frame_bytes: crate::engine::startup::StartupWalReplay::limits(opts).max_frame_bytes,
        }))
    }

    pub(super) fn require_fresh_candidate(&self) -> MidgeResult<()> {
        if !self
            .fs
            .list_dir(&FsPath::new("."))
            .map_err(FsError::into_midge)?
            .is_empty()
        {
            return Err(MidgeError::LeaseHeld(
                "cloud replacement requires a fresh private cache".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn read(&self, timeout: Duration) -> MidgeResult<Option<(Vec<u8>, Revision)>> {
        let deadline = OperationDeadline::from_budget(timeout);
        self.store
            .handoff_message(&deadline)
            .map(|entry| entry.map(|(body, version)| (body, Revision::Cloud(version))))
    }

    pub(super) fn replace(
        &self,
        expected: Option<&Revision>,
        body: &[u8],
        deadline: &OperationDeadline,
    ) -> MidgeResult<bool> {
        let prior = match expected {
            None => None,
            Some(Revision::Cloud(metadata)) => Some(metadata),
            Some(Revision::Local(_)) => {
                return Err(MidgeError::Fenced("foreign cloud handoff revision".into()))
            }
        };
        self.store.replace_handoff_message(prior, body, deadline)
    }

    // Ready already advertises the named successor. The first deployment
    // instead publishes its generation alongside the actual control owner.
    pub(super) fn advertise(
        &self,
        mailbox: &Mailbox,
        opts: &OpenOptions,
        generation: u64,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(String, u64)> {
        let root = self.store.handoff_source(self.max_frame_bytes, deadline)?;
        let holder = format!(
            "midge-handoff-v1/{generation}/{}",
            uuid::Uuid::from_bytes(root.owner)
        );
        let old = mailbox.read(remaining(deadline)?)?;
        if old.as_ref().is_some_and(|record| {
            record.phase == Phase::Ready
                && record.epoch.checked_add(1) == Some(root.epoch)
                && record.candidate == holder
        }) {
            return Ok((holder, root.epoch));
        }
        let serving = Record {
            revision: None,
            version: 1,
            topology: recovery::topology(opts),
            incumbent: holder.clone(),
            epoch: root.epoch,
            candidate: String::new(),
            phase: Phase::Serving,
            reason: None,
            expires_ms: 0,
            point: None,
        };
        if old
            .as_ref()
            .is_some_and(|record| record.epoch >= root.epoch)
            || !mailbox.replace(old.as_ref(), &serving, remaining(deadline)?)?
        {
            return Err(MidgeError::LeaseHeld(
                "cloud handoff generation changed".into(),
            ));
        }
        Ok((holder, root.epoch))
    }

    pub(super) fn incumbent(
        &self,
        mailbox: &Mailbox,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(String, u64)> {
        let root = self.store.handoff_source(self.max_frame_bytes, deadline)?;
        let unsupported =
            || MidgeError::NotSupported("cloud writer does not advertise handoff".into());
        let record = mailbox
            .read(remaining(deadline)?)?
            .ok_or_else(unsupported)?;
        let holder = if record.epoch == root.epoch {
            record.incumbent
        } else if record.phase == Phase::Ready && record.epoch.checked_add(1) == Some(root.epoch) {
            record.candidate
        } else {
            return Err(unsupported());
        };
        if target(&holder)? != root.owner {
            return Err(unsupported());
        }
        Ok((holder, root.epoch))
    }

    pub(super) fn current(&self, deadline: &OperationDeadline) -> MidgeResult<Authority> {
        authority(&self.store.handoff_source(self.max_frame_bytes, deadline)?)
    }

    pub(super) fn verify_base(
        &self,
        record: &Record,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let root = self.store.handoff_source(self.max_frame_bytes, deadline)?;
        if root.epoch != record.epoch || root.owner != target(&record.incumbent)? {
            return Err(MidgeError::LeaseHeld(
                "cloud incumbent changed during preparation".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn assigned(
        &self,
        record: &Record,
        deadline: &OperationDeadline,
    ) -> MidgeResult<bool> {
        let offer = match self.store.pending_handoff_bounded(
            target(&record.candidate)?,
            self.max_frame_bytes,
            deadline,
        ) {
            Ok(offer) => offer,
            Err(MidgeError::Fenced(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        let cut = authority(offer.selected())?;
        if offer.selected().epoch != record.epoch
            || offer.selected().owner != target(&record.incumbent)?
            || !record
                .point
                .as_ref()
                .is_some_and(|point| point.authority == cut)
        {
            return Err(MidgeError::RecoveryFailed(
                "directed cloud handoff cut changed".into(),
            ));
        }
        Ok(true)
    }
}
