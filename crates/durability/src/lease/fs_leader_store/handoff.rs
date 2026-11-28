use super::{
    staging, Duration, FsError, FsLeaderStore, FsPath, LeaderRecord, LeaderStore, LeaseError,
    RELEASED_TIMESTAMP,
};
use crate::lease::handoff::{HandoffStore, MailboxEntry, Revision, RECORD_KEY};

impl HandoffStore for FsLeaderStore {
    fn read(&self, timeout: Duration) -> Result<Option<MailboxEntry>, LeaseError> {
        let store = self.scoped_for_timeout(timeout)?;
        let file = match store.fs.open_read(&FsPath::new(RECORD_KEY)) {
            Ok(file) => file,
            Err(FsError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let length = file.len()?;
        if length > 4096 {
            return Err(LeaseError::Indeterminate(
                "writer handoff record exceeds 4 KiB".into(),
            ));
        }
        let body = file.read_at(0, length)?.to_vec();
        Ok(Some(MailboxEntry {
            revision: Revision::Local(body.clone()),
            body,
        }))
    }

    fn replace(
        &self,
        expected: Option<&Revision>,
        next: &[u8],
        timeout: Duration,
    ) -> Result<bool, LeaseError> {
        let store = self.scoped_for_timeout(timeout)?;
        let deadline = store.transition_deadline();
        let _lock = loop {
            match store
                .fs
                .try_lock_exclusive(&FsPath::new(".midge_writer_handoff.v1.lock"))
            {
                Ok(lock) => break lock,
                Err(FsError::AlreadyExists(_)) if !deadline.is_expired() => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => return Err(error.into()),
            }
        };
        if store.read(timeout)?.as_ref().map(|entry| &entry.revision) != expected {
            return Ok(false);
        }
        staging::stage_bytes(
            &store.fs,
            &Self::temp_path(),
            &FsPath::new(RECORD_KEY),
            next,
            LeaseError::Indeterminate,
        )?;
        Ok(true)
    }

    fn assign(
        &self,
        holder: &str,
        epoch: u64,
        successor: &str,
        timeout: Duration,
        submitting: &mut dyn FnMut() -> Result<(), LeaseError>,
    ) -> Result<(), LeaseError> {
        crate::lease::handoff::validate_assignment(holder, successor)?;
        let store = self.scoped_for_timeout(timeout)?;
        let _effects = store.acquire_effect_transition_locks()?;
        let deadline = store.transition_deadline();
        // A delayed predecessor release or an incumbent renewal can still own
        // the leader lock. Wait for its owner to release it under the effect fence.
        let _leader = loop {
            match store.acquire_transition_lock(successor) {
                Ok(lock) => break lock,
                Err(LeaseError::AcquisitionFailed(_)) if !deadline.is_expired() => {
                    std::thread::sleep(deadline.remaining().min(Duration::from_millis(2)));
                }
                Err(error) => return Err(error),
            }
        };
        if !store.read_current()?.is_some_and(|record| {
            record.holder_id == holder
                && record.epoch == epoch
                && record.acquired_at != RELEASED_TIMESTAMP
        }) {
            return Err(LeaseError::AcquisitionFailed(
                "handoff predecessor changed".into(),
            ));
        }
        store.check_operation_scope("directed lease assignment")?;
        store.acquire_inner_with_admission(
            successor,
            epoch,
            |_| Ok(()),
            || {
                store.check_operation_scope("directed lease rename")?;
                submitting()?;
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::handoff::before_filesystem_assignment"
                );
                Ok(())
            },
        )?;
        cntryl_midge_core::failpoints::fail_point!("midge::handoff::after_filesystem_assignment");
        Ok(())
    }

    fn accept(
        &self,
        holder: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<LeaderRecord, LeaseError> {
        let store = self.scoped_for_timeout(timeout)?;
        let deadline = store.transition_deadline();
        loop {
            match store.refresh_timestamp(holder, epoch) {
                Err(LeaseError::AcquisitionFailed(_)) if !deadline.is_expired() => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                result => {
                    result?;
                    break;
                }
            }
        }
        store
            .read_current()?
            .filter(|r| r.holder_id == holder && r.epoch == epoch)
            .ok_or_else(|| LeaseError::AcquisitionFailed("assigned lease changed".into()))
    }
}
