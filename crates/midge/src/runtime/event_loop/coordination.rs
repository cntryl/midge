use super::RuntimeMsg;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

/// The traced commits held by each WAL segment the catalog has not published.
///
/// Telemetry only: nothing here decides what is uploaded, published or
/// retired. A segment's list is shared with its queued upload, and kept until
/// publication so an upload requeued before then links to the same commits. A
/// fenced writer still publishes the segments it sealed, so a fence releases
/// nothing. The bounds are `CommitLinks`'s.
#[derive(Default)]
pub(super) struct SegmentCommitLinks {
    retained: cntryl_midge_core::telemetry::RetainedLinks,
    segments: BTreeMap<u64, Arc<cntryl_midge_core::telemetry::CommitLinks>>,
}

impl SegmentCommitLinks {
    pub(super) fn get(
        &self,
        segment_id: u64,
    ) -> Option<Arc<cntryl_midge_core::telemetry::CommitLinks>> {
        self.segments.get(&segment_id).cloned()
    }

    pub(super) fn record(
        &mut self,
        segment_id: u64,
        caller: cntryl_midge_core::telemetry::CallerSpan,
    ) {
        let links = self.segments.entry(segment_id).or_insert_with(|| {
            Arc::new(cntryl_midge_core::telemetry::CommitLinks::new(
                &self.retained,
            ))
        });
        // Only a sealed segment's list is shared, and it takes no commits.
        if let Some(links) = Arc::get_mut(links) {
            links.add(caller);
        }
    }

    pub(super) fn release_through(&mut self, segment_id: u64) {
        self.segments = self.segments.split_off(&segment_id.saturating_add(1));
    }
}

/// Identity of the runtime operation that currently owns manifest publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ManifestPublicationOwner {
    Flush {
        flush_id: u64,
    },
    Compaction {
        request_id: u64,
        output_generation: u64,
    },
}

/// A completion may retain its original local turn or acquire a new one
/// after detached I/O. It must never take a different publication's turn.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PublicationTurn {
    Acquired,
    AlreadyOwned,
    Deferred,
}

/// Serializes manifest-authority changes and retains deferred messages in FIFO order.
#[derive(Default)]
pub(crate) struct ManifestPublicationGate {
    deferred_messages: VecDeque<RuntimeMsg>,
    owner: Option<ManifestPublicationOwner>,
}

impl ManifestPublicationGate {
    pub(super) fn is_active(&self) -> bool {
        self.owner.is_some()
    }

    pub(super) fn owned_by_compaction(&self) -> bool {
        matches!(
            self.owner,
            Some(ManifestPublicationOwner::Compaction { .. })
        )
    }

    pub(super) fn is_owned_by(&self, owner: &ManifestPublicationOwner) -> bool {
        self.owner.as_ref() == Some(owner)
    }

    pub(super) fn try_acquire(&mut self, owner: ManifestPublicationOwner) -> bool {
        if self.owner.is_some() {
            return false;
        }
        self.owner = Some(owner);
        true
    }

    pub(super) fn resume(&mut self, owner: &ManifestPublicationOwner) -> PublicationTurn {
        if self.is_owned_by(owner) {
            PublicationTurn::AlreadyOwned
        } else if self.try_acquire(owner.clone()) {
            PublicationTurn::Acquired
        } else {
            PublicationTurn::Deferred
        }
    }

    /// Release only the current owner's token. A stale completion cannot
    /// reopen the gate while another publication is in flight.
    pub(super) fn release(&mut self, owner: &ManifestPublicationOwner) -> bool {
        if self.owner.as_ref() != Some(owner) {
            return false;
        }
        self.owner = None;
        true
    }

    pub(super) fn defer(&mut self, message: RuntimeMsg) {
        self.deferred_messages.push_back(message);
    }

    pub(super) fn deferred_messages_is_empty(&self) -> bool {
        self.deferred_messages.is_empty()
    }

    #[cfg(test)]
    pub(super) fn deferred_messages_len(&self) -> usize {
        self.deferred_messages.len()
    }

    pub(super) fn take_deferred(&mut self) -> Vec<RuntimeMsg> {
        self.deferred_messages.drain(..).collect()
    }

    #[cfg(test)]
    pub(super) fn deferred_request_ids(&self) -> Vec<Option<u64>> {
        self.deferred_messages
            .iter()
            .map(RuntimeMsg::request_id)
            .collect()
    }

    /// Index of the next deferred message that may run. A drop waits until
    /// its column family's flush and compaction pipeline drains, but the
    /// messages that drain it (`CompactionComplete` in particular) must not
    /// queue behind it, or neither ever runs. Column-family DDL still keeps
    /// FIFO order so a create never overtakes a pending drop.
    pub(super) fn next_restorable_index(
        &self,
        pipeline_active: impl Fn(cntryl_midge_core::types::ColumnFamilyId) -> bool,
    ) -> Option<usize> {
        let mut ddl_blocked = false;
        for (index, message) in self.deferred_messages.iter().enumerate() {
            match message {
                RuntimeMsg::ManifestDropColumnFamily { cf_id, .. } => {
                    if !ddl_blocked && !pipeline_active(*cf_id) {
                        return Some(index);
                    }
                    ddl_blocked = true;
                }
                RuntimeMsg::ManifestCreateColumnFamily { .. } => {
                    if !ddl_blocked {
                        return Some(index);
                    }
                }
                _ => return Some(index),
            }
        }
        None
    }

    /// End the gate and take the deferred message at `index` to run next.
    pub(super) fn finish_at(&mut self, index: usize) -> Option<RuntimeMsg> {
        debug_assert!(
            self.owner.is_none(),
            "publication owner must release the gate"
        );
        self.deferred_messages.remove(index)
    }
}

/// Owns the runtime-wide online-verification barrier and its deferred messages.
#[derive(Default)]
pub(crate) struct VerificationBarrier {
    pub(super) token: Option<u64>,
    pub(super) deferred_messages: VecDeque<RuntimeMsg>,
}

impl VerificationBarrier {
    pub(super) fn is_active(&self) -> bool {
        self.token.is_some()
    }

    pub(super) fn activate(&mut self, token: u64) -> bool {
        if self.token.is_some() {
            return false;
        }
        self.token = Some(token);
        true
    }

    pub(super) fn release(&mut self, token: u64) -> Option<RuntimeMsg> {
        if self.token != Some(token) {
            return None;
        }
        self.token = None;
        self.deferred_messages.pop_front()
    }
}

/// Owns both indexes for requests waiting on per-column-family write pressure.
#[derive(Default)]
pub(crate) struct WriteStallWaiters {
    by_request: HashMap<u64, cntryl_midge_core::types::ColumnFamilyId>,
    by_column_family: HashMap<cntryl_midge_core::types::ColumnFamilyId, VecDeque<u64>>,
}

impl WriteStallWaiters {
    pub(super) fn register(
        &mut self,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) {
        if let Some(previous_cf) = self.by_request.insert(request_id, cf_id) {
            self.remove_from_queue(previous_cf, request_id);
        }
        self.by_column_family
            .entry(cf_id)
            .or_default()
            .push_back(request_id);
    }

    pub(super) fn cancel(&mut self, request_id: u64) -> bool {
        let Some(cf_id) = self.by_request.remove(&request_id) else {
            return false;
        };
        self.remove_from_queue(cf_id, request_id);
        true
    }

    pub(super) fn column_families(&self) -> Vec<cntryl_midge_core::types::ColumnFamilyId> {
        self.by_column_family.keys().copied().collect()
    }

    pub(super) fn take_column_family(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Vec<u64> {
        self.by_column_family
            .remove(&cf_id)
            .into_iter()
            .flatten()
            .filter(|request_id| self.by_request.remove(request_id).is_some())
            .collect()
    }

    pub(super) fn drain(&mut self) -> Vec<u64> {
        self.by_column_family.clear();
        self.by_request
            .drain()
            .map(|(request_id, _)| request_id)
            .collect()
    }

    fn remove_from_queue(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        request_id: u64,
    ) {
        let remove_queue = if let Some(queue) = self.by_column_family.get_mut(&cf_id) {
            queue.retain(|queued| *queued != request_id);
            queue.is_empty()
        } else {
            false
        };
        if remove_queue {
            self.by_column_family.remove(&cf_id);
        }
    }

    #[cfg(test)]
    pub(super) fn contains(&self, request_id: u64) -> bool {
        self.by_request.contains_key(&request_id)
    }

    #[cfg(test)]
    pub(super) fn column_family_for(
        &self,
        request_id: u64,
    ) -> Option<cntryl_midge_core::types::ColumnFamilyId> {
        self.by_request.get(&request_id).copied()
    }

    #[cfg(test)]
    pub(super) fn column_family_queue(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Option<&VecDeque<u64>> {
        self.by_column_family.get(&cf_id)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.by_request.is_empty() && self.by_column_family.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{ManifestPublicationGate, VerificationBarrier, WriteStallWaiters};
    use crate::runtime::RuntimeMsg;

    fn shutdown_message(request_id: u64) -> RuntimeMsg {
        RuntimeMsg::ShutdownWithResponse { request_id }
    }

    #[test]
    fn should_release_manifest_publication_messages_in_fifo_order_when_finished() {
        // Arrange
        let mut gate = ManifestPublicationGate::default();
        let owner = super::ManifestPublicationOwner::Flush { flush_id: 9 };
        assert!(gate.try_acquire(owner.clone()));
        gate.defer(shutdown_message(7));
        gate.defer(shutdown_message(8));

        // Act
        assert!(gate.release(&owner));
        let released = gate.finish_at(0);

        // Assert
        assert!(!gate.is_active());
        assert!(matches!(
            released,
            Some(RuntimeMsg::ShutdownWithResponse { request_id: 7 })
        ));
        assert_eq!(gate.deferred_messages_len(), 1);
    }

    #[test]
    fn should_keep_publication_gate_closed_when_non_owner_releases() {
        // Arrange
        let mut gate = ManifestPublicationGate::default();
        let owner = super::ManifestPublicationOwner::Flush { flush_id: 9 };
        let other_owner = super::ManifestPublicationOwner::Flush { flush_id: 7 };
        assert!(gate.try_acquire(owner));

        // Act
        let released = gate.release(&other_owner);

        // Assert
        assert!(!released);
        assert!(gate.is_active());
    }

    #[test]
    fn should_release_verification_messages_only_for_matching_token() {
        // Arrange
        let mut barrier = VerificationBarrier::default();
        assert!(barrier.activate(11));
        barrier.deferred_messages.push_back(shutdown_message(9));

        // Act
        let wrong = barrier.release(12);
        let released = barrier.release(11);

        // Assert
        assert!(wrong.is_none());
        assert!(matches!(
            released,
            Some(RuntimeMsg::ShutdownWithResponse { request_id: 9 })
        ));
        assert!(barrier.token.is_none());
    }

    #[test]
    fn should_remove_write_stall_request_from_both_indexes_when_cancelled() {
        // Arrange
        let mut waiters = WriteStallWaiters::default();
        waiters.register(7, 3);

        // Act
        let removed = waiters.cancel(7);

        // Assert
        assert!(removed);
        assert!(waiters.is_empty());
    }
}
