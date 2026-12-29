//! Read path — point reads and range scans
//!
//! Contains memtable → immutable memtable → SST lookup logic for both
//! point reads and range scans, plus durability-aware message handlers.

use super::EventLoop;

#[cfg(test)]
use super::super::durability::{DurabilityWaiter, TestDurabilityWaiter};
#[cfg(test)]
use super::super::RuntimeResponse;

impl EventLoop {
    /// Create an immutable read snapshot for a column family
    pub(super) fn create_read_snapshot(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Option<super::super::ReadSnapshot> {
        let cf_state = self.state.column_families.get(&cf_id)?;

        let sst_view = self.state.manifest.read_view_for(cf_id);

        let sst_path_prefix = std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR);
        let snapshot = super::super::ReadSnapshot::new_with_view_resources(
            cf_id,
            cf_state.memtable.clone(),
            cf_state.immutable_memtables.clone(),
            sst_view,
            std::sync::Arc::clone(&self.state.fs),
            sst_path_prefix,
            self.state.is_memory_mode(),
            self.state.observed_time_millis(),
            self.authority.read_resources.clone(),
        );
        Some(snapshot)
    }

    /// Check if a sequence number is durable at the requested level.
    /// Special case: `u64::MAX` (latest available) always returns true and bypasses durability checks.
    #[inline]
    #[cfg(test)]
    pub(super) fn is_sequence_durable(
        &self,
        sequence: u64,
        requested_durability: cntryl_midge_core::types::ReadDurability,
    ) -> bool {
        crate::runtime::durability::DurabilityCoordinator::is_durable(
            sequence,
            requested_durability,
            self.state.wal.frontiers.local_durable(),
        )
    }

    /// Handle a Read message: check durability frontier or queue for later.
    /// NOTE: This is a fallback path - transactions now execute reads directly against their stored `ReadSnapshot`.
    #[cfg(test)]
    pub(super) fn handle_msg_read(
        &self,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: Vec<u8>,
        sequence: u64,
        requested_durability: cntryl_midge_core::types::ReadDurability,
    ) {
        let visible_up_to = sequence;

        if visible_up_to <= self.state.sequence
            || self.is_sequence_durable(sequence, requested_durability)
        {
            // Execute read synchronously (fallback path - transactions normally execute directly)
            let value = self.handle_read(cf_id, &key, sequence);
            self.respond(request_id, RuntimeResponse::ReadValue { request_id, value });
        } else {
            self.pipeline
                .durability
                .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::Read {
                    request_id,
                    cf_id,
                    key,
                    sequence,
                }));
        }
    }

    /// Handle a `RangeScan` message: check durability frontier or queue for later.
    /// NOTE: This is a fallback path - transactions now execute scans directly against their stored `ReadSnapshot`.
    #[cfg(test)]
    pub(super) fn handle_msg_range_scan(
        &self,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start: Vec<u8>,
        end: Vec<u8>,
        sequence: u64,
        requested_durability: cntryl_midge_core::types::ReadDurability,
    ) {
        let visible_up_to = sequence;

        if visible_up_to <= self.state.sequence
            || self.is_sequence_durable(sequence, requested_durability)
        {
            // Execute scan synchronously (fallback path - transactions normally execute directly)
            let results = self.handle_range_scan(cf_id, &start, &end, sequence);
            self.respond(
                request_id,
                RuntimeResponse::RangeScanResults {
                    request_id,
                    results,
                },
            );
        } else {
            self.pipeline
                .durability
                .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::RangeScan {
                    request_id,
                    cf_id,
                    start,
                    end,
                    sequence,
                }));
        }
    }

    /// Local read path: memtable → immutable memtables → SST
    #[cfg(test)]
    pub(super) fn handle_read(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: &[u8],
        seq: u64,
    ) -> Option<Vec<u8>> {
        self.create_read_snapshot(cf_id)
            .and_then(|snapshot| snapshot.get(key, seq).ok().flatten())
    }

    /// Range scan: iterate keys in [start, end) from memtables and SSTs
    #[cfg(test)]
    pub(super) fn handle_range_scan(
        &self,
        cf_id: u32,
        start: &[u8],
        end: &[u8],
        snapshot_seq: u64,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.create_read_snapshot(cf_id)
            .and_then(|snapshot| snapshot.range_scan(start, end, snapshot_seq).ok())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{
        create_test_event_loop, create_test_local_event_loop, publish_test_table,
    };
    use super::super::EventLoop;
    use crate::runtime::{state::RuntimeState, ResponseRouter};
    use cntryl_midge_core::types::EntryType;
    use cntryl_midge_table::sst::traits::SstFactory;
    use std::sync::Arc;

    #[test]
    fn should_handle_read_return_value_written_to_memtable() {
        // Arrange
        let mut event_loop = create_test_event_loop().expect("Should create event loop");
        event_loop
            .state
            .get_cf_mut(0)
            .expect("default cf")
            .memtable
            .put_with_seq(b"k1".to_vec(), b"v1".to_vec(), 5, None)
            .expect("seed memtable");

        // Act
        let found = event_loop.handle_read(0, b"k1", 5);
        let missing = event_loop.handle_read(0, b"absent", 5);

        // Assert
        assert_eq!(found, Some(b"v1".to_vec()));
        assert_eq!(missing, None);
    }

    #[test]
    fn should_handle_range_scan_return_keys_written_to_memtable() {
        // Arrange
        let mut event_loop = create_test_event_loop().expect("Should create event loop");
        {
            let cf = event_loop.state.get_cf_mut(0).expect("default cf");
            cf.memtable
                .put_with_seq(b"a".to_vec(), b"va".to_vec(), 1, None)
                .expect("seed a");
            cf.memtable
                .put_with_seq(b"b".to_vec(), b"vb".to_vec(), 2, None)
                .expect("seed b");
            cf.memtable
                .put_with_seq(b"z".to_vec(), b"vz".to_vec(), 3, None)
                .expect("seed z outside range");
        }

        // Act
        let results = event_loop.handle_range_scan(0, b"a", b"c", 3);

        // Assert
        assert_eq!(
            results,
            vec![
                (b"a".to_vec(), b"va".to_vec()),
                (b"b".to_vec(), b"vb".to_vec())
            ]
        );
    }

    #[test]
    fn should_range_scan_include_keys_from_ssts() -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        let mut el = create_test_local_event_loop()?;
        publish_test_table(&mut el, 0, 0, &[(b"a", b"va"), (b"c", b"vc")]);

        // Act
        let results = el.handle_range_scan(0, b"a", b"b", u64::MAX);

        // Assert
        assert_eq!(results, vec![(b"a".to_vec(), b"va".to_vec())]);

        Ok(())
    }
}
