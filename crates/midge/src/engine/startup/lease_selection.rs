//! Filesystem lease construction for in-memory startup and local handoff.

use crate::config::Storage;
use cntryl_midge_core::io::Fs;
use cntryl_midge_durability::lease::{FileSystemLease, LeaseError, LeaseValidity, PrimaryLease};
use std::sync::Arc;
use std::time::Duration;

pub(in crate::engine) struct CreatedLease {
    pub(crate) lease: Arc<dyn PrimaryLease>,
    pub(crate) validity: Option<Arc<LeaseValidity>>,
}

pub(super) fn configured_lease(
    opts: &crate::OpenOptions,
    root: &Arc<dyn Fs>,
    timeout: Duration,
) -> Result<CreatedLease, LeaseError> {
    let watch = match opts.storage() {
        Storage::InMemory => false,
        Storage::Local { .. } => true,
        Storage::Cloud { .. } | Storage::CloudSimulated { .. } => {
            return Err(LeaseError::Internal(
                "cloud writer authority belongs to the selected control store".into(),
            ));
        }
    };
    let lease = Arc::new(FileSystemLease::with_root_and_timeout(
        Arc::clone(root),
        opts.lease_ttl(),
        opts.lease_clock_skew_tolerance(),
        opts.lease_clock(),
        timeout,
    ));
    Ok(CreatedLease {
        validity: watch.then(|| lease.lease_validity()),
        lease,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_refuse_a_separate_lease_when_cloud_control_owns_the_writer() {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let fs = cntryl_midge_core::io::real::test_root(directory.path());
        let objects = cntryl_midge_storage::simulation::SimulatedObjectStore::versioned(
            cntryl_midge_storage::simulation::Schedule::Eager,
        );
        let opts = crate::OpenOptions::cloud_simulated(directory.path(), "leases", "db")
            .object_store_for_testing(Arc::new(objects.process()))
            .build()
            .unwrap();

        // Act
        let lease = configured_lease(&opts, &fs, opts.storage_io_timeout());

        // Assert
        assert!(matches!(lease, Err(LeaseError::Internal(_))));
        assert_eq!(objects.image().objects.len(), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[test]
    fn should_attach_monotonic_watchdog_validity_to_local_filesystem_lease() {
        // Arrange
        let directory = tempfile::tempdir().expect("create local lease directory");
        let fs = cntryl_midge_core::io::real::test_root(directory.path());
        let opts = crate::OpenOptions::local(directory.path()).build().unwrap();

        // Act
        let created =
            configured_lease(&opts, &fs, opts.storage_io_timeout()).expect("create local lease");

        // Assert
        assert!(created.validity.is_some());
    }
}
