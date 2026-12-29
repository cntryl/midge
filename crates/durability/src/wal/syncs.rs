//! Physical sync calls for the durable record that selects a WAL prefix.
//! A caller timing out cannot cancel a sync that is already in flight.
use cntryl_midge_core::io::staging::StagingSyncEvent;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default)]
pub struct PublicationSyncSnapshot {
    pub file_attempts: u64,
    pub file_completed: u64,
    pub directory_attempts: u64,
    pub directory_completed: u64,
}

#[derive(Default)]
struct Counters {
    file_attempts: AtomicU64,
    file_completed: AtomicU64,
    directory_attempts: AtomicU64,
    directory_completed: AtomicU64,
}

/// A read-only view shared with the runtime while the worker owns the files.
#[derive(Clone, Default)]
pub struct PublicationSyncs(Arc<Counters>);

impl PublicationSyncs {
    pub(crate) fn record(&self, event: StagingSyncEvent) {
        let counter = match event {
            StagingSyncEvent::FileAttempt => &self.0.file_attempts,
            StagingSyncEvent::FileComplete => &self.0.file_completed,
            StagingSyncEvent::DirectoryAttempt => &self.0.directory_attempts,
            StagingSyncEvent::DirectoryComplete => &self.0.directory_completed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn snapshot(&self) -> PublicationSyncSnapshot {
        PublicationSyncSnapshot {
            file_attempts: self.0.file_attempts.load(Ordering::Relaxed),
            file_completed: self.0.file_completed.load(Ordering::Relaxed),
            directory_attempts: self.0.directory_attempts.load(Ordering::Relaxed),
            directory_completed: self.0.directory_completed.load(Ordering::Relaxed),
        }
    }
}
