//! Deleted private log files that a later flush can still read.
//!
//! Only an open handle keeps such a file, so the system frees it when the
//! process ends and a crash leaves nothing behind. Spares use free disk space
//! alone: every admission that needs the room closes them.

use super::LocalStorageBudget;
use cntryl_midge_core::{io::File, MidgeError};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Downloading a smaller file costs less than keeping its handle.
const MIN_BYTES: u64 = 64 * 1024;
/// A process has a limited number of handles.
const MAX_FILES: usize = 64;

#[derive(Default)]
pub(super) struct Spares {
    files: BTreeMap<u64, (u64, Arc<dyn File>)>,
    /// A flush already covers the segments up to here.
    covered: u64,
}

impl Spares {
    fn bytes(&self) -> u64 {
        self.files.values().map(|(bytes, _)| bytes).sum()
    }
}

impl LocalStorageBudget {
    /// Keep a segment whose file was just deleted, if there is room.
    pub fn keep_spare(&self, segment: u64, bytes: u64, file: Arc<dyn File>) {
        let free = self.free_bytes();
        let mut spares = self.spares.lock();
        if segment > spares.covered
            && bytes >= MIN_BYTES
            && spares.files.len() < MAX_FILES
            && spares.bytes().saturating_add(bytes) <= free
        {
            spares.files.insert(segment, (bytes, file));
        }
    }

    #[must_use]
    pub fn spare(&self, segment: u64) -> Option<Arc<dyn File>> {
        let spares = self.spares.lock();
        spares.files.get(&segment).map(|(_, file)| file.clone())
    }

    /// No later flush needs the segments up to `covered`.
    pub fn drop_spares(&self, covered: u64) {
        let mut spares = self.spares.lock();
        spares.covered = spares.covered.max(covered);
        let kept = spares.files.split_off(&covered.saturating_add(1));
        let dropped = std::mem::replace(&mut spares.files, kept);
        drop(spares);
        drop(dropped);
    }

    /// Close every spare once admitted files need their space.
    pub(super) fn yield_spares(&self, free: u64) {
        let mut spares = self.spares.lock();
        if spares.bytes() > free {
            let dropped = std::mem::take(&mut spares.files);
            drop(spares);
            drop(dropped);
        }
    }

    /// Close every spare if `error` says that the disk is full. Other files on
    /// the volume can use the room that this budget still counts as free.
    pub fn note_failure(&self, error: &MidgeError) {
        if matches!(error, MidgeError::NoSpace(_)) {
            self.yield_spares(0);
        }
    }

    fn free_bytes(&self) -> u64 {
        let actor = self.budget_actor.lock();
        actor.disk_state().free_bytes(actor.max_local_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge_core::io::{open_persistent_handle, Fs, FsPath, OpenOptions, RealFs};

    fn file() -> Arc<dyn File> {
        let directory = tempfile::tempdir().expect("directory");
        let fs = RealFs::new(directory.path()).expect("filesystem");
        let path = FsPath::new("segment");
        std::fs::write(directory.path().join("segment"), b"segment").expect("segment");
        let file = open_persistent_handle(&fs, &path, OpenOptions::READ_ONLY).expect("handle");
        fs.remove_file(&path).expect("unlink");
        Arc::from(file)
    }

    #[test]
    fn should_read_a_spare_after_its_file_is_deleted() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(1024 * 1024, 0);

        // Act
        disk.keep_spare(3, MIN_BYTES, file());

        // Assert
        let spare = disk.spare(3).expect("spare");
        assert_eq!(spare.read_at(0, 7).expect("read").as_ref(), b"segment");
        assert!(disk.spare(4).is_none());
    }

    #[test]
    fn should_close_spares_when_an_append_needs_their_space() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(4 * MIN_BYTES, 0);
        disk.keep_spare(1, 2 * MIN_BYTES, file());
        disk.keep_spare(2, 3 * MIN_BYTES, file());
        let kept = (disk.spare(1).is_some(), disk.spare(2).is_some());

        // Act
        disk.admit_write_wal(MIN_BYTES, || 0).expect("room");
        let after_small = disk.spare(1).is_some();
        disk.admit_write_wal(2 * MIN_BYTES, || 0).expect("reused");

        // Assert
        assert_eq!(kept, (true, false));
        assert!(after_small);
        assert!(disk.spare(1).is_none());
    }

    #[test]
    fn should_close_spares_when_wal_history_needs_their_space() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(4 * MIN_BYTES, 0);
        disk.configure_wal_control_headroom();
        let headroom = disk.wal_control_headroom();
        disk.keep_spare(1, 4 * MIN_BYTES - headroom, file());
        let kept = disk.spare(1).is_some();

        // Act
        disk.admit_wal_control_bytes(headroom + 1).expect("room");

        // Assert
        assert!(kept);
        assert!(disk.spare(1).is_none());
    }

    #[test]
    fn should_close_spares_when_the_disk_is_full() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(4 * MIN_BYTES, 0);
        disk.keep_spare(1, MIN_BYTES, file());

        // Act
        disk.note_failure(&MidgeError::Busy("another reason".into()));
        let after_other = disk.spare(1).is_some();
        disk.note_failure(&MidgeError::NoSpace("disk full".into()));

        // Assert
        assert!(after_other);
        assert!(disk.spare(1).is_none());
    }

    #[test]
    fn should_close_covered_spares_when_a_flush_retires_their_segments() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(8 * MIN_BYTES, 0);
        for segment in 1..=3 {
            disk.keep_spare(segment, MIN_BYTES, file());
        }

        // Act
        disk.drop_spares(2);
        disk.keep_spare(1, MIN_BYTES, file());

        // Assert
        let kept: Vec<_> = (1..=3).filter(|id| disk.spare(*id).is_some()).collect();
        assert_eq!(kept, [3]);
    }
}
