//! Refuse publications from metadata that is behind its durable selection.

use super::{MidgeError, MidgeResult, RuntimeState};

impl RuntimeState {
    /// Refuses a publication from memory while memory is known to be behind
    /// disk; see `RecoveryStatus::metadata_behind`.
    pub(crate) fn ensure_metadata_current(&self) -> MidgeResult<()> {
        if self.recovery.metadata_behind {
            return Err(MidgeError::Fenced(
                "a committed publication has no read view; \
                 refusing to publish from stale metadata until a reopen"
                    .into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn fence_metadata_until_reopen(&mut self) {
        self.recovery.metadata_behind = true;
        self.mark_persistence_anomaly();
    }
}
