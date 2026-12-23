//! Intents for logical moves never confer physical deletion authority.
use super::RuntimeState;
use crate::runtime::{IntentLogEntry, PublicationPhase};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::metadata::FileMeta;

impl RuntimeState {
    pub(crate) fn record_sst_move_intent(
        &mut self,
        captured: Vec<FileMeta>,
        target_level: u32,
    ) -> MidgeResult<()> {
        cntryl_midge_durability::metadata::manifest::validate_sst_move(
            &self.manifest.files,
            &captured,
            target_level,
        )?;
        let mut intents = self.intent_log.clone();
        intents.push(IntentLogEntry::MoveSstsPublish {
            phase: PublicationPhase::OutputDurable,
            captured,
            target_level,
        });
        self.persist_intent_entries(&intents)?;
        self.intent_log = intents;
        Ok(())
    }

    /// Whether the captured files belong to one column family that is gone.
    /// Such a move has nothing left to publish: the drop owns the family's
    /// files and removes them from the manifest. A move never owns a file, so
    /// forgetting it cannot orphan one or bring one back.
    pub(in crate::runtime::state) fn sst_move_lost_its_family(
        &self,
        captured: &[FileMeta],
    ) -> bool {
        captured.first().is_some_and(|first| {
            self.get_cf(first.cf_id).is_none()
                && captured.iter().all(|file| file.cf_id == first.cf_id)
        })
    }

    /// Forget the unfinished moves of families that are gone.
    pub(crate) fn clear_sst_moves_of_dropped_families(&mut self) -> MidgeResult<()> {
        let mut intents = self.intent_log.clone();
        intents.retain(|intent| {
            !matches!(intent, IntentLogEntry::MoveSstsPublish { captured, .. }
                if self.sst_move_lost_its_family(captured))
        });
        if intents.len() != self.intent_log.len() {
            self.persist_intent_entries(&intents)?;
            self.intent_log = intents;
        }
        Ok(())
    }

    pub(crate) fn update_sst_move_intent(
        &mut self,
        captured: &[FileMeta],
        target: u32,
        phase: Option<PublicationPhase>,
    ) -> MidgeResult<()> {
        let mut intents = self.intent_log.clone();
        let mut matched = false;
        intents.retain_mut(|intent| {
            let IntentLogEntry::MoveSstsPublish {
                phase: current,
                captured: old,
                target_level,
            } = intent
            else {
                return true;
            };
            if *target_level != target
                || old.len() != captured.len()
                || !old.iter().zip(captured).all(|(left, right)| {
                    left.same_identity(right)
                        && left.sst_seq == right.sst_seq
                        && left.sublevel == right.sublevel
                })
            {
                return true;
            }
            matched = true;
            if let Some(phase) = phase {
                *current = phase;
                true
            } else {
                false
            }
        });
        if !matched {
            return Err(MidgeError::Fenced(
                "logical move intent ownership changed".into(),
            ));
        }
        self.persist_intent_entries(&intents)?;
        self.intent_log = intents;
        Ok(())
    }
}
