//! Validate a logical move before its publication.
use super::{CompactionCoordinator, EventLoop, PreparedCompactionOutput};
use cntryl_midge_core::common::{MidgeError, MidgeResult};

impl CompactionCoordinator {
    pub(super) fn validate_move_publication(
        event_loop: &EventLoop,
        inputs: &[String],
        outputs: &[String],
        cf_id: u32,
        target: u32,
    ) -> MidgeResult<(
        u64,
        Vec<PreparedCompactionOutput>,
        Vec<cntryl_midge_durability::metadata::intent::FileMeta>,
    )> {
        let actor = &event_loop.actors.compaction_actor;
        let captured = actor.captured_input_metadata();
        let mut expected: Vec<_> = captured.iter().map(|file| file.name.clone()).collect();
        expected.sort_unstable();
        let mut canonical_inputs = inputs.to_vec();
        canonical_inputs.sort_unstable();
        if expected != canonical_inputs
            || expected != outputs
            || captured.iter().any(|file| file.cf_id != cf_id)
        {
            return Err(MidgeError::Fenced(
                "logical move completion changed its accepted sources".into(),
            ));
        }
        if cntryl_midge_durability::metadata::manifest::validate_move_geometry(
            &event_loop.state.manifest.files,
            captured,
            target,
        )? {
            return Err(MidgeError::Fenced(
                "logical move source was already promoted before publication".into(),
            ));
        }
        let added = captured
            .iter()
            .map(|file| {
                let mut file: cntryl_midge_durability::metadata::intent::FileMeta = file.into();
                file.level = target;
                file
            })
            .collect();
        Ok((
            actor.accepted_output_generation(cf_id, target)?,
            Vec::new(),
            added,
        ))
    }
}
