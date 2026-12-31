//! Runtime assessment of files that are present but not authoritative.

use cntryl_midge_core::types::EngineHealth;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StorageResidueAssessment {
    pub(crate) orphan_ssts: Vec<String>,
    pub(crate) unaccounted_ssts: usize,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct HealthInputs {
    pub(crate) write_stalled: bool,
    pub(crate) persistence_anomaly_detected: bool,
    pub(crate) orphan_ssts: usize,
}

pub(crate) fn classify_engine_health(inputs: HealthInputs) -> EngineHealth {
    if inputs.write_stalled {
        EngineHealth::WriteStalled
    } else if inputs.persistence_anomaly_detected || inputs.orphan_ssts > 0 {
        EngineHealth::Degraded
    } else {
        EngineHealth::Healthy
    }
}
