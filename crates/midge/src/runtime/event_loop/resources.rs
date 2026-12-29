//! SST read dependencies assembled before the event loop starts dispatching.
use std::sync::Arc;

use super::super::{RuntimeConfig, RuntimeState};
use crate::runtime::read_resources::ReadResources;
use cntryl_midge_core::common::resource_budget::ResourceBudget;

/// SSTs are read through the database root. Memory mode has none.
pub(super) fn assemble_read_resources(
    state: &RuntimeState,
    config: &RuntimeConfig,
) -> Option<Arc<ReadResources>> {
    if state.is_memory_mode() {
        return None;
    }
    let memory = state.memory.as_ref();
    let reads = memory.map_or_else(
        || ResourceBudget::new(config.block_cache_size),
        |memory| memory.reads.clone(),
    );
    Some(Arc::new(ReadResources::with_budget(
        Arc::clone(&state.fs),
        std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
        &reads,
        memory.map(|memory| memory.read_overflow.clone()),
        config.block_cache_policy,
        Arc::clone(&state.diagnostics),
    )))
}
