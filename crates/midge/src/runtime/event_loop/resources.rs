use std::sync::Arc;

use super::super::{RuntimeConfig, RuntimeState};
use crate::runtime::read_resources::ReadResources;

/// SST dependencies assembled before the event loop starts dispatching.
pub(super) struct SstRuntimeResources {
    pub(super) factory: Arc<dyn cntryl_midge_table::sst::SstFactory>,
    pub(super) reads: Option<Arc<ReadResources>>,
}

/// SSTs are read through the database root, or through the cloud read view
/// layered over it.
pub(super) fn assemble_sst_resources(
    state: &RuntimeState,
    memory_mode: bool,
    config: &RuntimeConfig,
) -> SstRuntimeResources {
    let fs = config
        .sst_read_fs
        .clone()
        .unwrap_or_else(|| Arc::clone(&state.fs));
    let fs = if memory_mode {
        fs
    } else {
        fs.with_read_observer(
            Arc::clone(&state.diagnostics) as Arc<dyn cntryl_midge_core::io::traits::ReadObserver>
        )
        .unwrap_or(fs)
    };
    let factory: Arc<dyn cntryl_midge_table::sst::SstFactory> = Arc::new(
        compaction_sst_factory(fs, config.compression_policy.clone())
            .with_write_limiter(state.write_pressure.admission.limiter())
            .with_reader_metadata_limit(
                state
                    .memory
                    .as_ref()
                    .map(crate::runtime::memory::EngineMemory::reader_metadata_limit),
            ),
    );
    let reads = if memory_mode {
        None
    } else {
        let sst_path_prefix = std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR);
        let memory = state.memory.as_ref().map_or_else(
            || {
                cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                    config.block_cache_size,
                )
            },
            |memory| memory.reads.clone(),
        );
        Some(Arc::new(ReadResources::with_budget(
            config
                .sst_read_fs
                .clone()
                .unwrap_or_else(|| Arc::clone(&state.fs)),
            sst_path_prefix,
            &memory,
            state
                .memory
                .as_ref()
                .map(|memory| memory.read_overflow.clone()),
            config.block_cache_policy,
            Arc::clone(&state.diagnostics),
        )))
    };
    SstRuntimeResources { factory, reads }
}

/// The compaction SST factory over `fs`, the database root or the cloud read
/// view layered over it. The factory is rooted at its `sst/` directory, so
/// compaction names inputs, outputs and build scratch relative to it.
pub(super) fn compaction_sst_factory(
    fs: Arc<dyn cntryl_midge_core::io::Fs>,
    compression_policy: cntryl_midge_core::codec::CompressionPolicy,
) -> cntryl_midge_table::sst::FsSstFactoryIo {
    cntryl_midge_table::sst::FsSstFactoryIo::new(
        cntryl_midge_core::io::subdirectory(fs, cntryl_midge_table::sst::fs::SST_DIR),
        crate::config::SST_BLOCK_SIZE,
    )
    .with_compaction_scratch_directory(std::path::PathBuf::from(
        cntryl_midge_table::sst::fs::STAGING_DIR_NAME,
    ))
    .with_compression_policy(compression_policy)
}
