//! Span, attribute and metric names the library emits.
//!
//! The names are a stable, documented contract (see
//! `docs/operations/opentelemetry.md`). Attribute values are ids, levels,
//! enums and sizes only; keys, values, key prefixes, paths with user data,
//! credentials and signed URLs never appear in a span, event or metric.

/// Instrumentation scope name for the library's meter.
pub const SCOPE_NAME: &str = "cntryl-midge";

/// Metric instrument names.
pub mod metric {
    pub const COMMIT_DURATION: &str = "midge.commit.duration";
    pub const READ_DURATION: &str = "midge.read.duration";
    pub const READ_SST_PROBES: &str = "midge.read.sst_probes";
    pub const FLUSH_DURATION: &str = "midge.flush.duration";
    pub const FLUSH_BYTES: &str = "midge.flush.bytes";
    pub const COMPACTION_DURATION: &str = "midge.compaction.duration";
    pub const COMPACTION_BYTES_REWRITTEN: &str = "midge.compaction.bytes_rewritten";
    pub const COMPACTION_FAILURES: &str = "midge.compaction.failures";
    pub const COMPACTION_PENDING_BYTES: &str = "midge.compaction.pending_bytes";
    pub const CACHE_REQUESTS: &str = "midge.cache.requests";
    pub const WRITE_STALLS: &str = "midge.write.stalls";
    pub const WRITE_STALL_DURATION: &str = "midge.write.stall.duration";
    pub const MEMORY_USAGE: &str = "midge.memory.usage";
    pub const MEMORY_LIMIT: &str = "midge.memory.limit";
    pub const WAL_FSYNC_DURATION: &str = "midge.wal.fsync.duration";
    pub const WAL_BYTES: &str = "midge.wal.bytes";
    pub const WAL_BACKPRESSURE_WAITS: &str = "midge.wal.backpressure.waits";
    pub const CLOUD_UPLOAD_DURATION: &str = "midge.cloud.upload.duration";
    pub const CLOUD_PENDING_UPLOADS: &str = "midge.cloud.pending_uploads";
    pub const CLOUD_BYTES: &str = "midge.cloud.bytes";
    pub const TRANSACTION_CONFLICTS: &str = "midge.transaction.conflicts";
}

/// Why writes were stalled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallReason {
    /// Memtable or immutable-memtable limits.
    Memory,
    /// Compaction debt or L0 slot exhaustion.
    Compaction,
    /// Cloud upload backlog.
    Cloud,
    /// No durable capacity left.
    NoSpace,
}

impl StallReason {
    /// Every reason, in a stable order.
    pub const ALL: [Self; 4] = [Self::Memory, Self::Compaction, Self::Cloud, Self::NoSpace];

    /// The `midge.stall.reason` attribute value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Compaction => "compaction",
            Self::Cloud => "cloud",
            Self::NoSpace => "no_space",
        }
    }
}
