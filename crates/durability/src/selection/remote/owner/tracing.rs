//! Telemetry of one WAL upload attempt. Nothing here decides its outcome.

use super::{Body, CounterSink, MidgeResult, ResourceBudget, StagedCacheWal};
use cntryl_midge_core::telemetry::{metrics::Metrics, spans::number};
use std::time::Instant;

impl Body {
    /// Stage the segment inside an upload span linked to its commits. The span
    /// ends here, before the owner can acknowledge those commits.
    pub(super) fn stage(
        &self,
        memory: &ResourceBudget,
        counters: &CounterSink,
    ) -> MidgeResult<StagedCacheWal> {
        let span = self.span();
        counters.record(Metrics::record_cloud_async_wal_upload_started);
        let started = Instant::now();
        let result = span.in_scope(|| self.upload.stage(memory, &self.deadline));
        if result.is_ok() {
            let elapsed = started.elapsed();
            let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
            counters.record(|metrics| {
                metrics.record_cloud_async_wal_upload_completed(micros);
                metrics.record_cloud_wal_upload_latency(elapsed);
            });
        } else {
            span.record("otel.status_code", "ERROR");
            span.record("error.type", "upload_failed");
            counters.record(Metrics::record_cloud_async_wal_upload_failed);
        }
        result
    }

    fn span(&self) -> tracing::Span {
        let create = || {
            tracing::info_span!(
                parent: None,
                "midge.cloud.upload",
                midge.cloud.object_kind = "wal",
                midge.cloud.bytes = number(self.upload.bytes()),
                midge.cloud.commits = tracing::field::Empty,
                error.type = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
            )
        };
        match &self.commits {
            Some(commits) => commits.linked_span(create),
            None => create(),
        }
    }
}
