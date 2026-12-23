//! A failed automatic compaction holds back its own family, independent of the
//! periodic picker and of every other family.
use super::EventLoop;
use crate::runtime::retry_schedule::{RetryClock, RetrySchedule, SystemRetryClock};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::MidgeError;
use std::collections::{hash_map::Entry, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

const INITIAL_CEILING: Duration = Duration::from_secs(1);
const MAX_CEILING: Duration = Duration::from_secs(30);
const MIN_DELAY: Duration = Duration::from_millis(10);
const REPORT_INTERVAL: Duration = Duration::from_secs(30);

struct FamilyRetry {
    wake: RetrySchedule,
    ceiling: Duration,
    failures: u64,
    last_warning: Option<Instant>,
    capacity_reported: bool,
    admitted_through: Option<u64>,
}

pub(super) struct CompactionRetryState {
    families: HashMap<u32, FamilyRetry>,
    clock: Arc<dyn RetryClock>,
    sample: fn(Duration) -> Duration,
}

impl Default for CompactionRetryState {
    fn default() -> Self {
        Self::new(Arc::new(SystemRetryClock), |ceiling| {
            rand::random_range(Duration::ZERO..=ceiling)
        })
    }
}

impl CompactionRetryState {
    pub(super) fn new(clock: Arc<dyn RetryClock>, sample: fn(Duration) -> Duration) -> Self {
        Self {
            families: HashMap::new(),
            clock,
            sample,
        }
    }

    fn defer(&mut self, cf_id: u32, admitted_through: Option<u64>) -> (u64, Duration) {
        let retry = self
            .families
            .entry(cf_id)
            .and_modify(|retry| {
                retry.ceiling = (retry.ceiling * 2).min(MAX_CEILING);
                retry.admitted_through = admitted_through;
            })
            .or_insert_with(|| FamilyRetry {
                wake: RetrySchedule::with_clock(INITIAL_CEILING, Arc::clone(&self.clock)),
                ceiling: INITIAL_CEILING,
                failures: 0,
                last_warning: None,
                capacity_reported: false,
                admitted_through,
            });
        let delay = (self.sample)(retry.ceiling).max(MIN_DELAY);
        retry.wake.defer_for(delay);
        retry.failures = retry.failures.saturating_add(1);
        (retry.failures, delay)
    }

    /// Whether resource pressure on this deferred family is worth a warning
    /// now. It can last long, so its warnings are summarized.
    fn pressure_warning_due(&mut self, cf_id: u32, over_capacity: bool) -> bool {
        let now = self.clock.now();
        let Some(retry) = self.families.get_mut(&cf_id) else {
            return false;
        };
        if over_capacity {
            if retry.capacity_reported {
                return false;
            }
            retry.capacity_reported = true;
        } else if retry
            .last_warning
            .is_some_and(|last| now.duration_since(last) < REPORT_INTERVAL)
        {
            return false;
        }
        retry.last_warning = Some(now);
        true
    }

    pub(super) fn eligible(&self, cf_id: u32) -> bool {
        self.families
            .get(&cf_id)
            .is_none_or(|retry| retry.wake.is_ready())
    }

    pub(super) fn timeout(&self) -> Option<Duration> {
        self.families
            .values()
            .filter_map(|retry| retry.wake.remaining())
            .min()
    }

    pub(super) fn consume_due(&mut self) {
        // A wake prompts a selection pass even if the debt is gone. Keep the
        // ceiling until publication proves that this family can make progress.
        for retry in self.families.values_mut() {
            if retry.wake.is_ready() {
                retry.wake.clear();
            }
        }
    }

    pub(super) fn clear(&mut self, cf_id: u32) {
        self.families.remove(&cf_id);
    }

    pub(super) fn published(&mut self, cf_id: u32, target_level: u32, job_id: u64) {
        // An outstanding sibling may finish after a refusal. Only a job
        // admitted after that refusal can demonstrate recovery.
        let Entry::Occupied(entry) = self.families.entry(cf_id) else {
            return;
        };
        if entry
            .get()
            .admitted_through
            .is_some_and(|last| job_id <= last)
        {
            return;
        }
        let retry = entry.remove();
        tracing::info!(
            cf_id,
            target_level,
            failure_count = retry.failures,
            "automatic compaction recovered after earlier failures"
        );
    }
}

pub(super) fn is_resource_pressure(error: &MidgeError) -> bool {
    matches!(
        error,
        MidgeError::ResourceLimit(_) | MidgeError::WriteStall(_)
    )
}

impl EventLoop {
    /// Let the other families use the turn that a held-back family gave up.
    /// Without this they wait for the timer, or for the retry of that family,
    /// which can then win the turn again.
    pub(super) fn check_families_beside_deferred(&mut self, cf_id: u32) {
        if !self.pipeline.compaction_retries.eligible(cf_id) {
            self.pipeline.background_compaction_schedule.mark_due();
        }
    }

    /// Hold back a family whose automatic compaction failed, whatever the
    /// cause, until its own retry is due. Other families stay eligible.
    ///
    /// Call this before anything can start the next compaction.
    pub(super) fn defer_automatic_compaction(
        &mut self,
        cf_id: u32,
        target_level: u32,
        input_count: usize,
        error: &MidgeError,
    ) {
        // A degraded fence refuses every compaction until a reopen, and a
        // dropped family has none left. Neither has a next attempt to space out.
        if self.authority.compaction_fence.is_degraded() || self.state.get_cf(cf_id).is_none() {
            return;
        }
        let actor = &self.actors.compaction_actor;
        let retries = &mut self.pipeline.compaction_retries;
        let (failure_count, delay) = retries.defer(cf_id, actor.latest_active_job_id());
        if !is_resource_pressure(error) {
            tracing::info!(
                %error,
                cf_id,
                target_level,
                input_count,
                failure_count,
                retry_delay_ms = delay.as_millis(),
                "automatic compaction failed, its column family waits before the next attempt"
            );
            return;
        }
        let over_capacity = ResourceBudget::is_capacity_refusal(error);
        if !retries.pressure_warning_due(cf_id, over_capacity) {
            return;
        }
        let compute = actor.shared_memory_budget();
        let maintenance = self
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .and_then(|storage| storage.maintenance_memory());
        let pool = maintenance.as_ref().unwrap_or(&compute);
        let reason = if over_capacity {
            "automatic compaction request exceeds idle capacity, check memory configuration"
        } else {
            "deferring automatic compaction under resource pressure"
        };
        tracing::warn!(
            %error,
            cf_id,
            target_level,
            input_count,
            failure_count,
            retry_delay_ms = delay.as_millis(),
            maintenance_used_bytes = pool.used(),
            maintenance_limit_bytes = pool.limit(),
            maintenance_peak_bytes = pool.peak(),
            maintenance_owners = ?pool.reservation_owners(),
            compaction_used_bytes = compute.used(),
            cursor_bytes = actor.cursor_memory_usage(),
            active_compactions = actor.active_count(),
            flush_inflight = self.actors.flush_actor.is_inflight(),
            "{reason}"
        );
    }
}
