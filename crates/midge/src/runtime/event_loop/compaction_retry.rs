//! Admission pressure belongs to a family, independent of the periodic picker.
use crate::runtime::retry_schedule::{RetryClock, RetrySchedule, SystemRetryClock};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const INITIAL_CEILING: Duration = Duration::from_secs(1);
const MAX_CEILING: Duration = Duration::from_secs(30);
const MIN_DELAY: Duration = Duration::from_millis(10);

struct FamilyRetry {
    wake: RetrySchedule,
    ceiling: Duration,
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

    pub(super) fn defer(&mut self, cf_id: u32) {
        let retry = self
            .families
            .entry(cf_id)
            .and_modify(|retry| retry.ceiling = (retry.ceiling * 2).min(MAX_CEILING))
            .or_insert_with(|| FamilyRetry {
                wake: RetrySchedule::with_clock(INITIAL_CEILING, Arc::clone(&self.clock)),
                ceiling: INITIAL_CEILING,
            });
        retry
            .wake
            .defer_for((self.sample)(retry.ceiling).max(MIN_DELAY));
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
}
