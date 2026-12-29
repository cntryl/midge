//! Physical cloud stores for one selected database.
use super::{Arc, Clock, CloudStorage, ControlStore, Duration, Identity, MidgeResult};

/// Cloned handles identify roles that share one physical prefix.
#[derive(Clone)]
pub struct RemoteStores {
    pub(super) control: Arc<CloudStorage>,
    pub(super) wal: Arc<CloudStorage>,
    pub(super) sst: Arc<CloudStorage>,
}

impl RemoteStores {
    #[must_use]
    pub fn new(control: Arc<CloudStorage>, wal: Arc<CloudStorage>, sst: Arc<CloudStorage>) -> Self {
        Self { control, wal, sst }
    }
}

impl ControlStore {
    /// # Errors
    /// Rejects empty identities and unusable lease intervals.
    pub fn with_stores(
        stores: RemoteStores,
        database: Identity,
        clock: Arc<dyn Clock>,
        ttl: Duration,
        skew: Duration,
    ) -> MidgeResult<Self> {
        Self::new(stores.control, database, clock, ttl, skew)
    }
}
