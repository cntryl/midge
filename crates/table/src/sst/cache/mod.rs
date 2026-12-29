//! Block cache module for caching SST blocks
//!
//! Provides a sharded LRU/TinyLFU/CLOCK-Pro cache for SST blocks with:
//! - **Sharding**: 16 independent shards to reduce lock contention
//! - **Pluggable policies**: LRU, `TinyLFU`, CLOCK-Pro eviction
//! - **LRU hit sampling**: Each shard records the first resident hit after an
//!   admission and samples about one in eight repeat hits. A later isolated
//!   hit may be missed; admission, capacity, and metadata-block protection
//!   remain synchronous. Direct `LruPolicy` calls update on every access.
//! - **Admission**: Insertion is capacity-gated only; there is no separate
//!   second-access admission gate.
//! - **Metrics**: Hit/miss/eviction tracking per shard
//!
//! Point-read paths populate the block cache synchronously. Range scans look
//! blocks up in the cache; a scan bounded by a small `limit` inserts what it
//! reads like a point read, while an unbounded or large scan inserts only the
//! block it seeks to in each SST ([`CacheFill::Bypass`]), so a reopened scan
//! starts from the cache and a one-pass scan does not evict the point-read
//! working set. `Query::cache_fill` overrides the choice (#944). Index, filter,
//! trie and tombstone blocks are decoded once per reader and never cached here.

mod config;
pub mod key;
pub mod metrics;
pub mod policy;
pub mod shard;
pub mod value;

pub use config::BlockCachePolicy;
pub use config::CachePolicyConfig;

/// Whether a data-block read inserts the block it fetched into the block cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheFill {
    /// Look blocks up, inserting only the scan's seek block in each SST:
    /// unbounded and large scans.
    Bypass,
    /// Insert fetched blocks: point reads and small bounded scans.
    Normal,
}
pub use key::{CacheBlockKind, CacheKey};
#[cfg(any(test, feature = "internal-testing"))]
pub use metrics::CacheMetrics;
#[cfg(any(test, feature = "internal-testing"))]
pub use policy::CachePolicy;
pub use policy::CachePolicyType;
pub use shard::CacheShard;
pub use value::CacheValue;

use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use std::sync::Arc;

/// Sharded block cache
///
/// Divides cache into independent shards to reduce lock contention.
/// Each shard manages its own entries with its own eviction policy.
pub struct BlockCache {
    /// Array of shards shared by cache callers
    shards: Vec<Arc<CacheShard>>,
    /// Number of shards
    num_shards: usize,
    /// Where the next eviction on demand starts, so that all shards give up
    /// memory in turn.
    next_eviction: std::sync::atomic::AtomicUsize,
    /// Eviction policy used for all shards.
    #[cfg(any(test, feature = "internal-testing"))]
    policy_type: CachePolicyType,
}

impl BlockCache {
    /// Create a new block cache
    ///
    /// `capacity_bytes`: Total cache capacity in bytes
    /// `num_shards`: Number of shards (default 16)
    /// `policy_type`: Eviction policy. LRU samples repeat-hit recency inside
    /// the cache; `TinyLFU` and CLOCK-Pro update on every hit.
    #[must_use]
    pub fn new(capacity_bytes: u64, num_shards: usize, policy_type: CachePolicyType) -> Self {
        let requested_shards = num_shards.max(1);
        let num_shards = if capacity_bytes == 0 {
            1
        } else {
            let capacity_limited_shards = usize::try_from(capacity_bytes).unwrap_or(usize::MAX);
            requested_shards.min(capacity_limited_shards.max(1))
        };
        let shard_capacity = capacity_bytes / num_shards as u64;
        let mut shards = Vec::with_capacity(num_shards);

        for _ in 0..num_shards {
            shards.push(CacheShard::new(shard_capacity, policy_type));
        }

        Self {
            shards,
            num_shards,
            next_eviction: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "internal-testing"))]
            policy_type,
        }
    }

    /// Create a new block cache with default settings (16 shards, LRU)
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn new_default(capacity_bytes: u64) -> Self {
        Self::new(capacity_bytes, 16, CachePolicyType::Lru)
    }

    /// Get the shard for a key
    fn get_shard(&self, key: &CacheKey) -> &Arc<CacheShard> {
        if let [only] = self.shards.as_slice() {
            return only;
        }
        let shard_idx = key.shard_index(self.num_shards);
        &self.shards[shard_idx]
    }

    /// Get a cached block. LRU records the first hit after an admission and
    /// samples later hits; all hits are counted in metrics.
    #[must_use]
    pub fn get(&self, key: &CacheKey) -> Option<CacheValue> {
        self.get_shard(key).get(key)
    }

    /// Insert a block into the cache.
    ///
    /// Returns true if inserted and immediately visible in the cache.
    pub fn put(&self, key: CacheKey, value: &Bytes) -> bool {
        self.get_shard(&key).put(key, value)
    }

    pub(crate) fn put_with_metadata(
        &self,
        key: CacheKey,
        value: &Bytes,
        metadata: ResourceReservation,
    ) -> bool {
        self.get_shard(&key)
            .put_with_metadata(key, value, Some(metadata))
    }

    /// Remove a block from the cache
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn remove(&self, key: &CacheKey) -> Option<CacheValue> {
        self.get_shard(key).remove(key)
    }

    /// Remove all cached blocks belonging to one SST.
    #[must_use]
    pub fn remove_sst(&self, sst_id: u64) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.remove_sst(sst_id))
            .sum()
    }

    /// Drop one cached block, taking the shards in turn, to make room for a
    /// read. Returns its charged bytes, or `None` when every shard is empty.
    /// A read that still holds the block keeps its memory charged.
    pub fn evict_one(&self) -> Option<usize> {
        let first = self
            .next_eviction
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        (0..self.num_shards).find_map(|offset| {
            self.shards[first.wrapping_add(offset) % self.num_shards].evict_one()
        })
    }

    /// Clear all entries from all shards
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn clear(&self) {
        for shard in &self.shards {
            shard.clear();
        }
    }

    /// Get aggregated metrics across all shards
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn metrics(&self) -> CacheMetrics {
        let mut total_hits = 0u64;
        let mut total_misses = 0u64;
        let mut total_evictions = 0u64;
        let mut total_memory = 0u64;

        for shard in &self.shards {
            let m = shard.metrics();
            total_hits += m.hit_count();
            total_misses += m.miss_count();
            total_evictions += m.eviction_count();
            total_memory += m.memory_bytes();
        }

        let aggregated = CacheMetrics::new();
        aggregated
            .hits
            .store(total_hits, std::sync::atomic::Ordering::Relaxed);
        aggregated
            .misses
            .store(total_misses, std::sync::atomic::Ordering::Relaxed);
        aggregated
            .evictions
            .store(total_evictions, std::sync::atomic::Ordering::Relaxed);
        aggregated
            .memory_bytes
            .store(total_memory, std::sync::atomic::Ordering::Relaxed);
        aggregated
    }

    /// Get total charged size in bytes.
    ///
    /// Each entry charges its payload plus
    /// [`value::ENTRY_OVERHEAD_BYTES`], so this is the memory the cache
    /// accounts for rather than the sum of the cached payloads.
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        self.shards.iter().map(|s| s.size_bytes()).sum()
    }

    /// Get total number of entries
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.len()).sum()
    }

    /// Check if cache is empty
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.is_empty())
    }

    /// Get number of shards
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn num_shards(&self) -> usize {
        self.num_shards
    }

    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn policy_type(&self) -> CachePolicyType {
        self.policy_type
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        let drop_start = std::time::Instant::now();
        tracing::trace!(
            shards = self.num_shards,
            "BlockCache dropping, cleaning up shards"
        );

        // Explicitly drop shards in sequence to ensure deterministic cleanup.
        self.shards.clear();

        tracing::trace!(
            elapsed_ms = drop_start.elapsed().as_millis(),
            "BlockCache cleanup complete"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_create_with_shards() {
        // Arrange
        let cache = BlockCache::new(1024 * 1024, 16, CachePolicyType::Lru);

        // Act

        // Assert
        assert_eq!(cache.num_shards(), 16);
        assert!(cache.is_empty());
    }

    #[test]
    fn should_use_single_shard_when_zero_shards_requested() {
        // Arrange
        let cache = BlockCache::new(1024, 0, CachePolicyType::Lru);
        let key = CacheKey::for_data(1, 0);
        let value = Bytes::from(&b"data"[..]);

        // Act
        let inserted = cache.put(key, &value);
        let retrieved = cache.get(&key);

        // Assert
        assert!(inserted);
        assert_eq!(cache.num_shards(), 1);
        assert!(retrieved.is_some());
    }

    #[test]
    fn should_not_create_zero_byte_shards_when_capacity_is_less_than_requested_shards() {
        // Arrange

        // Act
        let cache = BlockCache::new(2, 16, CachePolicyType::Lru);

        // Assert
        assert_eq!(cache.num_shards(), 2);
        for shard in &cache.shards {
            assert!(
                shard.capacity_bytes() > 0,
                "shard capacity must not round down to zero"
            );
        }
    }

    #[test]
    fn should_admit_one_entry_when_capacity_covers_exactly_one_charged_entry() {
        // Arrange
        let capacity = CacheValue::charged_bytes(1) as u64;
        let cache = BlockCache::new(capacity, 1, CachePolicyType::Lru);
        let key = CacheKey::for_data(1, 0);
        let value = Bytes::from(vec![7u8; 1]);

        // Act
        let inserted = cache.put(key, &value);

        // Assert
        assert!(inserted);
        assert!(cache.get(&key).is_some());
        assert_eq!(cache.size_bytes(), capacity);
    }

    #[test]
    fn should_enforce_each_shards_capacity_when_admitting_a_large_block() {
        // Arrange
        let total_capacity = 8 * 1024 * 1024;
        let key = CacheKey::for_data(1, 0);
        let value = Bytes::from(vec![7u8; 256 * 1024]);
        let sixteen_shards = BlockCache::new(total_capacity, 16, CachePolicyType::Lru);
        let sixty_four_shards = BlockCache::new(total_capacity, 64, CachePolicyType::Lru);

        // Act
        let admitted_with_sixteen = sixteen_shards.put(key, &value);
        let admitted_with_sixty_four = sixty_four_shards.put(key, &value);

        // Assert
        assert!(admitted_with_sixteen);
        assert!(!admitted_with_sixty_four);
    }

    #[test]
    fn should_retrieve_value_after_first_data_block_put_without_prior_admission() {
        // Arrange
        let cache = BlockCache::new_default(1024 * 1024);
        let key = CacheKey::for_data(1, 0);
        let value = Bytes::from(&b"test_block"[..]);

        // Act
        assert!(cache.put(key, &value));
        let retrieved = cache.get(&key);

        // Assert
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().data.to_vec(), value.to_vec());
    }

    #[test]
    fn should_remove_entry() {
        // Arrange
        let cache = BlockCache::new_default(1024 * 1024);
        let key = CacheKey::for_data(1, 0);

        // Act
        assert!(cache.put(key, &Bytes::from(&b"data"[..])));
        let removed = cache.remove(&key);
        let retrieved = cache.get(&key);

        // Assert
        assert!(removed.is_some());
        assert!(retrieved.is_none());
    }

    #[test]
    fn should_remove_all_blocks_for_sst_from_every_shard() {
        // Arrange
        let cache = BlockCache::new(1024 * 1024, 16, CachePolicyType::Lru);
        let target_data = CacheKey::for_data(42, 0);
        let target_index = CacheKey::for_index(42, 64);
        let other_data = CacheKey::for_data(43, 0);
        let value = Bytes::from(vec![1u8; 128]);
        assert!(cache.put(target_data, &value));
        assert!(cache.put(target_index, &value));
        assert!(cache.put(other_data, &value));

        // Act
        let removed = cache.remove_sst(42);

        // Assert
        assert_eq!(removed, 2);
        assert!(cache.get(&target_data).is_none());
        assert!(cache.get(&target_index).is_none());
        assert!(cache.get(&other_data).is_some());
    }

    #[test]
    fn should_give_up_every_block_when_a_read_evicts_one_at_a_time() {
        for policy in [
            CachePolicyType::Lru,
            CachePolicyType::TinyLfu,
            CachePolicyType::ClockPro,
        ] {
            // Arrange: data blocks in every shard, and one protected block.
            let cache = BlockCache::new(1024 * 1024, 4, policy);
            let value = Bytes::from(vec![1_u8; 1024]);
            for offset in 0..32 {
                assert!(cache.put(CacheKey::for_data(1, offset * 4096), &value));
            }
            assert!(cache.put(CacheKey::for_index(1, 0), &value));
            let held = cache.size_bytes();

            // Act
            let freed: Vec<usize> = std::iter::from_fn(|| cache.evict_one()).collect();

            // Assert: the freed bytes match what the cache had charged.
            assert_eq!(freed.len(), 33, "{policy:?}");
            assert_eq!(freed.iter().sum::<usize>() as u64, held);
            assert_eq!(cache.size_bytes(), 0);
            assert!(cache.is_empty());
        }
    }

    #[test]
    fn should_distribute_across_shards() {
        // Arrange
        let cache = BlockCache::new(1024 * 1024, 16, CachePolicyType::Lru);

        // Act
        for sst_id in 0..100 {
            let key = CacheKey::for_data(sst_id, 0);
            assert!(cache.put(key, &Bytes::from(vec![1u8; 1024])));
        }

        // Assert - entries should be distributed
        let mut non_empty_shards = 0;
        for shard in &cache.shards {
            if !shard.is_empty() {
                non_empty_shards += 1;
            }
        }
        assert!(non_empty_shards > 1); // Should use multiple shards
    }

    #[test]
    fn should_clear_all_entries() {
        // Arrange
        let cache = BlockCache::new_default(1024 * 1024);
        for i in 0..10 {
            let key = CacheKey::for_data(i, 0);
            assert!(cache.put(key, &Bytes::from(vec![1u8; 100])));
        }

        // Act
        cache.clear();

        // Assert
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.size_bytes(), 0);
    }

    #[test]
    fn should_track_metrics() {
        // Arrange
        let cache = BlockCache::new_default(1024 * 1024);
        let key = CacheKey::for_data(1, 0);

        // Act
        assert!(cache.put(key, &Bytes::from(&b"test"[..])));
        let _ = cache.get(&key);
        let _ = cache.get(&key);
        let _ = cache.get(&CacheKey::for_data(999, 999));

        // Assert
        let metrics = cache.metrics();
        assert_eq!(metrics.hit_count(), 2);
        assert_eq!(metrics.miss_count(), 1);
    }

    #[test]
    fn should_respect_capacity_per_shard() {
        // Arrange
        let cache = BlockCache::new(
            CacheValue::charged_bytes(100) as u64,
            1,
            CachePolicyType::Lru,
        );
        let data1 = vec![b'x'; 60];
        let data2 = vec![b'y'; 60];

        // Act
        assert!(cache.put(CacheKey::for_data(1, 0), &Bytes::from(data1)));
        assert!(cache.put(CacheKey::for_data(2, 0), &Bytes::from(data2)));

        // Assert - one should be evicted
        let metrics = cache.metrics();
        assert!(metrics.eviction_count() > 0);
    }

    #[test]
    fn should_support_different_policies() {
        // Arrange

        // Act
        let lru_cache = BlockCache::new(1024, 1, CachePolicyType::Lru);
        let tinylfu_cache = BlockCache::new(1024, 1, CachePolicyType::TinyLfu);
        let clockpro_cache = BlockCache::new(1024, 1, CachePolicyType::ClockPro);

        // Assert - all should be creatable
        assert!(lru_cache.is_empty());
        assert!(tinylfu_cache.is_empty());
        assert!(clockpro_cache.is_empty());
    }

    #[test]
    fn should_enforce_capacity_for_each_cache_policy() {
        // Arrange
        let policies = [
            CachePolicyType::Lru,
            CachePolicyType::TinyLfu,
            CachePolicyType::ClockPro,
        ];

        let capacity = 2 * CacheValue::charged_bytes(32) as u64;
        for policy in policies {
            let cache = BlockCache::new(capacity, 1, policy);

            // Act
            for sst_id in 0..6 {
                let byte = u8::try_from(sst_id).expect("fixture sst id should fit in u8");
                assert!(cache.put(CacheKey::for_data(sst_id, 0), &Bytes::from(vec![byte; 32])));
            }

            // Assert
            let metrics = cache.metrics();
            assert!(
                metrics.memory_bytes() > 0,
                "{policy:?} should admit cache entries"
            );
            assert!(
                metrics.memory_bytes() <= capacity,
                "{policy:?} should evict until within capacity"
            );
            assert!(
                metrics.eviction_count() > 0,
                "{policy:?} should record evictions under pressure"
            );
        }
    }

    #[test]
    fn should_remain_safe_under_concurrent_cache_mutations() {
        // Arrange
        let capacity = 64 * 1024;
        let cache = Arc::new(BlockCache::new(capacity, 16, CachePolicyType::Lru));
        let mut handles = Vec::new();
        let thread_count = 8u64;
        let iterations_per_thread = 250u64;
        let clear_interval = 73u64;
        let missing_remove_interval = 31u64;

        // Act
        for thread_id in 0u64..thread_count {
            let cache = Arc::clone(&cache);
            handles.push(std::thread::spawn(move || {
                for offset in 0u64..iterations_per_thread {
                    let key = CacheKey::for_data(thread_id, offset);
                    let byte = u8::try_from(thread_id).expect("thread id should fit in u8");
                    let size = usize::try_from((offset % 7) + 1).expect("size should fit in usize");
                    let data = Bytes::from(vec![byte; size]);
                    let _ = cache.put(key, &data);
                    let _ = cache.get(&key);

                    if offset.is_multiple_of(2) {
                        let _ =
                            cache.remove(&CacheKey::for_data(thread_id, offset.saturating_sub(1)));
                    }
                    if offset.is_multiple_of(missing_remove_interval) {
                        let missing_key = CacheKey::for_data(9_999, offset);
                        let _ = cache.remove(&missing_key);
                    }
                    if offset.is_multiple_of(clear_interval) {
                        cache.clear();
                    }
                }
            }));
        }
        for handle in handles {
            handle
                .join()
                .expect("cache operation thread should complete");
        }

        // Assert
        assert!(cache.size_bytes() <= capacity);
        assert_eq!(cache.size_bytes(), cache.metrics().memory_bytes());
    }
}
