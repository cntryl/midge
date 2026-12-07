#[cfg(any(target_os = "linux", test))]
use super::memory::{minimum_cgroup_limit, CgroupVersion};
use super::DerivedMemoryPools;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;

const MILLICORES_PER_CPU: u32 = 1_000;
const MERGE_WORKING_SET: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(super) struct CpuBudget(u32);

impl CpuBudget {
    pub(super) fn resolve(allocation: Option<u32>) -> Self {
        let system = system_budget();
        Self(allocation.map_or(system, |value| value.min(system)))
    }

    pub(super) fn millicores(&self) -> u32 {
        self.0
    }

    fn whole_cores(&self) -> usize {
        usize::try_from((self.0 / MILLICORES_PER_CPU).max(1)).unwrap_or(usize::MAX)
    }

    pub(super) fn apply_workers(&self) -> usize {
        self.whole_cores().min(2)
    }

    pub(super) fn provider_workers(&self) -> usize {
        self.whole_cores().div_ceil(2).clamp(1, 4)
    }

    pub(super) fn startup_probes(&self) -> usize {
        // Inventory HEADs wait on I/O and share the provider executor.
        self.provider_workers() * 2
    }

    pub(super) fn maintenance_workers(
        &self,
        pools: &DerivedMemoryPools,
        total: usize,
    ) -> (usize, usize) {
        let lanes = (self.whole_cores() / 2).clamp(1, 64);
        // A build can retain both its frozen generation and output buffers.
        let flush_working_set = pools.memtable_size_limit.saturating_mul(2).max(1);
        let flush = lanes.min((total / 4 / flush_working_set).max(1));
        // Bound concurrent merge buffers by the pool available after foreground and flush reservations.
        let compaction = lanes.min((pools.compaction_memory_pool_size / MERGE_WORKING_SET).max(1));
        (flush, compaction)
    }
}

fn available_parallelism_millicores() -> u32 {
    let count = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    u32::try_from(count)
        .unwrap_or(u32::MAX)
        .saturating_mul(MILLICORES_PER_CPU)
}

#[cfg(not(target_os = "linux"))]
fn system_budget() -> u32 {
    available_parallelism_millicores()
}

#[cfg(target_os = "linux")]
fn system_budget() -> u32 {
    use std::fs::read_to_string;
    let affinity = read_to_string("/proc/thread-self/status")
        .ok()
        .and_then(|status| affinity_millicores(&status));
    let quota = read_to_string("/proc/thread-self/cgroup")
        .ok()
        .and_then(|membership| {
            let mounts = read_to_string("/proc/self/mountinfo").ok()?;
            tighter_cpu_quota(&membership, &mounts, |path| read_to_string(path).ok())
        });
    let affinity = affinity.unwrap_or_else(available_parallelism_millicores);
    quota.map_or(affinity, |quota| affinity.min(quota))
}

#[cfg(any(target_os = "linux", test))]
fn affinity_millicores(status: &str) -> Option<u32> {
    let ranges = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))?;
    let count = ranges.trim().split(',').try_fold(0_u32, |count, range| {
        let (start, end) = range.split_once('-').unwrap_or((range, range));
        let start = start.parse::<u32>().ok()?;
        let end = end.parse::<u32>().ok()?;
        Some(count.saturating_add(end.checked_sub(start)?.saturating_add(1)))
    })?;
    Some(count.saturating_mul(MILLICORES_PER_CPU))
}

#[cfg(any(target_os = "linux", test))]
fn tighter_cpu_quota(
    membership: &str,
    mounts: &str,
    read: impl Fn(&Path) -> Option<String>,
) -> Option<u32> {
    minimum_cgroup_limit(membership, mounts, "cpu", |version, path| {
        let (quota, period) = match version {
            CgroupVersion::V1 => (
                read(&path.join("cpu.cfs_quota_us"))?
                    .trim()
                    .parse::<u64>()
                    .ok()?,
                read(&path.join("cpu.cfs_period_us"))?
                    .trim()
                    .parse::<u64>()
                    .ok()?,
            ),
            CgroupVersion::V2 => {
                let config = read(&path.join("cpu.max"))?;
                let mut fields = config.split_ascii_whitespace();
                (
                    fields.next()?.parse::<u64>().ok()?,
                    fields.next()?.parse::<u64>().ok()?,
                )
            }
        };
        quota
            .saturating_mul(u64::from(MILLICORES_PER_CPU))
            .checked_div(period)
            .map(|limit| limit.max(1))
    })
    .map(|limit| u32::try_from(limit).unwrap_or(u32::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_apply_parent_cpu_quota_when_the_leaf_has_more_capacity() {
        // Arrange
        let membership = "0::/tenant/engine\n";
        let mounts = "22 12 0:20 / /cg rw - cgroup2 cgroup rw\n";

        // Act
        let quota = tighter_cpu_quota(membership, mounts, |path| match path.to_str()? {
            "/cg/tenant/engine/cpu.max" => Some("400000 100000".into()),
            "/cg/tenant/cpu.max" => Some("25000 100000".into()),
            "/cg/cpu.max" => Some("max 100000".into()),
            _ => None,
        });

        // Assert
        assert_eq!(quota, Some(250));
    }

    #[test]
    fn should_resolve_cpu_affinity_when_linux_lists_disjoint_ranges() {
        // Arrange
        let status = "Name:\tmidge\nCpus_allowed_list:\t1-3,8,10-13\n";

        // Act
        let affinity = affinity_millicores(status);

        // Assert
        assert_eq!(affinity, Some(8_000));
    }

    #[test]
    fn should_bound_maintenance_concurrency_when_cpu_or_memory_is_constrained() {
        // Arrange
        let mut pools = DerivedMemoryPools {
            memtable_size_limit: 8 * 1024 * 1024,
            memtable_flush_threshold: 4 * 1024 * 1024,
            block_cache_size: 0,
            transaction_memory_pool_size: 0,
            compaction_memory_pool_size: 128 * 1024 * 1024,
        };

        // Act
        let profiles = [250, 500, 2_000, 4_000, 8_000].map(|cpu| {
            let budget = CpuBudget(cpu);
            (
                budget.maintenance_workers(&pools, 512 * 1024 * 1024),
                budget.apply_workers(),
                budget.provider_workers(),
                budget.startup_probes(),
            )
        });
        pools.compaction_memory_pool_size = 20 * 1024 * 1024;
        let constrained = CpuBudget(8_000).maintenance_workers(&pools, 64 * 1024 * 1024);

        // Assert
        assert_eq!(
            profiles,
            [
                ((1, 1), 1, 1, 2),
                ((1, 1), 1, 1, 2),
                ((1, 1), 2, 1, 2),
                ((2, 2), 2, 2, 4),
                ((4, 4), 2, 4, 8)
            ]
        );
        assert_eq!(constrained, (1, 1));
    }
}
