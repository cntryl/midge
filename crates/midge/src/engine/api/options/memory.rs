#[cfg(target_os = "linux")]
use std::fs;
#[cfg(any(target_os = "linux", test))]
use std::path::{Component, Path, PathBuf};

pub fn auto_memory_budget_bytes() -> Option<usize> {
    let host = host_total_memory_bytes();
    let cgroup = cgroup_memory_limit_bytes();
    let (limit, source) = match (host, cgroup) {
        (Some(host), Some(cgroup)) if host < cgroup => (host, "host"),
        (_, Some(cgroup)) => (cgroup, "cgroup"),
        (Some(host), None) => (host, "host"),
        (None, None) => return None,
    };
    let budget = budget_from_limit_bytes(limit);
    tracing::debug!(
        ?host,
        ?cgroup,
        limit,
        source,
        budget,
        "resolved automatic memory budget"
    );
    Some(budget)
}

fn budget_from_limit_bytes(limit: u64) -> usize {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut budget = limit / 2;
    let min_budget: usize = 64 * 1024 * 1024;
    if limit >= min_budget.saturating_mul(2) {
        budget = budget.max(min_budget);
    } else {
        budget = budget.max(1024 * 1024);
    }
    budget.min(limit).max(1)
}

fn host_total_memory_bytes() -> Option<u64> {
    let mut system = sysinfo::System::new().ok()?;
    system.refresh_memory();
    let total_bytes = system.total_memory();
    if total_bytes == 0 {
        return None;
    }
    Some(total_bytes)
}

#[cfg(target_os = "linux")]
fn cgroup_memory_limit_bytes() -> Option<u64> {
    let membership = fs::read_to_string("/proc/self/cgroup").ok()?;
    let mounts = fs::read_to_string("/proc/self/mountinfo").ok()?;
    detect_cgroup_limit(&membership, &mounts, |path| fs::read_to_string(path).ok())
}

#[cfg(not(target_os = "linux"))]
fn cgroup_memory_limit_bytes() -> Option<u64> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn detect_cgroup_limit(
    membership: &str,
    mounts: &str,
    read: impl Fn(&Path) -> Option<String>,
) -> Option<u64> {
    minimum_cgroup_limit(membership, mounts, "memory", |version, path| {
        let filename = match version {
            CgroupVersion::V1 => "memory.limit_in_bytes",
            CgroupVersion::V2 => "memory.max",
        };
        let limit = read(&path.join(filename))?.trim().parse::<u64>().ok()?;
        // Cgroup v1 represents unlimited as LONG_MAX rounded down to a page boundary.
        (version == CgroupVersion::V2 || limit < 0x7fff_ffff_ffff_0000).then_some(limit)
    })
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CgroupVersion {
    V1,
    V2,
}

#[cfg(any(target_os = "linux", test))]
pub(super) fn minimum_cgroup_limit(
    membership: &str,
    mounts: &str,
    controller: &str,
    read_limit: impl Fn(CgroupVersion, &Path) -> Option<u64>,
) -> Option<u64> {
    let (v1, v2) = cgroup_membership(membership, controller);
    mounts
        .lines()
        .filter_map(|line| {
            let (prefix, filesystem) = line.split_once(" - ")?;
            let mut filesystem = filesystem.split_ascii_whitespace();
            let (member, version) = match filesystem.next()? {
                "cgroup2" => (v2?, CgroupVersion::V2),
                "cgroup" if has_controller(filesystem.nth(1)?, controller) => {
                    (v1?, CgroupVersion::V1)
                }
                _ => return None,
            };
            let mut fields = prefix.split_ascii_whitespace().skip(3);
            let root = mount_path(fields.next()?);
            let mount = mount_path(fields.next()?);
            let relative = member
                .strip_prefix(&root)
                .ok()
                .or_else(|| (member == Path::new("/")).then(|| Path::new("")))?;
            // A mount exposes its own root and the process's descendants.
            // Never probe a filesystem parent or follow a relative escape.
            if !mount.is_absolute()
                || !relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
            {
                return None;
            }
            relative
                .ancestors()
                .filter_map(|ancestor| read_limit(version, &mount.join(ancestor)))
                .min()
        })
        .min()
}

#[cfg(any(target_os = "linux", test))]
fn cgroup_membership<'a>(
    membership: &'a str,
    controller: &str,
) -> (Option<&'a Path>, Option<&'a Path>) {
    let mut v1 = None;
    let mut v2 = None;
    for line in membership.lines() {
        let mut fields = line.splitn(3, ':');
        if let (Some(id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        {
            if id == "0" && controllers.is_empty() {
                v2 = Some(Path::new(path));
            } else if has_controller(controllers, controller) {
                v1 = Some(Path::new(path));
            }
        }
    }
    (v1, v2)
}

#[cfg(any(target_os = "linux", test))]
fn has_controller(controllers: &str, desired: &str) -> bool {
    controllers
        .split(',')
        .any(|controller| controller == desired)
}

#[cfg(any(target_os = "linux", test))]
fn mount_path(field: &str) -> PathBuf {
    let mut parts = field.split('\\');
    let mut decoded = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (character, suffix) = match part.split_at_checked(3) {
            Some(("040", suffix)) => (' ', suffix),
            Some(("011", suffix)) => ('\t', suffix),
            Some(("012", suffix)) => ('\n', suffix),
            Some(("134", suffix)) => ('\\', suffix),
            _ => ('\\', part),
        };
        decoded.push(character);
        decoded.push_str(suffix);
    }
    PathBuf::from(decoded)
}

#[cfg(test)]
mod tests {
    use super::{detect_cgroup_limit, host_total_memory_bytes};
    use std::path::Path;

    #[test]
    fn should_apply_the_tightest_v2_limit_at_the_process_or_its_ancestors() {
        // Arrange
        let membership = "0::/tenants/warehouse/job\n";
        let mountinfo = "22 12 0:20 /tenants /cg rw - cgroup2 cgroup rw\n";
        let limits = [
            ("/cg/warehouse/job/memory.max", "1073741824"),
            ("/cg/warehouse/memory.max", "536870912"),
            ("/cg/memory.max", "max"),
        ];

        // Act
        let limit = detect_cgroup_limit(membership, mountinfo, |path| {
            limits
                .iter()
                .find(|(candidate, _)| Path::new(candidate) == path)
                .map(|(_, value)| (*value).to_owned())
        });

        // Assert
        assert_eq!(limit, Some(512 * 1024 * 1024));
    }

    #[test]
    fn should_resolve_the_v1_memory_controller_from_a_combined_mount() {
        // Arrange
        let membership = "8:cpu,cpuacct:/ignore\n5:memory,blkio:/worker/child\n";
        let mountinfo = "24 12 0:21 / /cgroups/memory\\040io ro - cgroup cgroup rw,blkio,memory\n";
        let limits = [
            (
                "/cgroups/memory io/worker/child/memory.limit_in_bytes",
                "9223372036854771712",
            ),
            (
                "/cgroups/memory io/worker/memory.limit_in_bytes",
                "268435456",
            ),
            (
                "/cgroups/memory io/memory.limit_in_bytes",
                "9223372036854771712",
            ),
        ];

        // Act
        let limit = detect_cgroup_limit(membership, mountinfo, |path| {
            limits
                .iter()
                .find(|(candidate, _)| Path::new(candidate) == path)
                .map(|(_, value)| (*value).to_owned())
        });

        // Assert
        assert_eq!(limit, Some(256 * 1024 * 1024));
    }

    #[test]
    fn should_treat_sysinfo_total_memory_as_bytes() {
        // Arrange
        let mut system = sysinfo::System::new().expect("system information should be available");
        system.refresh_memory();
        let expected_bytes = system.total_memory();

        // Act
        let detected_bytes = host_total_memory_bytes();

        // Assert
        if expected_bytes == 0 {
            assert_eq!(detected_bytes, None);
        } else {
            assert_eq!(detected_bytes, Some(expected_bytes));
        }
    }
}
