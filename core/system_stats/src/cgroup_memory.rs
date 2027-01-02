// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! MemAvailable-equivalent headroom for a memory-capped cgroup.
//!
//! `memory.current` charges reclaimable page cache as used, so
//! `limit - current` trends toward zero on a cache-heavy server even
//! though the kernel reclaims that cache long before OOM. The honest
//! number adds the reclaimable file cache back:
//! `limit - (current - inactive_file - active_file)`, evaluated at
//! every capped ancestor with the minimum kept, since a parent's cap
//! binds descendants even when the leaf itself is unlimited.

use std::fs;
use std::path::{Component, Path, PathBuf};

/// Bytes charged to the capped cgroup with the least available memory,
/// including other processes and descendants. Missing counters stay unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CgroupMemoryStats {
    /// Hard limit at this level of the hierarchy.
    pub limit: u64,
    /// Usage including reclaimable cache.
    pub current: u64,
    /// Headroom after adding back active and inactive file cache.
    pub available: u64,
    /// Anonymous resident memory.
    pub anon: Option<u64>,
    /// Part of `anon` backed by transparent huge pages.
    pub anon_thp: Option<u64>,
    /// File cache, including shared memory.
    pub file: Option<u64>,
}

/// The smallest hard limit can belong to a different level than the least headroom.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CgroupMemory {
    pub total: u64,
    pub stats: CgroupMemoryStats,
}

pub fn cgroup_memory_stats(host_total_memory: u64) -> Option<CgroupMemory> {
    let cgroup = fs::read_to_string("/proc/self/cgroup").ok()?;
    let mounts = fs::read_to_string("/proc/self/mountinfo").ok()?;
    memory_stats_for(&cgroup, &mounts, host_total_memory)
}

fn memory_stats_for(cgroup: &str, mounts: &str, host_total_memory: u64) -> Option<CgroupMemory> {
    // Match sysinfo's controller selection on hybrid hosts. A container may
    // mount only a subtree, so the membership path is relative to its root.
    let v1 = v1_cgroup_path(cgroup);
    let path = v1.or_else(|| v2_cgroup_path(cgroup))?;
    let samples = mounts.lines().filter_map(|line| {
        let (paths, filesystem) = line.split_once(" - ")?;
        let mut fields = filesystem.split_ascii_whitespace();
        let files = match (fields.next()?, v1) {
            ("cgroup2", None) => &CGROUP_V2,
            ("cgroup", Some(_)) if has_memory_controller(fields.nth(1)?) => &CGROUP_V1,
            _ => return None,
        };
        let mut mount_fields = paths.split_ascii_whitespace();
        let root = mount_path(mount_fields.nth(3)?);
        let mount = mount_path(mount_fields.next()?);
        let relative = path.strip_prefix(root).ok()?;
        available_memory_within(&mount.join(relative), &mount, files, host_total_memory)
    });
    samples.reduce(|mut memory, other| {
        memory.total = memory.total.min(other.total);
        if other.stats.available < memory.stats.available {
            memory.stats = other.stats;
        }
        memory
    })
}

fn mount_path(field: &str) -> PathBuf {
    if !field.contains('\\') {
        return PathBuf::from(field);
    }
    // Decode the backslash last so a literal escape stays literal.
    field
        .replace(r"\040", " ")
        .replace(r"\011", "\t")
        .replace(r"\012", "\n")
        .replace(r"\134", "\\")
        .into()
}

/// v1 and v2 name the limit/usage files differently, and v1 needs the
/// `total_`-prefixed keys for hierarchical (descendants included) stats,
/// which v2 reports by default.
struct CgroupMemoryFiles {
    limit: &'static str,
    usage: &'static str,
    reclaimable_keys: [&'static str; 2],
    anon: &'static str,
    anon_thp: &'static str,
    file: &'static str,
}

const CGROUP_V2: CgroupMemoryFiles = CgroupMemoryFiles {
    limit: "memory.max",
    usage: "memory.current",
    reclaimable_keys: ["inactive_file", "active_file"],
    anon: "anon",
    anon_thp: "anon_thp",
    file: "file",
};

const CGROUP_V1: CgroupMemoryFiles = CgroupMemoryFiles {
    limit: "memory.limit_in_bytes",
    usage: "memory.usage_in_bytes",
    reclaimable_keys: ["total_inactive_file", "total_active_file"],
    anon: "total_rss",
    anon_thp: "total_rss_huge",
    file: "total_cache",
};

fn available_memory_within(
    base: &Path,
    root: &Path,
    files: &CgroupMemoryFiles,
    host_total_memory: u64,
) -> Option<CgroupMemory> {
    let mut total = host_total_memory;
    let mut tightest: Option<CgroupMemoryStats> = None;

    for level in base.ancestors() {
        // An unlimited level reads as "max" (v2, unparsable) or a value
        // beyond the host total (v1); neither constrains anything.
        if let Some(limit) =
            read_u64(&level.join(files.limit)).filter(|limit| *limit <= host_total_memory)
        {
            total = total.min(limit);
            let current = read_u64(&level.join(files.usage))?;
            let stat = fs::read_to_string(level.join("memory.stat")).ok()?;
            let reclaimable = files
                .reclaimable_keys
                .iter()
                .filter_map(|key| stat_value(&stat, key))
                .fold(0u64, u64::saturating_add);
            let available = limit.saturating_sub(current.saturating_sub(reclaimable));
            if tightest.is_none_or(|previous| available < previous.available) {
                tightest = Some(CgroupMemoryStats {
                    limit,
                    current,
                    available,
                    anon: stat_value(&stat, files.anon),
                    anon_thp: stat_value(&stat, files.anon_thp),
                    file: stat_value(&stat, files.file),
                });
            }
        }
        if level == root {
            break;
        }
    }

    tightest.map(|stats| CgroupMemory { total, stats })
}

fn v2_cgroup_path(cgroup: &str) -> Option<&Path> {
    cgroup_path(cgroup, |hierarchy_id, controllers| {
        hierarchy_id == "0" && controllers.is_empty()
    })
}

fn v1_cgroup_path(cgroup: &str) -> Option<&Path> {
    cgroup_path(cgroup, |_, controllers| has_memory_controller(controllers))
}

fn has_memory_controller(controllers: &str) -> bool {
    controllers
        .split(',')
        .any(|controller| controller == "memory")
}

fn cgroup_path(cgroup: &str, line_matches: impl Fn(&str, &str) -> bool) -> Option<&Path> {
    cgroup.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let hierarchy_id = fields.next()?;
        let controllers = fields.next()?;
        let path = Path::new(fields.next()?);

        (line_matches(hierarchy_id, controllers)
            && path.is_absolute()
            && !path.components().any(|part| part == Component::ParentDir))
        .then_some(path)
    })
}

fn read_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn stat_value(stat: &str, key: &str) -> Option<u64> {
    stat.lines().find_map(|line| {
        let (name, value) = line.split_once(' ')?;
        (name == key).then(|| value.trim().parse().ok()).flatten()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{create_dir_all, write};
    use tempfile::tempdir;

    const HOST_TOTAL: u64 = 10_000;

    #[test]
    fn v2_available_memory_adds_reclaimable_file_cache_back() {
        let root = tempdir().unwrap();
        let leaf = root.path().join("iggy.slice");
        create_dir_all(&leaf).unwrap();
        write(root.path().join("memory.max"), "max").unwrap();
        write(leaf.join("memory.max"), "1000").unwrap();
        write(leaf.join("memory.current"), "900").unwrap();
        write(
            leaf.join("memory.stat"),
            "anon 300\ninactive_file 400\nactive_file 100\n",
        )
        .unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V2, HOST_TOTAL);

        // limit - current would report 100; 500 of the 900 is reclaimable cache.
        assert_eq!(available.unwrap().stats.available, 600);
    }

    #[test]
    fn v2_tighter_parent_cap_wins_over_unlimited_leaf() {
        let root = tempdir().unwrap();
        let parent = root.path().join("parent");
        let leaf = parent.join("leaf");
        create_dir_all(&leaf).unwrap();
        write(root.path().join("memory.max"), "max").unwrap();
        write(parent.join("memory.max"), "500").unwrap();
        write(parent.join("memory.current"), "450").unwrap();
        write(
            parent.join("memory.stat"),
            "anon 300\nanon_thp 200\nfile 100\ninactive_file 50\nactive_file 0\n",
        )
        .unwrap();
        write(leaf.join("memory.max"), "max").unwrap();
        write(leaf.join("memory.current"), "100").unwrap();
        write(
            leaf.join("memory.stat"),
            "inactive_file 10\nactive_file 0\n",
        )
        .unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V2, HOST_TOTAL);

        assert_eq!(
            available.map(|memory| memory.stats),
            Some(CgroupMemoryStats {
                limit: 500,
                current: 450,
                available: 100,
                anon: Some(300),
                anon_thp: Some(200),
                file: Some(100),
            })
        );
    }

    #[test]
    fn given_a_v2_leaf_without_memory_files_when_sampling_should_use_the_capped_ancestors() {
        let root = tempdir().unwrap();
        let parent = root.path().join("parent");
        create_dir_all(parent.join("leaf")).unwrap();
        write(root.path().join("memory.max"), "1000").unwrap();
        write(root.path().join("memory.current"), "950").unwrap();
        write(
            root.path().join("memory.stat"),
            "anon 700\nanon_thp 200\nfile 250\ninactive_file 50\n",
        )
        .unwrap();
        write(parent.join("memory.max"), "500").unwrap();
        write(parent.join("memory.current"), "100").unwrap();
        write(parent.join("memory.stat"), "anon 100\n").unwrap();
        let mounts = format!(
            "31 27 0:25 / {} rw - cgroup2 cgroup rw",
            root.path().display()
        );
        let memory = memory_stats_for("0::/parent/leaf", &mounts, HOST_TOTAL).unwrap();
        assert_eq!(memory.total, 500);
        assert_eq!(
            memory.stats,
            CgroupMemoryStats {
                limit: 1000,
                current: 950,
                available: 100,
                anon: Some(700),
                anon_thp: Some(200),
                file: Some(250),
            }
        );
    }

    #[test]
    fn v2_missing_reclaimable_key_counts_as_zero() {
        let root = tempdir().unwrap();
        let leaf = root.path().join("leaf");
        create_dir_all(&leaf).unwrap();
        write(root.path().join("memory.max"), "max").unwrap();
        write(leaf.join("memory.max"), "1000").unwrap();
        write(leaf.join("memory.current"), "900").unwrap();
        write(leaf.join("memory.stat"), "anon 300\ninactive_file 400\n").unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V2, HOST_TOTAL);

        let stats = available.unwrap().stats;
        assert_eq!(stats.available, 500);
        assert_eq!(stats.anon_thp, None);
    }

    #[test]
    fn v2_no_capped_ancestor_yields_none() {
        let root = tempdir().unwrap();
        let leaf = root.path().join("leaf");
        create_dir_all(&leaf).unwrap();
        write(root.path().join("memory.max"), "max").unwrap();
        write(leaf.join("memory.max"), "max").unwrap();
        write(leaf.join("memory.current"), "100").unwrap();
        write(
            leaf.join("memory.stat"),
            "inactive_file 10\nactive_file 0\n",
        )
        .unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V2, HOST_TOTAL);

        assert_eq!(available, None);
    }

    #[test]
    fn v2_unreadable_usage_at_capped_level_yields_none() {
        let root = tempdir().unwrap();
        let leaf = root.path().join("leaf");
        create_dir_all(&leaf).unwrap();
        write(root.path().join("memory.max"), "max").unwrap();
        write(leaf.join("memory.max"), "1000").unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V2, HOST_TOTAL);

        assert_eq!(available, None);
    }

    #[test]
    fn v1_available_memory_uses_hierarchical_stat_keys() {
        let root = tempdir().unwrap();
        let leaf = root.path().join("iggy");
        create_dir_all(&leaf).unwrap();
        write(
            root.path().join("memory.limit_in_bytes"),
            u64::MAX.to_string(),
        )
        .unwrap();
        write(leaf.join("memory.limit_in_bytes"), "1000").unwrap();
        write(leaf.join("memory.usage_in_bytes"), "800").unwrap();
        write(
            leaf.join("memory.stat"),
            "inactive_file 999\ntotal_inactive_file 250\ntotal_active_file 50\n",
        )
        .unwrap();

        let available = available_memory_within(&leaf, root.path(), &CGROUP_V1, HOST_TOTAL);

        assert_eq!(available.unwrap().stats.available, 500);
    }

    #[test]
    fn cgroup_paths_parse_v2_and_v1_lines() {
        let hybrid = "12:cpuset:/\n11:memory,cpuacct:/system.slice/iggy.service\n0::/user.slice";

        assert_eq!(v2_cgroup_path(hybrid), Some(Path::new("/user.slice")));
        assert_eq!(
            v1_cgroup_path(hybrid),
            Some(Path::new("/system.slice/iggy.service"))
        );
        assert_eq!(v1_cgroup_path("12:cpuset:/\n10:cpu:/"), None);
        assert_eq!(v2_cgroup_path("0::/../other"), None);
    }

    #[test]
    fn given_a_v2_subtree_mount_when_sampling_should_include_the_leaf_limit() {
        let root = tempdir().unwrap();
        let mount = root.path().join("memory controller");
        let leaf = mount.join("iggy");
        create_dir_all(&leaf).unwrap();
        for (dir, limit) in [(&mount, "1000"), (&leaf, "400")] {
            write(dir.join("memory.max"), limit).unwrap();
            write(dir.join("memory.current"), "300").unwrap();
            write(dir.join("memory.stat"), "anon 250\n").unwrap();
        }
        let mounts = format!(
            "31 27 0:25 /other /unrelated rw - cgroup2 cgroup rw\n\
             32 27 0:25 /pod\\040a {}/memory\\040controller rw shared:2 - cgroup2 cgroup rw",
            root.path().display()
        );
        let stats = memory_stats_for("0::/pod a/iggy", &mounts, HOST_TOTAL)
            .unwrap()
            .stats;
        assert_eq!(stats.limit, 400);
        assert_eq!(stats.available, 100);
        assert_eq!(
            memory_stats_for("0::/pod ab/iggy", &mounts, HOST_TOTAL),
            None
        );
    }

    #[test]
    fn given_overlapping_mounts_when_sampling_should_use_both_limits_in_either_order() {
        let root = tempdir().unwrap();
        let subtree = root.path().join("subtree");
        let hierarchy = root.path().join("hierarchy");
        create_dir_all(&subtree).unwrap();
        create_dir_all(&hierarchy).unwrap();
        write(subtree.join("memory.max"), "500").unwrap();
        write(subtree.join("memory.current"), "100").unwrap();
        write(subtree.join("memory.stat"), "anon 90\n").unwrap();
        write(hierarchy.join("memory.max"), "1000").unwrap();
        write(hierarchy.join("memory.current"), "950").unwrap();
        write(hierarchy.join("memory.stat"), "anon 800\n").unwrap();
        let narrow = format!(
            "31 27 0:25 /pod {} rw - cgroup2 cgroup rw",
            subtree.display()
        );
        let wide = format!(
            "32 27 0:25 / {} rw - cgroup2 cgroup rw",
            hierarchy.display()
        );
        for mounts in [format!("{narrow}\n{wide}"), format!("{wide}\n{narrow}")] {
            let memory = memory_stats_for("0::/pod", &mounts, HOST_TOTAL).unwrap();
            assert_eq!(memory.total, 500);
            assert_eq!(memory.stats.limit, 1000);
            assert_eq!(memory.stats.available, 50);
            assert_eq!(memory.stats.anon, Some(800));
        }
    }

    #[test]
    fn given_a_hybrid_mount_when_sampling_should_follow_the_v1_memory_controller() {
        let root = tempdir().unwrap();
        write(root.path().join("memory.limit_in_bytes"), "400").unwrap();
        write(root.path().join("memory.usage_in_bytes"), "300").unwrap();
        write(root.path().join("memory.stat"), "total_rss 270\n").unwrap();
        let mounts = format!(
            "31 27 0:25 / /unified rw - cgroup2 cgroup rw\n\
             32 27 0:26 /pod /cpu rw - cgroup cgroup rw,cpu\n\
             33 27 0:27 /pod {} rw - cgroup cgroup rw,memory,cpuacct",
            root.path().display()
        );
        let stats = memory_stats_for("0::/pod\n7:cpuacct,memory:/pod", &mounts, HOST_TOTAL)
            .unwrap()
            .stats;
        assert_eq!(stats.limit, 400);
        assert_eq!(stats.anon, Some(270));
        assert_eq!(stats.available, 100);
    }
}
