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

//! On-disk oracles over a node's data directory.
//!
//! The module holds segment walkers, cross-replica byte comparison,
//! consumer-offset and superblock readers, and cluster-role lookups. Several
//! older test files still hold local copies of these helpers; consolidating
//! them onto this module is a follow-up.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use consensus::VsrState;
use iggy::prelude::{ClusterClient, ClusterNodeRole, ConsumerKind};
use journal::PartitionPrepareJournal;
use journal::partition_journal::FRONTIER_FILE_NAME;
use journal::superblock::{SLOT_FILE_NAMES, SuperblockContents, decode_slots};
use server_common::disk_io::{BLOCK_SIZE, DataFile, DiskIo};
use tokio::time::sleep;

use super::{ServerHandle, TestHarness};

/// The server log line that tells partition 0 of topic 0 in stream 0 is out of
/// storage recovery.
pub const PARTITION_RECOVERED_MARKER: &str =
    "Partition 0 of topic 0 in stream 0 left storage recovery";

/// Waits until the captured stdout of node `node` holds
/// [`PARTITION_RECOVERED_MARKER`], and checks it every `poll`.
///
/// # Panics
///
/// When `node` is not a node of `harness`, or the marker does not appear
/// within `timeout`.
pub async fn wait_for_partition_recovery(
    harness: &TestHarness,
    node: usize,
    timeout: Duration,
    poll: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !harness
        .node(node)
        .stdout_contains(PARTITION_RECOVERED_MARKER)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {node} did not leave partition storage recovery within {timeout:?}"
        );
        sleep(poll).await;
    }
}

/// The unit of `st_blocks`, whatever the filesystem's block size.
const FILE_BLOCK_BYTES: u64 = 512;

// Poll the per-node segment `.log` sizes until they agree and hold steady,
// instead of a fixed sleep: a fixed wait either flakes under CI load or hides a
// real replication lag.
const CONVERGENCE_POLL_INTERVAL: Duration = Duration::from_millis(200);
const CONVERGENCE_DEADLINE: Duration = Duration::from_secs(20);
const CONVERGENCE_STABLE_POLLS: u32 = 3;
/// Directory names under a partition's root, as `partitions::types` writes
/// them.
const OFFSETS_DIR: &str = "offsets";
const CONSUMER_OFFSETS_DIR: &str = "consumers";
const GROUP_OFFSETS_DIR: &str = "groups";
/// Prefix of a partition's WAL directory, `prepares-{created_revision}`, as
/// `partitions::iggy_partition` names it.
const PREPARES_DIR_PREFIX: &str = "prepares-";

/// Numeric regular offset files in one partition's selected kind directory.
///
/// # Errors
///
/// When the kind directory, one of its entries or an entry's file type cannot
/// be read, for example because the directory does not exist.
pub fn consumer_offset_file_ids(
    data_path: &Path,
    stream_id: u32,
    topic_id: u32,
    partition_id: u32,
    kind: ConsumerKind,
) -> std::io::Result<BTreeSet<u32>> {
    let kind_dir = match kind {
        ConsumerKind::Consumer => "consumers",
        ConsumerKind::ConsumerGroup => "groups",
        ConsumerKind::ExternalGroup => "external_groups",
    };
    let dir = data_path.join(format!(
        "streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}/offsets/{kind_dir}"
    ));
    let entries = fs::read_dir(dir)?;
    let mut ids = BTreeSet::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse().ok())
        {
            ids.insert(id);
        }
    }
    Ok(ids)
}

/// A partition segment `.log`, named for its 20-digit zero-padded base offset
/// (see `partitions::state_transfer`'s path builders).
///
/// Matches the segment file NAME shape, not the `.log` extension alone and not
/// a `streams/` path prefix: the server's own text log sits under the same data
/// root. The parent must be a partition ID so quarantined copies are excluded.
pub fn is_segment_log(path: &Path) -> bool {
    // Quarantine directories and private WAL links are not live partition data.
    path.parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.parse::<u32>().is_ok())
        && path.extension().is_some_and(|extension| extension == "log")
        && path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.len() == 20 && stem.bytes().all(|byte| byte.is_ascii_digit()))
}

/// Depth-first walk of `root`, skipping the `metadata` plane, returning the
/// first path for which `matches` is true. Callers wanting a full sweep return
/// `false` from `matches` and accumulate via its side effects.
pub fn walk(root: &Path, matches: &mut dyn FnMut(&Path) -> bool) -> Option<PathBuf> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        if dir.file_name().is_some_and(|name| name == "metadata") {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if matches(&path) {
                return Some(path);
            }
        }
    }
    None
}

/// Bytes the filesystem has allocated for `root` and everything under it.
///
/// It counts the way `du` counts: from `st_blocks`, each inode once. File
/// lengths would count a WAL hard link to a segment body twice and miss the
/// preallocated tail of a segment.
#[must_use]
pub fn allocated_bytes(root: &Path) -> u64 {
    let mut seen = HashSet::new();
    let mut total = 0;
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        // Not following links: a link counts as itself, as in `du`.
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if seen.insert((metadata.dev(), metadata.ino())) {
            total += metadata.blocks() * FILE_BLOCK_BYTES;
        }
        if metadata.is_dir()
            && let Ok(entries) = fs::read_dir(&path)
        {
            pending.extend(entries.flatten().map(|entry| entry.path()));
        }
    }
    total
}

/// Flushes the filesystem holding `path` with `syncfs`, so `statvfs` shows
/// what was written to or deleted from it.
///
/// ext4 and XFS move their free count at once, but btrfs moves it only after
/// writeback and a commit, and `OpenZFS` after a transaction group sync. Off
/// Linux it flushes every filesystem.
///
/// # Panics
///
/// On Linux, when `path` cannot be opened or `syncfs` fails.
pub fn sync_volume(path: &Path) {
    #[cfg(target_os = "linux")]
    #[expect(
        unsafe_code,
        reason = "`file` owns the descriptor and outlives the `syncfs` call"
    )]
    {
        let file = fs::File::open(path).expect("open a path on the volume to sync");
        // SAFETY: `file` owns the descriptor and outlives the call.
        let synced = unsafe { libc::syncfs(file.as_raw_fd()) };
        assert_eq!(
            synced,
            0,
            "syncfs failed: {}",
            std::io::Error::last_os_error()
        );
    }
    #[cfg(not(target_os = "linux"))]
    #[expect(unsafe_code, reason = "`sync` takes no arguments and cannot fail")]
    {
        let _ = path;
        // SAFETY: `sync` takes no arguments and cannot fail.
        unsafe { libc::sync() };
    }
}

/// Bytes used on the volume holding `path`, counted as `df` and the server's
/// disk usage sampler count them: total minus free.
///
/// # Panics
///
/// When `statvfs` fails on `path`.
#[must_use]
pub fn volume_used_bytes(path: &Path) -> u64 {
    let stats = fs2::statvfs(path).expect("statvfs on the data volume");
    stats.total_space().saturating_sub(stats.free_space())
}

/// Live segment reads must use the node's disk mode. The harness itself runs
/// on Tokio, so a direct scan shares one compio runtime across its files.
pub struct SegmentReader(Option<compio::runtime::Runtime>);

impl SegmentReader {
    /// # Errors
    /// Returns an error if the node config cannot be read or the runtime cannot start.
    pub fn new(root: &Path) -> io::Result<Self> {
        Ok(Self(match ServerHandle::disk_io(root)? {
            DiskIo::Buffered => None,
            DiskIo::Direct => Some(compio::runtime::Runtime::new()?),
        }))
    }

    /// Read all bytes, excluding a verified direct I/O pad on the published tail.
    ///
    /// # Errors
    /// Returns an error if the segment cannot be read.
    pub fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let Some(runtime) = &self.0 else {
            return fs::read(path);
        };
        let mut bytes = runtime.block_on(async {
            let file = DataFile::open(path, DiskIo::Direct).await?;
            let size = usize::try_from(file.length().await?).map_err(io::Error::other)?;
            file.read_vec(0, size).await
        })?;
        trim_tail_padding(path, &mut bytes);
        Ok(bytes)
    }
}

/// Logical size of a live segment for transfer progress checks. Byte comparisons
/// also verify the padding contents in [`SegmentReader::read`].
///
/// # Errors
/// Returns an error if the file or the node's configuration cannot be read.
pub fn segment_length(path: &Path) -> io::Result<u64> {
    let physical = fs::metadata(path)?.len();
    if let Some(logical) = padded_tail(path, physical)
        && ServerHandle::segment_disk_io(path)? == DiskIo::Direct
    {
        return Ok(logical);
    }
    Ok(physical)
}

fn trim_tail_padding(path: &Path, bytes: &mut Vec<u8>) {
    if let Some(length) = padded_tail(path, bytes.len() as u64)
        && let Ok(length) = usize::try_from(length)
        && bytes[length..].iter().all(|byte| *byte == 0)
    {
        bytes.truncate(length);
    }
}

/// A pad belongs only to the published tail of this partition. Even a sealed
/// file that happens to end in zero bytes must compare in full.
fn padded_tail(path: &Path, physical: u64) -> Option<u64> {
    if !physical.is_multiple_of(BLOCK_SIZE as u64) {
        return None;
    }
    let offset = path.file_stem()?.to_str()?.parse::<u64>().ok()?;
    let wal = fs::read_dir(path.parent()?)
        .ok()?
        .flatten()
        .filter_map(|entry| {
            let revision = entry
                .file_name()
                .to_str()?
                .strip_prefix(PREPARES_DIR_PREFIX)?
                .parse::<u64>()
                .ok()?;
            Some((revision, entry.path()))
        })
        .max_by_key(|(revision, _)| *revision)?
        .1;
    let frontier = fs::read(wal.join(FRONTIER_FILE_NAME)).ok()?;
    let tail = PartitionPrepareJournal::published_segment_tail(&frontier)?;
    (tail.start_offset == offset
        && tail.length < physical
        && physical - tail.length < BLOCK_SIZE as u64)
        .then_some(tail.length)
}

/// `Ok(())` when every payload in `expected` appears in node-local segment
/// bytes at a non-decreasing position, otherwise the first discrepancy.
///
/// # Errors
///
/// A message when a segment file cannot be read, or when a payload is absent
/// from the segment bytes after the position of the payload before it.
pub fn installed_payloads_complete(data_path: &Path, expected: &[String]) -> Result<(), String> {
    let mut chain = Vec::new();
    let mut paths = Vec::new();
    let _ = walk(data_path, &mut |path| {
        if is_segment_log(path) {
            paths.push(path.to_path_buf());
        }
        false
    });
    // Segment files are named for their zero-padded base offset, so lexical
    // order is offset order.
    paths.sort();
    let reader = SegmentReader::new(data_path).map_err(|error| error.to_string())?;
    for path in paths {
        let bytes = reader
            .read(&path)
            .map_err(|error| format!("{}: {error}", path.display()))?;
        chain.extend_from_slice(&bytes);
    }
    let mut searched_from = 0;
    for payload in expected {
        let found = chain[searched_from..]
            .windows(payload.len())
            .enumerate()
            .filter(|(_, window)| *window == payload.as_bytes())
            .map(|(offset, _)| searched_from + offset)
            // A bare find would match `message-1` inside `message-10`; skip
            // digit-extended matches and take the next occurrence instead of
            // rejecting the payload outright (the follow byte of a genuine
            // match can itself be a digit, e.g. inside a following header).
            .find(|start| {
                chain
                    .get(start + payload.len())
                    .is_none_or(|byte| !byte.is_ascii_digit())
            });
        let Some(start) = found else {
            return Err(format!(
                "{payload:?} is absent from the {} installed bytes after position {searched_from}",
                chain.len()
            ));
        };
        searched_from = start;
    }
    Ok(())
}

/// A file (relative to a node's data dir) whose bytes must match across
/// replicas: the partition segment `.log`, plus the replicated metadata WAL
/// when `include_wal` is set. Per-node files (logs, runtime, config, stdout)
/// are excluded by construction.
///
/// Callers default `include_wal` to false: WAL byte content legitimately
/// diverges across replicas once a node crosses its checkpoint margin, so only
/// runs kept well below that margin may compare it. Two metadata-plane files
/// are always excluded as local, per-replica artifacts:
///
/// - `metadata/snapshot.bin`: a local compaction artifact stamped with
///   `created_at = now()` and a per-replica `sequence_number`, plus unsorted
///   hashmap iteration order; it can never match across replicas.
/// - `state/`: not populated by the VSR plane; excluded for the same
///   local-artifact reason so it cannot start flaking if that changes.
///
/// The segment `.index` is excluded for the same class of reason: a local
/// sparse index (one entry per persist flush), not replicated and not part of
/// the VSR hash chain; recovery rebuilds it from the `.log`. Its length tracks
/// commit cadence, which differs between primary (one flush per op) and backup
/// (one flush per committed heartbeat range).
fn is_comparable(rel: &str, include_wal: bool) -> bool {
    let is_segment = rel.starts_with("streams/") && is_segment_log(Path::new(rel));
    let is_metadata_wal = rel == "metadata/journal.wal";
    is_segment || (include_wal && is_metadata_wal)
}

/// Every comparable file under `root`, keyed by its `/`-separated relative path.
///
/// # Panics
///
/// When a comparable file cannot be read.
#[must_use]
pub fn collect_comparable_files(root: &Path, include_wal: bool) -> BTreeMap<String, Vec<u8>> {
    let reader = SegmentReader::new(root)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", root.display()));
    let mut files = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && let Ok(rel) = path.strip_prefix(root)
            {
                let rel = rel.to_string_lossy().replace('\\', "/");
                if is_comparable(&rel, include_wal) {
                    let bytes = if is_segment_log(&path) {
                        reader.read(&path)
                    } else {
                        fs::read(&path)
                    }
                    .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
                    files.insert(rel, bytes);
                }
            }
        }
    }
    files
}

/// Comparable file sizes in node order and every detected cross-replica mismatch.
#[derive(Debug)]
pub struct ReplicaDataComparison {
    /// Per node, in node order: the size in bytes of each comparable file,
    /// keyed by its relative path.
    pub files: Vec<BTreeMap<String, usize>>,
    /// One message per missing or differing file, empty when the replicas
    /// match.
    pub problems: Vec<String>,
}

/// Byte-compare every comparable file across the given node data dirs,
/// panicking with a per-file diff on any divergence.
///
/// # Panics
///
/// When [`compare_replica_data`] reports a problem, or a comparable file
/// cannot be read.
pub fn assert_replica_data_identical(data_paths: &[PathBuf], include_wal: bool) {
    let comparison = compare_replica_data(data_paths, include_wal);
    for (idx, node) in comparison.files.iter().enumerate() {
        eprintln!(
            "node {idx}: {} comparable file(s): {:?}",
            node.len(),
            node.iter()
                .map(|(rel, size)| format!("{rel} ({size} B)"))
                .collect::<Vec<_>>()
        );
    }

    assert!(
        comparison.problems.is_empty(),
        "cross-replica data divergence ({} issue(s)):\n{}",
        comparison.problems.len(),
        comparison.problems.join("\n")
    );
}

/// Byte-compare replica files without printing or asserting on mismatches.
/// Node 0 must hold a segment; an empty comparison is reported as a problem.
#[must_use]
pub fn compare_replica_data(data_paths: &[PathBuf], include_wal: bool) -> ReplicaDataComparison {
    let per_node: Vec<BTreeMap<String, Vec<u8>>> = data_paths
        .iter()
        .map(|root| collect_comparable_files(root, include_wal))
        .collect();
    let mut problems = Vec::new();
    match per_node.first() {
        Some(node0)
            if !node0.keys().any(|key| {
                key.starts_with("streams/")
                    && Path::new(key)
                        .extension()
                        .is_some_and(|extension| extension == "log")
            }) =>
        {
            problems.push(format!(
                "node 0 holds no segment .log under streams/ - no partition data was persisted, \
                 so the cross-replica comparison would be vacuous. Comparable files: {:?}",
                node0.keys().collect::<Vec<_>>()
            ));
        }
        None => problems.push("no replica data paths were provided".to_owned()),
        Some(_) => {}
    }

    let all_keys: BTreeSet<&str> = per_node
        .iter()
        .flat_map(|node| node.keys().map(String::as_str))
        .collect();

    for key in all_keys {
        let mut reference: Option<(usize, &[u8])> = None;
        for (idx, node) in per_node.iter().enumerate() {
            let Some(bytes) = node.get(key) else {
                problems.push(format!(
                    "`{key}` present on some replicas but MISSING on node {idx}"
                ));
                continue;
            };
            let bytes: &[u8] = bytes;
            match reference {
                None => reference = Some((idx, bytes)),
                Some((ref_idx, ref_bytes)) => {
                    if bytes != ref_bytes {
                        problems.push(describe_mismatch(key, ref_idx, ref_bytes, idx, bytes));
                    }
                }
            }
        }
    }

    ReplicaDataComparison {
        files: per_node
            .into_iter()
            .map(|node| {
                node.into_iter()
                    .map(|(relative_path, bytes)| (relative_path, bytes.len()))
                    .collect()
            })
            .collect(),
        problems,
    }
}

/// Human-readable first-difference report for one relative path across two nodes.
#[must_use]
pub fn describe_mismatch(key: &str, a_idx: usize, a: &[u8], b_idx: usize, b: &[u8]) -> String {
    let window = |buf: &[u8], at: usize| {
        let start = at.saturating_sub(8);
        let end = (at + 8).min(buf.len());
        buf[start..end]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    a.iter().zip(b.iter()).position(|(x, y)| x != y).map_or_else(
        || {
            format!(
                "`{key}`: length differs between node {a_idx} ({} B) and node {b_idx} ({} B)",
                a.len(),
                b.len(),
            )
        },
        |at| {
            format!(
                "`{key}`: bytes differ between node {a_idx} ({} B) and node {b_idx} ({} B) at offset {at}. \
                 node{a_idx}=[{}] node{b_idx}=[{}]",
                a.len(),
                b.len(),
                window(a, at),
                window(b, at),
            )
        },
    )
}

/// Poll each node's total segment `.log` bytes until all nodes agree and the
/// figure holds steady for a few consecutive polls.
///
/// It also returns when the deadline (20s) elapses: the byte-for-byte compare
/// that follows then fails with a precise diff instead of this masking a real
/// lag.
pub async fn wait_for_log_convergence(data_paths: &[PathBuf]) {
    let deadline = tokio::time::Instant::now() + CONVERGENCE_DEADLINE;
    let mut previous: Option<Vec<u64>> = None;
    let mut stable_polls = 0u32;
    loop {
        let sizes: Vec<u64> = data_paths
            .iter()
            .map(|root| total_log_bytes(root))
            .collect();
        let all_equal = sizes.iter().all(|size| *size == sizes[0]);
        if all_equal && previous.as_ref() == Some(&sizes) {
            stable_polls += 1;
            if stable_polls >= CONVERGENCE_STABLE_POLLS {
                return;
            }
        } else {
            stable_polls = 0;
        }
        if tokio::time::Instant::now() >= deadline {
            return;
        }
        previous = Some(sizes);
        sleep(CONVERGENCE_POLL_INTERVAL).await;
    }
}

/// Total bytes of every partition segment `.log` under a node's data dir.
/// Mirrors the `.log` selection in `is_comparable`; sizes only, no contents.
fn total_log_bytes(root: &Path) -> u64 {
    let mut total = 0;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && let Ok(rel) = path.strip_prefix(root)
            {
                let rel = rel.to_string_lossy().replace('\\', "/");
                if is_comparable(&rel, false) {
                    total += segment_length(&path).unwrap_or(0);
                }
            }
        }
    }
    total
}

/// The u64 offset persisted under any `offsets/consumers/<id>` file in a node's
/// data dir, or `None` when no such file has been written yet.
///
/// Walks the tree so it is robust to the stream/topic/partition id layout.
#[must_use]
pub fn read_replicated_consumer_offset(data_dir: &Path) -> Option<u64> {
    let mut stack: Vec<PathBuf> = vec![data_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            if offset_file_kind(&path) == Some(CONSUMER_OFFSETS_DIR)
                && let Some(offset) = read_offset_file(&path)
            {
                return Some(offset);
            }
        }
    }
    None
}

/// Every consumer and group offset file found on any replica, with the value
/// each node holds, and every reader whose stored offset differs between
/// replicas.
#[derive(Debug)]
pub struct ReplicaOffsetComparison {
    /// Relative path of each offset file, then the offset per node in node
    /// order: `None` when the node has no such file or a torn one.
    pub offsets: BTreeMap<String, Vec<Option<u64>>>,
    /// One message per offset file whose value differs between nodes, or one
    /// message when no node holds an offset file. Empty when the replicas
    /// match.
    pub problems: Vec<String>,
}

/// Compares the stored offsets of consumers and consumer groups across the
/// given node data dirs.
///
/// The decoded offset is compared, not the bytes, so a record written before
/// the checksum existed still matches its successor. Finding no offset file at
/// all is a problem, because the comparison would then pass without checking
/// anything.
#[must_use]
pub fn compare_replica_offsets(data_paths: &[PathBuf]) -> ReplicaOffsetComparison {
    let per_node: Vec<BTreeMap<String, Option<u64>>> = data_paths
        .iter()
        .map(|root| collect_offset_files(root))
        .collect();
    let all_keys: BTreeSet<&str> = per_node
        .iter()
        .flat_map(|node| node.keys().map(String::as_str))
        .collect();
    let mut problems = Vec::new();
    if all_keys.is_empty() {
        problems.push(
            "no replica holds a consumer or group offset file, so the offset comparison \
             would be vacuous"
                .to_owned(),
        );
    }
    let mut offsets = BTreeMap::new();
    for key in all_keys {
        let values: Vec<Option<u64>> = per_node
            .iter()
            .map(|node| node.get(key).copied().flatten())
            .collect();
        if values.iter().any(|value| *value != values[0]) {
            let (partition, reader) = key.rsplit_once("/offsets/").unwrap_or((key, ""));
            let per_node_values: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(node, value)| {
                    value.map_or_else(
                        || format!("node {node}=none"),
                        |offset| format!("node {node}={offset}"),
                    )
                })
                .collect();
            problems.push(format!(
                "`{partition}` {reader}: stored offsets differ between replicas: {}",
                per_node_values.join(", ")
            ));
        }
        offsets.insert(key.to_owned(), values);
    }
    ReplicaOffsetComparison { offsets, problems }
}

/// Every consumer and group offset file under `root`, keyed by its
/// `/`-separated relative path, with its decoded offset.
fn collect_offset_files(root: &Path) -> BTreeMap<String, Option<u64>> {
    let mut files = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && offset_file_kind(&path).is_some()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.parse::<u32>().is_ok())
                && let Ok(rel) = path.strip_prefix(root)
            {
                let rel = rel.to_string_lossy().replace('\\', "/");
                files.insert(rel, read_offset_file(&path));
            }
        }
    }
    files
}

/// `consumers` or `groups` when `path` sits in that directory under a
/// partition's `offsets/`.
fn offset_file_kind(path: &Path) -> Option<&'static str> {
    let parent = path.parent()?;
    let in_offsets = parent
        .parent()
        .and_then(Path::file_name)
        .is_some_and(|name| name == OFFSETS_DIR);
    if !in_offsets {
        return None;
    }
    [CONSUMER_OFFSETS_DIR, GROUP_OFFSETS_DIR]
        .into_iter()
        .find(|kind| parent.file_name().is_some_and(|name| name == *kind))
}

/// The leading u64 of an offset record. The file is offset + trailing
/// checksum (see `partitions::offset_storage::encode_offset_record`), and a
/// shorter read (persist truncates before writing) is treated as
/// not-yet-written.
fn read_offset_file(path: &Path) -> Option<u64> {
    let bytes = fs::read(path).ok()?;
    bytes
        .first_chunk::<8>()
        .map(|offset| u64::from_le_bytes(*offset))
}

/// Decode a node's durable metadata `VsrState` from its on-disk superblock,
/// `None` if no record exists yet.
///
/// Reads the two slot files with blocking I/O (callers are tokio tests off any
/// compio runtime) and decodes them through the journal's own
/// newest-verifying-wins selection, so the caller sees exactly what
/// `PingPongSuperblock::read_latest` would.
///
/// # Panics
/// If a slot holds bytes that do not verify. For callers that do not corrupt
/// slots that is a real durability bug; returning `None` would let pollers
/// read it as "not written yet" and time out on a misleading message.
#[must_use]
pub fn read_metadata_superblock_state(data_path: &Path) -> Option<VsrState> {
    // `<data_dir>/metadata/` is where shard 0 opens its `PingPongSuperblock`.
    let dir = data_path.join("metadata");
    read_superblock_state_in(&dir, "metadata")
}

/// The single partition directory's superblock record on a node, `None` while
/// no record exists yet.
///
/// A partition group that never left view 0 has an empty superblock, and its
/// slot files may not exist at all. Intended for layouts with exactly one
/// partition group.
///
/// # Panics
/// Same contract as [`read_metadata_superblock_state`].
#[must_use]
pub fn read_partition_superblock_state(data_path: &Path) -> Option<VsrState> {
    let dir = find_partition_superblock_dir(data_path)?;
    read_superblock_state_in(&dir, "partition")
}

/// The message offset the single partition's published WAL frontier ends at on
/// a node.
///
/// A barrier covers the segment messages below it, and a restart keeps the
/// ones past it only while their records still verify. `None` while no
/// frontier owning segment bodies exists. Read it while the node is down,
/// since a live node keeps publishing. Intended for layouts with exactly one
/// partition.
#[must_use]
pub fn read_partition_wal_frontier(data_path: &Path) -> Option<u64> {
    let frontier = fs::read(find_partition_wal(data_path)?.join(FRONTIER_FILE_NAME)).ok()?;
    PartitionPrepareJournal::published_segment_tail(&frontier).map(|tail| tail.next_offset)
}

/// Returns the message offset the single partition's published WAL checkpoint ends at.
///
/// Returns `None` while no frontier owning segment bodies exists. Read it
/// while the node is down, since a live node keeps checkpointing. Intended for
/// layouts with exactly one partition.
#[must_use]
pub fn read_partition_wal_checkpoint(data_path: &Path) -> Option<u64> {
    let frontier = fs::read(find_partition_wal(data_path)?.join(FRONTIER_FILE_NAME)).ok()?;
    PartitionPrepareJournal::published_segment_checkpoint(&frontier)
        .map(|checkpoint| checkpoint.next_offset)
}

/// Cut the single partition's WAL on a stopped node back to its published
/// frontier.
///
/// A killed process leaves the records past the frontier with the OS, and a
/// restart keeps them. A power loss can take them, and this cut is the most it
/// takes. The segment bodies stay, as they can after a power loss.
///
/// # Errors
/// Returns an error if no frontier verifies or the WAL cannot be cut.
pub fn drop_unpublished_partition_wal_tail(data_path: &Path) -> io::Result<()> {
    let directory = find_partition_wal(data_path).ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "no partition WAL with a frontier")
    })?;
    drop_unpublished_tail(&directory)
}

/// Truncate the stopped partition's command WAL to its published frontier.
///
/// # Errors
/// Returns an error if the WAL cannot be located or truncated, or its frontier is invalid.
pub fn drop_unpublished_partition_command_wal_tail(data_path: &Path) -> io::Result<()> {
    let directory = find_partition_wal(data_path).ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "no partition WAL with a frontier")
    })?;
    drop_unpublished_tail(&directory.join("state-machines"))
}

fn drop_unpublished_tail(directory: &Path) -> io::Result<()> {
    let frontier = fs::read(directory.join(FRONTIER_FILE_NAME))?;
    let (wal, published) = PartitionPrepareJournal::published_data_file(directory, &frontier)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no frontier slot verifies"))?;
    let file = fs::OpenOptions::new().write(true).open(wal)?;
    // Never extend a shorter file: an open must refuse it.
    if file.metadata()?.len() > published {
        file.set_len(published)?;
    }
    Ok(())
}

/// The directory of the single partition's WAL under `data_path`, found by
/// its frontier file.
fn find_partition_wal(data_path: &Path) -> Option<PathBuf> {
    walk(data_path, &mut |path| {
        path.file_name()
            .is_some_and(|name| name == FRONTIER_FILE_NAME)
            && path
                .parent()
                .and_then(Path::file_name)
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(PREPARES_DIR_PREFIX))
    })?
    .parent()
    .map(Path::to_path_buf)
}

fn read_superblock_state_in(dir: &Path, plane: &str) -> Option<VsrState> {
    let slot_a = fs::read(dir.join(SLOT_FILE_NAMES[0])).ok();
    let slot_b = fs::read(dir.join(SLOT_FILE_NAMES[1])).ok();
    match decode_slots(slot_a.as_deref(), slot_b.as_deref()) {
        SuperblockContents::Present(payload) => VsrState::try_from(payload.as_slice()).ok(),
        SuperblockContents::Empty => None,
        SuperblockContents::Unreadable { version } => panic!(
            "{plane} superblock at {} is unreadable (version {version:?})",
            dir.display()
        ),
    }
}

/// First directory under `root` (metadata plane excluded) holding a superblock
/// slot file; walked so callers do not hard-code the
/// `streams/<s>/topics/<t>/partitions/<p>` layout.
#[must_use]
pub fn find_partition_superblock_dir(root: &Path) -> Option<PathBuf> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        // The metadata plane keeps its own superblock under `<data>/metadata`;
        // only partition records are of interest here.
        if dir.file_name().is_some_and(|name| name == "metadata") {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == SLOT_FILE_NAMES[0])
            {
                return Some(dir);
            }
        }
    }
    None
}

/// Index of the node the metadata roster marks as leader, resolved by matching
/// the roster's TCP port against each node's bound address.
///
/// Reads through node 0. Use [`leader_node_index_via`] where node 0 may be
/// down or where the roster must be read from a named node.
///
/// # Panics
/// If no root client connects, the roster query fails, no node is marked
/// leader, or the leader's port matches no harness node.
pub async fn leader_node_index(harness: &TestHarness) -> usize {
    leader_node_index_via(harness, 0).await
}

/// [`leader_node_index`] reading the roster through node `via`.
///
/// Named separately because which node answers matters once node 0 may be
/// down: the roster read is auth-gated, so it needs a node that can complete a
/// login, and a client built against a dead node cannot.
///
/// # Panics
/// As [`leader_node_index`].
pub async fn leader_node_index_via(harness: &TestHarness, via: usize) -> usize {
    let client = harness
        .root_client_for_node(via)
        .await
        .expect("a root client (redirecting to the leader if the dialed node is not it)");
    let metadata = client
        .get_cluster_metadata()
        .await
        .expect("get cluster metadata");
    let leader_port = metadata
        .nodes
        .iter()
        .find(|node| node.role == ClusterNodeRole::Leader)
        .unwrap_or_else(|| panic!("the cluster must have elected a leader, got {metadata}"))
        .endpoints
        .tcp;
    (0..harness.cluster_size())
        .find(|index| {
            harness
                .node(*index)
                .tcp_addr()
                .is_some_and(|address| address.port() == leader_port)
        })
        .expect("the leader must be one of the roster nodes")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::Path;

    use journal::PartitionPrepareJournal;
    use journal::partition_journal::SegmentPosition;
    use server_common::disk_io::BLOCK_SIZE;
    use tempfile::tempdir;

    use super::{
        allocated_bytes, assert_replica_data_identical, compare_replica_data,
        compare_replica_offsets, padded_tail, segment_length, trim_tail_padding,
    };

    const SEGMENT_PATH: &str = "streams/1/topics/1/partitions/0/00000000000000000000.log";
    const NEXT_SEGMENT_PATH: &str = "streams/1/topics/1/partitions/0/00000000000000000010.log";
    const INDEX_PATH: &str = "streams/1/topics/1/partitions/0/00000000000000000000.index";
    const WAL_PATH: &str = "metadata/journal.wal";
    const CONSUMER_OFFSET_PATH: &str = "streams/1/topics/1/partitions/0/offsets/consumers/10";
    const GROUP_OFFSET_PATH: &str = "streams/1/topics/1/partitions/1/offsets/groups/1";
    const BYTES: usize = 64 * 1024;

    #[compio::test]
    async fn only_the_published_tail_can_end_in_one_partial_block() {
        let directory = tempdir().unwrap();
        let segment = directory.path().join(NEXT_SEGMENT_PATH);
        let partition = segment.parent().unwrap();
        let payload = vec![1; BLOCK_SIZE + 1];
        write_file(directory.path(), NEXT_SEGMENT_PATH, &payload);
        let mut wal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
            .await
            .unwrap();
        let tail = SegmentPosition {
            start_offset: 10,
            next_offset: 11,
            length: payload.len() as u64,
            first_timestamp: 0,
        };
        wal.enable_segment_storage(tail, BYTES as u64, None)
            .await
            .unwrap();
        let aligned = (2 * BLOCK_SIZE) as u64;
        assert_eq!(padded_tail(&segment, aligned), Some(tail.length));
        fs::File::options()
            .write(true)
            .open(&segment)
            .unwrap()
            .set_len(aligned)
            .unwrap();
        assert_eq!(segment_length(&segment).unwrap(), aligned);
        write_file(
            directory.path(),
            "runtime/current_config.toml",
            b"[partition]\ndisk_io = 'direct'",
        );
        assert_eq!(segment_length(&segment).unwrap(), tail.length);
        assert_eq!(padded_tail(&segment, aligned - 1), None);
        assert_eq!(padded_tail(&segment, aligned + BLOCK_SIZE as u64), None);
        assert_eq!(
            padded_tail(&directory.path().join(SEGMENT_PATH), aligned),
            None
        );
        let mut bytes = payload.clone();
        bytes.resize(2 * BLOCK_SIZE, 0);
        bytes[payload.len()] = 1;
        trim_tail_padding(&segment, &mut bytes);
        assert_eq!(bytes.len(), 2 * BLOCK_SIZE, "nonzero suffix must survive");
        bytes[payload.len()] = 0;
        trim_tail_padding(&segment, &mut bytes);
        assert_eq!(bytes, payload);
    }

    #[test]
    fn given_identical_segments_when_comparing_should_inventory_only_replicated_files() {
        let directory = tempdir().unwrap();
        let paths = [
            directory.path().join("node0"),
            directory.path().join("node1"),
        ];
        let payload = b"replicated messages";
        for (index, path) in paths.iter().enumerate() {
            write_file(path, SEGMENT_PATH, payload);
            write_file(path, INDEX_PATH, &index.to_le_bytes());
            write_file(path, WAL_PATH, &index.to_le_bytes());
        }

        let comparison = compare_replica_data(&paths, false);
        assert!(comparison.problems.is_empty(), "{comparison:?}");
        let expected = BTreeMap::from([(SEGMENT_PATH.to_owned(), payload.len())]);
        assert_eq!(comparison.files, vec![expected.clone(), expected]);
        assert_replica_data_identical(&paths, false);

        let comparison = compare_replica_data(&paths, true);
        assert_eq!(comparison.problems.len(), 1, "{comparison:?}");
        assert!(comparison.problems[0].contains(WAL_PATH), "{comparison:?}");
        assert!(
            comparison.problems[0].contains("bytes differ"),
            "{comparison:?}"
        );
    }

    #[test]
    fn given_divergent_and_missing_segments_when_comparing_should_report_both() {
        let directory = tempdir().unwrap();
        let paths = [
            directory.path().join("node0"),
            directory.path().join("node1"),
        ];
        write_file(&paths[0], SEGMENT_PATH, b"original");
        write_file(&paths[1], SEGMENT_PATH, b"modified");
        write_file(&paths[1], NEXT_SEGMENT_PATH, b"next segment");

        let comparison = compare_replica_data(&paths, false);
        assert_eq!(comparison.problems.len(), 2, "{comparison:?}");
        assert!(
            comparison.problems.iter().any(|problem| {
                problem.contains(SEGMENT_PATH) && problem.contains("bytes differ")
            }),
            "{comparison:?}"
        );
        assert!(
            comparison.problems.iter().any(|problem| {
                problem.contains(NEXT_SEGMENT_PATH) && problem.contains("MISSING on node 0")
            }),
            "{comparison:?}"
        );
        assert!(!comparison.files[0].contains_key(NEXT_SEGMENT_PATH));
        assert_eq!(
            comparison.files[1].get(NEXT_SEGMENT_PATH),
            Some(&b"next segment".len())
        );
    }

    #[test]
    fn given_no_segments_when_comparing_should_reject_vacuous_agreement() {
        let directory = tempdir().unwrap();
        let paths = [
            directory.path().join("node0"),
            directory.path().join("node1"),
        ];
        for path in &paths {
            write_file(path, WAL_PATH, b"matching metadata");
        }

        for include_wal in [false, true] {
            let comparison = compare_replica_data(&paths, include_wal);
            assert_eq!(comparison.problems.len(), 1, "{comparison:?}");
            assert!(comparison.problems[0].contains("vacuous"), "{comparison:?}");
        }
        let comparison = compare_replica_data(&[], false);
        assert!(!comparison.problems.is_empty(), "{comparison:?}");
    }

    #[test]
    fn given_divergent_and_missing_offsets_when_comparing_should_name_reader_and_values() {
        let directory = tempdir().unwrap();
        let paths = [
            directory.path().join("node0"),
            directory.path().join("node1"),
            directory.path().join("node2"),
        ];
        for path in &paths {
            write_file(path, CONSUMER_OFFSET_PATH, &offset_record(42));
        }
        write_file(&paths[0], GROUP_OFFSET_PATH, &offset_record(7));
        write_file(&paths[1], GROUP_OFFSET_PATH, &offset_record(7));
        // A record written before the checksum existed holds the bare offset.
        write_file(&paths[2], GROUP_OFFSET_PATH, &7u64.to_le_bytes());

        let comparison = compare_replica_offsets(&paths);
        assert!(comparison.problems.is_empty(), "{comparison:?}");
        assert_eq!(
            comparison.offsets.get(GROUP_OFFSET_PATH),
            Some(&vec![Some(7); 3])
        );

        write_file(&paths[1], CONSUMER_OFFSET_PATH, &offset_record(41));
        fs::remove_file(paths[2].join(GROUP_OFFSET_PATH)).unwrap();
        let comparison = compare_replica_offsets(&paths);
        assert_eq!(comparison.problems.len(), 2, "{comparison:?}");
        assert!(
            comparison.problems.iter().any(|problem| {
                problem.contains("partitions/0` consumers/10")
                    && problem.contains("node 0=42, node 1=41, node 2=42")
            }),
            "{comparison:?}"
        );
        assert!(
            comparison.problems.iter().any(|problem| {
                problem.contains("partitions/1` groups/1")
                    && problem.contains("node 0=7, node 1=7, node 2=none")
            }),
            "{comparison:?}"
        );
    }

    #[test]
    fn given_no_offset_files_when_comparing_offsets_should_reject_vacuous_agreement() {
        let directory = tempdir().unwrap();
        let paths = [
            directory.path().join("node0"),
            directory.path().join("node1"),
        ];
        for path in &paths {
            write_file(path, SEGMENT_PATH, b"messages without readers");
        }

        let comparison = compare_replica_offsets(&paths);
        assert_eq!(comparison.problems.len(), 1, "{comparison:?}");
        assert!(comparison.problems[0].contains("vacuous"), "{comparison:?}");
    }

    #[test]
    fn given_a_hard_link_when_summing_allocated_bytes_should_count_the_inode_once() {
        let directory = tempdir().unwrap();
        let empty = allocated_bytes(directory.path());
        let file = directory.path().join("segment.log");
        fs::write(&file, vec![1u8; BYTES]).unwrap();
        let with_file = allocated_bytes(directory.path());

        fs::hard_link(&file, directory.path().join("wal.link")).unwrap();

        assert!(with_file - empty >= BYTES as u64);
        assert_eq!(allocated_bytes(directory.path()), with_file);
    }

    #[test]
    fn given_a_sparse_file_when_summing_allocated_bytes_should_skip_the_hole() {
        let directory = tempdir().unwrap();
        let empty = allocated_bytes(directory.path());
        let file = fs::File::create(directory.path().join("sparse.log")).unwrap();

        file.set_len(16 * BYTES as u64).unwrap();

        assert!(
            allocated_bytes(directory.path()) - empty < BYTES as u64,
            "a file's length must not count as allocated space"
        );
    }

    /// Offset plus an arbitrary checksum: the comparison reads the offset only.
    fn offset_record(offset: u64) -> Vec<u8> {
        let mut record = offset.to_le_bytes().to_vec();
        record.extend_from_slice(&offset.wrapping_mul(31).to_le_bytes());
        record
    }

    fn write_file(root: &Path, relative_path: &str, bytes: &[u8]) {
        let path = root.join(relative_path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
}
