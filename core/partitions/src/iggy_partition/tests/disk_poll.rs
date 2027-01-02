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

use super::linked_gap_tiered::tiered_origin;
use super::peer_log::accepted;
use super::remote_poll::attach;
use super::*;
use crate::poll_plan::{LocalReads, PollTier};
use crate::remote_segments::IndexFetchFence;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_common::{IggyTimestamp, PollingStrategy};
use iggy_object_store::MemoryStore;

/// Fail-closed disk read: an unreadable EARLIER segment must stop the walk
/// (return `Faulted`) rather than skip forward and serve a LATER segment's
/// messages, which would punch a silent gap into the poll. The second
/// segment holds a real, matchable batch at a higher offset; before the
/// fix, a missing first segment did `continue` and the walk served that
/// batch (offset 5 in response to an offset-0 poll) - the exact skip.
#[compio::test]
async fn read_disk_faults_closed_when_earlier_segment_unreadable() {
    let namespace = IggyNamespace::new(1, 1, 0);

    // Unique temp dir; the first segment file is deliberately never created.
    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-faulted-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    // Second segment starts at offset 5 and holds a valid batch there.
    let later_record = build_segment_record(namespace, 5);
    let later_path = format!("{partition_dir}/{:0>20}.log", 5u64);
    let later_len = later_record.len() as u64;
    {
        let mut file = compio::fs::File::create(&later_path)
            .await
            .expect("create later segment file");
        let (written, _) = file.write_all_at(later_record, 0).await.into();
        written.expect("write later segment record");
        file.sync_all().await.expect("flush later segment file");
    }

    // First segment claims persisted bytes but its file is absent, so the
    // open exhausts retries -> the walk must fault-close before segment two.
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![
            DiskSegment {
                start_offset: 0,
                persisted: 512,
                read_state: SealedSegmentHandle::default(),
                sealed: false,
                source: SegmentSource::Local,
            },
            DiskSegment {
                start_offset: 5,
                persisted: later_len,
                read_state: SealedSegmentHandle::default(),
                sealed: false,
                source: SegmentSource::Local,
            },
        ],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };

    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: u64::MAX,
        })
        .await;

    assert!(
        matches!(outcome, DiskReadOutcome::Faulted(DiskFault::Retryable)),
        "unreadable first segment must fault-close, not skip forward to the later segment",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Sizing the first read from the requested count makes it routinely
/// narrower than one batch, which the walk answers by re-reading the same
/// position four times as wide. A partition whose mean message is small
/// and whose next batch is not must still serve that batch.
#[compio::test]
async fn read_disk_serves_a_batch_wider_than_the_sized_chunk() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-wide-batch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    let payload = Bytes::from(vec![0x5Au8; 256 << 10]);
    let record = build_segment_record_with_payload(namespace, 0, payload.clone());
    let record_len = record.len() as u64;
    let path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&path)
            .await
            .expect("create segment file");
        let (written, _) = file.write_all_at(record, 0).await.into();
        written.expect("write segment record");
        file.sync_all().await.expect("flush segment file");
    }

    // One byte per message floors the first read at 64 KiB, a quarter of
    // the batch waiting at offset 0.
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: Some(1),
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: SealedSegmentHandle::default(),
            sealed: false,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };

    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;

    let DiskReadOutcome::Matched {
        fragments, matched, ..
    } = outcome
    else {
        panic!("a batch wider than the first read must still be served");
    };
    assert_eq!(matched, 1);
    let served: u64 = fragments.iter().map(|fragment| fragment.len() as u64).sum();
    assert_eq!(served, record_len);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Fail-closed disk read on a CORRUPT (present-but-undecodable) batch in an
/// EARLIER segment: like a missing/unreadable segment, the walk must stop
/// (`Faulted`) rather than skip past the garbage and serve a LATER
/// segment's valid batch at a higher offset, which would punch a silent gap
/// into the poll. The first segment's file exists and claims persisted bytes
/// but holds non-decodable data; the second segment holds a real batch at
/// offset 5.
#[compio::test]
async fn read_disk_faults_closed_when_earlier_segment_corrupt() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-corrupt-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    // First segment (start_offset 0): garbage bytes that never decode into a
    // complete batch.
    let corrupt_record = vec![0xABu8; 512];
    let corrupt_len = corrupt_record.len() as u64;
    let corrupt_path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&corrupt_path)
            .await
            .expect("create corrupt segment file");
        let (written, _) = file.write_all_at(corrupt_record, 0).await.into();
        written.expect("write corrupt segment record");
        file.sync_all().await.expect("flush corrupt segment file");
    }

    // Second segment (start_offset 5): a valid, matchable batch.
    let later_record = build_segment_record(namespace, 5);
    let later_path = format!("{partition_dir}/{:0>20}.log", 5u64);
    let later_len = later_record.len() as u64;
    {
        let mut file = compio::fs::File::create(&later_path)
            .await
            .expect("create later segment file");
        let (written, _) = file.write_all_at(later_record, 0).await.into();
        written.expect("write later segment record");
        file.sync_all().await.expect("flush later segment file");
    }

    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![
            DiskSegment {
                start_offset: 0,
                persisted: corrupt_len,
                read_state: SealedSegmentHandle::default(),
                sealed: false,
                source: SegmentSource::Local,
            },
            DiskSegment {
                start_offset: 5,
                persisted: later_len,
                read_state: SealedSegmentHandle::default(),
                sealed: false,
                source: SegmentSource::Local,
            },
        ],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };

    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: u64::MAX,
        })
        .await;

    assert!(
        matches!(outcome, DiskReadOutcome::Faulted(DiskFault::Unreadable)),
        "corrupt earlier segment must fault-close, not skip forward to the later segment",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A segment whose bytes decode cleanly but do not match their own
/// `batch_checksum`: bit rot at rest, not a torn write. Unverified, the batch is
/// served and a consumer reads data provably not what was written.
///
/// Detection only, per the operator knob: the poll fails closed and reports, with
/// no attempt to repair.
#[compio::test]
async fn read_disk_faults_closed_on_batch_checksum_mismatch() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-bitrot-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    // Structurally valid with one payload byte flipped, so every length and
    // offset still decodes and only the checksum disagrees.
    let mut record = build_segment_record(namespace, 0);
    let last = record.len() - 1;
    record[last] ^= 0x01;
    let record_len = record.len() as u64;
    let path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&path)
            .await
            .expect("create segment file");
        let (written, _) = file.write_all_at(record, 0).await.into();
        written.expect("write segment record");
        file.sync_all().await.expect("flush segment file");
    }

    let plan = |validate_checksum| DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: SealedSegmentHandle::default(),
            sealed: false,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let query = MessageLookup::Offset {
        offset: 0,
        count: 10,
        ceiling: u64::MAX,
    };

    let outcome = plan(true).read_disk(query).await;
    assert!(
        matches!(outcome, DiskReadOutcome::Faulted(DiskFault::Unreadable)),
        "a batch that fails its own checksum must fault-close"
    );

    // What the opt-out costs. The shipped default is `true` because of it.
    let outcome = plan(false).read_disk(query).await;
    assert!(
        matches!(outcome, DiskReadOutcome::Matched { .. }),
        "verification off is an explicit opt-out: the corrupt batch is served"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A disk plan over one segment of a simulated (file-less) partition that
/// persisted `persisted` bytes.
fn file_less_plan(persisted: u64) -> DiskReadPlan {
    DiskReadPlan {
        partition_dir: PartitionDirResolution::NoFiles,
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted,
            read_state: SealedSegmentHandle::default(),
            sealed: false,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: IggyNamespace::new(1, 1, 0).inner(),
        validate_checksum: true,
    }
}

/// A simulated (file-less) partition has no segment files by design. Until
/// a flush persists anything, the journal is its only tier, so a disk poll
/// must stay `Empty` and the caller serves the journal.
#[compio::test]
async fn read_disk_serves_journal_when_partition_has_no_files() {
    let outcome = file_less_plan(0)
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: u64::MAX,
        })
        .await;

    assert!(
        matches!(outcome, DiskReadOutcome::Empty),
        "file-less (simulated) storage must serve the journal tier, not fault",
    );
}

/// A flush evicts what it persisted from the journal, and a file-less
/// partition cannot read those bytes back. Serving the journal forward
/// would answer a poll below the resident tail with that tail and skip the
/// flushed offsets, so the poll must fail closed.
#[compio::test]
async fn read_disk_faults_closed_when_file_less_partition_flushed() {
    let outcome = file_less_plan(512)
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: u64::MAX,
        })
        .await;

    assert!(
        matches!(outcome, DiskReadOutcome::Faulted(DiskFault::Unreadable)),
        "flushed offsets of a file-less partition must fault-close, not serve the journal",
    );
}

/// A live partition whose dir is transiently unresolvable (mid-rotation)
/// may hold disk-resident data the walk cannot reach; the poll must
/// fault-close instead of letting the journal-forward skip those offsets.
#[compio::test]
async fn read_disk_faults_closed_when_partition_dir_unresolvable() {
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Unresolvable,
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: 512,
            read_state: SealedSegmentHandle::default(),
            sealed: false,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: IggyNamespace::new(1, 1, 0).inner(),
        validate_checksum: true,
    };

    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: u64::MAX,
        })
        .await;

    assert!(
        matches!(outcome, DiskReadOutcome::Faulted(DiskFault::Retryable)),
        "unresolvable dir over file-backed data must fault-close, not serve the journal",
    );
}

/// A sealed-segment poll opens the file once and caches the read fd; a later
/// poll of the same segment reuses the cached descriptor. Proven by
/// unlinking the file after the first read: a fresh open-by-path would now
/// fail, so a successful second read can only come from the cached fd (which
/// reads the still-open, unlinked inode).
#[compio::test]
async fn read_disk_caches_and_reuses_sealed_segment_fd() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-fdcache-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    let record = build_segment_record(namespace, 0);
    let record_len = record.len() as u64;
    let path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&path)
            .await
            .expect("create segment file");
        let (written, _) = file.write_all_at(record, 0).await.into();
        written.expect("write segment record");
        file.sync_all().await.expect("flush segment file");
    }

    let handle = SealedSegmentHandle::default();
    // The pump touches the poll's start segment before cloning its handle
    // into the plan, so a cache-eligible handle is always tracked.
    handle.tracked.set(true);
    assert!(handle.fd.borrow().is_none(), "fd cache slot starts empty");

    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let first = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;
    assert!(
        matches!(first, DiskReadOutcome::Matched { .. }),
        "first sealed poll must match the batch",
    );
    assert!(
        handle.fd.borrow().is_some(),
        "first sealed poll must populate the read-fd cache slot",
    );

    // Unlink the file: a fresh open-by-path would fail now, so the second
    // read succeeding proves the cached fd was reused.
    std::fs::remove_file(&path).expect("unlink segment file");

    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let second = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;
    assert!(
        matches!(second, DiskReadOutcome::Matched { .. }),
        "cached fd must serve the read after the segment path is unlinked",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// An untracked handle (a sealed segment the walk crosses without being the
/// poll's start segment, or a slot evicted mid-poll) opens its file
/// transiently: the read succeeds but no fd is retained, so the sealed LRU
/// cap stays a true bound on resident descriptors.
#[compio::test]
async fn read_disk_does_not_retain_fd_for_untracked_handle() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-untracked-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    let record = build_segment_record(namespace, 0);
    let record_len = record.len() as u64;
    let path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&path)
            .await
            .expect("create segment file");
        let (written, _) = file.write_all_at(record, 0).await.into();
        written.expect("write segment record");
        file.sync_all().await.expect("flush segment file");
    }

    let handle = SealedSegmentHandle::default();
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;
    assert!(
        matches!(outcome, DiskReadOutcome::Matched { .. }),
        "the transient open must still serve the read",
    );
    assert!(
        handle.fd.borrow().is_none(),
        "an untracked handle must not retain the fd",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A sealed-segment poll reloads the dropped sparse index from the `.index`
/// file and resolves the start byte from it, skipping the full-segment scan.
/// Proven by prefixing the `.log` with bytes a scan from position 0 would
/// fault on: only an index that jumps straight to the batch reads it.
#[compio::test]
async fn read_disk_reloads_sealed_index_to_skip_scan() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-idxreload-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    // `.log`: an undecodable prefix (a scan from byte 0 faults on it) then a
    // valid batch at offset 5. `.index`: one sparse entry mapping offset 5
    // to the batch's byte position, so the poll jumps past the prefix.
    let prefix = vec![0xABu8; 512];
    let prefix_len = prefix.len() as u64;
    let batch = build_segment_record(namespace, 5);
    let mut log_bytes = prefix;
    log_bytes.extend_from_slice(&batch);
    let log_len = log_bytes.len() as u64;
    let log_path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&log_path)
            .await
            .expect("create segment log");
        let (written, _) = file.write_all_at(log_bytes, 0).await.into();
        written.expect("write segment log");
        file.sync_all().await.expect("flush segment log");
    }

    let index_bytes = crate::iggy_index::IggyIndexCache::serialize(
        &crate::iggy_index::IggyIndex::new(5, 0, prefix_len),
    );
    let index_path = format!("{partition_dir}/{:0>20}.index", 0u64);
    {
        let mut file = compio::fs::File::create(&index_path)
            .await
            .expect("create segment index");
        let (written, _) = file.write_all_at(index_bytes, 0).await.into();
        written.expect("write segment index");
        file.sync_all().await.expect("flush segment index");
    }

    let handle = SealedSegmentHandle::default();
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: log_len,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        }],
        // Byte 0, exactly what disk_poll_start returns for a sealed segment
        // whose resident index was dropped.
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 5,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;
    assert!(
        matches!(outcome, DiskReadOutcome::Matched { .. }),
        "the reloaded sparse index must skip the prefix; a scan from byte 0 would fault",
    );
    assert!(
        handle.index.borrow().is_some(),
        "the sealed poll must cache the reloaded sparse index",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A sparse index past `SEALED_INDEX_RESIDENT_MAX_BYTES` (a dense flush
/// cadence can make it track every message, hundreds of MB per segment) is
/// binary-searched on file instead of materialized: the poll still resolves
/// the exact start byte (proven by the poison prefix a byte-0 scan would
/// fault on) while the handle's index slot stays empty.
#[compio::test]
async fn read_disk_resolves_oversized_index_without_materializing() {
    let namespace = IggyNamespace::new(1, 1, 0);

    let dir = std::env::temp_dir().join(format!(
        "iggy-read-disk-bigidx-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir)
        .await
        .expect("create temp partition dir");
    let partition_dir = dir.to_string_lossy().into_owned();

    let index_size = crate::iggy_index::IGGY_INDEX_SIZE as u64;
    let entry_count = crate::poll_plan::SEALED_INDEX_RESIDENT_MAX_BYTES / index_size + 1;
    let target_offset = entry_count - 1;

    let prefix = vec![0xABu8; 512];
    let prefix_len = prefix.len() as u64;
    let batch = build_segment_record(namespace, target_offset);
    let mut log_bytes = prefix;
    log_bytes.extend_from_slice(&batch);
    let log_len = log_bytes.len() as u64;
    let log_path = format!("{partition_dir}/{:0>20}.log", 0u64);
    {
        let mut file = compio::fs::File::create(&log_path)
            .await
            .expect("create segment log");
        let (written, _) = file.write_all_at(log_bytes, 0).await.into();
        written.expect("write segment log");
        file.sync_all().await.expect("flush segment log");
    }

    // Every entry below the target points at byte 0 (the poison prefix),
    // so only an exact lower-bound hit on the last entry reads the batch. That
    // entry names the batch, as a written index does.
    let timestamp = BatchHeader::decode(&batch).unwrap().base_timestamp;
    let mut index_bytes =
        Vec::with_capacity(usize::try_from(entry_count * index_size).expect("fits in usize"));
    for entry in 0..entry_count {
        index_bytes.extend_from_slice(&entry.to_le_bytes());
        index_bytes.extend_from_slice(&timestamp.to_le_bytes());
        let position = if entry == target_offset {
            prefix_len
        } else {
            0
        };
        index_bytes.extend_from_slice(&position.to_le_bytes());
    }
    let index_path = format!("{partition_dir}/{:0>20}.index", 0u64);
    {
        let mut file = compio::fs::File::create(&index_path)
            .await
            .expect("create segment index");
        let (written, _) = file.write_all_at(index_bytes, 0).await.into();
        written.expect("write segment index");
        file.sync_all().await.expect("flush segment index");
    }

    let handle = SealedSegmentHandle::default();
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir.clone()),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: log_len,
            read_state: Rc::clone(&handle),
            sealed: true,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };
    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: target_offset,
            count: 1,
            ceiling: u64::MAX,
        })
        .await;
    assert!(
        matches!(outcome, DiskReadOutcome::Matched { .. }),
        "the on-file lower bound must resolve past the poison prefix",
    );
    assert!(
        handle.index.borrow().is_none(),
        "an index past the resident cap must never be materialized",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn given_ordered_segments_when_locating_an_offset_should_pick_the_last_that_starts_at_or_below_it()
{
    let segments =
        [10, 20, 30].map(|start_offset| Segment::new(start_offset, IggyByteSize::default()));

    let located =
        [0, 10, 19, 20, 29, 30, u64::MAX].map(|offset| segment_holding(&segments, offset));

    assert_eq!(located, [0, 0, 0, 1, 1, 2, 2]);
    assert_eq!(segment_holding(&[], 7), 0);
}

#[compio::test]
async fn given_a_cursor_in_a_linked_gap_when_the_store_is_offline_should_read_the_next_segment() {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (_, mut partition) = Box::pin(tiered_origin(root.path(), &store, 1)).await;
    let consumer = PollingConsumer::Consumer(1, 0);
    partition.apply_local_poll_offset(ConsumerKind::Consumer, 1, 103);
    let args = PollingArgs::new(PollingStrategy::next(), 1, true);

    partition.clear_remote_segments();
    let refused = partition
        .build_poll_plan(consumer, &args, true)
        .execute()
        .await;
    assert_eq!(refused.read_error, Some(IggyError::TransientNotAccepted));
    let empty = partition.complete_poll(refused).unwrap();
    assert!(empty.fragments.is_empty());
    assert_eq!(partition.get_consumer_offset(consumer), Some(103));

    attach(&mut partition, store);
    let read = partition
        .build_poll_plan(consumer, &args, true)
        .execute()
        .await;
    assert_eq!(read.last_matching_offset(), Some(104));
    let completion = partition.complete_poll(read).unwrap();
    if let Some(replication) = completion.replication {
        Box::pin(partition.replicate_poll_completion(replication)).await;
    }
    assert_eq!(partition.get_consumer_offset(consumer), Some(104));

    partition.clear_remote_segments();
    for strategy in [PollingStrategy::next(), PollingStrategy::offset(199)] {
        let args = PollingArgs::new(strategy, 2, false);
        let plan = partition.build_poll_plan(consumer, &args, true);
        assert!(!plan.reads_remote());
        let read = plan.execute().await.checked().unwrap();
        let (last, count, bytes) = accepted(&mut partition, read).unwrap();
        assert_eq!(count, 2);
        assert_eq!(BatchHeader::decode(&bytes).unwrap().base_offset, 200);
        assert_eq!(last, Some(201));
    }
}

/// A frame with a 0-byte payload ends where its header ends, so the walk
/// over a segment must serve it, and the frame after it, from that point.
#[compio::test]
async fn given_empty_payloads_on_disk_when_polling_should_serve_each_frame() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = tempfile::tempdir().expect("temp dir");
    let partition_dir = dir.path().to_string_lossy().into_owned();

    let mut batch = IggyMessages::with_capacity(2);
    for payload in [Bytes::new(), Bytes::from_static(b"after")] {
        batch.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(payload.len()).unwrap(),
                ..Default::default()
            },
            payload,
            user_headers: None,
        });
    }
    let mut owned =
        SendMessagesOwned::from_messages(namespace, &batch).expect("build send_messages batch");
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut record = vec![0u8; COMMAND_HEADER_SIZE + owned.blob.len()];
    owned.header.encode_into(&mut record[..COMMAND_HEADER_SIZE]);
    record[COMMAND_HEADER_SIZE..].copy_from_slice(&owned.blob);
    let record_len = record.len() as u64;
    {
        let path = format!("{partition_dir}/{:0>20}.log", 0u64);
        let mut file = compio::fs::File::create(&path)
            .await
            .expect("create segment file");
        let (written, _) = file.write_all_at(record, 0).await.into();
        written.expect("write segment record");
        file.sync_all().await.expect("flush segment file");
    }

    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(partition_dir),
        remote: None,
        object_prefix: None,
        index_fetches: IndexFetchFence::detached(),
        local: LocalReads::default(),
        cache: None,
        next_segment: None,
        cut: false,
        deadline: None,
        request_deadline: None,
        bytes_per_message: None,
        first_batch_limit: None,
        read_settings: crate::remote_segments::ReadPolicy::default(),
        validate_checksum: true,
        segments: vec![DiskSegment {
            start_offset: 0,
            persisted: record_len,
            read_state: SealedSegmentHandle::default(),
            sealed: false,
            source: SegmentSource::Local,
        }],
        start_position: 0,
        start_index_offset: None,
        namespace_raw: namespace.inner(),
    };

    let outcome = plan
        .read_disk(MessageLookup::Offset {
            offset: 0,
            count: 2,
            ceiling: u64::MAX,
        })
        .await;

    let DiskReadOutcome::Matched {
        fragments, matched, ..
    } = outcome
    else {
        panic!("a segment holding an empty payload must be served");
    };
    assert_eq!(matched, 2);
    let served: Vec<u8> = fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    let decoded = decode_batch_slice(&served).expect("the served bytes are a whole batch");
    let payloads: Vec<&[u8]> = decoded.iter().map(|message| message.payload).collect();
    assert_eq!(payloads, [b"".as_slice(), b"after".as_slice()]);
    assert_eq!(decoded.iter().next().unwrap().header.payload_length, 0);
}

#[compio::test]
async fn timestamp_poll_reads_all_batches_sharing_the_requested_stamp() {
    let directory = tempfile::tempdir().unwrap();
    let mut log = Vec::new();
    let mut index = Vec::new();
    for offset in 0..2 {
        let prepare = stamped_segment_prepare(offset + 1, 0, offset, b"message", 9_000);
        index.extend(IggyIndexCache::serialize(&IggyIndex::new(
            offset,
            9_000,
            log.len() as u64,
        )));
        log.extend_from_slice(prepare.body());
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &log).unwrap();
    std::fs::write(directory.path().join("00000000000000000000.index"), index).unwrap();
    let handle = SealedSegmentHandle::default();
    for _ in 0..2 {
        let mut plan = file_less_plan(log.len() as u64);
        plan.partition_dir =
            PartitionDirResolution::Resolved(directory.path().display().to_string());
        plan.segments[0].sealed = true;
        plan.segments[0].read_state = Rc::clone(&handle);
        let result = plan
            .read_disk(MessageLookup::Timestamp {
                timestamp: 9_000,
                first_offset: 0,
                count: 2,
                ceiling: 1,
            })
            .await;
        assert!(matches!(
            result,
            DiskReadOutcome::Matched {
                matched: 2,
                last_matching_offset: Some(1),
                faulted: false,
                ..
            }
        ));
    }
}

#[compio::test]
async fn given_a_local_index_entry_that_names_a_later_batch_when_polling_should_refuse_it() {
    let (directory, mut partition) = Box::pin(partition_with_sealed_segments(&segment_records(
        RECEIVER_OPS,
    )))
    .await;
    let log = std::fs::read(directory.path().join(format!("{:020}.log", 0))).unwrap();
    let first = BatchHeader::decode(&log).unwrap();
    let second_position = first.total_size() as u64;
    let second = BatchHeader::decode(&log[usize::try_from(second_position).unwrap()..]).unwrap();
    assert_eq!((first.base_offset, second.base_offset), (0, 1));

    // Damage after boot: each entry starts the walk at the second batch for a
    // poll that the first batch answers.
    let wrong_offset = IggyIndex::new(first.base_offset, first.base_timestamp, second_position);
    let wrong_timestamp = IggyIndex::new(second.base_offset, 0, second_position);
    let polls = [
        (wrong_offset, PollingStrategy::offset(0)),
        (
            wrong_timestamp,
            PollingStrategy::timestamp(IggyTimestamp::from(first.base_timestamp)),
        ),
    ];
    for (entry, strategy) in polls {
        damage_index(directory.path(), &mut partition, 0, &entry);
        assert_polls_refused(&mut partition, strategy).await;
    }
}

#[compio::test]
async fn given_a_local_index_entry_past_its_segment_when_nothing_follows_should_refuse_the_poll() {
    let (directory, mut partition) = Box::pin(partition_with_sealed_segments(&segment_records(
        2 * BATCHES_PER_SEGMENT,
    )))
    .await;
    let start_offset = BATCHES_PER_SEGMENT;
    assert_eq!(partition.log.segments()[1].start_offset, start_offset);
    // With later bytes, the walk would compare the entry with their first
    // batch and fail the poll there.
    assert_eq!(partition.log.active_segment().size, IggyByteSize::default());
    let segment_end = std::fs::metadata(directory.path().join(format!("{start_offset:020}.log")))
        .unwrap()
        .len();

    for position in [segment_end, u64::MAX] {
        let entry = IggyIndex::new(start_offset, 0, position);
        damage_index(directory.path(), &mut partition, start_offset, &entry);
        assert_polls_refused(&mut partition, PollingStrategy::offset(start_offset)).await;
    }
}

/// Make `entry` the only one in the index of the sealed segment at
/// `start_offset`, and have the next poll read it.
pub(super) fn damage_index(
    directory: &Path,
    partition: &mut IggyPartition<IggyMessageBus>,
    start_offset: u64,
    entry: &IggyIndex,
) {
    std::fs::write(
        directory.join(format!("{start_offset:020}.index")),
        IggyIndexCache::serialize(entry),
    )
    .unwrap();
    partition.log.invalidate_sealed_read_state();
}

async fn assert_polls_refused(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) {
    // The second poll resolves the entry from the index the first kept.
    for _ in 0..2 {
        let args = PollingArgs::new(strategy, 10, false);
        let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
        assert!(matches!(plan.tier, PollTier::Disk { .. }));
        let result = plan.execute().await;
        assert_eq!(result.message_count, 0);
        assert_eq!(result.read_error, Some(IggyError::CannotReadMessage));
        assert_eq!(
            partition.complete_poll(result).err(),
            Some(IggyError::CannotReadMessage)
        );
    }
}
