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

mod direct;

use super::*;
use crate::iggy_partition::tests::checksummed_segment_prepare;
use bytes::Bytes;
use compio::io::AsyncWriteAtExt;
use iggy_binary_protocol::consensus::PrepareHeader;
use iggy_binary_protocol::linked::mark_linked;
use server_common::disk_io::DataFile;
use server_common::iobuf::Owned;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::IggyNamespace;

#[test]
fn given_a_disk_match_before_the_journal_when_continuing_should_verify_its_gap_marker() {
    for (gap_start, corrupt, expected) in [
        (Some(2), false, true),
        (Some(1), false, false),
        (Some(3), false, false),
        (Some(2), true, false),
        (None, false, false),
    ] {
        let mut prepare = checksummed_segment_prepare(3, 0, 50, b"record");
        let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
        if let Some(gap_start) = gap_start {
            mark_linked(body, LinkedStart::AfterGap { gap_start }).unwrap();
        }
        if corrupt {
            *body.last_mut().unwrap() ^= 1;
        }
        let tail = ResidentTailSnapshot {
            continuation_offset: Some(50),
            entries: vec![prepare.into_frozen()],
            ..ResidentTailSnapshot::default()
        };
        let continuation = tail.straddle_continuation(1, 3, 52);
        assert_eq!(continuation.is_some(), expected);
        if let Some(continuation) = continuation {
            let (_, last, count) = tail.select(continuation).unwrap();
            assert_eq!((last, count), (Some(50), 1));
        }
    }
}

#[test]
fn byte_limit_rewrites_whole_and_split_batches_with_valid_checksums() {
    const PAYLOAD: &[u8] = b"payload";
    let mut messages = IggyMessages::with_capacity(2);
    for _ in 0..2 {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(PAYLOAD.len()).unwrap(),
                ..Default::default()
            },
            payload: Bytes::from_static(PAYLOAD),
            user_headers: None,
        });
    }
    let mut batch =
        SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
    batch.header.base_offset = 42;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let mut bytes = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut bytes);
    bytes[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    let one_message = POLL_RESPONSE_HEADER_SIZE
        + BATCH_HEADER_SIZE
        + batch::BATCH_MESSAGE_HEADER_SIZE
        + PAYLOAD.len();
    // The first message passes any budget, but never `max_bytes`.
    let limits = [
        (one_message, usize::MAX),
        (usize::MAX, one_message),
        (usize::MAX, 0),
    ];
    for split in [false, true] {
        for (max_bytes, budget) in limits {
            let source: Frozen<4096> = Owned::copy_from_slice(&bytes).into();
            let mut fragments = PollFragments::new();
            if split {
                fragments.push(Fragment::whole(source.slice(..BATCH_HEADER_SIZE)));
                fragments.push(Fragment::whole(source.slice(BATCH_HEADER_SIZE..)));
            } else {
                fragments.push(Fragment::whole(source));
            }
            let result = PollPlan {
                context: PollContext {
                    history: PollHistoryId::default(),
                    consumer: PollingConsumer::Consumer(0, 0),
                    auto_commit: true,
                    owner: None,
                    _group_poll: None,
                    peer_first_segment: None,
                    peer_segments: None,
                },
                commit_offset: 99,
                tier: PollTier::Resident {
                    truncated: false,
                    fragments,
                    last_matching_offset: Some(43),
                    message_count: 2,
                },
            }
            .execute_resident();
            let (result, limited) = result.limit_bytes(max_bytes, budget, || false).unwrap();
            assert!(limited);
            assert_eq!(result.message_count(), 1);
            assert_eq!(result.last_matching_offset, Some(42));
            assert_eq!(result.commit_offset, 99);
            let bytes: Vec<u8> = result
                .fragments
                .into_iter()
                .flat_map(|fragment| fragment.into_frozen().to_vec())
                .collect();
            assert_eq!(bytes.len() + POLL_RESPONSE_HEADER_SIZE, one_message);
            let header = BatchHeader::decode(&bytes).unwrap();
            assert_eq!(header.base_offset, 42);
            assert_eq!(header.message_count, 1);
            assert_eq!(header.total_size(), bytes.len());
            assert_eq!(
                header.batch_checksum,
                header.checksum_for_blob(&bytes[BATCH_HEADER_SIZE..])
            );
        }
    }
}

/// Write a sealed-segment index file too large to materialize
/// (`entry_count * IGGY_INDEX_SIZE > SEALED_INDEX_RESIDENT_MAX_BYTES`), so
/// `resolve_index_start` takes the file-backed lookup path the offset
/// cursor memoizes. Entry `i` maps offset `i * 10` to position `i * 100`.
async fn write_oversized_index(dir: &std::path::Path, start_offset: u64) -> u64 {
    let entry_count =
        SEALED_INDEX_RESIDENT_MAX_BYTES / crate::iggy_index::IGGY_INDEX_SIZE as u64 + 1;
    let mut bytes = Vec::with_capacity(
        usize::try_from(entry_count).unwrap() * crate::iggy_index::IGGY_INDEX_SIZE,
    );
    for i in 0..entry_count {
        bytes.extend_from_slice(&crate::iggy_index::IggyIndexCache::serialize(
            &IggyIndex::new(i * 10, i + 1, i * 100),
        ));
    }
    let path = format!("{}/{:0>20}.index", dir.display(), start_offset);
    let mut file = compio::fs::File::create(&path).await.expect("create index");
    let (written, _) = file.write_all_at(bytes, 0).await.into();
    written.expect("write index");
    file.sync_all().await.expect("sync index");
    entry_count
}

#[test]
fn given_failures_in_a_row_when_remembering_should_double_the_backoff_up_to_the_maximum() {
    assert_eq!(remote_failure_backoff(1), REMOTE_FAILURE_BACKOFF_MIN);
    assert_eq!(remote_failure_backoff(2), REMOTE_FAILURE_BACKOFF_MIN * 2);
    assert_eq!(remote_failure_backoff(4), REMOTE_FAILURE_BACKOFF_MIN * 8);
    assert_eq!(remote_failure_backoff(10), REMOTE_FAILURE_BACKOFF_MAX);
    assert_eq!(remote_failure_backoff(u32::MAX), REMOTE_FAILURE_BACKOFF_MAX);
}

fn sizing_plan(bytes_per_message: Option<u32>, widest_batch_bytes: u64) -> DiskReadPlan {
    let read_settings = ReadPolicy::default();
    read_settings.note_batch(widest_batch_bytes);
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
        bytes_per_message,
        first_batch_limit: None,
        read_settings,
        segments: Vec::new(),
        start_position: 0,
        start_index_offset: None,
        namespace_raw: 0,
        validate_checksum: false,
    }
}

/// A batch is the unit the walk can consume, so a count-derived estimate
/// that lands under one decodes nothing and pays the quadrupling re-read.
/// A poll one message short of a producer's batch was the worst case,
/// reading about five times what a flat megabyte would have.
#[test]
fn chunk_len_never_lands_under_a_whole_batch() {
    let batch = COMMAND_HEADER_SIZE as u64 + 1000 * 1000;
    let mean = u32::try_from(batch / 1000).expect("mean fits");
    let plan = sizing_plan(Some(mean), batch);

    assert!(plan.chunk_len(999, u64::MAX) >= batch);
    assert!(plan.chunk_len(500, u64::MAX) >= batch);
    assert!(plan.chunk_len(1, u64::MAX) >= batch);
    // The floor never pushes a read above what an unsized poll would take.
    assert_eq!(
        sizing_plan(Some(mean), 4 << 20).chunk_len(1, u64::MAX),
        DISK_POLL_CHUNK_MAX
    );
    // A count wide enough to matter still wins over the floor.
    assert_eq!(
        sizing_plan(Some(10), 2048).chunk_len(1000, u64::MAX),
        DISK_POLL_CHUNK_MIN
    );
}

#[test]
fn chunk_len_sizes_the_first_read_from_the_requested_count() {
    let plan = |bytes_per_message| sizing_plan(bytes_per_message, 0);

    // Nothing committed yet, so nothing bridges a count to bytes.
    assert_eq!(plan(None).chunk_len(1000, u64::MAX), DISK_POLL_CHUNK_MAX);
    // A thousand small messages used to read a megabyte to return 150 KB.
    assert_eq!(
        plan(Some(150)).chunk_len(1000, u64::MAX),
        150 * 1000 + COMMAND_HEADER_SIZE as u64
    );
    // The floor keeps a poll for a few messages off a read per batch, the
    // ceiling is what every poll read before it was sized at all.
    assert_eq!(plan(Some(150)).chunk_len(1, u64::MAX), DISK_POLL_CHUNK_MIN);
    assert_eq!(
        plan(Some(64 << 10)).chunk_len(1000, u64::MAX),
        DISK_POLL_CHUNK_MAX
    );
    // Wide messages and a wide count must clamp, never wrap.
    assert_eq!(
        plan(Some(u32::MAX)).chunk_len(u32::MAX, u64::MAX),
        DISK_POLL_CHUNK_MAX
    );
}

#[test]
fn a_reply_byte_limit_caps_the_first_read_but_not_the_run_in_front_of_it() {
    const REPLY_BYTES: usize = 100 << 10;
    let plan = sizing_plan(Some(1000), 0);
    let mut walk = DiskWalk::starting_at(0, 0);
    walk.max_selected_bytes = REPLY_BYTES;
    // A thousand messages of a kilobyte do not fit the reply.
    assert_eq!(plan.next_chunk_len(&walk, 1000), REPLY_BYTES as u64);
    // The sparse index resolved an entry 500 messages before the target.
    walk.skipped = 500;
    assert_eq!(
        plan.next_chunk_len(&walk, 1000),
        REPLY_BYTES as u64 + 500 * 1000
    );
    // Without a mean size the run has no width, so the reply caps nothing.
    assert_eq!(
        sizing_plan(None, 0).next_chunk_len(&walk, 1000),
        DISK_POLL_CHUNK_MAX
    );
}

#[compio::test]
async fn given_a_local_segment_when_opening_should_check_the_remote_fallback_only_if_missing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("segment.log");
    let path = path.to_str().unwrap();
    std::fs::write(path, []).unwrap();
    let plan = sizing_plan(None, 0);
    let checks = Cell::new(0);
    let has_fallback = || {
        checks.set(checks.get() + 1);
        true
    };

    let file = plan
        .open_segment_with_retry(path, has_fallback)
        .await
        .unwrap();
    drop(file);
    assert_eq!(checks.get(), 0);
    std::fs::remove_file(path).unwrap();
    assert!(matches!(
        plan.open_segment_with_retry(path, has_fallback).await,
        Err(std::io::ErrorKind::NotFound)
    ));
    assert_eq!(checks.get(), 1);
}

#[cfg(feature = "poll-diagnostics")]
#[compio::test]
async fn read_accounting_includes_failed_retry_attempts() {
    let directory = tempfile::tempdir().unwrap();
    let file = compio::fs::File::create(directory.path().join("empty.log"))
        .await
        .unwrap();
    let mut walk = DiskWalk::starting_at(0, 0);
    assert!(matches!(
        sizing_plan(None, 0)
            .read_chunk_with_retry(
                &LocalFile::uncached(DataFile::Buffered(file)),
                64,
                &mut walk,
                None,
                None
            )
            .await,
        Err(DiskFault::Retryable)
    ));
    assert_eq!(walk.chunk_reads, 3);
    assert_eq!(walk.requested_bytes, 192);
    assert_eq!(walk.matched, 0);
}

#[cfg(feature = "poll-diagnostics")]
#[compio::test]
async fn incomplete_batch_reread_keeps_its_exact_length_for_the_walk() {
    const BATCH_COUNT: u32 = 4;
    let directory = tempfile::tempdir().unwrap();
    let length = disk_batch(128 << 10, 0).len();
    let mut records = Vec::with_capacity(length * BATCH_COUNT as usize);
    for offset in 0..BATCH_COUNT {
        records.extend_from_slice(&disk_batch(128 << 10, u64::from(offset)));
    }
    let mut file = compio::fs::File::create(directory.path().join("batches.log"))
        .await
        .unwrap();
    let (written, _) = file.write_all_at(records, 0).await.into();
    written.unwrap();
    let file = compio::fs::File::open(directory.path().join("batches.log"))
        .await
        .unwrap();
    let plan = sizing_plan(Some(1), 0);
    let mut walk = DiskWalk::starting_at(0, 0);
    assert!(matches!(
        plan.walk_segment(
            &SegmentBytes::File(LocalFile::uncached(DataFile::Buffered(file.clone())), None),
            MessageLookup::Offset {
                offset: 0,
                count: BATCH_COUNT,
                ceiling: u64::MAX
            },
            BATCH_COUNT,
            length as u64 * u64::from(BATCH_COUNT),
            &mut walk,
            None
        )
        .await,
        SegmentWalk::Done
    ));
    assert_eq!(walk.matched, BATCH_COUNT);
    assert_eq!(walk.chunk_reads, BATCH_COUNT + 1);
    assert_eq!(
        walk.requested_bytes,
        DISK_POLL_CHUNK_MIN + length as u64 * u64::from(BATCH_COUNT)
    );
}

#[cfg(feature = "poll-diagnostics")]
#[compio::test]
async fn oversized_batch_does_not_widen_later_reads_or_the_next_segment() {
    const SMALL_BATCHES: u64 = 16;
    for separate_segments in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut wide = disk_batch(3 << 20, 0);
        let wide_length = wide.len() as u64;
        let mut tail = Vec::new();
        for offset in 1..=SMALL_BATCHES {
            tail.extend_from_slice(&disk_batch(128 << 10, offset));
        }
        let segments = if separate_segments {
            vec![wide, tail]
        } else {
            wide.extend_from_slice(&tail);
            vec![wide]
        };
        let plan = sizing_plan(Some(1), 0);
        let mut walk = DiskWalk::starting_at(0, 0);
        for (index, records) in segments.into_iter().enumerate() {
            let path = directory.path().join(format!("{index}.log"));
            std::fs::write(&path, &records).unwrap();
            let file = compio::fs::File::open(path).await.unwrap();
            walk.position = 0;
            assert!(matches!(
                plan.walk_segment(
                    &SegmentBytes::File(
                        LocalFile::uncached(DataFile::Buffered(file.clone())),
                        None
                    ),
                    MessageLookup::Offset {
                        offset: 0,
                        count: 2,
                        ceiling: u64::MAX
                    },
                    2,
                    records.len() as u64,
                    &mut walk,
                    None,
                )
                .await,
                SegmentWalk::Done
            ));
        }
        assert_eq!(walk.matched, 2);
        assert_eq!(walk.chunk_reads, 3);
        assert_eq!(
            walk.requested_bytes,
            DISK_POLL_CHUNK_MIN + wide_length + DISK_POLL_CHUNK_MAX,
            "one oversized batch must not raise subsequent reads above the chunk ceiling"
        );
    }
}

fn disk_batch(payload_length: u32, offset: u64) -> Vec<u8> {
    disk_batch_of(1, payload_length, offset)
}

/// One stored batch of `count` messages of `payload_length` bytes, the
/// first at `offset`.
fn disk_batch_of(count: usize, payload_length: u32, offset: u64) -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(count);
    for _ in 0..count {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length,
                ..Default::default()
            },
            payload: Bytes::from(vec![1; usize::try_from(payload_length).unwrap()]),
            user_headers: None,
        });
    }
    let mut batch =
        SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
    batch.header.base_offset = offset;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let mut record = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut record);
    record[COMMAND_HEADER_SIZE..].copy_from_slice(&batch.blob);
    record
}

fn offset_query(offset: u64) -> MessageLookup {
    MessageLookup::Offset {
        offset,
        count: 1,
        ceiling: u64::MAX,
    }
}

#[compio::test]
async fn sealed_offset_cursor_answers_in_interval_polls_without_the_index_file() {
    let dir = std::env::temp_dir().join(format!(
        "iggy-poll-cursor-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos(),
    ));
    compio::fs::create_dir_all(&dir).await.expect("create dir");
    write_oversized_index(&dir, 0).await;

    let handle: SealedSegmentHandle = Rc::new(SealedSegmentReadState::default());
    let segment = DiskSegment {
        start_offset: 0,
        persisted: u64::MAX,
        read_state: Rc::clone(&handle),
        sealed: true,
        source: SegmentSource::Local,
    };
    let plan = DiskReadPlan {
        partition_dir: PartitionDirResolution::Resolved(dir.display().to_string()),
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
        read_settings: ReadPolicy::default(),
        segments: Vec::new(),
        start_position: 0,
        start_index_offset: None,
        namespace_raw: 0,
        validate_checksum: false,
    };
    let partition_dir = dir.display().to_string();

    // First poll pays the on-file lookup and memoizes entry 2's interval
    // [20, 30): offset 25 resolves to entry 2 (offset 20 -> position 200).
    let first = plan
        .resolve_index_start(&segment, offset_query(25), &partition_dir, usize::MAX)
        .await;
    // The entry offset rides along so the caller can size its first read
    // to cover the run between that entry and the requested offset.
    assert_eq!(first, Ok(Some(IggyIndex::new(20, 3, 200))));
    assert!(matches!(
        handle.index_interval.get(),
        Some(IndexInterval { entry, valid_until: 30 })
            if entry == IggyIndex::new(20, 3, 200)
    ));

    handle.continuation.set(Some(Continuation {
        offset: 26,
        position: 250,
    }));
    // Delete the index file: an in-interval re-poll must still resolve
    // (proof the cursor answered with zero index-file reads)...
    std::fs::remove_dir_all(&dir).expect("remove dir");
    let in_interval = plan
        .resolve_index_start(&segment, offset_query(29), &partition_dir, usize::MAX)
        .await;
    assert_eq!(in_interval, Ok(Some(IggyIndex::new(20, 3, 200))));

    // ...while an offset past the interval misses the cursor, reaches for
    // the (now gone) file, and falls back to the byte-0 scan.
    let past_interval = plan
        .resolve_index_start(&segment, offset_query(30), &partition_dir, usize::MAX)
        .await;
    assert_eq!(past_interval, Ok(None));
}

// Resident execution passes already selected bytes through unchanged.
// The snapshot test needs a nonempty payload but does not decode messages.
fn placeholder_fragments() -> PollFragments<4096> {
    let mut fragments = PollFragments::new();
    fragments.push(crate::types::Fragment::whole(
        Owned::<4096>::zeroed(8).into(),
    ));
    fragments
}

#[test]
fn resident_read_returns_snapshot_facts() {
    let snapshot_history = PollHistoryId::default();
    let partition_commit_offset = 42;
    let last_selected_offset = 5;
    let consumer_id = 7;
    let partition_id = 0;
    let resident_plan = PollPlan {
        commit_offset: partition_commit_offset,
        context: PollContext {
            owner: None,
            _group_poll: None,
            peer_first_segment: None,
            peer_segments: None,
            history: snapshot_history,
            consumer: PollingConsumer::Consumer(consumer_id, partition_id),
            auto_commit: true,
        },
        tier: PollTier::Resident {
            truncated: false,
            fragments: placeholder_fragments(),
            last_matching_offset: Some(last_selected_offset),
            message_count: 1,
        },
    };
    assert!(!resident_plan.needs_off_pump_io());

    // Reading preserves both the partition frontier and the last selected
    // message offset. These are snapshot facts awaiting owner acceptance.
    let read_result = resident_plan.execute_resident();
    assert_eq!(read_result.context.history, snapshot_history);
    assert_eq!(read_result.commit_offset, partition_commit_offset);
    assert_eq!(read_result.last_matching_offset, Some(last_selected_offset));
    assert!(!read_result.fragments.is_empty());
}

#[test]
fn empty_read_returns_no_progress() {
    let consumer_id = 7;
    let partition_id = 0;
    let empty_plan = PollPlan {
        commit_offset: 9,
        context: PollContext {
            owner: None,
            _group_poll: None,
            peer_first_segment: None,
            peer_segments: None,
            history: PollHistoryId::default(),
            consumer: PollingConsumer::Consumer(consumer_id, partition_id),
            auto_commit: true,
        },
        tier: PollTier::Empty,
    };

    // Automatic commits are enabled, but no matching message means there
    // is no selected offset for the owner to apply as consumer progress.
    let read_result = empty_plan.execute_resident();
    assert!(read_result.fragments.is_empty());
    assert_eq!(read_result.last_matching_offset, None);
}
#[compio::test]
async fn deferred_disk_result_enforces_byte_limits_and_reports_faults_at_their_offset() {
    for corrupt_tail in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut bytes = disk_batch(10, 0);
        let first_batch_bytes = bytes.len();
        let mut tail = disk_batch(10, 9);
        if corrupt_tail {
            *tail.last_mut().unwrap() ^= 1;
        }
        bytes.extend(tail);
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let plan = |offset, count| PollPlan {
            context: PollContext {
                history: PollHistoryId::default(),
                consumer: PollingConsumer::Consumer(0, 0),
                auto_commit: true,
                owner: None,
                _group_poll: None,
                peer_first_segment: None,
                peer_segments: None,
            },
            commit_offset: 9,
            tier: PollTier::Disk {
                query: MessageLookup::Offset {
                    offset,
                    count,
                    ceiling: 9,
                },
                resident_tail: ResidentTailSnapshot::default(),
                disk: DiskReadPlan {
                    partition_dir: PartitionDirResolution::Resolved(
                        directory.path().display().to_string(),
                    ),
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
                    read_settings: ReadPolicy::default(),
                    segments: vec![DiskSegment {
                        start_offset: 0,
                        persisted: bytes.len() as u64,
                        read_state: Rc::default(),
                        sealed: false,
                        source: SegmentSource::Local,
                    }],
                    start_position: 0,
                    start_index_offset: None,
                    namespace_raw: 0,
                    validate_checksum: true,
                },
            },
        };
        let result = plan(0, 2).execute_with_limit(1 << 20, usize::MAX).await;
        if corrupt_tail {
            // The valid prefix is served, and the poll that starts at the
            // corrupt batch reports it, so the error names its offset.
            assert_eq!(result.message_count(), 1);
            assert!(result.truncated());
            let result = result.checked().expect("a prefix before a fault is served");
            assert_eq!(result.last_matching_offset, Some(0));
            assert!(matches!(
                plan(9, 1)
                    .execute_with_limit(1 << 20, usize::MAX)
                    .await
                    .checked(),
                Err(IggyError::CannotReadMessage)
            ));
            std::fs::remove_file(directory.path().join("00000000000000000000.log")).unwrap();
            assert!(
                matches!(
                    plan(0, 2)
                        .execute_with_limit(1 << 20, usize::MAX)
                        .await
                        .checked(),
                    Err(IggyError::TransientNotAccepted)
                ),
                "a segment that cannot be opened now is retried, not reported"
            );
        } else {
            assert_eq!(
                result.message_count(),
                2,
                "sparse offsets count as two messages"
            );
            assert!(!result.truncated());
            let (result, limited) = result
                .checked()
                .unwrap()
                .limit_bytes(
                    POLL_RESPONSE_HEADER_SIZE + first_batch_bytes,
                    usize::MAX,
                    || false,
                )
                .unwrap();
            assert!(limited);
            assert_eq!(result.message_count(), 1);
            assert_eq!(result.last_matching_offset, Some(0));
            assert_eq!(result.commit_offset, 9);
        }
    }
}

#[compio::test]
async fn deferred_disk_budget_admits_the_batch_that_holds_the_first_match() {
    // The batch is wider than the chunk and the whole budget. Refusing it
    // failed the same offset on every retry, so the consumer stalled.
    let directory = tempfile::tempdir().unwrap();
    let bytes = disk_batch(2 << 20, 0);
    let path = directory.path().join("batch.log");
    std::fs::write(&path, &bytes).unwrap();
    let file = compio::fs::File::open(path).await.unwrap();
    let plan = sizing_plan(Some(1), 0);
    let mut walk = DiskWalk::starting_at(0, 0);
    walk.max_bytes = 1 << 20;
    plan.walk_segment(
        &SegmentBytes::File(LocalFile::uncached(DataFile::Buffered(file.clone())), None),
        offset_query(0),
        1,
        bytes.len() as u64,
        &mut walk,
        None,
    )
    .await;
    assert_eq!(walk.matched, 1);
    assert_eq!(walk.last_matching_offset, Some(0));
    assert_eq!(
        walk.fragments.iter().map(Fragment::len).sum::<usize>(),
        bytes.len()
    );
}

#[compio::test]
async fn a_byte_limited_disk_walk_serves_the_prefix_it_already_read() {
    // The budget runs out before the data does. Before this was fixed the
    // walk threw away every batch it had matched, so the consumer polled
    // the same offset again and was refused again.
    const BATCHES: u32 = 512;
    let directory = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    for offset in 0..u64::from(BATCHES) {
        bytes.extend(disk_batch(16 << 10, offset));
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
    let plan = PollPlan {
        context: PollContext {
            history: PollHistoryId::default(),
            consumer: PollingConsumer::Consumer(0, 0),
            auto_commit: true,
            owner: None,
            _group_poll: None,
            peer_first_segment: None,
            peer_segments: None,
        },
        commit_offset: u64::from(BATCHES) - 1,
        tier: PollTier::Disk {
            query: MessageLookup::Offset {
                offset: 0,
                count: BATCHES,
                ceiling: u64::from(BATCHES) - 1,
            },
            resident_tail: ResidentTailSnapshot::default(),
            disk: DiskReadPlan {
                partition_dir: PartitionDirResolution::Resolved(
                    directory.path().display().to_string(),
                ),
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
                read_settings: ReadPolicy::default(),
                segments: vec![DiskSegment {
                    start_offset: 0,
                    persisted: bytes.len() as u64,
                    read_state: Rc::default(),
                    sealed: false,
                    source: SegmentSource::Local,
                }],
                start_position: 0,
                start_index_offset: None,
                namespace_raw: 0,
                validate_checksum: true,
            },
        },
    };
    let result = plan.execute_with_limit(4608 << 10, usize::MAX).await;
    let served = result.message_count();
    assert!(
        served > 0 && served < BATCHES,
        "expected a partial prefix, got {served} of {BATCHES}"
    );
    assert_eq!(result.last_matching_offset, Some(u64::from(served) - 1));
    assert!(result.truncated());
    let result = result
        .checked()
        .expect("a byte-limited prefix is serveable");
    assert_eq!(result.message_count(), served);
}

#[compio::test]
async fn a_disk_walk_with_budget_left_reads_on_in_smaller_chunks() {
    // The walk stopped at the first chunk that did not fit whole, so a poll
    // served about a quarter of what its budget holds and fell short of its
    // count while more messages waited on disk.
    const BATCHES: u32 = 512;
    const WALK_BUDGET: usize = 4608 << 10;
    let directory = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    for offset in 0..u64::from(BATCHES) {
        bytes.extend(disk_batch(16 << 10, offset));
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();

    let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
        .execute_with_limit(WALK_BUDGET, usize::MAX)
        .await;

    assert!(result.truncated());
    assert!(
        result.encoded_bytes() >= WALK_BUDGET * 3 / 4,
        "served {} bytes of a {WALK_BUDGET} byte budget",
        result.encoded_bytes()
    );
}

#[compio::test]
async fn a_disk_walk_over_batches_wider_than_a_chunk_fills_its_count() {
    // Batches of 100, 200 and 300 messages of 20 KB are two to six times
    // the chunk ceiling, the shape a poll of 500 messages with a 16 MiB
    // reply reads. The last batch matches in part and is read whole.
    const COUNT: u32 = 500;
    let directory = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    let mut offset = 0;
    for batch in [100, 200, 300] {
        bytes.extend(disk_batch_of(batch, 20_000, offset));
        offset += batch as u64;
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
    let max_bytes = 16 << 20;

    let result = deferred_disk_poll(directory.path(), bytes.len(), COUNT)
        .execute_with_limit(max_bytes - (2 << 20), max_bytes - POLL_RESPONSE_HEADER_SIZE)
        .await;

    assert_eq!(result.message_count(), COUNT);
    assert!(!result.truncated());
}

#[compio::test]
async fn deferred_disk_read_reads_at_most_one_record_past_max_bytes() {
    // The walk budget alone admitted a second chunk, so a read fetched
    // nearly twice what its reply kept and the next poll read it again.
    const BATCHES: u32 = 64;
    let directory = tempfile::tempdir().unwrap();
    let record = disk_batch(128 << 10, 0).len();
    let mut bytes = Vec::with_capacity(record * BATCHES as usize);
    for offset in 0..u64::from(BATCHES) {
        bytes.extend(disk_batch(128 << 10, offset));
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
    let max_selected_bytes = DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE;
    let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
        .execute_with_limit(DEFAULT_WALK_BUDGET, max_selected_bytes)
        .await;
    assert!(result.truncated());
    assert!(
        result.encoded_bytes() <= max_selected_bytes + record,
        "read {} bytes for a reply that keeps {max_selected_bytes}",
        result.encoded_bytes()
    );
    let (reply, limited) = result
        .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || false)
        .unwrap();
    assert!(limited);
    assert_eq!(reply.message_count() as usize, max_selected_bytes / record);
}

#[compio::test]
async fn deferred_disk_read_returns_a_record_above_max_bytes_alone() {
    // The reply refuses such a record with `InvalidSizeBytes`, and the SDK
    // then fetches it alone with no byte limit. Both reads must hold it
    // whole, or its partition stalls.
    const BATCHES: u32 = 16;
    let directory = tempfile::tempdir().unwrap();
    let mut bytes = disk_batch(2 << 20, 0);
    let oversized = bytes.len();
    for offset in 1..u64::from(BATCHES) {
        bytes.extend(disk_batch(16 << 10, offset));
    }
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();

    let result = deferred_disk_poll(directory.path(), bytes.len(), BATCHES)
        .execute_with_limit(
            DEFAULT_WALK_BUDGET,
            DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE,
        )
        .await;
    assert_eq!(result.message_count(), 1);
    assert_eq!(result.encoded_bytes(), oversized);
    assert!(matches!(
        result.limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || false),
        Err(IggyError::InvalidSizeBytes)
    ));

    let (alone, _) = deferred_disk_poll(directory.path(), bytes.len(), 1)
        .execute_with_limit(
            DEFAULT_WALK_BUDGET,
            DEFAULT_MAX_READ_BYTES - POLL_RESPONSE_HEADER_SIZE,
        )
        .await
        .limit_bytes(u32::MAX as usize, DEFAULT_MAX_READ_BYTES, || false)
        .unwrap();
    assert_eq!(alone.message_count(), 1);
    assert_eq!(alone.encoded_bytes(), oversized);
}

#[compio::test]
async fn given_an_oversized_first_record_when_allowed_should_return_it_alone_in_one_reply() {
    // A record above `max_bytes` was refused, so every client needed a
    // second read alone, and under `OnRead` a second read that commits.
    let directory = tempfile::tempdir().unwrap();
    let mut bytes = disk_batch(2 << 20, 0);
    let oversized = bytes.len();
    bytes.extend(disk_batch(16 << 10, 1));
    std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
    let read = || {
        deferred_disk_poll(directory.path(), bytes.len(), 2).execute_with_limit(
            DEFAULT_WALK_BUDGET,
            DEFAULT_MAX_BYTES - POLL_RESPONSE_HEADER_SIZE,
        )
    };

    let (reply, limited) = read()
        .await
        .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || true)
        .unwrap();

    assert_eq!(reply.message_count(), 1, "the oversized record comes alone");
    assert_eq!(reply.encoded_bytes(), oversized);
    assert!(limited);
    let mut asked = false;
    assert!(matches!(
        read()
            .await
            .limit_bytes(DEFAULT_MAX_BYTES, DEFAULT_MAX_READ_BYTES, || {
                asked = true;
                false
            }),
        Err(IggyError::InvalidSizeBytes)
    ));
    assert!(
        asked,
        "the caller decides only when the first record does not fit"
    );
}

/// The SDK's default `max_bytes`, the server's default read reservation,
/// and the third of it that the walk of a deferred disk read may hold.
const DEFAULT_MAX_BYTES: usize = 1 << 20;
const DEFAULT_MAX_READ_BYTES: usize = 16 << 20;
const DEFAULT_WALK_BUDGET: usize = DEFAULT_MAX_READ_BYTES / 3;

#[compio::test]
async fn given_a_limit_on_the_first_batch_when_it_is_wider_should_read_nothing_of_the_poll() {
    const SMALL: u32 = 1 << 10;
    const WIDE: u32 = 3 << 20;
    let wide_bytes = disk_batch(WIDE, 0).len();
    // (payloads, limit, messages read, whether the limit stopped the read)
    let cases = [
        (vec![WIDE, SMALL], None, 2, false),
        (vec![WIDE, SMALL], Some(wide_bytes), 2, false),
        (vec![WIDE, SMALL], Some(wide_bytes - 1), 0, true),
        // Only the batch of the first match is under the limit.
        (vec![SMALL, WIDE], Some(wide_bytes - 1), 2, false),
        // Whole in the first chunk, and still over the limit.
        (vec![40 << 10, SMALL], Some(32 << 10), 0, true),
        (vec![40 << 10, SMALL], Some(48 << 10), 2, false),
    ];
    for (payloads, limit, messages, over_limit) in cases {
        let case = format!("payloads {payloads:?}, limit {limit:?}");
        let directory = tempfile::tempdir().unwrap();
        let bytes: Vec<u8> = (0..)
            .zip(&payloads)
            .flat_map(|(offset, payload)| disk_batch(*payload, offset))
            .collect();
        std::fs::write(directory.path().join("00000000000000000000.log"), &bytes).unwrap();
        let plan = deferred_disk_poll(directory.path(), bytes.len(), 2);
        let PollTier::Disk { disk, .. } = &plan.tier else {
            panic!("a disk poll");
        };
        let policy = disk.read_settings.clone();

        let result = plan
            .with_first_batch_limit(limit)
            .execute_with_limit(8 << 20, usize::MAX)
            .await;

        assert_eq!(result.first_batch_over_limit(), over_limit, "{case}");
        assert_eq!(result.message_count(), messages, "{case}");
        // Whoever does not read again with more must not take it for the
        // end of the log.
        assert_eq!(result.checked().is_err(), over_limit, "{case}");
        let fetched = !over_limit || payloads[0] != WIDE;
        let widest = disk_batch(*payloads.iter().max().unwrap(), 0).len();
        let read = if fetched { widest as u64 } else { 0 };
        assert_eq!(policy.widest_batch(), read, "{case}");
    }
}

/// A poll from offset 0 over the one segment in `directory`, for a
/// partition without stats.
fn deferred_disk_poll(directory: &std::path::Path, persisted: usize, count: u32) -> PollPlan {
    PollPlan {
        context: PollContext {
            history: PollHistoryId::default(),
            consumer: PollingConsumer::Consumer(0, 0),
            auto_commit: true,
            owner: None,
            _group_poll: None,
            peer_first_segment: None,
            peer_segments: None,
        },
        commit_offset: u64::MAX,
        tier: PollTier::Disk {
            query: MessageLookup::Offset {
                offset: 0,
                count,
                ceiling: u64::MAX,
            },
            resident_tail: ResidentTailSnapshot::default(),
            disk: DiskReadPlan {
                partition_dir: PartitionDirResolution::Resolved(directory.display().to_string()),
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
                read_settings: ReadPolicy::default(),
                segments: vec![DiskSegment {
                    start_offset: 0,
                    persisted: persisted as u64,
                    read_state: Rc::default(),
                    sealed: false,
                    source: SegmentSource::Local,
                }],
                start_position: 0,
                start_index_offset: None,
                namespace_raw: 0,
                validate_checksum: true,
            },
        },
    }
}

fn resident(fragments: PollFragments) -> PollReadResult {
    PollPlan {
        context: PollContext {
            history: PollHistoryId::default(),
            consumer: PollingConsumer::Consumer(0, 0),
            auto_commit: true,
            owner: None,
            _group_poll: None,
            peer_first_segment: None,
            peer_segments: None,
        },
        commit_offset: 0,
        tier: PollTier::Resident {
            truncated: false,
            fragments,
            last_matching_offset: None,
            message_count: 0,
        },
    }
    .execute_resident()
}

fn windows(source: &Frozen<4096>, count: usize) -> PollFragments {
    (0..count)
        .map(|window| Fragment::slice(source.clone(), window * 4096, window * 4096 + 512))
        .collect()
}

#[test]
fn retained_bytes_counts_one_allocation_once_however_many_slices_borrow_it() {
    let source: Frozen<4096> = Owned::copy_from_slice(&vec![7; 1 << 20]).into();
    let one = resident(windows(&source, 1)).retained_bytes();
    let four = resident(windows(&source, 4)).retained_bytes();
    assert_eq!(one, four);
    assert!(four < 2 * source.allocation_bytes());
}

#[test]
fn compacting_releases_the_borrowed_allocation_and_preserves_the_selection() {
    let source: Frozen<4096> = Owned::copy_from_slice(&vec![7; 1 << 20]).into();
    let borrowed = resident(windows(&source, 4));
    let selection: Vec<Vec<u8>> = borrowed
        .fragments
        .iter()
        .map(|fragment| fragment.as_slice().to_vec())
        .collect();
    let charge = borrowed.retained_bytes();
    let compacted = borrowed.compacted();
    assert!(compacted.retained_bytes() < charge);
    let kept: Vec<Vec<u8>> = compacted
        .fragments
        .iter()
        .map(|fragment| fragment.as_slice().to_vec())
        .collect();
    assert_eq!(kept, selection);
}
