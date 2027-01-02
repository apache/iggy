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

use super::*;
use bytes::Bytes;
use server_common::disk_io::{BLOCK_SIZE, DataFile, direct_test_supported};
use server_common::send_messages::{
    BatchHeader, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    calculate_batch_checksum,
};
use std::fs;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};

pub(super) const STREAM_ID: usize = 1;
pub(super) const TOPIC_ID: usize = 1;
pub(super) const PARTITION_ID: usize = 1;
pub(super) const SEGMENT_MAX_SIZE: u64 = 16 * 1024 * 1024;
pub(super) const FIXTURE_TIMESTAMP: u64 = 1_700_000_000_000_000;
const GARBAGE: [u8; 384] = [0xAB; 384];

const HEADER_BATCH_LENGTH_OFFSET: usize = 32;
const HEADER_MESSAGE_COUNT_OFFSET: usize = 48;
const HEADER_BASE_OFFSET_OFFSET: usize = 8;

/// Same relative shape as the default server config, rooted at the tempdir.
pub(super) fn test_config(tmp: &TempDir) -> PartitionsConfig {
    PartitionsConfig {
        messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
        size_of_messages_required_to_save: IggyByteSize::from(
            iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
        ),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(SEGMENT_MAX_SIZE),
        preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout {
            streams_root: tmp.path().join("streams").to_string_lossy().into_owned(),
        },
    }
}

pub(super) fn prepare_partition_dir(config: &PartitionsConfig) -> String {
    let partition_path = config.get_partition_path(STREAM_ID, TOPIC_ID, PARTITION_ID);
    fs::create_dir_all(&partition_path).expect("create partition dir");
    partition_path
}

/// A zero-padded record that also plants a `base_offset`, so probe
/// candidates that hit it look like a plausible chain continuation and
/// pay a checksum verify over the whole claimed slice (which never
/// verifies: the stored batch checksum stays zero).
fn bait_record(base_offset: u64, claimed_batch_length: u64, sequence: u32) -> Vec<u8> {
    let mut record = zero_padded_record(claimed_batch_length, sequence);
    record[HEADER_BASE_OFFSET_OFFSET..HEADER_BASE_OFFSET_OFFSET + 8]
        .copy_from_slice(&base_offset.to_le_bytes());
    record
}

/// One fixed-width zero-padded record of the shape foreign storage
/// formats emit: a monotone u64 where the batch header keeps
/// `batch_length`, a nonzero u32 where it keeps `message_count`, zeros
/// everywhere else -- so its header decodes without any of it being a
/// batch.
fn zero_padded_record(claimed_batch_length: u64, sequence: u32) -> Vec<u8> {
    let mut record = vec![0u8; COMMAND_HEADER_SIZE];
    record[HEADER_BATCH_LENGTH_OFFSET..HEADER_BATCH_LENGTH_OFFSET + 8]
        .copy_from_slice(&claimed_batch_length.to_le_bytes());
    record[HEADER_MESSAGE_COUNT_OFFSET..HEADER_MESSAGE_COUNT_OFFSET + 4]
        .copy_from_slice(&sequence.to_le_bytes());
    record
}

/// One sparse index entry, mirroring the `IggyIndexWriter` layout the
/// recovery reader expects.
pub(super) fn index_entry(offset: u64, position: u64) -> Vec<u8> {
    let mut entry = Vec::new();
    entry.extend_from_slice(&offset.to_le_bytes());
    entry.extend_from_slice(&FIXTURE_TIMESTAMP.to_le_bytes());
    entry.extend_from_slice(&position.to_le_bytes());
    entry
}

/// Writes a segment's `.log` and `.index` fixtures and returns their
/// paths as `(messages_path, index_path)`.
pub(super) fn write_segment(
    config: &PartitionsConfig,
    start_offset: u64,
    log: &[u8],
    index: &[u8],
) -> (String, String) {
    let messages_path = config.get_messages_path(STREAM_ID, TOPIC_ID, PARTITION_ID, start_offset);
    let index_path = config.get_index_path(STREAM_ID, TOPIC_ID, PARTITION_ID, start_offset);
    fs::write(&messages_path, log).expect("write log fixture");
    fs::write(&index_path, index).expect("write index fixture");
    (messages_path, index_path)
}

async fn recover(
    config: &PartitionsConfig,
) -> Result<Vec<RecoveredSegment>, PartitionRecoveryError> {
    load_persisted_segments(
        config,
        IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
        IggyByteSize::from(SEGMENT_MAX_SIZE),
        false,
        &PartitionStats::default(),
    )
    .await
    .map(|recovered| recovered.segments)
}

async fn recover_under_fsync(
    config: &PartitionsConfig,
    durable_segments: bool,
) -> Result<Vec<RecoveredSegment>, PartitionRecoveryError> {
    load_persisted_segments(
        config,
        IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
        IggyByteSize::from(SEGMENT_MAX_SIZE),
        durable_segments,
        &PartitionStats::default(),
    )
    .await
    .map(|recovered| recovered.segments)
}

/// One valid on-disk batch record: real message frames with their
/// per-message checksums, and the server-owned header fields stamped the
/// way persistence stamps them.
pub(super) fn encoded_batch(base_offset: u64, message_count: usize) -> Vec<u8> {
    encoded_batch_with_payload(
        base_offset,
        message_count,
        &Bytes::from_static(b"segment-recovery-fixture"),
    )
}

fn encoded_batch_with_payload(base_offset: u64, message_count: usize, payload: &Bytes) -> Vec<u8> {
    encoded_batch_stamped(base_offset, message_count, payload, PARTITION_ID as u64)
}

fn encoded_batch_stamped(
    base_offset: u64,
    message_count: usize,
    payload: &Bytes,
    partition_id: u64,
) -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(message_count);
    for _ in 0..message_count {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                origin_timestamp: FIXTURE_TIMESTAMP,
                ..IggyMessageHeader::default()
            },
            payload: payload.clone(),
            user_headers: None,
        });
    }
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let SendMessagesOwned { mut header, blob } =
        SendMessagesOwned::from_messages(namespace, &messages).expect("encode fixture batch");
    header.partition_id = partition_id;
    header.base_offset = base_offset;
    header.base_timestamp = FIXTURE_TIMESTAMP;
    header.batch_checksum = calculate_batch_checksum(&header, &blob);
    let mut record = vec![0u8; header.total_size()];
    header.encode_into(&mut record[..COMMAND_HEADER_SIZE]);
    record[COMMAND_HEADER_SIZE..].copy_from_slice(&blob);
    record
}

/// [`encoded_batch`] of one message, stamped `base_timestamp`.
fn encoded_batch_at(base_offset: u64, base_timestamp: u64) -> Vec<u8> {
    let mut record = encoded_batch(base_offset, 1);
    let (header_bytes, blob) = record.split_at_mut(COMMAND_HEADER_SIZE);
    let mut header = BatchHeader::decode(header_bytes).expect("decode fixture header");
    header.base_timestamp = base_timestamp;
    header.batch_checksum = calculate_batch_checksum(&header, blob);
    header.encode_into(header_bytes);
    record
}

fn bytes_of(path: &str) -> Vec<u8> {
    fs::read(path).expect("read fixture file")
}

#[compio::test]
async fn given_a_sparse_replicated_index_when_validating_should_probe_headers_and_detect_a_bad_mapping()
 {
    let tmp = tempdir().unwrap();
    let config = test_config(&tmp);
    let directory = prepare_partition_dir(&config);
    let payload = Bytes::from(vec![0; 128 * 1024]);
    let mut log = encoded_batch_with_payload(0, 1, &payload);
    let position = log.len() as u64;
    log.extend(encoded_batch_with_payload(1, 1, &payload));
    for offset in [1, 2] {
        let index = [index_entry(0, 0), index_entry(offset, position)].concat();
        let (messages_path, index_path) = write_segment(&config, 0, &log, &index);
        let segment = IndexedSegment {
            identity: PartitionIdentity {
                storage: &WalStorage::new(config.disk_io),
                partition_path: &directory,
                stream_id: STREAM_ID,
                topic_id: TOPIC_ID,
                partition_id: PARTITION_ID,
            },
            index_path: &index_path,
            messages_path: &messages_path,
            start_offset: 0,
            messages_size: log.len() as u64,
            durable_segments: false,
            entry_count: 2,
        };
        let mut scratch = ScanScratch::default();
        let result = index_is_consistent(segment, &mut scratch).await.unwrap();
        assert!(result.structurally_consistent);
        assert_eq!(result.mappings_match, offset == 1);
        assert_eq!(scratch.spill.as_slice().len(), COMMAND_HEADER_SIZE);
    }
}

#[compio::test]
async fn given_a_newer_unindexed_batch_when_recovering_should_keep_its_timestamp_as_the_maximum() {
    let tmp = tempdir().unwrap();
    let config = test_config(&tmp);
    prepare_partition_dir(&config);
    let mut log = encoded_batch(0, 1);
    let mut middle = encoded_batch(1, 1);
    let mut header = BatchHeader::decode(&middle[..COMMAND_HEADER_SIZE]).unwrap();
    header.base_timestamp = FIXTURE_TIMESTAMP + 1;
    header.batch_checksum = calculate_batch_checksum(&header, &middle[COMMAND_HEADER_SIZE..]);
    header.encode_into(&mut middle[..COMMAND_HEADER_SIZE]);
    log.extend_from_slice(&middle);
    let mut sparse = index_entry(0, 0);
    sparse.extend_from_slice(&index_entry(2, log.len() as u64));
    log.extend_from_slice(&encoded_batch(2, 1));

    for (durable, index) in [(true, sparse.as_slice()), (false, &sparse), (true, &[])] {
        write_segment(&config, 0, &log, index);
        let recovered = recover_under_fsync(&config, durable).await.unwrap();
        let segment = &recovered[0].segment;
        assert_eq!(segment.start_timestamp, FIXTURE_TIMESTAMP);
        assert_eq!(segment.end_timestamp, FIXTURE_TIMESTAMP);
        assert_eq!(segment.max_timestamp, header.base_timestamp);
    }
}

#[compio::test]
async fn given_direct_io_and_a_torn_log_when_recovering_should_keep_valid_index_and_truncate_uncached()
 {
    let directory = tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let mut config = test_config(&directory);
    config.disk_io = DiskIo::Direct;
    prepare_partition_dir(&config);
    let mut log = encoded_batch_with_payload(0, 1, &Bytes::from(vec![7; BLOCK_SIZE]));
    let mut index = index_entry(0, 0);
    index.extend_from_slice(&index_entry(1, log.len() as u64));
    log.extend_from_slice(&encoded_batch(1, 1));
    let end = log.len() as u64;
    log.extend_from_slice(&GARBAGE[..40]);
    let (path, index_path) = write_segment(&config, 0, &log, &index);
    let file = compio::fs::File::open(&path).await.unwrap();
    file.sync_all().await.unwrap();
    config.disk_io.drop_cached(&file).await.unwrap();

    let recovered = recover_under_fsync(&config, true).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].segment.size.as_bytes_u64(), end);
    assert_eq!(recovered[0].segment.end_offset, 1);
    assert_eq!(fs::read(index_path).unwrap(), index);
    let data = DataFile::open(&path, config.disk_io).await.unwrap();
    assert_eq!(data.length().await.unwrap(), end);
    assert_eq!(data.cached_pages().unwrap(), 0);
}

#[compio::test]
async fn given_overlapping_verify_claims_when_probing_should_refuse_on_verify_budget() {
    let tmp = tempdir().expect("tempdir");
    let config = test_config(&tmp);
    prepare_partition_dir(&config);
    // Residue packed with back-to-back plausible headers, each claiming
    // a slice 32x wider than its own 256-byte pitch: claimed slices
    // overlap, so unbounded verification would hash close to residue x
    // claim bytes. The verify budget must give up and refuse -- with a
    // walked prefix this is a refusal, never a truncation -- and its
    // limit must be the residue-derived multiple, which is the guard
    // that keeps the bound from being silently deleted again.
    let mut log = encoded_batch(0, 2);
    for sequence in 0..64u32 {
        log.extend_from_slice(&bait_record(100, 8 * 1024, sequence + 1));
    }
    let residue = u64::from(64u32) * COMMAND_HEADER_SIZE as u64;
    let (messages_path, _index_path) = write_segment(&config, 0, &log, &GARBAGE[..10]);

    let error = recover(&config)
        .await
        .err()
        .expect("exhausting the verify budget over a walked prefix must refuse");

    assert!(
        matches!(
            &error,
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::UnverifiedResidue {
                    residue_bytes,
                    verified_bytes,
                    verify_budget_bytes,
                    ..
                },
                ..
            } if *residue_bytes == residue
                && *verify_budget_bytes
                    == residue * PROBE_VERIFY_BUDGET_BYTES_PER_RESIDUE_BYTE
                && verified_bytes > verify_budget_bytes
        ),
        "expected a verify-budget refusal, got {error:?}"
    );
    assert_eq!(
        bytes_of(&messages_path),
        log,
        "a refusal must leave the log byte-identical"
    );
}

#[compio::test]
async fn given_overlapping_verify_claims_with_no_walked_batch_when_probing_should_refuse() {
    let tmp = tempdir().expect("tempdir");
    let config = test_config(&tmp);
    prepare_partition_dir(&config);
    // Same bait with a garbage head, so the walk proves not one batch.
    // Exhaustion must still refuse: recover-as-empty would SERVE the
    // segment and re-mint offsets while a real survivor may hide past
    // the budget horizon, which is exactly the destructive verdict the
    // cheapest-to-construct residue must never earn.
    let mut log = GARBAGE.to_vec();
    for sequence in 0..64u32 {
        log.extend_from_slice(&bait_record(100, 8 * 1024, sequence + 1));
    }
    let (messages_path, _index_path) = write_segment(&config, 0, &log, &GARBAGE[..10]);

    let error = recover(&config)
        .await
        .err()
        .expect("verify-budget exhaustion must refuse even with no walked batch");

    assert!(
        matches!(
            &error,
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::UnverifiedResidue { .. },
                ..
            }
        ),
        "expected a budget-exhausted refusal, got {error:?}"
    );
    assert_eq!(
        bytes_of(&messages_path),
        log,
        "a refusal must leave the log byte-identical"
    );
}

#[compio::test]
async fn given_an_index_deeper_than_the_probe_cap_under_fsync_when_recovering_should_refuse_with_the_searched_depth()
 {
    // Entry 0 is the one entry the log does back, and it sits below the
    // cap: the search stops before reaching it and proves nothing. The
    // refusal is still the right verdict -- a step-back this deep is log
    // loss whatever a deeper probe would find -- which is exactly why it
    // must name the depth it searched instead of letting zero provable
    // entries read as "the log backs nothing".
    const OVERSHOOTING_ENTRIES: u64 = MAX_INDEX_ANCHOR_PROBE_ENTRIES + 1;
    let tmp = tempdir().expect("tempdir");
    let config = test_config(&tmp);
    prepare_partition_dir(&config);
    let log = encoded_batch(0, 1);
    let mut index = index_entry(0, 0);
    for step in 0..OVERSHOOTING_ENTRIES {
        index.extend_from_slice(&index_entry(step + 1, log.len() as u64 + step));
    }
    let (messages_path, index_path) = write_segment(&config, 0, &log, &index);

    let error = recover_under_fsync(&config, true)
        .await
        .err()
        .expect("an index outrunning the log past the probe cap must refuse");

    assert!(
        matches!(
            &error,
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::FsyncedLogLoss {
                    entry_count,
                    provable_entries: 0,
                    searched_entries,
                    ..
                },
                ..
            } if *entry_count == OVERSHOOTING_ENTRIES + 1
                && *searched_entries == MAX_INDEX_ANCHOR_PROBE_ENTRIES
        ),
        "expected a capped fsynced-log-loss refusal naming its search depth, got {error:?}"
    );
    assert_eq!(bytes_of(&messages_path), log);
    assert_eq!(bytes_of(&index_path), index);
}

#[test]
fn probe_budget_charges_verify_bytes_before_the_read() {
    let mut budget = ProbeBudget::default();
    budget.grow_for_residue(1024);
    // 4 KiB of verify allowance: three 1 KiB slices fit, the fifth does
    // not, and the failing charge is already counted (the caller must
    // not read the slice that broke the budget).
    for _ in 0..4 {
        assert!(budget.charge_verify(1024), "in-budget verifies must pass");
    }
    assert!(
        !budget.charge_verify(1024),
        "the fifth 1 KiB slice against a 4 KiB verify budget must exhaust"
    );
    // A later probe widens the shared limit; the failed charge above
    // stays counted, so the widened budget must cover it plus the next
    // slice.
    budget.grow_for_residue(512);
    assert!(budget.charge_verify(1024));
}

#[test]
fn probe_budget_charges_per_candidate_across_probes() {
    let mut budget = ProbeBudget::default();
    budget.grow_for_residue(4);
    for _ in 0..8 {
        assert!(budget.charge_candidate(), "honest scans fit the budget");
    }
    assert!(
        !budget.charge_candidate(),
        "the ninth candidate against a 4-byte residue must exhaust"
    );
    // A later probe in the same load widens the shared limit; spent
    // units carry over rather than resetting per probe.
    budget.grow_for_residue(2);
    assert!(budget.charge_candidate());
}

#[compio::test]
async fn given_exhausted_probe_budget_when_classifying_residue_should_refuse() {
    let tmp = tempdir().expect("tempdir");
    let mut log = encoded_batch(0, 2);
    let valid_len = log.len() as u64;
    log.extend_from_slice(&GARBAGE);
    let messages_path = tmp.path().join("00000000000000000000.log");
    fs::write(&messages_path, &log).expect("write log fixture");
    let storage = WalStorage::default();
    let file = storage
        .open_data(&messages_path, OpenMode::Read)
        .await
        .expect("open log fixture");
    let partition_path = tmp.path().to_string_lossy().into_owned();
    let identity = PartitionIdentity {
        storage: &storage,
        partition_path: &partition_path,
        stream_id: STREAM_ID,
        topic_id: TOPIC_ID,
        partition_id: PARTITION_ID,
    };
    // No once-through scan can exhaust a residue-sized budget, so the
    // exhaustion path is a tripwire for probe defects that re-examine
    // candidates. Simulate one by pre-spending the shared budget past
    // anything this residue can grow it by.
    let mut scratch = ScanScratch::default();
    scratch.probe_budget.spent_units = u64::MAX / 2;
    let mut scanner = FileScanner::new(&file, log.len() as u64, &mut scratch);

    let error = refuse_if_survivor_past_damage(
        identity,
        &mut scanner,
        &messages_path.to_string_lossy(),
        valid_len,
        log.len() as u64,
        Some(1),
        0,
    )
    .await
    .expect_err("an exhausted budget must refuse instead of truncating");

    assert!(
        matches!(
            &error,
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::UnverifiedResidue {
                    damage_position,
                    residue_bytes,
                    candidates_examined,
                    budget_units,
                    ..
                },
                ..
            } if *damage_position == valid_len
                && *residue_bytes == GARBAGE.len() as u64
                && candidates_examined > budget_units
        ),
        "expected a budget-exhausted refusal, got {error:?}"
    );
    assert_eq!(
        bytes_of(&messages_path.to_string_lossy()),
        log,
        "a refusal must leave the log byte-identical"
    );
}

#[compio::test]
async fn given_exhausted_probe_budget_with_no_walked_batch_when_classifying_should_refuse() {
    let tmp = tempdir().expect("tempdir");
    let log = GARBAGE.to_vec();
    let messages_path = tmp.path().join("00000000000000000000.log");
    fs::write(&messages_path, &log).expect("write log fixture");
    let storage = WalStorage::default();
    let file = storage
        .open_data(&messages_path, OpenMode::Read)
        .await
        .expect("open log fixture");
    let partition_path = tmp.path().to_string_lossy().into_owned();
    let identity = PartitionIdentity {
        storage: &storage,
        partition_path: &partition_path,
        stream_id: STREAM_ID,
        topic_id: TOPIC_ID,
        partition_id: PARTITION_ID,
    };
    let mut scratch = ScanScratch::default();
    scratch.probe_budget.spent_units = u64::MAX / 2;
    let mut scanner = FileScanner::new(&file, log.len() as u64, &mut scratch);

    // A walk that proved nothing exhausts the probe over the whole file.
    // Recover-as-empty here would SERVE the segment and re-mint offsets
    // over bytes the probe never finished scanning; only refusal holds.
    let error = refuse_if_survivor_past_damage(
        identity,
        &mut scanner,
        &messages_path.to_string_lossy(),
        0,
        log.len() as u64,
        None,
        0,
    )
    .await
    .expect_err("an exhausted probe with no walked batch must refuse, not recover empty");

    assert!(
        matches!(
            &error,
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::UnverifiedResidue { .. },
                ..
            }
        ),
        "expected a budget-exhausted refusal, got {error:?}"
    );
    assert_eq!(bytes_of(&messages_path.to_string_lossy()), log);
}

/// A segment whose last batch is not its newest one, as after an import
/// from a source whose clock ran ahead. Wherever recovery reads every batch,
/// from byte 0, from the first entry of an index it keeps, or from the only
/// entry of a durable segment's index when that entry is at byte 0, it
/// recovers the largest timestamp as the running replica kept it.
#[compio::test]
async fn given_a_last_batch_older_than_an_earlier_one_when_recovering_every_batch_should_keep_the_largest_timestamp()
 {
    let newest = FIXTURE_TIMESTAMP + 1_000_000;
    let mut log = encoded_batch_at(0, newest);
    let second_at = log.len() as u64;
    log.extend_from_slice(&encoded_batch_at(1, FIXTURE_TIMESTAMP));
    let mut index = Vec::new();
    for entry in [[0, newest, 0], [1, FIXTURE_TIMESTAMP, second_at]] {
        for field in entry {
            index.extend_from_slice(&field.to_le_bytes());
        }
    }
    let first_entry = index[..IGGY_INDEX_SIZE].to_vec();

    for (walk, index, durable_segments) in [
        ("byte 0", Vec::new(), false),
        ("full", index, false),
        ("only entry at byte 0", first_entry, true),
    ] {
        let tmp = tempdir().expect("tempdir");
        let config = test_config(&tmp);
        prepare_partition_dir(&config);
        let (_messages_path, index_path) = write_segment(&config, 0, &log, &index);

        let recovered = recover_under_fsync(&config, durable_segments)
            .await
            .unwrap();

        let segment = &recovered[0].segment;
        assert_eq!(
            (
                segment.end_offset,
                segment.end_timestamp,
                segment.max_timestamp
            ),
            (1, FIXTURE_TIMESTAMP, newest),
            "{walk} walk"
        );
        let rebuilt = bytes_of(&index_path) != index;
        assert_eq!(rebuilt, index.is_empty(), "{walk} walk");
    }
}

#[compio::test]
async fn given_geo_either_shape_when_local_front_evicted_should_ignore_ordinary_retained_front() {
    let tmp = tempdir().expect("tempdir");
    let config = test_config(&tmp);
    prepare_partition_dir(&config);
    let log = encoded_batch_at(5, FIXTURE_TIMESTAMP);
    drop(write_segment(&config, 5, &log, &[]));
    let dir = config.get_partition_path(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let storage = crate::WalStorage::default();
    crate::partition_storage::write_created_revision(&dir, 7)
        .await
        .unwrap();
    // Even if a retained.front at offset 0 were present, EitherShape (geo
    // long-term log) must not apply the ordinary local-only front check.
    crate::state_transfer::RetainedFront {
        group: namespace.inner(),
        incarnation: 7,
        first_offset: 0,
    }
    .replace_and_sync_with_storage(&storage, &dir)
    .await
    .unwrap();

    let stats = PartitionStats::default();
    let recovered = crate::segment_recovery::recover_segments(
        &config,
        namespace,
        IggyByteSize::from(1024 * 1024_u64),
        true,
        &stats,
        crate::segment_recovery::RecoveryCheckpoint::Position(None, None),
        crate::segment_recovery::RecoverySource {
            storage: &storage,
            files: crate::segment_recovery::SegmentFiles::EitherShape,
        },
    )
    .await
    .expect("geo partition with evicted local front must recover cleanly");
    assert_eq!(recovered.segments.len(), 1);
    assert_eq!(recovered.segments[0].segment.start_offset, 5);
}
