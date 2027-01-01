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

use super::segment_recovery_tests::{
    FIXTURE_TIMESTAMP, PARTITION_ID, STREAM_ID, TOPIC_ID, encoded_batch, index_entry,
    prepare_partition_dir, test_config, write_segment,
};
use super::*;
use iggy_binary_protocol::placement::Placement;
use journal::partition_journal::SegmentPosition;
use server_common::disk_io::direct_test_supported;
use std::fs;
use tempfile::{TempDir, tempdir};

const MESSAGES_PER_BATCH: u64 = 2;
const SEALED_START: u64 = 0;
const ACTIVE_START: u64 = 6;
const RETAINED_START: u64 = 20;

#[compio::test]
async fn given_intact_segments_when_inspecting_should_verify_every_batch_and_plan_no_change() {
    let fixture = Fixture::new();
    let before = fixture.files();

    let inspection = fixture.inspect(None).await.expect("intact segments");

    assert_eq!(inspection.local_segments, 2);
    assert_eq!(inspection.batches, 5);
    assert_eq!(inspection.messages, 10);
    assert_eq!(inspection.next_offset, Some(10));
    assert_eq!(inspection.repairs, []);
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_an_empty_tail_only_in_the_wal_overlay_when_inspecting_should_keep_the_served_frontier()
 {
    let fixture = Fixture::new();
    let before = fixture.files();
    let storage = ReadOnlyStorage::new(Path::new(&fixture.directory)).unwrap();
    let start_offset = 10;
    let _: journal::read_only_storage::ReadOnlyFile = storage
        .open(
            Path::new(&fixture.messages_path(start_offset)),
            journal::durable_storage::OpenMode::Create,
        )
        .await
        .unwrap();
    let inspection = inspect_segments(
        &fixture.config,
        IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
        &fixture.directory,
        false,
        Some(SegmentPosition {
            start_offset,
            next_offset: start_offset,
            ..Default::default()
        }),
        SegmentFiles::Logs,
        &storage,
    )
    .await
    .unwrap();

    assert_eq!(
        (
            inspection.local_segments,
            inspection.messages,
            inspection.next_offset
        ),
        (3, 10, Some(10))
    );
    assert_eq!(inspection.verified_prefixes.len(), 2);
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_direct_io_when_inspecting_should_verify_unaligned_batches_without_mutation() {
    let mut fixture = Fixture::new();
    if !direct_test_supported(Path::new(&fixture.directory)).await {
        return;
    }
    fixture.config.disk_io = DiskIo::Direct;
    let before = fixture.files();
    let inspection = fixture.inspect(None).await.expect("intact segments");
    assert_eq!((inspection.batches, inspection.messages), (5, 10));
    assert_eq!(fixture.files(), before);

    fixture.damage_payload(SEALED_START, 1);
    let damaged = fixture.files();
    assert!(matches!(
        fixture.inspect_durable(None, true).await,
        Err(SegmentInspectionError::DamagedBatch {
            start_offset: SEALED_START,
            ..
        })
    ));
    assert_eq!(fixture.files(), damaged);
}

#[compio::test]
async fn given_a_sealed_placed_checkpoint_when_planning_should_hash_every_stored_batch() {
    let fixture = Fixture::new();
    let placed: Vec<u8> = (0..2)
        .flat_map(|offset| {
            let whole = encoded_batch(offset, 1);
            let mut header = BatchHeader::decode(&whole).unwrap();
            header.batch_checksum = 0;
            let placement = Placement::of(7, offset * 4096, &whole[COMMAND_HEADER_SIZE..], 0);
            let mut bytes = [0; PLACED_BATCH_SIZE];
            PlacedBatch::new(header, placement).encode_into(&mut bytes);
            bytes
        })
        .collect();
    let path = fixture.messages_path(SEALED_START);
    fs::write(&path, &placed).unwrap();
    let size = placed.len() as u64;
    let identity = PartitionIdentity {
        storage: &WalStorage::new(fixture.config.disk_io),
        partition_path: &fixture.directory,
        stream_id: STREAM_ID,
        topic_id: TOPIC_ID,
        partition_id: PARTITION_ID,
    };
    let hashes = crate::segment_chain::hash_segment_file(&path, size, fixture.config.disk_io)
        .await
        .unwrap();
    let seal = SegmentRecord {
        start_offset: SEALED_START,
        end_offset: 1,
        start_timestamp: FIXTURE_TIMESTAMP,
        end_timestamp: FIXTURE_TIMESTAMP,
        max_timestamp: FIXTURE_TIMESTAMP,
        size,
        incarnation: 0,
        hash: hashes.blake3,
        crc32c: hashes.crc32c,
        source: crate::segment_chain::HashSource::Disk,
        starts_after_gap: false,
    };
    let storage = ReadOnlyStorage::new(Path::new(&fixture.directory)).unwrap();
    let before = fixture.files();
    for overlay in [Some((&storage, Path::new(&fixture.directory))), None] {
        let load = SegmentLoad {
            identity,
            checkpoint: Some(SegmentPosition {
                start_offset: SEALED_START,
                length: size,
                next_offset: 2,
                ..Default::default()
            }),
            either_shape: true,
            durable_segments: true,
            max_size: fixture.config.segment_size,
            overlay,
        };
        let mut scratch = ScanScratch::default();
        let plan = plan_local_segment(&load, SEALED_START, None, Some(&seal), &mut scratch)
            .await
            .unwrap();
        assert!(plan.segment.holds_placed);
        assert_eq!(plan.segment.end_offset, 1);
        assert_eq!(scratch.sealed_checkpoint_hashes, Some(hashes));
        if overlay.is_some() {
            assert_eq!(fixture.files(), before);
        }
    }
}

#[compio::test]
async fn given_an_indexed_segment_when_planning_should_reuse_only_a_complete_walk() {
    let fixture = Fixture::new();
    let identity = PartitionIdentity {
        storage: &WalStorage::new(fixture.config.disk_io),
        partition_path: &fixture.directory,
        stream_id: STREAM_ID,
        topic_id: TOPIC_ID,
        partition_id: PARTITION_ID,
    };
    for durable_segments in [false, true] {
        let load = SegmentLoad {
            identity,
            checkpoint: None,
            either_shape: false,
            durable_segments,
            max_size: fixture.config.segment_size,
            overlay: Some((
                &ReadOnlyStorage::new(Path::new(&fixture.directory)).unwrap(),
                Path::new(&fixture.directory),
            )),
        };
        let mut scratch = ScanScratch::default();
        let plan = plan_local_segment(&load, SEALED_START, None, None, &mut scratch)
            .await
            .expect("plan the segment");
        assert_eq!(
            plan.verified
                .map(|counts| (counts.batches, counts.messages)),
            (!durable_segments).then_some((3, 6))
        );
        let inspection = fixture
            .inspect_durable(None, durable_segments)
            .await
            .expect("verify both logs");
        assert_eq!((inspection.batches, inspection.messages), (5, 10));
        assert_eq!(inspection.verified_prefixes.len(), 2);
        for (path, served, _) in inspection.verified_prefixes {
            assert_eq!(fs::metadata(path).unwrap().len(), served);
        }
    }
}

#[compio::test]
async fn given_one_damaged_message_inside_a_sealed_segment_when_inspecting_should_refuse_it_and_change_no_byte()
 {
    let fixture = Fixture::new();
    fixture.damage_payload(SEALED_START, 1);
    let before = fixture.files();

    let error = fixture
        .inspect_durable(None, true)
        .await
        .expect_err("a damaged sealed batch refuses");

    assert!(
        matches!(
            error,
            SegmentInspectionError::DamagedBatch {
                start_offset: SEALED_START,
                position,
                ..
            } if position == fixture.batch_length
        ),
        "{error}"
    );
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_a_damaged_batch_before_another_in_the_active_segment_when_inspecting_should_refuse_it()
 {
    let fixture = Fixture::new();
    fixture.damage_payload(ACTIVE_START, 0);
    let before = fixture.files();

    let error = fixture
        .inspect(None)
        .await
        .expect_err("damage with a batch after it refuses");

    assert!(
        matches!(
            &error,
            SegmentInspectionError::DamagedBatch {
                start_offset: ACTIVE_START,
                position: 0,
                ..
            } | SegmentInspectionError::Recovery(PartitionRecoveryError::Refused { .. })
        ),
        "{error}"
    );
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_a_torn_tail_of_the_active_segment_when_inspecting_should_plan_its_cut_and_change_no_byte()
 {
    let fixture = Fixture::new();
    let messages_path = fixture.messages_path(ACTIVE_START);
    let served = fs::metadata(&messages_path).expect("active log").len();
    let mut torn = fs::read(&messages_path).expect("active log");
    torn.extend_from_slice(&encoded_batch(10, 2)[..100]);
    fs::write(&messages_path, &torn).expect("tear the tail");
    let before = fixture.files();

    let inspection = fixture
        .inspect(None)
        .await
        .expect("a torn tail is rebuildable");

    assert_eq!(
        inspection.repairs,
        [
            SegmentRepair::CutLog {
                start_offset: ACTIVE_START,
                from: torn.len() as u64,
                to: served,
            },
            SegmentRepair::RebuildIndex {
                start_offset: ACTIVE_START,
            },
        ]
    );
    assert_eq!(inspection.next_offset, Some(10));
    assert_eq!((inspection.batches, inspection.messages), (5, 10));
    assert_eq!(inspection.verified_prefixes.last().unwrap().1, served);
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_damage_inside_the_prefix_a_checkpoint_covers_when_inspecting_should_refuse_it() {
    let fixture = Fixture::new();
    let length = fs::metadata(fixture.messages_path(ACTIVE_START))
        .expect("active log")
        .len();
    fixture.damage_payload(ACTIVE_START, 1);
    let before = fixture.files();

    let error = fixture
        .inspect(Some(SegmentPosition {
            start_offset: ACTIVE_START,
            length,
            next_offset: 10,
            first_timestamp: FIXTURE_TIMESTAMP,
        }))
        .await
        .expect_err("the covered prefix does not verify");

    assert!(
        matches!(
            &error,
            SegmentInspectionError::Recovery(PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::CheckpointSizeMismatch { .. },
                ..
            })
        ),
        "{error}"
    );
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_only_an_empty_segment_left_by_retention_when_inspecting_should_leave_the_frontier_to_durable_evidence()
 {
    let fixture = Fixture::new();
    for entry in fs::read_dir(&fixture.directory).expect("partition directory") {
        fs::remove_file(entry.expect("entry").path()).expect("retain nothing");
    }
    write_segment(&fixture.config, RETAINED_START, &[], &[]);
    let before = fixture.files();

    let inspection = fixture.inspect(None).await.expect("an empty segment");

    assert_eq!(inspection.local_segments, 1);
    assert_eq!(inspection.messages, 0);
    assert_eq!(inspection.next_offset, None);
    assert_eq!(fixture.files(), before);
}

/// A sealed segment of three batches at offsets 0 to 5 and an active one of
/// two batches at offsets 6 to 9. As in a rebuilt sparse index, only the first
/// and the last batch of each segment are indexed.
struct Fixture {
    _root: TempDir,
    config: PartitionsConfig,
    directory: String,
    batch_length: u64,
}

impl Fixture {
    fn new() -> Self {
        let root = tempdir().expect("temporary directory");
        let config = test_config(&root);
        let directory = prepare_partition_dir(&config);
        let mut batch_length = 0;
        for (start, batches) in [(SEALED_START, 3), (ACTIVE_START, 2)] {
            let mut log = Vec::new();
            let mut index = Vec::new();
            for batch in 0..batches {
                let base_offset = start + batch * MESSAGES_PER_BATCH;
                if batch == 0 || batch == batches - 1 {
                    index.extend(index_entry(base_offset, log.len() as u64));
                }
                let encoded = encoded_batch(
                    base_offset,
                    usize::try_from(MESSAGES_PER_BATCH).expect("batch size"),
                );
                batch_length = encoded.len() as u64;
                log.extend(encoded);
            }
            write_segment(&config, start, &log, &index);
        }
        Self {
            _root: root,
            config,
            directory,
            batch_length,
        }
    }

    async fn inspect(
        &self,
        checkpoint: Option<SegmentPosition>,
    ) -> Result<SegmentInspection, SegmentInspectionError> {
        self.inspect_durable(checkpoint, false).await
    }

    async fn inspect_durable(
        &self,
        checkpoint: Option<SegmentPosition>,
        durable_segments: bool,
    ) -> Result<SegmentInspection, SegmentInspectionError> {
        inspect_segments(
            &self.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            &self.directory,
            durable_segments,
            checkpoint,
            SegmentFiles::Logs,
            &ReadOnlyStorage::new(Path::new(&self.directory)).unwrap(),
        )
        .await
    }

    fn messages_path(&self, start_offset: u64) -> String {
        self.config
            .get_messages_path(STREAM_ID, TOPIC_ID, PARTITION_ID, start_offset)
    }

    /// Flip the last byte of batch `batch` of the segment at `start_offset`,
    /// which lies in a message payload.
    fn damage_payload(&self, start_offset: u64, batch: u64) {
        let path = self.messages_path(start_offset);
        let mut log = fs::read(&path).expect("segment log");
        let last = usize::try_from((batch + 1) * self.batch_length - 1).expect("position");
        log[last] ^= 0xFF;
        fs::write(&path, log).expect("damage the segment");
    }

    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fs::read_dir(&self.directory)
            .expect("partition directory")
            .map(|entry| entry.expect("entry").path())
            .map(|path| {
                let bytes = fs::read(&path).expect("file");
                (path, bytes)
            })
            .collect()
    }
}

#[compio::test]
async fn given_a_log_restored_from_the_wal_when_inspecting_should_verify_its_checkpoint_prefix() {
    let fixture = Fixture::new();
    fixture.damage_payload(ACTIVE_START, 0);
    let public = PathBuf::from(fixture.messages_path(ACTIVE_START));
    let private = public.with_file_name("segment-1-6.log");
    fs::rename(&public, &private).unwrap();
    let before = fixture.files();
    let overlay = ReadOnlyStorage::new(Path::new(&fixture.directory)).unwrap();
    overlay.hard_link(&private, &public).await.unwrap();
    let result = inspect_segments(
        &fixture.config,
        IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
        &fixture.directory,
        false,
        Some(SegmentPosition {
            start_offset: ACTIVE_START,
            length: fs::metadata(&private).unwrap().len(),
            next_offset: 10,
            first_timestamp: FIXTURE_TIMESTAMP,
        }),
        SegmentFiles::Logs,
        &overlay,
    )
    .await;
    assert!(
        matches!(
            result,
            Err(SegmentInspectionError::Recovery(
                PartitionRecoveryError::Refused { .. }
            ))
        ),
        "{result:?}"
    );
    assert_eq!(fixture.files(), before);
}

#[compio::test]
async fn given_a_split_hard_link_when_the_wal_relinks_the_private_log_should_inspect_that_copy() {
    let fixture = Fixture::new();
    let public = PathBuf::from(fixture.messages_path(ACTIVE_START));
    let private = public.with_file_name("segment-1-6.log");
    let length = fs::copy(&public, &private).unwrap();
    fs::write(&public, []).unwrap();
    let before = fixture.files();
    let overlay = ReadOnlyStorage::new(Path::new(&fixture.directory)).unwrap();
    overlay.remove_file(&public).await.unwrap();
    overlay.hard_link(&private, &public).await.unwrap();
    let inspection = inspect_segments(
        &fixture.config,
        IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
        &fixture.directory,
        false,
        Some(SegmentPosition {
            start_offset: ACTIVE_START,
            length,
            next_offset: 10,
            first_timestamp: FIXTURE_TIMESTAMP,
        }),
        SegmentFiles::Logs,
        &overlay,
    )
    .await
    .unwrap();
    assert_eq!(inspection.next_offset, Some(10));
    assert_eq!(fixture.files(), before);
}
