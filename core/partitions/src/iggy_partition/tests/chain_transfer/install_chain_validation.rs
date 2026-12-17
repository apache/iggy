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
use crate::PartitionPersistence;
use crate::segment_chain::SegmentRecord;
use crate::state_transfer::{ConsumerOffsetsWire, StagedSegmentMeta, read_segment_prefix};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::OsString;

struct Transfer {
    config: PartitionsConfig,
    receiver: IggyPartition<RecordingBus>,
    offer: Rc<PartitionStateTransferOffer>,
}

enum InstallPath {
    Isolated,
    Queued,
}

impl Transfer {
    async fn new(root: &Path, sealed: bool) -> Self {
        let (donor_config, mut donor) =
            Box::pin(replica_with_prepare_history(&root.join("donor"), 0)).await;
        donor.open_segment_chain(PREFIX).await.unwrap();
        let first = Box::pin(commit_for_offer(
            &mut donor,
            &donor_config,
            Operation::SendMessages,
        ))
        .await;
        for _ in 1..6 {
            Box::pin(commit_for_offer(
                &mut donor,
                &donor_config,
                Operation::SendMessages,
            ))
            .await;
        }
        Box::pin(commit_for_offer(
            &mut donor,
            &donor_config,
            Operation::RollSegment,
        ))
        .await;
        for _ in 0..3 {
            Box::pin(commit_for_offer(
                &mut donor,
                &donor_config,
                Operation::SendMessages,
            ))
            .await;
        }
        if sealed {
            Box::pin(commit_for_offer(
                &mut donor,
                &donor_config,
                Operation::RollSegment,
            ))
            .await;
        }
        Box::pin(checkpoint(&mut donor, &donor_config)).await;
        Box::pin(donor.remove_sealed_segments_up_to(5)).await;
        Box::pin(settle_partition_io(&mut donor, &donor_config)).await;
        let offer = Box::pin(donor.state_transfer_offer(&donor_config))
            .await
            .unwrap();
        assert_eq!(offered(&offer), [6]);

        let (config, mut receiver) =
            Box::pin(replica_with_prepare_history(&root.join("receiver"), 1)).await;
        receiver.open_segment_chain(PREFIX).await.unwrap();
        Box::pin(receiver.on_replicate(first)).await;
        Box::pin(commit_held_through(&mut receiver, &config, 1)).await;
        Box::pin(checkpoint(&mut receiver, &config)).await;
        assert_eq!(receiver.offset_frontier(), 1);
        Self {
            config,
            receiver,
            offer,
        }
    }

    async fn stage_tail(&self) -> Vec<StagedSegmentMeta> {
        let source = &self.offer.segments[0];
        let bytes = offered_segment_bytes(&self.offer).pop().unwrap();
        vec![
            self.receiver
                .spill_transfer_segment(&source.entry, bytes, None)
                .await
                .unwrap(),
        ]
    }

    async fn stage_seeded_tail(&self, seal: SegmentRecord) -> Vec<StagedSegmentMeta> {
        let source = &self.offer.segments[0];
        let all = offered_segment_bytes(&self.offer).pop().unwrap();
        let first_batch = decode_batch_slice(&all).unwrap();
        let prefix_len = first_batch.header.total_size();
        let (mut bytes, seed) = read_segment_prefix(
            &source.log_path,
            source.entry,
            prefix_len as u64,
            false,
            &Cell::new(false),
            self.receiver.disk_io(),
        )
        .await
        .unwrap();
        bytes.extend_from_slice(&all[prefix_len..]);
        let meta = self
            .receiver
            .spill_transfer_segment(&source.entry, bytes, Some(seed))
            .await
            .unwrap();
        assert_eq!(
            (meta.hashes.blake3, meta.hashes.crc32c),
            (seal.hash, seal.crc32c)
        );
        vec![meta]
    }

    fn partition_dir(&self) -> PathBuf {
        self.config.get_partition_path(1, 1, 0).into()
    }

    async fn assert_rejected(
        self,
        staged: Vec<StagedSegmentMeta>,
        offsets: &[u8],
        chain: Option<&[u8]>,
        expected: impl FnOnce(&PartitionInstallError) -> bool,
    ) {
        self.assert_rejected_on(InstallPath::Isolated, staged, offsets, chain, expected)
            .await;
    }

    async fn assert_rejected_on(
        mut self,
        path: InstallPath,
        staged: Vec<StagedSegmentMeta>,
        offsets: &[u8],
        chain: Option<&[u8]>,
        expected: impl FnOnce(&PartitionInstallError) -> bool,
    ) {
        let directory = self.partition_dir();
        let files = partition_files(&directory);
        let bounds = extents(&self.receiver);
        let wal = self.receiver.persistence.as_ref().unwrap();
        let prior_wal = (wal.head(), wal.checkpoint_op(), wal.segment_checkpoint());
        assert_eq!((prior_wal.0, prior_wal.1), (1, 1));
        assert!(prior_wal.2.is_some_and(|cursor| cursor.length > 0));

        let result = match path {
            InstallPath::Isolated => Box::pin(self.receiver.install_state_transfer_with_chain(
                &self.config,
                self.offer.commit_op,
                staged,
                offsets,
                chain,
            ))
            .await
            .map(|_| ()),
            InstallPath::Queued => self.receiver.queue_state_transfer_install_with_chain(
                self.offer.commit_op,
                staged,
                offsets,
                chain,
                0,
            ),
        };
        let error = result.expect_err("install must reject the offer before the swap");
        assert!(expected(&error), "unexpected rejection: {error:?}");
        assert_eq!(self.receiver.consensus().commit_min(), 1);
        assert_eq!(self.receiver.offset_frontier(), 1);
        assert!(self.receiver.transition.is_none());
        assert_eq!(extents(&self.receiver), bounds);
        assert_eq!(partition_files(&directory), files);
        let wal = self.receiver.persistence.as_ref().unwrap();
        assert_eq!(
            (wal.head(), wal.checkpoint_op(), wal.segment_checkpoint()),
            prior_wal
        );

        drop(self.receiver);
        let (wal, _) = PartitionPersistence::open(
            &directory.join("prepares-0"),
            IggyNamespace::new(1, 1, 0).inner(),
            0,
        )
        .await
        .unwrap();
        assert_eq!(
            (wal.head(), wal.checkpoint_op(), wal.segment_checkpoint()),
            prior_wal
        );
    }
}

fn partition_files(directory: &Path) -> BTreeMap<OsString, Vec<u8>> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| (entry.file_name(), std::fs::read(entry.path()).unwrap()))
        .collect()
}

fn crosses_trim(error: &PartitionInstallError) -> bool {
    matches!(
        error,
        PartitionInstallError::SegmentStartsAtOrBelowTrimPoint {
            start_offset: 6,
            end_offset: 8,
            trim_point: 7,
        }
    )
}

#[compio::test]
async fn given_a_local_seal_crossing_trim_when_installing_should_leave_the_receiver_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    chain.records[0] = ChainRecord::TrimPoint(7);
    let staged = Box::pin(transfer.stage_tail()).await;
    let offsets = Rc::clone(&transfer.offer.offsets.1);

    Box::pin(transfer.assert_rejected(staged, &offsets, Some(&chain.encode()), crosses_trim)).await;
}

#[compio::test]
async fn given_a_remote_seal_crossing_trim_when_installing_should_leave_the_receiver_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    chain.records = vec![ChainRecord::TrimPoint(7), ChainRecord::Remote(seal)];
    let offsets = Rc::clone(&transfer.offer.offsets.1);

    Box::pin(transfer.assert_rejected(Vec::new(), &offsets, Some(&chain.encode()), crosses_trim))
        .await;
}

#[compio::test]
async fn given_a_trim_crossing_unsealed_log_when_installing_should_leave_the_receiver_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), false)).await;
    let mut chain = offered_chain(&transfer.offer);
    chain.records[0] = ChainRecord::TrimPoint(7);
    let staged = Box::pin(transfer.stage_tail()).await;
    let offsets = Rc::clone(&transfer.offer.offsets.1);

    Box::pin(transfer.assert_rejected(staged, &offsets, Some(&chain.encode()), crosses_trim)).await;
}

#[compio::test]
async fn given_an_unsealed_tail_behind_the_frontier_when_installing_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), false)).await;
    let chain = offered_chain(&transfer.offer);
    let staged = Box::pin(transfer.stage_tail()).await;
    let mut offsets = ConsumerOffsetsWire::decode(&transfer.offer.offsets.1).unwrap();
    offsets.next_offset = 12;

    Box::pin(
        transfer.assert_rejected(staged, &offsets.encode(), Some(&chain.encode()), |error| {
            matches!(
                error,
                PartitionInstallError::TailOffsetMismatch {
                    end_offset: 8,
                    next_offset: 12,
                }
            )
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_chainless_tail_ahead_of_the_frontier_when_installing_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), false)).await;
    let staged = Box::pin(transfer.stage_tail()).await;
    let mut offsets = ConsumerOffsetsWire::decode(&transfer.offer.offsets.1).unwrap();
    offsets.next_offset = 8;

    Box::pin(
        transfer.assert_rejected(staged, &offsets.encode(), None, |error| {
            matches!(
                error,
                PartitionInstallError::TailOffsetMismatch {
                    end_offset: 8,
                    next_offset: 8,
                }
            )
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_seal_without_a_staged_log_when_installing_should_leave_the_receiver_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    chain.records.push(ChainRecord::Sealed(SegmentRecord {
        start_offset: 7,
        ..seal
    }));
    let staged = Box::pin(transfer.stage_tail()).await;
    let offsets = Rc::clone(&transfer.offer.offsets.1);

    Box::pin(
        transfer.assert_rejected(staged, &offsets, Some(&chain.encode()), |error| {
            matches!(
                error,
                PartitionInstallError::MissingSealedSegment { start_offset: 7 }
            )
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_same_size_seal_for_other_bytes_when_installing_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    let bytes = different_segment_bytes(seal);
    let entry = consensus::StateArtifact::for_bytes(
        consensus::state_manifest::artifact_kind::SEGMENT_LOG,
        seal.start_offset,
        &bytes,
    );
    assert_ne!(*blake3::hash(&bytes).as_bytes(), seal.hash);
    chain.records.push(advanced(seal));
    let staged = transfer
        .receiver
        .spill_transfer_segment(&entry, bytes, None)
        .await
        .unwrap();
    assert_eq!(
        (staged.start_offset, staged.end_offset, staged.size),
        (6, 8, seal.size)
    );
    let offsets = Rc::clone(&transfer.offer.offsets.1);
    Box::pin(
        transfer.assert_rejected(vec![staged], &offsets, Some(&chain.encode()), |error| {
            matches!(
                error,
                PartitionInstallError::SealedSegmentBytesMismatch { start_offset: 6 }
            )
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_seal_with_the_wrong_size_when_installing_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    chain.records[1] = ChainRecord::Sealed(SegmentRecord {
        size: seal.size + 1,
        ..seal
    });
    let staged = Box::pin(transfer.stage_tail()).await;
    let offsets = Rc::clone(&transfer.offer.offsets.1);
    Box::pin(
        transfer.assert_rejected(staged, &offsets, Some(&chain.encode()), |error| {
            matches!(
                error,
                PartitionInstallError::SealedSegmentBytesMismatch { start_offset: 6 }
            )
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_hard_linked_log_when_its_offered_seal_names_other_bytes_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let mut transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    let staged = Box::pin(transfer.stage_tail()).await;
    let offsets = Rc::clone(&transfer.offer.offsets.1);
    Box::pin(transfer.receiver.install_state_transfer_with_chain(
        &transfer.config,
        transfer.offer.commit_op,
        staged,
        &offsets,
        Some(&chain.encode()),
    ))
    .await
    .unwrap();

    let manifest = transfer.offer.manifest();
    let staged = Box::pin(reuse_scan(&mut transfer.receiver, &manifest)).await;
    let [(_, reused)] = staged.as_slice() else {
        panic!("the receiver must reuse its sealed log");
    };
    assert!(reused.linked);
    let bytes = different_segment_bytes(seal);
    chain.records[1] = ChainRecord::Sealed(SegmentRecord {
        hash: *blake3::hash(&bytes).as_bytes(),
        crc32c: crc32c::crc32c(&bytes),
        ..seal
    });
    chain
        .records
        .push(advanced(*chain.records[1].segment().unwrap()));
    let directory = transfer.partition_dir();
    let files = partition_files(&directory);
    let result = transfer.receiver.queue_state_transfer_install_with_chain(
        transfer.offer.commit_op,
        vec![reused.clone()],
        &offsets,
        Some(&chain.encode()),
        0,
    );
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::SealedSegmentBytesMismatch { start_offset: 6 })
        ),
        "stale seal must not be queued: {result:?}"
    );
    assert!(transfer.receiver.transition.is_none());
    assert_eq!(partition_files(&directory), files);
}

fn different_segment_bytes(seal: SegmentRecord) -> Vec<u8> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bytes = (seal.start_offset..=seal.end_offset)
        .flat_map(|offset| {
            build_segment_record_with_payload(namespace, offset, Bytes::from_static(b"12345678"))
        })
        .collect::<Vec<_>>();
    assert_eq!(bytes.len() as u64, seal.size);
    bytes
}

#[compio::test]
async fn given_remote_segments_whose_total_size_overflows_when_queuing_should_refuse_them() {
    Box::pin(assert_size_overflow(true)).await;
}

#[compio::test]
async fn given_local_and_remote_segments_whose_total_size_overflows_when_queuing_should_refuse_them()
 {
    Box::pin(assert_size_overflow(false)).await;
}

async fn assert_size_overflow(remote_only: bool) {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    chain.records[0] = ChainRecord::TrimPoint(0);
    chain.records.insert(
        1,
        ChainRecord::Remote(SegmentRecord {
            start_offset: 1,
            end_offset: 5,
            size: u64::MAX,
            ..seal
        }),
    );
    let staged = if remote_only {
        chain.records[2] = ChainRecord::Remote(seal);
        Vec::new()
    } else {
        Box::pin(transfer.stage_tail()).await
    };
    let offsets = Rc::clone(&transfer.offer.offsets.1);
    Box::pin(transfer.assert_rejected_on(
        InstallPath::Queued,
        staged,
        &offsets,
        Some(&chain.encode()),
        |error| matches!(error, PartitionInstallError::SegmentSizeOverflow),
    ))
    .await;
}

async fn assert_invalid_remote(end_offset: u64, size: Option<u64>, next_offset: u64) {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    let seal = *chain.records[1].segment().unwrap();
    let size = size.unwrap_or(seal.size);
    chain.records[1] = ChainRecord::Remote(SegmentRecord {
        end_offset,
        size,
        ..seal
    });
    let mut offsets = ConsumerOffsetsWire::decode(&transfer.offer.offsets.1).unwrap();
    offsets.next_offset = next_offset;
    Box::pin(transfer.assert_rejected_on(
        InstallPath::Queued,
        Vec::new(),
        &offsets.encode(),
        Some(&chain.encode()),
        |error| {
            matches!(
                error,
                PartitionInstallError::InvalidRemoteSegment {
                    start_offset: 6,
                    end_offset: end,
                    size: bytes,
                } if *end == end_offset && *bytes == size
            )
        },
    ))
    .await;
}

#[compio::test]
async fn given_a_remote_end_without_a_successor_when_queuing_should_refuse_it() {
    Box::pin(assert_invalid_remote(u64::MAX, None, u64::MAX)).await;
}

#[compio::test]
async fn given_an_empty_remote_segment_when_queuing_should_refuse_it() {
    Box::pin(assert_invalid_remote(8, Some(0), 9)).await;
}

#[compio::test]
async fn given_an_inverted_remote_range_when_queuing_should_refuse_it_even_at_trim() {
    Box::pin(assert_invalid_remote(5, None, 6)).await;
}

#[compio::test]
async fn given_a_seal_at_the_unsealed_tail_frontier_when_installing_should_refuse_it() {
    Box::pin(assert_future_seal(false, 9)).await;
}

#[compio::test]
async fn given_a_seal_beyond_the_empty_tail_frontier_when_installing_should_refuse_it() {
    Box::pin(assert_future_seal(true, 10)).await;
}

async fn assert_future_seal(sealed: bool, start_offset: u64) {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), sealed)).await;
    let mut chain = offered_chain(&transfer.offer);
    let sealed_offer = Box::pin(Transfer::new(&root.path().join("sealed"), true)).await;
    let seal = *offered_chain(&sealed_offer.offer).records[1]
        .segment()
        .unwrap();
    chain.records.push(ChainRecord::Sealed(SegmentRecord {
        start_offset,
        end_offset: start_offset + 2,
        ..seal
    }));
    let offsets = Rc::clone(&transfer.offer.offsets.1);
    let staged = Box::pin(transfer.stage_tail()).await;
    Box::pin(
        transfer.assert_rejected(staged, &offsets, Some(&chain.encode()), |error| {
            matches!(error, PartitionInstallError::MissingSealedSegment { start_offset: missing }
            if *missing == start_offset)
        }),
    )
    .await;
}

#[compio::test]
async fn given_a_trim_only_chain_when_queuing_a_tail_inside_trim_should_refuse_it() {
    Box::pin(assert_invalid_trim(5)).await;
}

#[compio::test]
async fn given_a_trim_without_a_successor_when_queuing_should_refuse_it() {
    Box::pin(assert_invalid_trim(u64::MAX)).await;
}

async fn assert_invalid_trim(trim_point: u64) {
    let root = tempfile::tempdir().unwrap();
    let transfer = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&transfer.offer);
    chain.records = vec![ChainRecord::TrimPoint(trim_point)];
    let mut offsets = ConsumerOffsetsWire::decode(&transfer.offer.offsets.1).unwrap();
    offsets.next_offset = trim_point;
    Box::pin(transfer.assert_rejected_on(
        InstallPath::Queued,
        Vec::new(),
        &offsets.encode(),
        Some(&chain.encode()),
        |error| {
            matches!(
                error,
                PartitionInstallError::FrontierAtOrBelowTrimPoint { next_offset, trim_point: trim }
                    if *next_offset == trim_point && *trim == trim_point
            )
        },
    ))
    .await;
}

#[compio::test]
async fn given_a_seal_left_ahead_of_a_reopened_checkpoint_when_pinning_should_not_offer_it() {
    let root = tempfile::tempdir().unwrap();
    let suffix = Box::pin(Transfer::new(root.path(), true)).await;
    let mut chain = offered_chain(&suffix.offer);
    chain.records.remove(0);

    let (config, mut donor) = Box::pin(replica_with_prepare_history(
        &root.path().join("reopened"),
        0,
    ))
    .await;
    for _ in 0..6 {
        Box::pin(commit_for_offer(
            &mut donor,
            &config,
            Operation::SendMessages,
        ))
        .await;
    }
    Box::pin(checkpoint(&mut donor, &config)).await;
    let cursor = donor.persistence.as_ref().unwrap().segment_checkpoint();
    let directory = config.get_partition_path(1, 1, 0);
    // The suffix belongs to a later checkpoint; boot keeps the chain record
    // before WAL replay restores the suffix to the partition's live log.
    std::fs::copy(
        &suffix.offer.segments[0].log_path,
        config.get_messages_path(1, 1, 0, 6),
    )
    .unwrap();
    std::fs::write(chain_path(&directory), chain.encode()).unwrap();
    let recovered = Box::pin(crate::load_tiered_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        0,
        donor.effective_segment_size(),
        true,
        &PartitionStats::default(),
        cursor,
    ))
    .await
    .unwrap();
    assert_eq!(recovered.segments.len(), 1);
    donor
        .adopt_segment_chain(&recovered.chain.unwrap())
        .unwrap();
    assert!(donor.sealed_segment_record(6).is_some());
    donor.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    assert!(matches!(
        Box::pin(donor.state_transfer_offer(&config)).await,
        Err(PartitionTransferUnavailable::FlushPending)
    ));
    Box::pin(settle_partition_io(&mut donor, &config)).await;
    let offer = Box::pin(donor.state_transfer_offer(&config)).await.unwrap();
    assert_eq!(offered(&offer), [0]);
    assert_eq!(
        ConsumerOffsetsWire::decode(&offer.offsets.1)
            .unwrap()
            .next_offset,
        6
    );
    assert!(
        !offered_chain(&offer)
            .records
            .iter()
            .any(|record| record.segment().is_some())
    );
    assert!(donor.sealed_segment_record(6).is_some());
}

#[compio::test]
async fn given_valid_trimmed_offers_when_installing_should_reopen_the_same_log() {
    for (sealed, remote) in [(true, false), (true, true), (false, false)] {
        let root = tempfile::tempdir().unwrap();
        let mut transfer = Box::pin(Transfer::new(root.path(), sealed)).await;
        let mut chain = offered_chain(&transfer.offer);
        let (staged, location) = if remote {
            chain.records[1] = ChainRecord::Remote(*chain.records[1].segment().unwrap());
            (Vec::new(), SegmentLocation::Remote)
        } else if sealed {
            let seal = *chain.records[1].segment().unwrap();
            (
                Box::pin(transfer.stage_seeded_tail(seal)).await,
                SegmentLocation::Local,
            )
        } else {
            (
                Box::pin(transfer.stage_tail()).await,
                SegmentLocation::Local,
            )
        };

        Box::pin(transfer.receiver.install_state_transfer_with_chain(
            &transfer.config,
            transfer.offer.commit_op,
            staged,
            &transfer.offer.offsets.1,
            Some(&chain.encode()),
        ))
        .await
        .unwrap();
        let directory = transfer.partition_dir();
        let segment_size = transfer.receiver.effective_segment_size();
        let expected_tail_start = if sealed { 9 } else { 6 };
        assert_eq!(transfer.receiver.offset_frontier(), 9);
        assert_eq!(transfer.receiver.log.segments()[0].location, location);
        assert_eq!(transfer.receiver.log.segments()[0].sealed, sealed);
        assert_eq!(
            transfer.receiver.log.active_segment().start_offset,
            expected_tail_start
        );
        let cursor = transfer
            .receiver
            .persistence
            .as_ref()
            .unwrap()
            .segment_checkpoint()
            .unwrap();
        assert_eq!(cursor.start_offset, expected_tail_start);
        assert_eq!(cursor.next_offset, 9);
        assert_eq!(cursor.length == 0, sealed);
        drop(transfer.receiver);

        let namespace = IggyNamespace::new(1, 1, 0);
        let (wal, _) =
            PartitionPersistence::open(&directory.join("prepares-0"), namespace.inner(), 0)
                .await
                .unwrap();
        assert_eq!(wal.segment_checkpoint(), Some(cursor));
        let recovered = Box::pin(crate::load_tiered_segments(
            &transfer.config,
            namespace,
            0,
            segment_size,
            true,
            &PartitionStats::default(),
            Some(cursor),
        ))
        .await
        .unwrap();
        let first = &recovered.segments[0].segment;
        assert_eq!(
            (first.start_offset, first.end_offset, first.location),
            (6, 8, location)
        );
        assert_eq!(first.sealed, sealed);
        assert_eq!(recovered.segments.len(), if sealed { 2 } else { 1 });
        let last = &recovered.segments.last().unwrap().segment;
        assert_eq!(last.start_offset, expected_tail_start);
        assert!(!last.sealed);
    }
}
