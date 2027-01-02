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

//! The retained start a voter reports after its own retention pass.

use super::segment_uploads::{SEALED_SEGMENTS, namespace, pumped, until};
use super::*;
use crate::MetadataSubmit;
use consensus::StateTransferStage;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::IggyExpiry;
use metadata::impls::metadata::StreamsFrontend;

/// The incarnation the fixture's metadata names.
const INCARNATION: u64 = 1;

#[compio::test]
async fn given_a_voter_trimmed_past_the_floor_when_its_pass_ends_should_report_its_start() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner(directory.path(), 0)).await;

    clean(&owner).await;
    assert_eq!(reported_starts(&owner), [SEALED_SEGMENTS]);

    clean(&owner).await;
    assert_eq!(
        reported_starts(&owner),
        Vec::<u64>::new(),
        "the metadata primary drops the repeat"
    );
}

/// The I/O lane finishes a removal after its pass, so a voter that removes
/// a segment on every pass reports the start the previous removal left before
/// it starts the next one.
#[compio::test]
async fn given_a_removal_on_every_pass_when_the_pass_runs_should_report_the_start_the_last_one_left()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner_resealed(directory.path(), 0, 1)).await;
    assert_eq!(sealed_segments(&owner), 1);

    clean(&owner).await;

    assert_eq!(reported_starts(&owner), [SEALED_SEGMENTS]);
    assert_eq!(
        local_start(&owner),
        SEALED_SEGMENTS,
        "the removal is still on the lane"
    );
}

#[compio::test]
async fn given_a_committed_floor_at_the_start_when_the_pass_ends_should_report_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner(directory.path(), SEALED_SEGMENTS - 1)).await;

    clean(&owner).await;

    assert_eq!(reported_starts(&owner), Vec::<u64>::new());
}

/// A topic that dropped its policy stages no pass, so the cleaner asks for
/// the start an earlier policy left directly.
#[compio::test]
async fn given_a_trimmed_voter_without_a_policy_when_the_cleaner_asks_should_report_its_start() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner(directory.path(), 0)).await;

    assert!(owner.report_unretained_start(namespace()));

    assert_eq!(reported_starts(&owner), [SEALED_SEGMENTS]);
}

/// A state transfer can install segments below a start the voter reported.
/// Peers that report later must not raise the floor over what it holds.
#[compio::test]
async fn given_a_recorded_start_above_the_retained_one_when_the_pass_ends_should_retract_it() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner(directory.path(), SEALED_SEGMENTS - 1)).await;
    let streams = owner.plane.metadata().mux_stm.streams();
    streams.seed_cluster_report(start_report(SEALED_SEGMENTS + 3), 99);
    assert_eq!(recorded_start(&owner), Some(SEALED_SEGMENTS + 3));

    clean(&owner).await;

    assert_eq!(reported_starts(&owner), [SEALED_SEGMENTS]);
    assert_eq!(recorded_start(&owner), None);
    clean(&owner).await;
    assert_eq!(reported_starts(&owner), Vec::<u64>::new());
}

/// The voter withdraws its start once a state transfer pulled every
/// artifact, before it installs the history, so no floor confirmed by the
/// start can commit over the installed messages.
#[compio::test]
async fn given_a_recorded_start_when_a_pulled_transfer_installs_should_retract_it_first() {
    // Not the trimmed fixture, whose pump shut its partitions down.
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |_| {});
    let streams = owner.plane.metadata().mux_stm.streams();
    streams.seed_cluster_report(start_report(SEALED_SEGMENTS), 99);
    {
        let partitions = owner.plane.partitions();
        let slot = partitions.transfer_slot();
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.consensus().set_partition_incarnation(INCARNATION);
        partition.consensus().begin_state_transfer_await();
        partition
            .consensus()
            .set_state_transfer_stage(StateTransferStage::Fetching);
        partition.set_transfer(Some(PartitionTransferSession {
            nonce: 1,
            peer: 1,
            commit_op: SEALED_SEGMENTS,
            artifacts: Vec::new(),
            target_accepted: true,
            hash_seals: false,
            idle_ticks: 0,
            local_writer_wait_ticks: 0,
            spill: None,
            scan: None,
            seed: None,
            pulled_len: 0,
            slot,
        }));
    }

    owner
        .on_partition_transfer_progress(namespace().inner())
        .await;

    assert_eq!(reported_starts(&owner), [0]);
    assert_eq!(recorded_start(&owner), None);
}

/// A single-voter primary of [`namespace`] that expires its own segments,
/// whose [`SEALED_SEGMENTS`] sealed segments of one message each retention
/// removed, with the committed floor at `deleted_up_to_offset`.
async fn trimmed_owner(directory: &Path, deleted_up_to_offset: u64) -> IoTestShard {
    trimmed_owner_resealed(directory, deleted_up_to_offset, 0).await
}

/// [`trimmed_owner`] with `resealed` more sealed segments committed after
/// the trim, which the next retention pass removes.
async fn trimmed_owner_resealed(
    directory: &Path,
    deleted_up_to_offset: u64,
    resealed: u64,
) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        inner
            .items
            .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
            .expect("the stream")
            .topics[0]
            .partitions[0]
            .deleted_up_to_offset = deleted_up_to_offset;
    });
    let partitions = owner.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
    let segment_size = IggyByteSize::from(1);
    partition.set_runtime_options(TopicRuntimeOptions {
        segment_size: Some(segment_size),
        messages_required_to_save: Some(1),
        ..Default::default()
    });
    attach_segment_files(partition, directory, false).await;
    partition.log.active_segment_mut().max_size = segment_size;
    partition.register_builtin_state_machines().unwrap();
    pumped(&owner, async {
        seal_segments(&owner, SEALED_SEGMENTS).await;
        // The I/O lane removes the segments, so a pass reports the start it
        // left only on the pass after.
        clean(&owner).await;
        until(&owner, |owner| local_start(owner) == SEALED_SEGMENTS).await;
        for sealed in 1..=resealed {
            owner.senders[0]
                .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
                    request: send_request(namespace(), SEALED_SEGMENTS + sealed),
                    reply: channel(1).0,
                    attachment: None,
                }))
                .unwrap();
            until(&owner, |owner| sealed_segments(owner) as u64 == sealed).await;
        }
    })
    .await;
    // The sends carry no incarnation, so the fixture names the one its
    // metadata holds only once they committed.
    partitions
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .set_partition_incarnation(INCARNATION);
    while owner.inbox.try_recv().is_ok() {}
    owner
}

/// Commit `count` sends, each of which seals its segment.
async fn seal_segments(owner: &IoTestShard, count: u64) {
    for request in 1..=count {
        owner.senders[0]
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
                request: send_request(namespace(), request),
                reply: channel(1).0,
                attachment: None,
            }))
            .unwrap();
        until(owner, |owner| {
            let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
            let sealed = partition
                .log
                .segments()
                .iter()
                .filter(|segment| segment.sealed);
            sealed.count() as u64 == request
        })
        .await;
    }
}

/// A retention pass that keeps no sealed bytes.
async fn clean(owner: &IoTestShard) {
    owner
        .on_clean_partition(
            namespace(),
            IggyTimestamp::now(),
            IggyExpiry::NeverExpire,
            Some(0),
        )
        .await;
}

fn sealed_segments(owner: &IoTestShard) -> usize {
    let partitions = owner.plane.partitions();
    let partition = partitions.get_by_ns(&namespace()).unwrap();
    partition
        .log
        .segments()
        .iter()
        .filter(|segment| segment.sealed)
        .count()
}

fn local_start(owner: &IoTestShard) -> u64 {
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .migration_start_offset()
}

/// The retained starts the passes handed to shard 0, taken off the inbox the
/// way the pump would, with what the primary of this single-voter metadata
/// would commit recorded the way its apply does.
fn reported_starts(owner: &IoTestShard) -> Vec<u64> {
    let mut starts = Vec::new();
    while let Ok(frame) = owner.inbox.try_recv() {
        let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
            MetadataSubmit::ReportClusterTransition(report),
        )) = frame
        else {
            continue;
        };
        let ReportClusterTransitionRequest::RetentionStart {
            namespace: reported,
            incarnation,
            configuration_epoch,
            node,
            start_offset,
            ..
        } = report
        else {
            panic!("only a retention start is reported");
        };
        assert_eq!(
            (reported, incarnation, configuration_epoch, node),
            (namespace().inner(), INCARNATION, 0, 0)
        );
        let streams = owner.plane.metadata().mux_stm.streams();
        if streams.read(|inner| inner.retention_start_is_news(&report)) {
            streams.seed_cluster_report(report, 100);
            starts.push(start_offset);
        }
    }
    starts
}

/// The retention start of this voter for the fixture's incarnation.
fn start_report(start_offset: u64) -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::RetentionStart {
        namespace: namespace().inner(),
        incarnation: INCARNATION,
        configuration_epoch: 0,
        node: 0,
        start_offset,
        metadata_op: 0,
    }
}

/// The start the metadata of this voter records for it.
fn recorded_start(owner: &IoTestShard) -> Option<u64> {
    owner.plane.metadata().mux_stm.streams().read(|inner| {
        inner
            .retention_starts
            .recorded(namespace().inner(), INCARNATION, 0, 0)
    })
}
