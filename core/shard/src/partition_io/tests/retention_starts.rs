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

#[compio::test]
async fn given_a_committed_floor_at_the_start_when_the_pass_ends_should_report_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(trimmed_owner(directory.path(), SEALED_SEGMENTS - 1)).await;

    clean(&owner).await;

    assert_eq!(reported_starts(&owner), Vec::<u64>::new());
}

/// A single-voter primary of [`namespace`] that expires its own segments,
/// whose [`SEALED_SEGMENTS`] sealed segments of one message each retention
/// removed, with the committed floor at `deleted_up_to_offset`.
async fn trimmed_owner(directory: &Path, deleted_up_to_offset: u64) -> IoTestShard {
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
