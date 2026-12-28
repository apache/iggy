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

//! A partition never stamps a prepare below the log that it restored.
//!
//! Consensus keeps the floor of prepare timestamps in memory. A boot and a
//! state-transfer install restore the log without it, so a primary whose wall
//! clock stepped back since then stamped new batches below committed ones.

use super::*;

/// A log stamped this far ahead of the wall clock stands for a clock that
/// stepped back an hour after the log was written.
const AHEAD_MICROS: u64 = 3_600_000_000;

/// A command uses the local clock, which can trail an imported batch's source clock.
async fn commit_earlier_command(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    parent: u128,
    batch_timestamp: u64,
) {
    let request = store_offset_request(42, 1, ConsumerKind::Consumer, 7, 0, AckLevel::Quorum);
    let command = offset_prepare(partition, request, 2, parent);
    let header = *command.header();
    assert!(header.timestamp < batch_timestamp);
    let entry = partition.apply_replicated_operation(command).await.unwrap();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence.append(entry, true).unwrap();
    assert!(persistence.start());
    persistence.run().await;
    partition.consensus.with_pipeline_mut(|pipeline| {
        pipeline.push(PipelineEntry::new(header));
    });
    partition.consensus.advance_commit_max(header.op);
    partition.commit_journal(config).await;
    assert_eq!(partition.consensus.commit_min(), header.op);
}

#[compio::test]
async fn given_a_log_stamped_ahead_of_the_clock_when_the_rebooted_primary_projects_should_stamp_above_it()
 {
    let root = tempfile::tempdir().unwrap();
    let ahead = iggy_common::IggyTimestamp::now().as_micros() + AHEAD_MICROS;
    let (partition, _, config, _) =
        partition_with_committed_send_at(root.path(), iggy_common::Durability::Persisted, 1, ahead)
            .await;
    let created_revision = partition.created_revision();
    drop(partition);

    let rebooted = Box::pin(super::checkpoint_policy::reboot(
        &config,
        created_revision,
        1,
    ))
    .await;
    assert_eq!(rebooted.consensus().sequencer().current_sequence(), 1);
    assert!(rebooted.consensus().is_primary());
    let stamped = projected_timestamp(&rebooted);
    assert!(stamped > ahead, "stamped {stamped}, restored {ahead}");
}

#[compio::test]
async fn given_a_command_older_than_a_replayed_batch_when_rebooting_should_stamp_above_the_batch() {
    let root = tempfile::tempdir().unwrap();
    let ahead = iggy_common::IggyTimestamp::now().as_micros() + AHEAD_MICROS;
    let (mut partition, _, config, parent) =
        partition_with_committed_send_at(root.path(), Persisted, 1, ahead).await;
    commit_earlier_command(&mut partition, &config, parent, ahead).await;
    let created_revision = partition.created_revision();
    drop(partition);

    let rebooted = Box::pin(super::checkpoint_policy::reboot(
        &config,
        created_revision,
        1,
    ))
    .await;
    assert_eq!(rebooted.consensus().sequencer().current_sequence(), 2);
    assert_eq!(rebooted.log.journal().info.max_timestamp, ahead);
    assert!(projected_timestamp(&rebooted) > ahead);
}

#[compio::test]
async fn given_a_transfer_stamped_ahead_of_the_clock_when_the_receiver_projects_should_stamp_above_it()
 {
    for with_checkpoint_prepare in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let ahead = iggy_common::IggyTimestamp::now().as_micros() + AHEAD_MICROS;
        let (mut donor, _, config, parent) = partition_with_committed_send_at(
            root.path(),
            iggy_common::Durability::Replicated,
            3,
            ahead,
        )
        .await;
        commit_earlier_command(&mut donor, &config, parent, ahead).await;
        donor.set_io_notifier(
            Rc::new(|_, _| {}),
            crate::largest_legal_job_charge().unwrap(),
        );
        let first = donor.state_transfer_offer(&config).await;
        assert!(
            matches!(first, Err(PartitionTransferUnavailable::FlushPending)),
            "{:?}",
            first.map(|offer| offer.commit_op)
        );
        settle_partition_io(&mut donor, &config).await;
        let offer = donor.state_transfer_offer(&config).await.unwrap();
        assert_eq!(offer.commit_op, 2);
        let mut offsets =
            crate::state_transfer::ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
        assert_ne!(
            offsets.checkpoint_prepare,
            Vec::<u8>::new(),
            "the donor offered no checkpoint prepare"
        );
        if !with_checkpoint_prepare {
            // A donor without a WAL offers none, so only the segment knows
            // when the history was stamped.
            offsets.checkpoint_prepare.clear();
        }
        let offsets = offsets.encode();

        let (_receiver_directory, mut receiver) = transfer_receiver();
        let segment = &offer.segments[0];
        let mut bytes = std::fs::read(&segment.log_path).unwrap();
        bytes.truncate(usize::try_from(segment.entry.len).unwrap());
        let staged = receiver
            .spill_transfer_segment(&segment.entry, bytes, None)
            .await
            .unwrap();
        receiver
            .install_state_transfer(&config, offer.commit_op, vec![staged], &offsets)
            .await
            .unwrap();
        assert_eq!(receiver.consensus().commit_min(), offer.commit_op);
        let stamped = projected_timestamp(&receiver);
        assert!(
            stamped > ahead,
            "with checkpoint prepare {with_checkpoint_prepare}: stamped {stamped}, installed {ahead}"
        );
    }
}

/// The timestamp of the next prepare that `partition` projects, as its primary
/// stamps each request.
fn projected_timestamp<B: MessageBus>(partition: &IggyPartition<B>) -> u64 {
    store_offset_request(42, 1, ConsumerKind::Consumer, 7, 0, AckLevel::Quorum)
        .project(partition.consensus())
        .header()
        .timestamp
}
