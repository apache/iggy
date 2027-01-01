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

//! The partition of a linked shadow topic as the server builds it: from the
//! options of its topic, not from a switch a test sets.

use super::linked_append::{hand_over, origin_batch, segment_bounds};
use super::linked_gap_files::{
    checkpoint, commit_held_through, linked_backup, origin_of, poll_from, reboot_with,
};
use super::peer_log::polled;
use super::repair_floor::{VIEW_START_HEAD, start_view_behind_its_head};
use super::*;
use crate::{LinkedAppendError, LinkedGap, linked_request_in};
use consensus::JoinMode;
use iggy_common::{GeoMode, PollingStrategy, ResourceOptions, TopicCreateOptions, TopicType};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;

/// The runtime options of a shadow topic of a peer's `geo_link` topic, as
/// the metadata resolves them.
fn linked_shadow_options() -> TopicRuntimeOptions {
    let mut options = ResourceOptions::default();
    iggy_common::fix_options_by_mode(&mut options, Some(GeoMode::GeoLink)).runtime
}

/// The runtime options of a `geo_link` topic in its own cluster.
fn link_origin_options() -> TopicRuntimeOptions {
    TopicRuntimeOptions::from(&TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    })
}

#[compio::test]
async fn given_the_options_of_a_linked_shadow_topic_when_a_partition_takes_them_should_append_the_link_and_refuse_sends()
 {
    let options = linked_shadow_options();
    assert!(options.geo_link_shadow && !options.tiered_storage);
    let mut partition = test_partition();
    partition.set_runtime_options(options);
    assert!(partition.is_linked());
    assert!(partition.leads_linked_log());

    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 2), LinkedGap::Refuse).await,
        Ok(())
    );
    assert_eq!(partition.linked_next_offset(), 2);

    let namespace = partition.namespace();
    let head = partition.consensus.sequencer().current_sequence();
    let mut send = checksumless_send_request(namespace, 1);
    send.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(namespace, 0));
    let (sender, refusal) = consensus::oneshot_channel();
    partition.on_request(send, Some(sender)).await;
    assert_eq!(partition.consensus.sequencer().current_sequence(), head);
    assert_eq!(
        refusal.await.unwrap().header().status,
        IggyError::FeatureUnavailable.as_code()
    );
}

#[compio::test]
async fn given_the_options_of_a_link_origin_topic_when_a_partition_takes_them_should_refuse_linked_batches()
 {
    let options = link_origin_options();
    assert!(options.geo_link_origin && !options.geo_link_shadow);
    let mut partition = test_partition();
    partition.set_runtime_options(options);

    assert!(!partition.is_linked());
    assert!(!partition.leads_linked_log());
    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 2), LinkedGap::Refuse).await,
        Err(LinkedAppendError::NotLinked)
    );
}

#[test]
fn given_the_linked_primary_of_an_old_view_when_it_rejoins_as_a_backup_should_not_lead_the_linked_log()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.join(JoinMode::ProbeAsBackup {
        await_state_transfer: false,
    });
    let mut partition: IggyPartition<IggyMessageBus> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    );
    partition.set_runtime_options(linked_shadow_options());

    assert!(partition.consensus.is_primary());
    assert!(partition.consensus.has_ceded_primaryship());
    assert!(!partition.leads_linked_log());
}

#[test]
fn given_a_linked_primary_when_it_cedes_the_primaryship_should_not_lead_the_linked_log() {
    let mut partition = test_partition_with_replicas(3);
    partition.set_runtime_options(linked_shadow_options());
    assert!(partition.leads_linked_log());

    partition.consensus.init_as_backup();

    assert!(partition.consensus.is_primary() && partition.consensus.is_normal());
    assert!(!partition.leads_linked_log());
}

#[compio::test]
async fn given_a_new_linked_primary_when_it_has_not_applied_its_view_start_should_not_lead_the_linked_log()
 {
    let (partition, _) = recording_partition_at(1, 3);
    let mut partition = Box::new(partition);
    partition.set_runtime_options(linked_shadow_options());
    Box::pin(start_view_behind_its_head(&mut partition)).await;
    assert!(partition.consensus.is_primary() && partition.consensus.is_normal());

    assert!(!partition.leads_linked_log());

    partition.consensus.advance_commit_max(VIEW_START_HEAD);
    Box::pin(partition.commit_journal(&repair_config())).await;
    assert!(partition.leads_linked_log());
}

#[compio::test]
async fn given_a_batch_behind_room_for_the_request_header_when_handed_over_should_append_it_as_stored()
 {
    let mut partition = test_partition();
    partition.set_runtime_options(linked_shadow_options());
    let batch = origin_batch(0, 3);
    let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(size_of::<RoutedRequestHeader>());
    buffer.extend_from_slice(&batch);

    let request = linked_request_in(
        partition.namespace(),
        partition.created_revision(),
        0,
        buffer,
    )
    .unwrap();
    assert_eq!(
        partition
            .on_linked_request(request, LinkedGap::Refuse, None)
            .await,
        Ok(())
    );
    assert_eq!(partition.linked_next_offset(), 3);

    // A buffer without the room is no request.
    let mut short = Owned::<MESSAGE_ALIGN>::zeroed(8);
    short.extend_from_slice(&batch);
    assert!(linked_request_in(partition.namespace(), 0, 0, short).is_err());
}

#[compio::test]
async fn given_a_linked_shadow_with_files_when_it_boots_from_its_options_should_replay_the_wal_and_keep_the_switch()
 {
    let batches = [
        origin_batch(100, 2),
        origin_batch(102, 3),
        origin_batch(105, 1),
    ];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 1)).await;
    Box::pin(checkpoint(&mut backup, &config)).await;
    // The last two ops reach the WAL past its checkpoint, so the boot
    // replays them as linked prepares.
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 3)).await;
    drop(backup);

    let mut backup = Box::pin(reboot_with(&config, |partition| {
        partition.set_runtime_options(linked_shadow_options());
    }))
    .await;

    assert!(backup.is_linked());
    Box::pin(commit_held_through(&mut backup, &config, 3)).await;
    assert_eq!(segment_bounds(&backup), [(100, 105, false)]);
    assert_eq!(backup.linked_next_offset(), 106);
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(105), 6));
    assert_eq!(bytes, batches.concat());
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(103)).await,
        (Some(105), 3)
    );
}
