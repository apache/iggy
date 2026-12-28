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
use crate::handover::{AppliedAbandon, AppliedCut, GroupAbandon, GroupCut, Handover};
use crate::state_machine::tests::{commit_all, head, refusal};
use crate::tiered_floor::AdvanceTieredFloor;
use consensus::{ConfigurationEpoch, GroupConfiguration, ReplicaSet};
use iggy_common::StorageIncarnation;
use std::path::Path;
use std::time::{Duration, Instant};

const AUTHORIZED_OP: u64 = 41;
const TIERED_UP_TO: u64 = 9;

#[compio::test]
async fn given_an_abandonment_above_the_checkpoint_when_the_partition_restarts_should_replay_it_from_the_wal_and_keep_the_fence()
 {
    let root = tempfile::tempdir().expect("temp dir");
    let (config, mut source) = wal_partition(root.path()).await;
    let request = source
        .advance_tiered_floor_request(&advance(), 1)
        .expect("floor request");
    commit(&mut source, request).await;
    checkpoint(&mut source, &config).await;
    assert_eq!(checkpoint_op(&source), 1);
    let request = source
        .abandon_request(&abandon_of(&source), 2)
        .expect("abandon request");
    commit(&mut source, request).await;
    let fence = fence_of(&source).expect("committed fence");
    assert_eq!(fence.op, 2, "the abandonment lives only in the WAL suffix");
    drop(source);

    let mut recovered = reopen(&config).await;
    assert_eq!(recovered.tiered_floor(), Some(TIERED_UP_TO));
    assert_eq!(fence_of(&recovered), None, "the checkpoint holds no fence");
    commit_all(&mut recovered).await;
    assert_eq!(fence_of(&recovered), Some(fence));

    refuse_stale_cut_and_take_next(&mut recovered, 2).await;
}

#[compio::test]
async fn given_a_checkpointed_abandonment_and_a_wal_suffix_when_the_partition_restarts_should_keep_the_fence()
 {
    let root = tempfile::tempdir().expect("temp dir");
    let (config, mut source) = wal_partition(root.path()).await;
    let request = source
        .abandon_request(&abandon_of(&source), 1)
        .expect("abandon request");
    commit(&mut source, request).await;
    let fence = fence_of(&source).expect("committed fence");
    checkpoint(&mut source, &config).await;
    assert_eq!(checkpoint_op(&source), fence.op);
    let request = source
        .advance_tiered_floor_request(&advance(), 2)
        .expect("floor request");
    commit(&mut source, request).await;
    assert_eq!(head(&source), 2);
    drop(source);

    let mut recovered = reopen(&config).await;
    assert_eq!(
        fence_of(&recovered),
        Some(fence),
        "the checkpoint restores the fence"
    );
    assert_eq!(recovered.tiered_floor(), None, "op 2 is still in the WAL");
    commit_all(&mut recovered).await;
    assert_eq!(recovered.tiered_floor(), Some(TIERED_UP_TO));
    assert_eq!(fence_of(&recovered), Some(fence));

    refuse_stale_cut_and_take_next(&mut recovered, 2).await;
}

/// A single-replica partition with a WAL and an empty first segment.
async fn wal_partition(root: &Path) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).expect("partition dir");
    let (mut partition, _) = recording_partition_at(0, 1);
    partition
        .register_builtin_state_machines()
        .expect("state machines");
    partition.set_partition_dir(directory);
    partition.runtime_options.durability = Replicated;
    partition.open_persistence().await.expect("persistence");
    partition.log.retire_front().expect("retire front");
    partition
        .install_empty_segment(&config, 0)
        .await
        .expect("empty segment");
    (config, partition)
}

/// Opens the partition again: the receipts at the WAL checkpoint, then the
/// WAL suffix above it, which the next commit applies.
async fn reopen(config: &PartitionsConfig) -> IggyPartition<RecordingBus> {
    let (mut partition, _) = recording_partition_at(0, 1);
    partition
        .register_builtin_state_machines()
        .expect("state machines");
    partition.set_partition_dir(config.get_partition_path(1, 1, 0));
    partition.open_persistence().await.expect("persistence");
    partition
}

async fn commit(
    partition: &mut IggyPartition<RecordingBus>,
    request: Message<RoutedRequestHeader>,
) {
    Box::pin(partition.on_request(request, None)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().expect("persistence"));
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .expect("persistence drain");
    partition.drive_persistence().await;
    commit_all(partition).await;
}

/// Past the fence of [`AUTHORIZED_OP`], only the next move cuts.
async fn refuse_stale_cut_and_take_next(partition: &mut IggyPartition<RecordingBus>, last: u64) {
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let stale = cut_of(AUTHORIZED_OP);
    let request = partition
        .cut_request(&stale, last + 1)
        .expect("stale cut request");
    assert_eq!(
        refusal(partition, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(head(partition), last, "the abandoned move cannot cut");

    let next = cut_of(AUTHORIZED_OP + 1);
    let request = partition
        .cut_request(&next, last + 2)
        .expect("next cut request");
    commit(partition, request).await;
    assert_eq!(
        partition.handover().and_then(Handover::open_cut),
        Some(AppliedCut {
            op: last + 1,
            cut: next
        })
    );
}

async fn checkpoint(partition: &mut IggyPartition<RecordingBus>, config: &PartitionsConfig) {
    Rc::clone(partition.persistence.as_ref().expect("persistence")).request_checkpoint();
    assert!(run_checkpoint(partition, config).await.is_some());
}

fn checkpoint_op(partition: &IggyPartition<RecordingBus>) -> u64 {
    partition
        .persistence
        .as_ref()
        .expect("persistence")
        .checkpoint_op()
}

fn fence_of(partition: &IggyPartition<RecordingBus>) -> Option<AppliedAbandon> {
    partition
        .handover()
        .and_then(|handover| handover.abandoned_move(AUTHORIZED_OP))
}

fn advance() -> AdvanceTieredFloor {
    AdvanceTieredFloor {
        start: 0,
        up_to: TIERED_UP_TO,
        hash: [7; 32],
    }
}

fn abandon_of(partition: &IggyPartition<RecordingBus>) -> GroupAbandon {
    GroupAbandon {
        authorized_op: AUTHORIZED_OP,
        source_epoch: ConfigurationEpoch::STATIC,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        target_digest: 77,
    }
}

fn cut_of(authorized_op: u64) -> GroupCut {
    let nodes = [0, 1, 3];
    GroupCut {
        authorized_op,
        source_epoch: ConfigurationEpoch::STATIC,
        target: GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&nodes).expect("members"),
            &nodes.map(|node| StorageIncarnation::from(u128::from(node) + 100)),
        )
        .expect("target configuration"),
        designated: 0,
    }
}
