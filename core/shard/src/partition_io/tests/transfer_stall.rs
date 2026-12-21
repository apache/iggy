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

/// The donor dies with an artifact half pulled. The pull stalls through its
/// retry budget and is abandoned: nothing of it is installed, its slot and
/// its staging room go back to the node, and the re-arm pulls from the next
/// peer instead of the dead donor.
#[compio::test]
async fn given_a_donor_that_died_mid_pull_when_the_stall_budget_runs_out_should_drop_the_partial_pull_free_its_room_and_pull_from_the_next_peer()
 {
    const RESERVE: u64 = 1024;
    const DISK_BYTES: u64 = 1 << 30;
    const ROUNDS_MAX: usize = 64;
    static USAGE: server_common::DiskUsage = server_common::DiskUsage::new();
    let node = Arc::new(partitions::FreeSpaceReserve::new(RESERVE, &USAGE));
    let (sample, settled_bytes) = USAGE
        .rebase(|| {
            let sample = partitions::DiskSample {
                total: 2 * DISK_BYTES,
                free: DISK_BYTES,
            };
            Some((sample, DISK_BYTES))
        })
        .expect("the measurement succeeds");
    node.observe(sample, settled_bytes);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let staging =
        IggyPartitions::<IggyMessageBus>::new(ShardId::new(1), partitions.config().clone())
            .with_transfer_space(Some(Arc::clone(&node)));
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut backup = repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
    backup.consensus().begin_state_transfer_await();
    owner
        .arm_partition_transfer(&mut backup, REPAIR_PRIMARY)
        .await;
    let segment = send_request(namespace, 1).body().to_vec();
    let half = segment.len() / 2;
    let session = backup.transfer_mut().expect("an armed pull");
    session.slot = staging.try_transfer_slot(1).expect("a node slot");
    session.commit_op = LAGGING_COMMIT_MAX;
    session.target_accepted = true;
    session.artifacts = vec![
        TransferArtifact::Pending(ArtifactProgress {
            entry: StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, &segment),
            buf: segment[..half].to_vec(),
        }),
        TransferArtifact::Pending(ArtifactProgress {
            entry: StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, b"offsets"),
            buf: Vec::new(),
        }),
    ];
    session.pulled_len = half as u64;
    let free_bytes = node.free_bytes();
    assert!(session.reserve_missing(u64::MAX));
    assert!(
        node.free_bytes() < free_bytes,
        "the pull holds staging room"
    );
    backup
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    let before = (
        backup.log.segments().len(),
        backup.consensus().commit_min(),
        backup.offset_frontier(),
    );
    partitions.insert(namespace, backup);

    let mut abandoned_at = None;
    let mut next_peer = None;
    for round in 0..ROUNDS_MAX {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = partitions.get_by_ns(&namespace).expect("the partition");
        match (
            abandoned_at,
            partition.transfer().map(|session| session.peer),
        ) {
            (None, Some(peer)) => assert_eq!(peer, REPAIR_PRIMARY, "round {round}"),
            (None, None) => {
                abandoned_at = Some(round);
                assert_eq!(
                    (
                        partition.log.segments().len(),
                        partition.consensus().commit_min(),
                        partition.offset_frontier(),
                    ),
                    before,
                    "nothing of the partial pull is installed"
                );
                assert_eq!(
                    partition.consensus().state_transfer_stage(),
                    StateTransferStage::Idle
                );
                assert_eq!(staging.transfers_inflight(), 0, "the slot is back");
                assert_eq!(node.free_bytes(), free_bytes, "the staging room is back");
                let rearm = partition
                    .transfer_rearm
                    .as_ref()
                    .expect("a scheduled re-arm");
                assert_ne!(
                    rearm.peer, REPAIR_PRIMARY,
                    "the re-arm leaves the dead donor"
                );
            }
            (Some(_), Some(peer)) => {
                next_peer = Some(peer);
                break;
            }
            (Some(_), None) => {}
        }
    }
    let abandoned_at = abandoned_at.expect("the stall budget abandons the pull");
    assert!(
        abandoned_at >= consensus::STATE_TRANSFER_MAX_STALL_RETRIES as usize,
        "the pull retries the donor before it gives up, abandoned at round {abandoned_at}"
    );
    let next_peer = next_peer.expect("the re-arm pulls again");
    assert_ne!(next_peer, REPAIR_PRIMARY);
    assert_eq!(node.free_bytes(), free_bytes);
}
