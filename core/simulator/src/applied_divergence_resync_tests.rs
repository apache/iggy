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

//! A view that contradicts an op this replica already applied fences that
//! one partition for a resync by state transfer. The WAL's parent check
//! would otherwise refuse the view's next prepare and stop the node.

use super::*;
use bytes::Bytes;
use consensus::{StateTransferStage, Status};
use iggy_binary_protocol::{
    ConsensusHeader, DoViewChangeHeader, StartViewHeader, StateTransferTargetHeader,
};
use partitions::state_transfer::PartitionTransferSession;
use server_common::MessageBag;

const CLIENT_ID: u128 = 1;
/// Backup of view 0 and primary of view 4.
const DIVERGED: u8 = 1;
/// One single-message send per op, so op `n` holds offset `n - 1`.
const SENDS: u64 = 5;
const SETTLE_STEPS: usize = 2_000;

/// Every replica applied `SENDS` sends.
fn applied_sends(namespace: IggyNamespace) -> Simulator {
    let (mut sim, client) = partition_repair_driver_tests::cluster(0x5EED_4476);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    for index in 0..SENDS {
        let reply = tests::submit_and_wait_for_reply(
            &mut sim,
            CLIENT_ID,
            0,
            client.send_messages(namespace, &[Bytes::from(format!("applied-{index}"))]),
        );
        assert_eq!(reply.header().status, 0);
    }
    let applied = |sim: &Simulator| {
        sim.replicas[usize::from(DIVERGED)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(|partition| partition.consensus().commit_min() == SENDS)
    };
    assert!(
        (0..SETTLE_STEPS).any(|_| {
            sim.step();
            applied(&sim)
        }),
        "replica {DIVERGED} never applied op {SENDS}"
    );
    sim
}

/// A history that leaves the cluster's at `from_op` and runs to `SENDS`,
/// newest first like a view's headers.
fn forged_suffix(sim: &Simulator, namespace: IggyNamespace, from_op: u64) -> Vec<PrepareHeader> {
    let mut parent = tests::retained_prepare(sim, 0, namespace, from_op - 1)
        .header()
        .checksum;
    let mut forged: Vec<PrepareHeader> = (from_op..=SENDS)
        .map(|op| {
            let mut header = *tests::retained_prepare(sim, 0, namespace, op).header();
            header.parent = parent;
            header.timestamp += 1;
            header.checksum = header.identity_checksum();
            parent = header.checksum;
            header
        })
        .collect();
    forged.reverse();
    forged
}

/// A view 3 `StartView` from replica 0 carrying `headers` in order.
fn start_view(
    sim: &Simulator,
    namespace: IggyNamespace,
    headers: &[PrepareHeader],
) -> Message<StartViewHeader> {
    let incarnation = sim
        .partition_incarnation(usize::from(DIVERGED), namespace)
        .expect("the diverged replica hosts the partition");
    let header_size = size_of::<StartViewHeader>();
    let total_size = header_size + size_of_val(headers);
    let mut start_view = Message::<StartViewHeader>::new(total_size);
    start_view.as_mut_slice()[header_size..].copy_from_slice(bytemuck::cast_slice(headers));
    let body_checksum = u128::from(iggy_common::calculate_checksum(
        &start_view.as_slice()[header_size..],
    ));
    start_view.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = 1;
        header.replica = 0;
        header.view = 3;
        header.group = namespace.inner();
        header.partition_incarnation = incarnation;
        header.op = SENDS;
        header.commit = SENDS;
        header.size = u32::try_from(total_size).unwrap();
        header.checksum_body = body_checksum;
        header.seal();
    })
}

/// The live offset frontier of the diverged replica's partition.
fn offset_frontier(sim: &Simulator, namespace: IggyNamespace) -> u64 {
    sim.replicas[usize::from(DIVERGED)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("the partition is live")
        .offset_frontier()
}

/// The partition is fenced for rebuild at `frontier`, the divergence is
/// counted, and the next sweep reports no node fault.
fn assert_resynced(sim: &Simulator, namespace: IggyNamespace, frontier: u64) {
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);
    let partitions = shard.plane.partitions();
    assert!(partitions.is_tombstoned(&namespace));
    assert_eq!(
        partitions
            .get_io_owner(&namespace)
            .and_then(|partition| partition.quarantine_frontier()),
        Some(frontier),
        "the rebuild must record a frontier no history past the agreed ops minted"
    );
    assert_eq!(shard.metrics().partition_applied_divergences_value(), 1);
    let mut namespace_scratch = Vec::new();
    assert!(
        futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch)).is_none(),
        "a diverged partition must not stop the node"
    );
}

#[test]
fn given_start_view_contradicting_an_applied_op_when_offered_should_fence_the_partition_for_resync()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = applied_sends(namespace);
    let live_frontier = offset_frontier(&sim, namespace);
    let forged = forged_suffix(&sim, namespace, SENDS);
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);

    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &forged))),
    );

    assert_resynced(&sim, namespace, live_frontier - 1);
    assert_eq!(
        sim.applied_log_contradictions(usize::from(DIVERGED)),
        1,
        "the fence must not hide the refusal from the simulator invariants"
    );
}

/// Offers a view whose history leaves the cluster's at `diverged_op` and
/// carries `window` of its newest headers plus the cluster's own `agreed`
/// ones, then checks the rebuild recorded `frontier`.
fn offer_multi_op_divergence(diverged_op: u64, window: usize, agreed: &[u64], frontier: u64) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = applied_sends(namespace);
    let mut headers: Vec<PrepareHeader> = forged_suffix(&sim, namespace, diverged_op)
        .into_iter()
        .take(window)
        .collect();
    headers.extend(
        agreed
            .iter()
            .map(|&op| *tests::retained_prepare(&sim, 0, namespace, op).header()),
    );
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);

    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &headers))),
    );

    assert_resynced(&sim, namespace, frontier);
}

#[test]
fn given_multi_op_divergence_with_agreed_header_when_offered_should_record_frontier_below_first_diverged_op()
 {
    // Ops 4 and 5 diverge and the view still carries the cluster's op 3, so
    // the offsets of ops 1..=3 are the only ones both histories minted.
    offer_multi_op_divergence(4, 2, &[3], 3);
}

#[test]
fn given_multi_op_divergence_agreed_only_by_parent_when_offered_should_record_frontier_below_first_diverged_op()
 {
    // The view's op 4 names the cluster's op 3 as parent, which is the only
    // witness that op 3 is shared.
    offer_multi_op_divergence(4, 2, &[], 3);
}

#[test]
fn given_divergence_below_the_view_window_when_offered_should_record_no_frontier() {
    // The histories split at op 2 but the view carries only ops 4 and 5, so
    // nothing it holds confirms a shared op and the rebuild accepts any offer.
    offer_multi_op_divergence(2, 2, &[], 0);
}

#[test]
fn given_contradicting_view_offered_while_transfer_fetching_when_transfer_refused_should_fence_the_partition_for_resync()
 {
    const TRANSFER_NONCE: u128 = 0x4500;
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = applied_sends(namespace);
    let live_frontier = offset_frontier(&sim, namespace);
    let forged = forged_suffix(&sim, namespace, SENDS);
    let incarnation = sim
        .partition_incarnation(usize::from(DIVERGED), namespace)
        .expect("the diverged replica hosts the partition");
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);
    {
        let partitions = shard.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        partition.set_transfer(Some(PartitionTransferSession {
            nonce: TRANSFER_NONCE,
            peer: 0,
            commit_op: 0,
            artifacts: Vec::new(),
            target_accepted: false,
            hash_seals: false,
            idle_ticks: 0,
            spill: None,
            scan: None,
            seed: None,
            pulled_len: 0,
            slot: partitions.transfer_slot(),
        }));
        let consensus = partition.consensus();
        consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
        consensus.set_state_transfer_stage(StateTransferStage::Fetching);
    }

    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &forged))),
    );
    let refusal = Message::<StateTransferTargetHeader>::new(size_of::<StateTransferTargetHeader>())
        .transmute_header(|_, header: &mut StateTransferTargetHeader| {
            header.command = Command::StateTransferTarget;
            header.cluster = 1;
            header.replica = 0;
            header.view = 3;
            header.group = namespace.inner();
            header.partition_incarnation = incarnation;
            header.nonce = TRANSFER_NONCE;
            header.available = 0;
            header.size = u32::try_from(size_of::<StateTransferTargetHeader>()).unwrap();
            header.seal();
        });
    futures::executor::block_on(shard.on_message(MessageBag::StateTransferTarget(refusal)));

    assert_resynced(&sim, namespace, live_frontier - 1);
}

#[test]
fn given_merged_view_contradicting_an_applied_op_when_primary_elect_advances_should_fence_the_partition_for_resync()
 {
    const VIEW: u32 = 4;
    let namespace = IggyNamespace::new(1, 1, 0);
    let sim = applied_sends(namespace);
    let live_frontier = offset_frontier(&sim, namespace);
    let forged = forged_suffix(&sim, namespace, SENDS)[0];
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);
    assert_eq!(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .primary_index(VIEW),
        DIVERGED
    );
    let incarnation = sim
        .partition_incarnation(usize::from(DIVERGED), namespace)
        .expect("the diverged replica hosts the partition");
    let sender_partitions = sim.replicas[2]
        .partition_shard(namespace)
        .plane
        .partitions();
    let sender = sender_partitions
        .get_by_ns(&namespace)
        .expect("replica 2 hosts the partition")
        .consensus();
    super::partition_repair_driver_tests::register_boot(
        shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("the diverged replica hosts the partition")
            .consensus(),
        sender,
    );
    let sender_incarnation = sender.incarnation();
    let header_size = size_of::<DoViewChangeHeader>();
    let total_size = header_size + size_of::<PrepareHeader>();
    let mut do_view_change = Message::<DoViewChangeHeader>::new(total_size);
    do_view_change.as_mut_slice()[header_size..].copy_from_slice(bytemuck::bytes_of(&forged));
    let body_checksum = u128::from(iggy_common::calculate_checksum(
        &do_view_change.as_slice()[header_size..],
    ));
    let do_view_change = do_view_change.transmute_header(|_, header: &mut DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.cluster = 1;
        header.replica = 2;
        header.view = VIEW;
        header.log_view = VIEW - 1;
        header.group = namespace.inner();
        header.partition_incarnation = incarnation;
        header.incarnation = sender_incarnation;
        header.op = SENDS;
        header.commit = SENDS;
        header.present_bitset = 1;
        header.size = u32::try_from(total_size).unwrap();
        header.checksum_body = body_checksum;
        header.seal();
    });

    futures::executor::block_on(shard.on_message(MessageBag::DoViewChange(do_view_change)));
    let partition = shard.plane.partitions().get_by_ns(&namespace);
    assert!(
        partition.is_some_and(|partition| {
            partition.consensus().status() == Status::ViewChange
                && partition.consensus().view_log_is_pending()
        }),
        "the merge must park the view on the forged log"
    );
    let mut namespace_scratch = Vec::new();
    assert!(futures::executor::block_on(shard.tick_partitions(&mut namespace_scratch)).is_none());

    assert_resynced(&sim, namespace, live_frontier - 1);
}
