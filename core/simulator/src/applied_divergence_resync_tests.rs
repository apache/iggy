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
use crate::partition_repair_driver_tests::{
    partition_copy, register_boot, send_messages_to, sized_cluster, step_until_true,
    wait_for_install_on,
};
use crate::stale_prepare_commit_tests::polled;
use crate::storage::{FaultMode, StorageOperation, StoragePhase};
use crate::workload::oracle::partition_view_is_settled;
use bytes::Bytes;
use consensus::{StateTransferStage, Status};
use iggy_binary_protocol::{
    AckLevel, ConsensusHeader, DoViewChangeHeader, StartViewHeader, StateTransferTargetHeader,
};
use partitions::state_transfer::PartitionTransferSession;
use server_common::MessageBag;

const CLIENT_ID: u128 = 1;
/// Backup of view 0 and primary of view 4.
const DIVERGED: u8 = 1;
/// One single-message send per op, so op `n` holds offset `n - 1`.
const SENDS: u64 = 5;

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
    wait_for_applied_sends(&mut sim, namespace);
    sim
}

fn wait_for_applied_sends(sim: &mut Simulator, namespace: IggyNamespace) {
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            partition_view_is_settled(sim, namespace)
                && (0..sim.replica_count).all(|replica| {
                    sim.partition_consensus_state(usize::from(replica), namespace)
                        .is_some_and(|state| state.commit_min == SENDS)
                })
        }),
        "the group did not converge at op {SENDS}"
    );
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

/// The fence retires just the diverged copy. Its replacement opens at the
/// agreed frontier and must transfer even though the donor still has the WAL.
fn assert_resynced(sim: &mut Simulator, namespace: IggyNamespace, frontier: u64) {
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
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(DIVERGED), namespace)
                .is_some()
        }),
        "the retired copy was never rebuilt"
    );
    let rebuilt = partition_copy(sim, DIVERGED, namespace);
    assert!(rebuilt.requires_state_transfer());
    assert_eq!(rebuilt.offset_frontier(), frontier);

    let installed = wait_for_install_on(sim, namespace, DIVERGED);
    assert_eq!(installed.applied_op, Some(SENDS));
    assert_eq!(
        installed.reused_bytes, 0,
        "quarantined history cannot be reused"
    );
    wait_for_applied_sends(sim, namespace);
    let expected: Vec<_> = (0..SENDS)
        .map(|index| (index, format!("applied-{index}")))
        .collect();
    for replica in 0..sim.replica_count {
        assert_eq!(
            polled(sim, replica, namespace),
            expected,
            "replica {replica}"
        );
    }
}

#[test]
fn given_start_view_contradicting_an_applied_op_when_offered_should_fence_the_partition_for_resync()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = applied_sends(namespace);
    let live_frontier = offset_frontier(&sim, namespace);
    let forged = forged_suffix(&sim, namespace, SENDS);
    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);

    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &forged))),
    );

    assert_eq!(
        sim.applied_log_contradictions(usize::from(DIVERGED)),
        1,
        "the fence must not hide the refusal from the simulator invariants"
    );
    assert_resynced(&mut sim, namespace, live_frontier - 1);
}

/// Offers a view whose history leaves the cluster's at `diverged_op` and
/// carries `window` of its newest headers plus the cluster's own `agreed`
/// ones, then checks the rebuild recorded `frontier`.
fn offer_multi_op_divergence(diverged_op: u64, window: usize, agreed: &[u64], frontier: u64) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = applied_sends(namespace);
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

    assert_resynced(&mut sim, namespace, frontier);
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
    let mut sim = applied_sends(namespace);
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
            local_writer_wait_ticks: 0,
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

    assert_resynced(&mut sim, namespace, live_frontier - 1);
}

#[test]
fn given_merged_view_contradicting_an_applied_op_when_primary_elect_advances_should_fence_the_partition_for_resync()
 {
    const VIEW: u32 = 4;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = applied_sends(namespace);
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
    let sender = partition_copy(&sim, 2, namespace).consensus();
    for replica in [0, DIVERGED] {
        register_boot(partition_copy(&sim, replica, namespace).consensus(), sender);
    }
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

    // DVC is broadcast. The old primary must also leave view 0 so it can
    // help elect a successor while the candidate for view 4 is quarantined.
    let old_primary = sim.replicas[0].partition_shard(namespace);
    futures::executor::block_on(
        old_primary.on_message(MessageBag::DoViewChange(do_view_change.clone())),
    );
    assert_eq!(partition_copy(&sim, 0, namespace).consensus().view(), VIEW);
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

    assert_resynced(&mut sim, namespace, live_frontier - 1);
}

const QUARANTINE_SHARED_SENDS: u64 = 4;
const QUARANTINE_SHORT: u8 = 2;

fn settled_leader(sim: &Simulator, namespace: IggyNamespace, members: &[u8]) -> Option<u8> {
    let states = members
        .iter()
        .map(|&replica| sim.partition_consensus_state(usize::from(replica), namespace))
        .collect::<Option<Vec<_>>>()?;
    let settled = states
        .iter()
        .all(|state| state.status == Status::Normal && state.view == states[0].view);
    let index = states.iter().position(|state| state.is_primary)?;
    settled.then(|| members[index])
}

fn commit_on_members(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    members: &[u8],
    build: impl Fn(&SimClient) -> Message<iggy_binary_protocol::RoutedRequestHeader>,
) -> Option<u64> {
    for _ in 0..8 {
        if !step_until_true(sim, 4_000, |sim| {
            settled_leader(sim, namespace, members).is_some()
        }) {
            return None;
        }
        let primary = settled_leader(sim, namespace, members)?;
        sim.discover_partition_contexts(client);
        let request = build(client);
        let id = request.header().request;
        sim.submit_request(client.client_id(), primary, request.into_generic());
        if let Some(reply) = (0..2_000).find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == id)
        }) && reply.header().status == 0
        {
            return Some(reply.header().op);
        }
    }
    None
}

fn build_persisted_history(sends: bool) -> (Simulator, SimClient, IggyNamespace) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = sized_cluster(0x5EED_1626, 3, 1);
    sim.set_partition_durability(namespace, Durability::Persisted);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    for _ in 0..QUARANTINE_SHARED_SENDS {
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"shared");
        assert_eq!(reply.header().status, 0);
    }
    for index in 0..2 {
        let op = commit_on_members(&mut sim, &client, namespace, &[0, 1, 2], |client| {
            if sends {
                client.send_messages(namespace, &[Bytes::from_static(b"divergent")])
            } else {
                client.store_consumer_offset(namespace, 1, 7, index, AckLevel::Quorum)
            }
        });
        assert_eq!(op, Some(QUARANTINE_SHARED_SENDS + 1 + index));
    }
    assert!(step_until_true(&mut sim, 4_000, |sim| {
        (0..3).all(|replica| {
            sim.partition_consensus_state(replica, namespace)
                .is_some_and(|state| state.commit_min == QUARANTINE_SHARED_SENDS + 2)
        })
    }));
    sim.replica_kill(0);
    assert!(step_until_true(&mut sim, 8_000, |sim| {
        settled_leader(sim, namespace, &[DIVERGED, QUARANTINE_SHORT]).is_some()
    }));
    sim.replica_restart(0);
    assert!(step_until_true(&mut sim, 8_000, |sim| {
        settled_leader(sim, namespace, &[0, 1, 2]).is_some()
    }));
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }
    (sim, client, namespace)
}

#[test]
fn given_persisted_durability_when_quarantine_frontier_write_fails_should_retry_and_rejoin() {
    const IDLE_STEPS: u32 = 12_000;

    let (mut other, _, namespace) = build_persisted_history(true);
    other.replica_kill(DIVERGED);
    let (mut sim, client, _) = build_persisted_history(false);
    sim.replica_kill(DIVERGED);
    assert!(step_until_true(&mut sim, 8_000, |sim| {
        settled_leader(sim, namespace, &[0, QUARANTINE_SHORT]).is_some()
    }));

    sim.replicas[usize::from(DIVERGED)].partition_storage = other.replicas[usize::from(DIVERGED)]
        .partition_storage
        .fork();
    let other_record = other.replicas[usize::from(DIVERGED)]
        .partition_superblocks
        .borrow()
        .get(&namespace)
        .expect("other superblock")
        .1
        .read_latest_sync();
    let faulted = Rc::clone(
        &sim.replicas[usize::from(DIVERGED)]
            .partition_superblocks
            .borrow()
            .get(&namespace)
            .expect("sim superblock")
            .1,
    );
    if let Some(record) = other_record {
        faulted.write_sync(record);
    }

    sim.replica_restart(DIVERGED);
    let mut armed = false;
    let mut observed_failure = false;
    for _ in 0..8_000 {
        sim.step();
        let divergences = sim.replicas[usize::from(DIVERGED)]
            .partition_shard(namespace)
            .metrics()
            .partition_applied_divergences_value();
        if divergences > 0 {
            if !armed {
                armed = true;
                faulted.set_fail_writes();
            }
            if faulted.failed_writes() >= 1 {
                observed_failure = true;
                break;
            }
        }
    }
    assert!(armed, "replica 1 never detected applied divergence");
    assert!(
        observed_failure,
        "simulator never observed a failed superblock write while fault was armed"
    );
    faulted.clear_fail_writes();

    let joined = step_until_true(&mut sim, IDLE_STEPS, |sim| {
        settled_leader(sim, namespace, &[0, 1, 2]).is_some()
            && (0..3)
                .all(|replica| !partition_copy(sim, replica, namespace).requires_state_transfer())
            && partition_copy(sim, DIVERGED, namespace).superblock_write_failures() == 0
            && sim.offsets(0, namespace) == sim.offsets(usize::from(DIVERGED), namespace)
    });
    assert!(
        joined,
        "rebuilt persisted copy stayed stuck refusing offers after failed quarantine frontier write"
    );

    let primary = settled_leader(&sim, namespace, &[0, QUARANTINE_SHORT]).expect("pair leads");
    sim.replica_crash(if primary == 0 { QUARANTINE_SHORT } else { 0 });
    let pair = [primary.min(DIVERGED), primary.max(DIVERGED)];
    let committed = commit_on_members(&mut sim, &client, namespace, &pair, |client| {
        client.send_messages(namespace, &[Bytes::from_static(b"post-quarantine")])
    });
    assert!(
        committed.is_some(),
        "group could not commit with the other backup down after quarantine recovery"
    );
}

#[test]
fn given_quarantine_io_failure_when_disk_recovers_should_retry_and_rebuild_copy() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = applied_sends(namespace);
    let forged = forged_suffix(&sim, namespace, SENDS);
    sim.storage_faults(DIVERGED)
        .fail_next(StorageOperation::CreateDirectory, FaultMode::Before)
        .unwrap();

    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);
    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &forged))),
    );

    assert!(
        step_until_true(&mut sim, 8_000, |sim| {
            partition_view_is_settled(sim, namespace)
                && sim
                    .partition_consensus_state(usize::from(DIVERGED), namespace)
                    .is_some_and(|state| state.commit_min == SENDS)
                && !partition_copy(sim, DIVERGED, namespace).requires_state_transfer()
        }),
        "partition stayed stuck after a single quarantine I/O error"
    );
    let expected: Vec<_> = (0..SENDS)
        .map(|index| (index, format!("applied-{index}")))
        .collect();
    assert_eq!(polled(&mut sim, DIVERGED, namespace), expected);
}

#[test]
fn given_quarantine_fails_after_moving_some_files_when_disk_recovers_should_retry_and_rebuild_copy()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = applied_sends(namespace);
    let forged = forged_suffix(&sim, namespace, SENDS);

    // First rename publishes `materialization.missing`; second rename moves the
    // first partition file into `.fenced.*`. Pause after that file move so the
    // injected failure genuinely hits a partial quarantine.
    let mut moved_to_fenced = false;
    let partition_dir =
        std::path::PathBuf::from(sim.replicas[usize::from(DIVERGED)].partition_path(namespace));
    let parent_dir = partition_dir
        .parent()
        .expect("partition parent")
        .to_path_buf();
    let base_name = partition_dir
        .file_name()
        .expect("partition dir name")
        .to_string_lossy()
        .into_owned();
    let fenced_prefix = format!("{base_name}.fenced.");
    let storage = sim.replicas[usize::from(DIVERGED)]
        .partition_storage
        .clone();

    sim.storage_faults(DIVERGED)
        .pause_next(StorageOperation::Rename, StoragePhase::BeforeCompletion);

    let shard = sim.replicas[usize::from(DIVERGED)].partition_shard(namespace);
    futures::executor::block_on(
        shard.on_message(MessageBag::StartView(start_view(&sim, namespace, &forged))),
    );

    for _ in 0..8 {
        assert!(
            step_until_true(&mut sim, 4_000, |sim| {
                sim.storage_faults(DIVERGED).is_paused()
            }),
            "quarantine never reached rename before partial move"
        );
        let fenced_entries = futures::executor::block_on(async {
            let Ok(siblings) = storage.entries(&parent_dir).await else {
                return 0usize;
            };
            let mut count = 0usize;
            for entry in siblings {
                if entry.directory
                    && entry.name.to_string_lossy().starts_with(&fenced_prefix)
                    && let Ok(inner) = storage.entries(&parent_dir.join(&entry.name)).await
                {
                    count += inner.len();
                }
            }
            count
        });
        if fenced_entries > 0 {
            moved_to_fenced = true;
            break;
        }
        sim.storage_faults(DIVERGED).resume();
        sim.storage_faults(DIVERGED)
            .pause_next(StorageOperation::Rename, StoragePhase::BeforeCompletion);
    }
    assert!(
        moved_to_fenced,
        "quarantine never moved a partition file into the fenced directory before failing"
    );
    sim.storage_faults(DIVERGED)
        .fail_next(StorageOperation::Rename, FaultMode::Before)
        .unwrap();
    sim.storage_faults(DIVERGED).resume();

    assert!(
        step_until_true(&mut sim, 8_000, |sim| {
            partition_view_is_settled(sim, namespace)
                && sim
                    .partition_consensus_state(usize::from(DIVERGED), namespace)
                    .is_some_and(|state| state.commit_min == SENDS)
                && !partition_copy(sim, DIVERGED, namespace).requires_state_transfer()
        }),
        "partition stayed stuck after a mid-move quarantine I/O error"
    );
    let expected: Vec<_> = (0..SENDS)
        .map(|index| (index, format!("applied-{index}")))
        .collect();
    assert_eq!(polled(&mut sim, DIVERGED, namespace), expected);
}
