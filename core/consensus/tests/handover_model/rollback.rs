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

use super::{Action, HeaderTable, Kind, Model, Spec, World, apply};
use crate::headers::{CopyHistory, HeaderId, SuffixSlot, Vote};
use crate::spec::SOURCE;
use crate::state::{Disk, Entry, Message};
use consensus::{
    LocalPipeline, MergeOutcome, MergeQuorums, PREPARE_QUEUE_CEILING, StoredDvc, VsrConsensus,
    dvc_quorum_array_empty, merge_view_change, quorum_nack_prepare, quorum_replication,
    quorum_view_change,
};
use consensus::{PlaneKind, Sequencer, Status, ViewLogProof, view_log_proof};
use iggy_binary_protocol::{Command, PrepareProgressHeader, StartViewHeader};
use iggy_common::StorageIncarnation;
use message_bus::IggyMessageBus;
use server_common::Message as WireMessage;

const VOTERS: u8 = 3;
const GROUP: u64 = 1;
const CLUSTER: u128 = 0;

#[test]
fn given_a_coherent_rolled_back_disk_when_an_earlier_ack_commits_should_recover_the_original_suffix()
 {
    let mut comparisons = 0;
    for roll_back_view in [false, true] {
        let mut spec = Spec::reference("coherent disk rollback", &[0, 1, 2], &[0, 1, 3], 3);
        spec.bounds.crashes = 3;
        spec.spontaneous_view_changes = true;
        let table = HeaderTable::new(&spec);
        let model = Model {
            spec: &spec,
            table: &table,
        };
        let (world, cut) = delayed_ack_after_rollback(&model, roll_back_view);
        for checkpoint in [false, true] {
            for whole_group_restart in [false, true] {
                let mut images = world.clone();
                if checkpoint {
                    let primary = images.node_mut(1);
                    let commit = primary.memory.commit;
                    assert!((1..=commit).all(|op| {
                        primary.memory.entry(op).is_some_and(|entry| {
                            primary.disk.entry(op) == Some((entry.header, true))
                        })
                    }));
                    primary.disk.commit = commit;
                }
                if whole_group_restart {
                    for node in [1, 2] {
                        images = apply(&model, &images, &Action::Crash { node });
                    }
                    assert!(
                        images.nodes[..3]
                            .iter()
                            .all(|node| !node.up && node.memory.head() == 0)
                    );
                }
                let votes = restarted_votes(&images, &table, whole_group_restart);
                for mask in 1u8..8 {
                    let result = merged(&votes, mask);
                    if let MergeOutcome::Ready(history) = result {
                        assert_eq!(
                            history.op_head,
                            table.op(cut),
                            "mask {mask} checkpoint {checkpoint} group restart {whole_group_restart}"
                        );
                        assert!(
                            history
                                .headers
                                .iter()
                                .any(|header| header.checksum == table.header(cut).checksum)
                        );
                    } else {
                        assert_ne!(
                            mask, 7,
                            "all three durable reports must recover the acknowledged suffix"
                        );
                    }
                    comparisons += 1;
                }
                let mut broken = votes;
                for vote in &mut broken {
                    vote.untrusted_log = false;
                }
                let MergeOutcome::Ready(shorter) = merged(&broken, 0b101) else {
                    panic!("unfenced short voters elect")
                };
                assert!(
                    shorter.op_head < table.op(cut),
                    "a trusted rolled-back voter discards the acknowledged cut"
                );
            }
        }
    }
    assert_eq!(comparisons, 56);
    println!(
        "coherent rollback checked {comparisons} vote sets across backup-only and whole-group restart, same and previous views, with and without a checkpoint through the acknowledged prepare"
    );
}

#[test]
fn given_a_rolled_back_disk_holding_an_older_view_prepare_when_the_holder_restarts_should_keep_the_acknowledged_op()
 {
    let mut spec = Spec::reference("older view rollback", &[0, 1, 2], &[0, 1, 3], 3);
    spec.bounds.crashes = 3;
    spec.spontaneous_view_changes = true;
    let table = HeaderTable::new(&spec);
    let model = Model {
        spec: &spec,
        table: &table,
    };
    let (world, cut) = older_view_prepare_after_rollback(&model);
    let mut heads = Vec::new();
    for third_voter in [Trust::Trusted, Trust::Untrusted] {
        let votes = [
            disk_vote(&world.node(0).disk, 0, Trust::Untrusted, &table),
            disk_vote(&world.node(1).disk, 1, Trust::Untrusted, &table),
            disk_vote(&world.node(2).disk, 2, third_voter, &table),
        ];
        let head = match merged(&votes, 0b111) {
            MergeOutcome::Ready(history) => Some(history.op_head),
            _ => None,
        };
        println!(
            "older view rollback with a {third_voter:?} bodyless third voter and the restarted holder: merged head {head:?}, acknowledged op {}",
            table.op(cut)
        );
        heads.push((third_voter, head));
    }
    for (third_voter, head) in heads {
        assert_eq!(
            head,
            Some(table.op(cut)),
            "{third_voter:?} third voter and the rolled-back image discard the acknowledged op"
        );
    }
}

fn delayed_ack_after_rollback(model: &Model<'_>, roll_back_view: bool) -> (World, HeaderId) {
    let user = model
        .table
        .find(Kind::User, 1, None)
        .expect("user operation");
    let cut = model
        .table
        .find(Kind::Handover, 2, Some(user))
        .expect("handover operation");
    let mut world = committed_prefix(model, user);
    let disk_incarnation = StorageIncarnation::from(9);
    let previous_view = (disk_incarnation, world.node(0).disk.clone());
    for node in [0, 1] {
        world = apply(model, &world, &Action::StartViewChange { node });
    }
    let vote = world.network.iter().find(|message| matches!(message, Message::DoViewChange(vote) if vote.member == 0 && vote.view == 1)).expect("first voter").clone();
    world = deliver(model, &world, 1, vote);
    world = apply(model, &world, &Action::StartView { node: 1 });
    let adopted = world
        .network
        .iter()
        .find(|message| {
            matches!(
                message,
                Message::StartView {
                    epoch: SOURCE,
                    view: 1,
                    ..
                }
            )
        })
        .expect("next view")
        .clone();
    world = deliver(model, &world, 0, adopted);
    let old_image = if roll_back_view {
        previous_view
    } else {
        (disk_incarnation, world.node(0).disk.clone())
    };
    assert_eq!(old_image.1.entry(1), Some((user, true)));
    assert_eq!(old_image.1.entry(2), None);
    world = apply(
        model,
        &world,
        &Action::Propose {
            node: 1,
            kind: Kind::Handover,
        },
    );
    world = deliver(
        model,
        &world,
        0,
        Message::Prepare {
            epoch: SOURCE,
            view: 1,
            header: cut,
        },
    );
    world = apply(model, &world, &Action::Write { node: 0 });
    let delayed = Message::PrepareOk {
        epoch: SOURCE,
        view: 1,
        header: cut,
        member: 0,
    };
    assert!(world.network.contains(&delayed));
    let pre_loss = world.node(0).disk.clone();
    assert_eq!(pre_loss.entry(2), Some((cut, true)));
    assert_eq!(pre_loss.view == old_image.1.view, !roll_back_view);
    world = apply(model, &world, &Action::Crash { node: 0 });
    assert_eq!(old_image.0, disk_incarnation);
    world.node_mut(0).disk = old_image.1;
    world = apply(model, &world, &Action::Write { node: 1 });
    world = deliver(model, &world, 1, delayed);
    assert_eq!(world.history.committed[1], Some(cut));
    assert_eq!(world.node(1).memory.commit, 2);
    assert_eq!(world.node(2).disk.entry(2), None);
    (world, cut)
}

/// The voter's saved image holds a view 0 prepare at the cut that view 1
/// dropped, and the voter acknowledged the handover in view 1 before rolling back.
fn older_view_prepare_after_rollback(model: &Model<'_>) -> (World, HeaderId) {
    let user = model
        .table
        .find(Kind::User, 1, None)
        .expect("user operation");
    let cut = model
        .table
        .find(Kind::Handover, 2, Some(user))
        .expect("handover operation");
    let stale = model
        .table
        .find(Kind::LateUser, 2, Some(user))
        .expect("older view prepare at the cut");
    let mut world = committed_prefix(model, user);
    let old_primary = world.node_mut(0);
    old_primary.memory.set_entry(
        2,
        Some(Entry {
            header: stale,
            body: true,
            durable: true,
        }),
    );
    old_primary.disk.log[1] = Some((stale, true));
    let image = old_primary.disk.clone();
    for node in [1, 2] {
        world = apply(model, &world, &Action::StartViewChange { node });
    }
    let vote = world.network.iter().find(|message| matches!(message, Message::DoViewChange(vote) if vote.member == 2 && vote.view == 1)).expect("third voter").clone();
    world = deliver(model, &world, 1, vote);
    world = apply(model, &world, &Action::StartView { node: 1 });
    let adopted = world
        .network
        .iter()
        .find(|message| {
            matches!(
                message,
                Message::StartView {
                    epoch: SOURCE,
                    view: 1,
                    ..
                }
            )
        })
        .expect("view without the older prepare")
        .clone();
    for node in [0, 2] {
        world = deliver(model, &world, node, adopted.clone());
    }
    world = apply(
        model,
        &world,
        &Action::Propose {
            node: 1,
            kind: Kind::Handover,
        },
    );
    world = deliver(
        model,
        &world,
        0,
        Message::Prepare {
            epoch: SOURCE,
            view: 1,
            header: cut,
        },
    );
    for node in [0, 1] {
        world = apply(model, &world, &Action::Write { node });
    }
    let delayed = Message::PrepareOk {
        epoch: SOURCE,
        view: 1,
        header: cut,
        member: 0,
    };
    assert!(world.network.contains(&delayed));
    let third_voter = world.node_mut(2);
    third_voter.memory.set_entry(
        2,
        Some(Entry {
            header: cut,
            body: false,
            durable: true,
        }),
    );
    third_voter.disk.log[1] = Some((cut, false));
    world = apply(model, &world, &Action::Crash { node: 0 });
    world.node_mut(0).disk = image;
    world = deliver(model, &world, 1, delayed);
    assert_eq!(world.history.committed[1], Some(cut));
    world = apply(model, &world, &Action::Crash { node: 1 });
    let rolled_back = &world.node(0).disk;
    assert_eq!(rolled_back.entry(2), Some((stale, true)));
    assert!(rolled_back.log_view < world.node(2).disk.log_view);
    assert_eq!(world.node(1).disk.entry(2), Some((cut, true)));
    assert!(world.node(2).disk.commit < 2);
    (world, cut)
}

fn committed_prefix(model: &Model<'_>, user: HeaderId) -> World {
    let mut world = apply(
        model,
        &World::initial(model.spec),
        &Action::Propose {
            node: 0,
            kind: Kind::User,
        },
    );
    for backup in [1, 2] {
        world = deliver(
            model,
            &world,
            backup,
            Message::Prepare {
                epoch: SOURCE,
                view: 0,
                header: user,
            },
        );
    }
    for node in 0..VOTERS {
        world = apply(model, &world, &Action::Write { node });
    }
    world = deliver(
        model,
        &world,
        0,
        Message::PrepareOk {
            epoch: SOURCE,
            view: 0,
            header: user,
            member: 1,
        },
    );
    for backup in [1, 2] {
        world = deliver(
            model,
            &world,
            backup,
            Message::Commit {
                epoch: SOURCE,
                view: 0,
                commit: 1,
            },
        );
    }
    world
}

fn deliver(model: &Model<'_>, world: &World, node: u8, message: Message) -> World {
    apply(model, world, &Action::Deliver { node, message })
}

fn restarted_votes(
    world: &World,
    table: &HeaderTable,
    whole_group_restart: bool,
) -> [StoredDvc; 3] {
    let recovering = |node: u8| whole_group_restart || node == 0;
    let replicas: [_; 3] = std::array::from_fn(|index| {
        let node = u8::try_from(index).expect("member index");
        let disk = &world.node(node).disk;
        let mut replica = VsrConsensus::new(
            CLUSTER,
            node,
            VOTERS,
            GROUP,
            IggyMessageBus::new(0),
            LocalPipeline::new(),
        );
        replica.set_view(disk.view);
        replica.set_partition_incarnation(1);
        replica.set_log_view(disk.log_view);
        replica.sequencer().set_sequence(
            u64::try_from(disk.log.iter().flatten().count()).expect("bounded disk head"),
        );
        replica.restore_commit_state(disk.commit, disk.commit);
        replica.mark_superblock_durable(disk.view, disk.log_view);
        replica.set_incarnation(20 + u128::from(node));
        replica
    });
    let mut replies: [Vec<_>; 3] = Default::default();
    for incarnation_base in [9, 10] {
        for (index, replica) in replicas.iter().enumerate() {
            let node = u8::try_from(index).expect("member index");
            if recovering(node) {
                replica.set_incarnation(incarnation_base + u128::from(node));
                replica.require_recovery_view();
            }
        }
        for (index, replica) in replicas.iter().enumerate() {
            let node = u8::try_from(index).expect("member index");
            if recovering(node) {
                replies[index].push(
                    peers(&replicas, node)
                        .map(|peer| recovery_reply(replica, peer))
                        .collect::<Vec<_>>(),
                );
            }
        }
    }
    let votes = std::array::from_fn(|index| {
        let node = u8::try_from(index).expect("member index");
        let replica = &replicas[index];
        if let [earlier_boot, current_boot] = replies[index].as_slice() {
            for reply in earlier_boot {
                assert!(replica.handle_storage_view(reply.header()).is_none());
            }
            assert!(
                replica.awaits_recovery_view(),
                "prior boot replies cannot certify an image"
            );
            let own = replica.storage_view_probe();
            for header in [
                current_boot[0].header(),
                current_boot[0].header(),
                own.header(),
            ] {
                assert!(replica.handle_storage_view(header).is_none());
                assert!(
                    replica.awaits_recovery_view(),
                    "one peer and the local disk cannot certify a rollback"
                );
            }
            assert!(
                replica
                    .handle_storage_view(current_boot[1].header())
                    .is_none()
            );
            assert!(!replica.awaits_recovery_view());
            assert!(
                replica.is_storage_recovering(),
                "a fresh view floor does not certify the log"
            );
            assert!(replica.view() >= 1);
        }
        let trust = if replica.is_storage_recovering() {
            Trust::Untrusted
        } else {
            Trust::Trusted
        };
        disk_vote(&world.node(node).disk, node, trust, table)
    });
    if !whole_group_restart {
        verify_primary_repair(&replicas[0], world, table);
    }
    votes
}

fn peers(
    replicas: &[VsrConsensus<IggyMessageBus>; 3],
    node: u8,
) -> impl Iterator<Item = &VsrConsensus<IggyMessageBus>> {
    replicas
        .iter()
        .enumerate()
        .filter(move |(index, _)| *index != usize::from(node))
        .map(|(_, replica)| replica)
}

/// The responder's answer to the prober's recovery probe, once the
/// production registration challenge has registered the prober's boot.
fn recovery_reply(
    prober: &VsrConsensus<IggyMessageBus>,
    responder: &VsrConsensus<IggyMessageBus>,
) -> WireMessage<PrepareProgressHeader> {
    let challenge = responder
        .handle_storage_view(prober.storage_view_probe().header())
        .expect("an unregistered boot draws a challenge");
    let answer = prober
        .handle_storage_view(challenge.header())
        .expect("the prober answers the challenge");
    assert!(responder.handle_storage_view(answer.header()).is_none());
    responder
        .handle_storage_view(prober.storage_view_probe().header())
        .expect("a registered boot is answered")
}

fn verify_primary_repair(
    replica: &VsrConsensus<IggyMessageBus>,
    world: &World,
    table: &HeaderTable,
) {
    let backup = &world.node(0).disk;
    let primary = &world.node(1).disk;
    let head = primary.entry(2).expect("surviving handover").0;
    let predecessor = primary.entry(1).expect("surviving user operation").0;
    let canonical = [*table.header(head), *table.header(predecessor)];
    let suffix = bytemuck::cast_slice(&canonical);
    let mut start = StartViewHeader {
        command: Command::StartView,
        partition_incarnation: 1,
        cluster: CLUSTER,
        group: GROUP,
        replica: 1,
        view: 1,
        commit: 1,
        op: 2,
        incarnation: replica.incarnation() - 1,
        ..*WireMessage::<StartViewHeader>::new(size_of::<StartViewHeader>()).header()
    };
    replica
        .try_handle_start_view(PlaneKind::Partitions, &start, suffix, |op| {
            backup.entry(op).map(|(id, _)| *table.header(id))
        })
        .expect("valid StartView evidence");
    assert_eq!(
        replica.status(),
        Status::Recovering,
        "old StartView cannot establish the log"
    );
    start.incarnation = replica.incarnation();
    replica
        .try_handle_start_view(PlaneKind::Partitions, &start, suffix, |op| {
            backup.entry(op).map(|(id, _)| *table.header(id))
        })
        .expect("valid StartView evidence");
    assert_eq!(
        replica.status(),
        Status::Normal,
        "fresh reply from the current primary"
    );
    assert!(replica.is_storage_recovering());
    let missing = view_log_proof(backup.commit, &canonical, start.op, |op| {
        backup
            .entry(op)
            .filter(|(_, present)| *present)
            .map(|(id, _)| *table.header(id))
    });
    assert!(matches!(missing, ViewLogProof::Missing { op: 2, .. }));
    let proven = view_log_proof(backup.commit, &canonical, start.op, |op| {
        primary
            .entry(op)
            .filter(|(_, present)| *present)
            .map(|(id, _)| *table.header(id))
    });
    assert_eq!(proven, ViewLogProof::Proven);
    replica.settle_view_log_proof();
    assert!(!replica.is_storage_recovering());
    assert_eq!(replica.storage_recovery_head(), Some(start.op));
}

/// How a voter's `DoViewChange` vouches for its log. Either way it sends its own suffix.
#[derive(Debug, Clone, Copy)]
enum Trust {
    Trusted,
    Untrusted,
}

fn disk_vote(disk: &Disk, member: u8, trust: Trust, table: &HeaderTable) -> StoredDvc {
    let commit = disk.commit;
    let head = u64::try_from(
        disk.log
            .iter()
            .rposition(Option::is_some)
            .map_or(0, |position| position + 1),
    )
    .expect("bounded head");
    let slots = (commit.max(1)..=head)
        .rev()
        .map(|op| {
            disk.entry(op)
                .map_or(SuffixSlot::Blank { nack: op > commit }, |(id, present)| {
                    SuffixSlot::Header { id, present }
                })
        })
        .collect();
    let report = Vote {
        epoch: SOURCE,
        view: 2,
        member,
        log_view: disk.log_view,
        op: head,
        commit,
        untrusted: matches!(trust, Trust::Untrusted),
        scanned: true,
        slots,
        life: 0,
        history: CopyHistory::Recorded,
    };
    report.decode(table)
}

fn merged(votes: &[StoredDvc; 3], mask: u8) -> MergeOutcome {
    let mut quorum = dvc_quorum_array_empty();
    for vote in votes {
        if mask & (1 << vote.replica) != 0 {
            quorum[usize::from(vote.replica)] = Some(vote.clone());
        }
    }
    merge_view_change(
        &quorum,
        MergeQuorums {
            view_change: quorum_view_change(VOTERS),
            nack_prepare: quorum_nack_prepare(VOTERS),
            replica_count: usize::from(VOTERS),
            prepare_queue_ceiling: PREPARE_QUEUE_CEILING as u64,
            absence_nacks: true,
            empty_votes_max: quorum_replication(VOTERS) - 1,
            unservable_discards: false,
        },
    )
}
