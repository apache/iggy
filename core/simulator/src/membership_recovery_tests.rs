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

use crate::bucket::{BucketFaults, ClusterId, SimBucket};
use crate::client::SimClient;
use crate::deps::SimSuperblock;
use crate::geo::SimGeo;
use crate::membership_growth_tests::{
    admit_and_bind, checkpointing_voters, drive_membership, drive_voters, initial_voters, manage,
    ordered_checkpointing_voters, streams, undriven_voters, wait,
};
use crate::metadata_read_frontier_tests::commit_write;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::replica::read_bootstrap;
use crate::workload::ops::manage_cluster::admission;
use crate::{Simulator, disk_incarnation};
use consensus::{BootstrapPhase, Consensus, MetadataHandle, VsrConsensus};
use iggy_binary_protocol::requests::cluster::{
    ReportClusterTransitionRequest, WireClusterAction, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Command, Operation, PrepareHeader, WireDecode};
use iggy_common::StorageIncarnation;
use journal::Journal;
use journal::superblock::SuperblockStore;
use metadata::stm::cluster::{ClusterHistoryLimit, MetadataTransitionRecord, NodeBinding};
use metadata::stm::placement_operation::PlacementPhase;
use server::metadata_bootstrap::METADATA_BOOTSTRAP_FILE;
use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};

const PROMOTED: u8 = 3;
const LAGGING: u8 = 2;
const UNNAMED: u8 = 4;
/// Longer than any one-way delay of an ordered link.
const IN_FLIGHT_STEPS: u32 = 10;

/// When the backup of the promoted node's disk is taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackupPoint {
    BeforePromotion,
    BeforeEntry,
}

#[test]
fn given_a_promoted_voter_restored_from_a_backup_when_it_reenters_should_not_drop_a_committed_write()
 {
    for point in [BackupPoint::BeforePromotion, BackupPoint::BeforeEntry] {
        let (mut sim, client) = initial_voters(24601);
        start_learner(&mut sim, &client, PROMOTED);
        let mut backup = (point == BackupPoint::BeforePromotion).then(|| {
            settle(&mut sim, 2_000);
            MetadataDisk::capture(&sim, PROMOTED)
        });
        promote(&mut sim, &client, 10, &[PROMOTED]);
        let cut_op = wait_for_held_cut(&mut sim, PROMOTED);
        let backup = backup
            .take()
            .unwrap_or_else(|| MetadataDisk::capture(&sim, PROMOTED));
        wait_for_voters(&mut sim, 1, &[0, 1, 2, 3]);

        split(&mut sim, &[0, PROMOTED], &[1, 2], false);
        commit_write(
            &mut sim,
            client.client_id(),
            0,
            client.create_stream("acknowledged"),
        );
        let write = sim.replicas[0]
            .metadata_journal
            .last_header()
            .expect("the acknowledged write");
        assert!(write.op > cut_op, "{point:?}");
        assert!(holds(&sim, PROMOTED, write.op, write.checksum), "{point:?}");
        sim.replica_crash(0);
        sim.replica_crash(PROMOTED);
        backup.restore(&mut sim, PROMOTED);
        split(&mut sim, &[0, PROMOTED], &[1, 2], true);
        sim.replica_restart(PROMOTED);
        drive_membership(&sim, PROMOTED);
        wait(&mut sim, |sim| epoch(sim, PROMOTED) == 1);
        assert!(
            sim.metadata_consensus(usize::from(PROMOTED))
                .is_some_and(VsrConsensus::awaits_recovery_view),
            "{point:?}: the restored disk entered as a trusted voter"
        );
        for _ in 0..5_000 {
            sim.step();
            assert!(
                (1..4usize).all(|node| {
                    sim.metadata_consensus(node).is_none_or(|group| {
                        group.configuration_epoch() == 0
                            || !group.is_primary()
                            || !group.is_normal()
                    })
                }),
                "{point:?}: a view started without the only trusted holder of the write"
            );
        }

        sim.replica_restart(0);
        drive_membership(&sim, 0);
        wait(&mut sim, |sim| {
            (0..4).all(|node| holds(sim, node, write.op, write.checksum))
                && settled(sim, 1, &[0, 1, 2, 3])
        });
        let leader = sim.metadata_primary_index().expect("target primary");
        commit_write(
            &mut sim,
            client.client_id(),
            leader,
            client.create_stream("after-restore"),
        );
        wait(&mut sim, |sim| {
            (0..4).all(|node| {
                has_stream(sim, node, "acknowledged") && has_stream(sim, node, "after-restore")
            })
        });
    }
}

#[test]
fn given_a_restarted_learner_named_first_primary_when_a_voter_is_down_should_cut_once_the_target_can_elect()
 {
    let (mut sim, client) = initial_voters(24_601);
    start_learner(&mut sim, &client, PROMOTED);
    settle(&mut sim, 2_000);
    sim.replica_crash(PROMOTED);
    sim.replica_restart(PROMOTED);
    drive_membership(&sim, PROMOTED);
    wait_for_learner(&mut sim, &client, PROMOTED, "before-promotion");
    sim.replica_crash(LAGGING);

    let promotion = manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![PROMOTED],
            primary_node: PROMOTED,
        }),
    );
    settle(&mut sim, 5_000);
    assert_eq!(
        streams(&sim, 0).cluster_state().metadata_transitions[&promotion].phase,
        BootstrapPhase::Authorized,
        "the cut left a group of four in which only two voters can elect"
    );
    commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("while-authorized"),
    );

    sim.replica_restart(LAGGING);
    drive_membership(&sim, LAGGING);
    wait_for_voters(&mut sim, 1, &[0, 1, 2, PROMOTED]);
    let leader = sim.metadata_primary_index().expect("target primary");
    commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("after-promotion"),
    );
}

#[test]
fn given_a_lost_cut_commit_when_the_primary_of_two_voters_is_removed_should_let_the_survivor_enter()
{
    for restarted in [false, true] {
        let (mut sim, client) = initial_voters(31_005);
        shrink_to_two(&mut sim, &client);
        let removal = remove(&mut sim, &client, 11, 0, 1);
        let cut_op = wait_for_applied_cut(&mut sim, 0, removal);
        sim.network
            .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(1), false);
        settle(&mut sim, 500);
        let survivor = sim.metadata_consensus(1).expect("the survivor");
        assert!(survivor.commit_min() < cut_op, "the commit was delivered");
        assert!(
            !sim.is_crashed(0),
            "the removed primary left while only it knew that the cut committed"
        );
        if restarted {
            sim.replica_crash(0);
            sim.replica_restart(0);
            drive_membership(&sim, 0);
        }

        sim.network
            .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(1), true);
        wait(&mut sim, |sim| settled(sim, 2, &[1]) && sim.is_crashed(0));
        commit_write(
            &mut sim,
            client.client_id(),
            1,
            client.create_stream("after-removal"),
        );
    }
}

#[test]
fn given_a_survivor_that_crashes_on_the_cut_when_a_backup_of_two_voters_is_removed_should_let_it_enter()
 {
    let (mut sim, client) = initial_voters(31_006);
    shrink_to_two(&mut sim, &client);
    let removal = remove(&mut sim, &client, 11, 1, 0);
    wait_for_applied_cut(&mut sim, 1, removal);
    assert_eq!(epoch(&sim, 0), 1, "the survivor entered before the crash");
    sim.replica_crash(0);
    settle(&mut sim, 500);
    assert!(
        !sim.is_crashed(1),
        "the removed backup left before the survivor recorded the cut"
    );
    sim.replica_restart(0);
    drive_membership(&sim, 0);
    wait(&mut sim, |sim| settled(sim, 2, &[0]) && sim.is_crashed(1));
    commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("after-removal"),
    );
}

#[test]
fn given_a_removed_voter_whose_questions_are_lost_when_the_target_confirms_should_still_leave() {
    let (mut sim, client) = initial_voters(31_009);
    let removal = remove(&mut sim, &client, 10, 2, 0);
    wait_for_applied_cut(&mut sim, 2, removal);
    for voter in [0, 1] {
        sim.network
            .set_link_filter(ProcessId::Replica(2), ProcessId::Replica(voter), false);
    }
    let confirmed = |sim: &Simulator, node: usize| {
        streams(sim, node)
            .cluster_state()
            .metadata_transitions
            .get(&removal)
            .is_some_and(|record| matches!(record.phase, BootstrapPhase::Confirmed { .. }))
    };
    wait(&mut sim, |sim| confirmed(sim, 0) || confirmed(sim, 1));
    split(&mut sim, &[0, 1], &[2], false);
    wait(&mut sim, |sim| {
        settled(sim, 1, &[0, 1]) && sim.is_crashed(2)
    });
}

#[test]
fn given_a_voter_that_missed_the_cut_when_the_history_drops_its_transition_should_enter_the_target()
{
    for evicted in [false, true] {
        let _limit = ClusterHistoryLimit::new(4);
        let directory = tempfile::tempdir().expect("a directory for the snapshots");
        let (mut sim, client) = if evicted {
            checkpointing_voters(24_611, directory.path())
        } else {
            initial_voters(24_611)
        };
        start_learner(&mut sim, &client, 3);
        start_learner(&mut sim, &client, 4);
        sim.replica_crash(LAGGING);
        let promotion = promote(&mut sim, &client, 10, &[3, 4]);
        let confirmed = |sim: &Simulator, nodes: &[u8], operation: u64| {
            nodes.iter().all(|node| {
                streams(sim, usize::from(*node))
                    .cluster_state()
                    .metadata_transitions
                    .get(&operation)
                    .is_some_and(MetadataTransitionRecord::is_confirmed)
            })
        };
        wait(&mut sim, |sim| confirmed(sim, &[0, 1, 3, 4], promotion));
        // The newest cut always stays, so a later one has to take its place.
        let later_change = remove(&mut sim, &client, 11, 4, 0);
        let live = [0u8, 1, 3];
        wait(&mut sim, |sim| confirmed(sim, &live, later_change));
        // A target behind the stopped voter holds at Authorized until it is cancelled.
        for cycle in 0..6 {
            let removal = remove(&mut sim, &client, 100 + 2 * cycle, 3, LAGGING);
            let _cancelled = manage(
                &mut sim,
                &client,
                101 + 2 * cycle,
                WireClusterAction::CancelOperation {
                    operation_id: removal,
                },
            );
        }
        wait(&mut sim, |sim| {
            live.iter().all(|node| {
                !streams(sim, usize::from(*node))
                    .cluster_state()
                    .metadata_transitions
                    .contains_key(&promotion)
            })
        });
        let missed = sim.replicas[usize::from(LAGGING)]
            .metadata_journal
            .last_op()
            .expect("the ops before the crash");
        if evicted {
            sim.set_metadata_journal_slots(80);
            for index in 0..40 {
                commit_write(
                    &mut sim,
                    client.client_id(),
                    0,
                    client.create_stream(&format!("filler-{index}")),
                );
            }
            wait(&mut sim, |sim| {
                live.iter().all(|node| {
                    sim.replicas[usize::from(*node)]
                        .metadata_journal
                        .snapshot_op()
                        > missed + 1
                })
            });
        }
        sim.replica_restart(LAGGING);
        drive_membership(&sim, LAGGING);
        assert_eq!(epoch(&sim, LAGGING), 0);
        wait(&mut sim, |sim| settled(sim, 2, &[0, 1, 2, 3]));
        let leader = sim.metadata_primary_index().expect("target primary");
        let write = commit_write(
            &mut sim,
            client.client_id(),
            leader,
            client.create_stream("after-catch-up"),
        );
        wait(&mut sim, |sim| {
            sim.metadata_consensus(usize::from(LAGGING))
                .is_some_and(|group| group.commit_min() >= write)
        });
        assert!(has_stream(&sim, LAGGING, "after-catch-up"));
    }
}

#[test]
fn given_a_learner_stopped_before_the_half_wal_checkpoint_when_it_repairs_past_a_view_change_should_reach_the_commit_point()
 {
    const SLOTS: u64 = 256;
    const LEARNER: u8 = 3;
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let (mut sim, client) = ordered_checkpointing_voters(24_668, directory.path());
    start_learner(&mut sim, &client, LEARNER);
    // A process started later gets an unbounded journal.
    sim.set_metadata_journal_slots(usize::try_from(SLOTS).expect("the slot count fits usize"));
    for replica in &sim.replicas {
        replica.metadata_journal.refuse_slot_collisions();
    }
    assert_eq!(
        sim.replicas[usize::from(LEARNER)]
            .metadata_journal
            .snapshot_op(),
        0
    );
    let due = SLOTS / 2;
    commit_until(&mut sim, &client, 0, due - 1);
    wait(&mut sim, |sim| applied(sim, LEARNER) == due - 1);
    split(&mut sim, &[LEARNER], &[0, 1, 2], false);
    commit_until(&mut sim, &client, 0, due + 12);
    split(&mut sim, &[0], &[1, 2], false);
    wait(&mut sim, |sim| {
        sim.metadata_primary_index()
            .is_some_and(|primary| primary != 0)
    });
    let leader = sim.metadata_primary_index().expect("the new primary");
    commit_until(&mut sim, &client, leader, SLOTS - 1);
    split(&mut sim, &[0], &[1, 2], true);
    split(&mut sim, &[LEARNER], &[0, 1, 2], true);
    // The learner journals the whole window before the proof of the new view
    // lets it apply the first op.
    wait(&mut sim, |sim| applied(sim, LEARNER) == SLOTS - 1);
    let head = commit_until(&mut sim, &client, leader, SLOTS + 44);
    for _ in 0..4 {
        settle(&mut sim, 10_000);
        if applied(&sim, LEARNER) >= head {
            break;
        }
    }
    assert!(
        applied(&sim, LEARNER) >= head,
        "the learner applied {} of the {head} committed ops",
        applied(&sim, LEARNER)
    );
}

#[test]
fn given_a_voter_that_installed_past_the_cut_over_dead_entries_when_every_voter_restarts_should_start_a_view()
 {
    const STALE: u8 = 0;
    const LEARNER: u8 = 3;
    const WRITERS: usize = 24;
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let (mut sim, client, writers) =
        checkpointing_voters_with_writers(24_654, directory.path(), WRITERS);
    start_learner(&mut sim, &client, LEARNER);
    commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("warm"),
    );

    split(&mut sim, &[STALE], &[1, 2, LEARNER], false);
    let first_dead = applied(&sim, STALE) + 1;
    journal_dead_creates(&mut sim, &writers, STALE, first_dead);
    sim.replica_crash(STALE);
    // A frame already sent still lands once its link heals, so the split
    // holds until the prepares of the stale voter are gone.
    settle(&mut sim, IN_FLIGHT_STEPS);
    split(&mut sim, &[STALE], &[1, 2, LEARNER], true);

    wait(&mut sim, |sim| target_primary(sim).is_some());
    let promotion = manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![LEARNER],
            primary_node: 1,
        }),
    );
    let cut = wait_for_applied_cut(&mut sim, 1, promotion);
    wait(&mut sim, |sim| (1..=3).all(|node| epoch(sim, node) == 1));
    sim.set_metadata_journal_slots(80);
    checkpoint_past(&mut sim, &client, &[1, 2, LEARNER], cut);

    // The stale voter installs a checkpoint past the cut over its source
    // entries, and the WAL rewrite of the install fails. It stops before a
    // new transfer finishes the rewrite, so its boot drops them.
    sim.replica_restart(STALE);
    sim.replicas[usize::from(STALE)]
        .metadata_journal
        .fail_next_truncate();
    drive_membership(&sim, STALE);
    wait(&mut sim, |sim| recorded_checkpoint(sim, STALE) > cut);
    let checkpoint = recorded_checkpoint(&sim, STALE);
    let target_epoch = epoch(&sim, 1);
    let dead_past_cut = |sim: &Simulator| {
        sim.replicas[usize::from(STALE)]
            .metadata_journal
            .iter_headers_from(checkpoint)
            .into_iter()
            .find(|header| header.op > cut && header.configuration_epoch < target_epoch)
            .map(|header| header.op)
    };
    assert!(
        dead_past_cut(&sim).is_some(),
        "the stale voter holds no source entry at or above its checkpoint {checkpoint} past \
         the cut {cut}"
    );
    sim.replica_crash(STALE);
    sim.replica_restart(STALE);
    // The server opens the WAL with the checkpoint as its floor.
    sim.stamp_metadata_snapshot(usize::from(STALE), checkpoint);
    assert_eq!(
        dead_past_cut(&sim),
        None,
        "the boot kept a source entry past the cut"
    );
    drive_membership(&sim, STALE);
    // It restored the checkpoint of the target voters, and enters from their
    // next one.
    checkpoint_past(&mut sim, &client, &[1, 2, LEARNER], checkpoint);
    wait(&mut sim, |sim| epoch(sim, STALE) == target_epoch);
    settle(&mut sim, 2_000);

    for node in 0..=LEARNER {
        sim.replica_crash(node);
    }
    for node in 0..=LEARNER {
        sim.replica_restart(node);
        drive_membership(&sim, node);
    }
    let mut primary = None;
    for _ in 0..60 {
        settle(&mut sim, 1_000);
        primary = target_primary(&sim);
        if primary.is_some() {
            break;
        }
    }
    let primary = primary.expect("no metadata view started after the full restart");
    commit_write(
        &mut sim,
        client.client_id(),
        primary,
        client.create_stream("after-the-restart"),
    );
}

/// A backup adopted the `StartView` of a later view of epoch 0 and missed
/// the cut into epoch 1. It installs a checkpoint of the target past the
/// cut, while its superblock writes fail, so the snapshot reaches its file
/// and the record keeps the adoption. Its WAL holds no entry past the cut.
/// The restart must forget that view, as the server boot does, or it
/// resumes a view of the epoch that its checkpoint cut.
#[test]
fn given_a_backup_that_adopted_a_view_when_it_restarts_after_a_past_cut_install_should_forget_the_view()
 {
    const STALE: u8 = 2;
    const LEARNER: u8 = 3;
    const TARGET: [u8; 3] = [0, 1, LEARNER];
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let (mut sim, client, _writers) =
        checkpointing_voters_with_writers(24_671, directory.path(), 0);
    start_learner(&mut sim, &client, LEARNER);
    commit_write(
        &mut sim,
        client.client_id(),
        0,
        client.create_stream("warm"),
    );

    // Node 1 leads view 1 without node 0, and the stale voter adopts it.
    sim.replica_crash(0);
    wait(&mut sim, |sim| {
        normal_primary(sim, 1) && adopted_view(sim, STALE).is_some()
    });
    sim.replica_restart(0);
    drive_membership(&sim, 0);
    // A restart waits for the probe answer of every voter.
    wait(&mut sim, |sim| {
        sim.metadata_consensus(0)
            .is_some_and(|group| group.is_normal() && !group.is_primary())
    });
    split(&mut sim, &[STALE], &TARGET, false);
    let promotion = manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![LEARNER],
            primary_node: 1,
        }),
    );
    let cut = wait_for_applied_cut(&mut sim, 1, promotion);
    wait(&mut sim, |sim| {
        TARGET.iter().all(|node| epoch(sim, *node) == 1)
    });
    sim.set_metadata_journal_slots(80);
    checkpoint_past(&mut sim, &client, &TARGET, cut);
    assert!(adopted_view(&sim, STALE).is_some());

    split(&mut sim, &[STALE], &TARGET, true);
    wait(&mut sim, |sim| {
        sim.metadata_consensus(usize::from(STALE))
            .is_some_and(|group| {
                group.state_transfer_stage() == consensus::StateTransferStage::Fetching
            })
    });
    sim.replicas[usize::from(STALE)]
        .superblock
        .set_fail_writes();
    // The install forgets the view once its snapshot reached the file.
    wait(&mut sim, |sim| adopted_view(sim, STALE).is_none());
    sim.replica_crash(STALE);
    let record = sim.replicas[usize::from(STALE)]
        .superblock
        .read_latest_sync()
        .and_then(|record| consensus::VsrState::try_from(record.as_slice()).ok())
        .expect("the superblock record of the stale voter");
    assert!(record.adopted_view.is_some());
    assert_eq!(
        record.configuration_epoch(),
        consensus::ConfigurationEpoch::STATIC
    );
    sim.replicas[usize::from(STALE)]
        .superblock
        .clear_fail_writes();

    sim.replica_restart(STALE);

    assert_eq!(adopted_view(&sim, STALE), None);
    drive_membership(&sim, STALE);
    let floor = TARGET
        .iter()
        .map(|node| {
            sim.replicas[usize::from(*node)]
                .metadata_journal
                .snapshot_op()
        })
        .max()
        .expect("target voters");
    checkpoint_past(&mut sim, &client, &TARGET, floor);
    wait(&mut sim, |sim| epoch(sim, STALE) == 1);
}

#[test]
fn given_a_source_voter_that_led_a_later_view_when_it_installs_from_the_target_should_not_commit_its_dead_entries()
 {
    const STALE: u8 = 0;
    const BACKUP: u8 = 1;
    const CUTTER: u8 = 2;
    const LEARNER: u8 = 3;
    const WRITERS: usize = 12;
    static DROP_START_VIEW: AtomicBool = AtomicBool::new(false);
    fn start_view(packet: &Packet) -> bool {
        DROP_START_VIEW.load(Ordering::Relaxed)
            && packet.message.header().command == Command::StartView
    }
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let (mut sim, client, writers) =
        checkpointing_voters_with_writers(24_656, directory.path(), WRITERS);
    start_learner(&mut sim, &client, LEARNER);
    // A log long enough that a checkpoint half a WAL past the cut stays above
    // the margin that forces one.
    commit_until(&mut sim, &client, STALE, 64);
    let all = [STALE, BACKUP, CUTTER, LEARNER];
    let others = |node: u8| {
        all.into_iter()
            .filter(move |other| *other != node)
            .collect::<Vec<_>>()
    };
    // Two failovers, so the cut is prepared in view 2, below the first view
    // of the target.
    for (old, next) in [(STALE, BACKUP), (BACKUP, CUTTER)] {
        split(&mut sim, &[old], &others(old), false);
        wait(&mut sim, |sim| normal_primary(sim, next));
        split(&mut sim, &[old], &others(old), true);
        let view = sim
            .metadata_consensus(usize::from(next))
            .expect("the new primary")
            .view();
        wait(&mut sim, |sim| {
            [STALE, BACKUP, CUTTER].iter().all(|node| {
                sim.metadata_consensus(usize::from(*node))
                    .is_some_and(|group| group.is_normal() && group.view() == view)
            })
        });
    }

    // Only the primary's own WAL holds the cut.
    for peer in [STALE, BACKUP] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(CUTTER), ProcessId::Replica(peer)) =
            Some(metadata_cut_prepare);
    }
    let _promotion = manage(
        &mut sim,
        &client,
        10,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![LEARNER],
            primary_node: LEARNER,
        }),
    );
    wait(&mut sim, |sim| journaled_cut(sim, CUTTER).is_some());
    let cut = journaled_cut(&sim, CUTTER).expect("the journaled cut");
    split(&mut sim, &[CUTTER], &others(CUTTER), false);

    // The stale voter leads view 3 on the backup's vote, and the backup never
    // learns that the view started.
    DROP_START_VIEW.store(true, Ordering::Relaxed);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(STALE), ProcessId::Replica(BACKUP)) =
        Some(start_view);
    wait(&mut sim, |sim| normal_primary(sim, STALE));
    split(&mut sim, &[STALE], &others(STALE), false);
    DROP_START_VIEW.store(false, Ordering::Relaxed);
    journal_dead_creates(&mut sim, &writers, STALE, cut);
    sim.replica_crash(STALE);
    for (from, to) in [(CUTTER, STALE), (CUTTER, BACKUP), (STALE, BACKUP)] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = None;
    }
    split(&mut sim, &[STALE], &others(STALE), true);
    split(&mut sim, &[CUTTER], &others(CUTTER), true);
    wait(&mut sim, |sim| {
        [BACKUP, CUTTER, LEARNER]
            .iter()
            .all(|node| epoch(sim, *node) == 1)
    });

    // A checkpoint past the cut, below the stale voter's dead tail.
    sim.set_metadata_journal_slots(usize::try_from(2 * (cut + 2)).expect("a small log"));
    checkpoint_past(&mut sim, &client, &[BACKUP, CUTTER, LEARNER], cut);
    let leader = target_primary(&sim).expect("a target primary");
    let target_commit = commit_until(&mut sim, &client, leader, cut + 2 * WRITERS as u64);

    sim.replica_restart(STALE);
    drive_membership(&sim, STALE);
    // A voter that never installed the checkpoint lacks the dead creates as
    // well, so the check below counts only once it has.
    wait(&mut sim, |sim| {
        sim.replicas[usize::from(STALE)]
            .metadata_journal
            .snapshot_op()
            > cut
            && applied(sim, STALE) >= target_commit
    });
    settle(&mut sim, 12_000);
    let dead: Vec<String> = (0..WRITERS)
        .map(|index| format!("dead-{index}"))
        .filter(|name| has_stream(&sim, STALE, name))
        .collect();
    assert!(
        dead.is_empty(),
        "the stale voter applied creates that no quorum committed: {dead:?}"
    );
}

#[test]
fn given_a_learner_that_a_voter_change_does_not_name_when_it_commits_should_follow_the_new_voters()
{
    for (primary_node, stopped_before_entry) in [(0, false), (0, true), (PROMOTED, false)] {
        let (mut sim, client) = initial_voters(24_601);
        start_learner(&mut sim, &client, PROMOTED);
        start_learner(&mut sim, &client, UNNAMED);
        let _promotion = manage(
            &mut sim,
            &client,
            10,
            WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                nodes: vec![PROMOTED],
                primary_node,
            }),
        );
        if stopped_before_entry {
            wait(&mut sim, |sim| {
                let path = &sim.replicas[usize::from(UNNAMED)].system_path;
                read_bootstrap(path, UNNAMED).is_some()
            });
            assert_eq!(epoch(&sim, UNNAMED), 0, "the learner entered already");
            sim.replica_crash(UNNAMED);
        }
        wait_for_voters(&mut sim, 1, &[0, 1, 2, PROMOTED]);
        if stopped_before_entry {
            sim.replica_restart(UNNAMED);
            drive_membership(&sim, UNNAMED);
        }
        wait_for_learner(&mut sim, &client, UNNAMED, "after-change");
        assert_eq!(epoch(&sim, UNNAMED), 1);

        sim.replica_crash(UNNAMED);
        sim.replica_restart(UNNAMED);
        drive_membership(&sim, UNNAMED);
        assert_eq!(epoch(&sim, UNNAMED), 1, "the restart went back an epoch");
        wait_for_learner(&mut sim, &client, UNNAMED, "after-restart");

        promote(&mut sim, &client, 11, &[UNNAMED]);
        wait_for_voters(&mut sim, 2, &[0, 1, 2, PROMOTED, UNNAMED]);
    }
}

#[test]
fn given_a_learner_that_stops_right_after_it_followed_when_the_voters_change_again_should_follow_them()
 {
    let (mut sim, client) = initial_voters(24_601);
    start_learner(&mut sim, &client, PROMOTED);
    start_learner(&mut sim, &client, UNNAMED);
    promote(&mut sim, &client, 10, &[PROMOTED]);
    wait(&mut sim, |sim| epoch(sim, UNNAMED) == 1);
    sim.replica_crash(UNNAMED);
    wait_for_voters(&mut sim, 1, &[0, 1, 2, PROMOTED]);

    remove(&mut sim, &client, 11, LAGGING, 0);
    wait_for_voters(&mut sim, 2, &[0, 1, PROMOTED]);

    sim.replica_restart(UNNAMED);
    drive_membership(&sim, UNNAMED);
    wait_for_learner(&mut sim, &client, UNNAMED, "after-two-changes");
    assert_eq!(epoch(&sim, UNNAMED), 2);
}

#[test]
fn given_a_stopped_learner_when_every_voter_it_knows_is_replaced_should_follow_the_new_voters() {
    for evicted in [false, true] {
        let directory = tempfile::tempdir().expect("a directory for the snapshots");
        let (mut sim, client) = if evicted {
            checkpointing_voters(24_613, directory.path())
        } else {
            initial_voters(24_613)
        };
        start_learner(&mut sim, &client, PROMOTED);
        start_learner(&mut sim, &client, UNNAMED);
        wait_for_learner(&mut sim, &client, UNNAMED, "before-the-stop");
        sim.replica_crash(UNNAMED);
        let missed = sim.replicas[usize::from(UNNAMED)]
            .metadata_journal
            .last_op()
            .expect("the ops before the crash");
        promote(&mut sim, &client, 10, &[PROMOTED]);
        wait_for_voters(&mut sim, 1, &[0, 1, 2, PROMOTED]);
        for (index, voters) in [&[0, 1, PROMOTED][..], &[0, PROMOTED], &[PROMOTED]]
            .into_iter()
            .enumerate()
        {
            let removed = 2 - u8::try_from(index).expect("three voters");
            let request = 11 + u128::from(removed);
            remove(&mut sim, &client, request, removed, PROMOTED);
            wait_for_voters(&mut sim, 2 + index as u64, voters);
            wait(&mut sim, |sim| sim.is_crashed(removed));
        }
        if evicted {
            sim.set_metadata_journal_slots(80);
            for index in 0..40 {
                let stream = client.create_stream(&format!("filler-{index}"));
                commit_write(&mut sim, client.client_id(), PROMOTED, stream);
            }
            wait(&mut sim, |sim| {
                sim.replicas[usize::from(PROMOTED)]
                    .metadata_journal
                    .snapshot_op()
                    > missed + 1
            });
        }

        sim.replica_restart(UNNAMED);
        drive_membership(&sim, UNNAMED);
        assert_eq!(epoch(&sim, UNNAMED), 0);
        wait_for_learner(&mut sim, &client, UNNAMED, "after-the-swap");
        assert_eq!(epoch(&sim, UNNAMED), 4);
    }
}

#[test]
fn given_a_departing_primary_when_the_claim_owner_is_evacuated_should_pass_the_claim_to_a_voter_that_stays()
 {
    let (mut sim, client) = undriven_voters(24_601);
    let cluster = ClusterId(0);
    let bucket = SimBucket::new(cluster, 1, BucketFaults::default());
    sim.enable_geo(SimGeo::new("eu", cluster, bucket));
    wait(&mut sim, |sim| claim_owner(sim, 1) == Some(0));
    sim.replica_crash(0);
    wait(&mut sim, |sim| sim.metadata_primary_index() == Some(1));
    sim.replica_restart(0);
    wait(&mut sim, |sim| {
        sim.metadata_consensus(0)
            .is_some_and(|group| group.is_normal() && !group.awaits_recovery_view())
    });

    let _removal = remove(&mut sim, &client, 10, 1, 2);
    let _evacuation = manage(
        &mut sim,
        &client,
        11,
        WireClusterAction::EvacuateNode { node: 0 },
    );
    settle(&mut sim, 1_000);
    drive_voters(&sim);

    wait(&mut sim, |sim| {
        streams(sim, 2)
            .cluster_state()
            .metadata_configuration()
            .is_some_and(|voters| !voters.members.contains(&1))
    });
    assert_ne!(claim_owner(&sim, 2), Some(1), "the removed node claims");
    wait(&mut sim, |sim| claim_owner(sim, 2) == Some(2));
}

#[test]
fn given_a_released_disk_when_the_history_dropped_its_receipt_should_not_bind_its_old_slot() {
    let _limit = ClusterHistoryLimit::new(4);
    let (mut sim, client) = initial_voters(24_601);
    let first = disk_incarnation(PROMOTED);
    let [second, third] = [0xD2_u128, 0xD3].map(StorageIncarnation::from);
    let mut request = 10;
    let mut change = |sim: &mut Simulator, action| {
        request += 1;
        manage(sim, &client, request, action)
    };
    let mut receipts = Vec::new();
    for disk in [first, second] {
        let action = admission(PROMOTED, sim.realtime_micros());
        let operation = change(&mut sim, action);
        assert!(bind_disk(&mut sim, operation, disk));
        let evacuation = change(&mut sim, WireClusterAction::EvacuateNode { node: PROMOTED });
        wait(&mut sim, |sim| {
            streams(sim, 0)
                .cluster_state()
                .placement(evacuation)
                .is_some_and(|record| record.phase == PlacementPhase::Completed)
        });
        receipts.push(evacuation);
    }
    for _ in 0..4 {
        let window = change(&mut sim, WireClusterAction::MaintainNode { node: LAGGING });
        let _cancelled = change(
            &mut sim,
            WireClusterAction::CancelOperation {
                operation_id: window,
            },
        );
    }
    let cluster = streams(&sim, 0).cluster_state();
    assert!(
        cluster.placement(receipts[0]).is_none(),
        "the receipt stays"
    );

    let action = admission(PROMOTED, sim.realtime_micros());
    let operation = change(&mut sim, action);
    assert!(!bind_disk(&mut sim, operation, first), "a released disk");
    assert!(!bind_disk(&mut sim, operation, second), "a released disk");
    assert!(bind_disk(&mut sim, operation, third), "the intended disk");
}

/// What a file level backup of a node's metadata disk holds.
struct MetadataDisk {
    journal_head: u64,
    superblock: Option<Vec<u8>>,
    bootstrap: Option<Vec<u8>>,
}

impl MetadataDisk {
    fn capture(sim: &Simulator, node: u8) -> Self {
        let replica = &sim.replicas[usize::from(node)];
        Self {
            journal_head: replica.metadata_journal.last_op().unwrap_or_default(),
            superblock: replica.superblock.read_latest_sync(),
            bootstrap: std::fs::read(replica.system_path.join(METADATA_BOOTSTRAP_FILE)).ok(),
        }
    }

    /// Put the disk of the stopped `node` back to this backup.
    fn restore(&self, sim: &mut Simulator, node: u8) {
        assert!(sim.is_crashed(node));
        let replica = &mut sim.replicas[usize::from(node)];
        let _removed: usize = futures::executor::block_on(
            replica
                .metadata_journal
                .remove_range(self.journal_head + 1..=u64::MAX),
        )
        .expect("drop what the backup does not hold");
        let superblock = Rc::new(SimSuperblock::default());
        if let Some(bytes) = &self.superblock {
            futures::executor::block_on(superblock.write(bytes)).expect("restore the superblock");
        }
        replica.superblock = superblock;
        let path = replica.system_path.join(METADATA_BOOTSTRAP_FILE);
        match &self.bootstrap {
            Some(bytes) => std::fs::write(&path, bytes).expect("restore the bootstrap record"),
            None if path.exists() => {
                std::fs::remove_file(&path).expect("remove the bootstrap record");
            }
            None => {}
        }
    }
}

/// Whether `packet` is the metadata prepare of a cut.
fn metadata_cut_prepare(packet: &Packet) -> bool {
    packet
        .message
        .try_as_typed::<PrepareHeader>()
        .is_ok_and(|prepare| {
            prepare.header().operation == Operation::ReportClusterTransition
                && is_metadata_cut(prepare.body())
        })
}

fn is_metadata_cut(body: &[u8]) -> bool {
    matches!(
        ReportClusterTransitionRequest::decode_from(body),
        Ok(ReportClusterTransitionRequest::MetadataCut { .. })
    )
}

/// The op of the metadata cut in the WAL of `node`, if it holds one.
fn journaled_cut(sim: &Simulator, node: u8) -> Option<u64> {
    let journal = &sim.replicas[usize::from(node)].metadata_journal;
    journal
        .iter_headers_from(0)
        .iter()
        .filter(|header| header.operation == Operation::ReportClusterTransition)
        .find(|header| {
            journal
                .entry_sync(header.op)
                .is_some_and(|entry| is_metadata_cut(entry.body()))
        })
        .map(|header| header.op)
}

/// [`ordered_checkpointing_voters`] with `count` more registered clients, each free to
/// keep one request in flight.
fn checkpointing_voters_with_writers(
    seed: u64,
    directory: &Path,
    count: usize,
) -> (Simulator, SimClient, Vec<SimClient>) {
    let client = SimClient::new(4321);
    let writers: Vec<SimClient> = (0..count)
        .map(|index| SimClient::new(5_000 + index as u128))
        .collect();
    let clients =
        std::iter::once(client.client_id()).chain(writers.iter().map(SimClient::client_id));
    let mut sim = Simulator::with_checkpoints(
        3,
        clients,
        PacketSimulatorOptions {
            node_count: 5,
            client_count: u8::try_from(count + 1).expect("few clients"),
            seed,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
        false,
        directory,
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    for writer in &writers {
        sim.register_client_with_primary(writer);
    }
    wait(&mut sim, |sim| {
        (0..3).all(|node| streams(sim, 0).static_binding(node).is_some())
    });
    drive_voters(&sim);
    (sim, client, writers)
}

/// Submit one create per writer to `node`, each named for the op it takes
/// from `first`, and wait until `node` journaled them all.
fn journal_dead_creates(sim: &mut Simulator, writers: &[SimClient], node: u8, first: u64) {
    for (index, writer) in writers.iter().enumerate() {
        sim.submit_request(
            writer.client_id(),
            node,
            writer
                .create_stream(&format!("dead-{index}"))
                .into_generic(),
        );
    }
    let last = first + writers.len() as u64 - 1;
    wait(sim, |sim| {
        sim.replicas[usize::from(node)].metadata_journal.last_op() >= Some(last)
    });
}

/// Create streams through the normal primary until every node in `voters`
/// checkpointed past `cut`.
fn checkpoint_past(sim: &mut Simulator, client: &SimClient, voters: &[u8], cut: u64) {
    let mut index = 0;
    while voters.iter().any(|node| {
        sim.replicas[usize::from(*node)]
            .metadata_journal
            .snapshot_op()
            <= cut
    }) {
        let leader = target_primary(sim).expect("a target primary");
        commit_write(
            sim,
            client.client_id(),
            leader,
            client.create_stream(&format!("filler-{index}")),
        );
        index += 1;
        assert!(
            index < 200,
            "the target voters never checkpointed past the cut"
        );
    }
}

fn normal_primary(sim: &Simulator, node: u8) -> bool {
    !sim.is_crashed(node)
        && sim
            .metadata_consensus(usize::from(node))
            .is_some_and(|group| group.is_primary() && group.is_normal())
}

fn target_primary(sim: &Simulator) -> Option<u8> {
    (0..4).find(|node| normal_primary(sim, *node))
}

/// Create streams through `leader` until it committed `op`. The op it
/// reached.
fn commit_until(sim: &mut Simulator, client: &SimClient, leader: u8, op: u64) -> u64 {
    let mut committed = applied(sim, leader);
    while committed < op {
        committed = commit_write(
            sim,
            client.client_id(),
            leader,
            client.create_stream(&format!("fill-{}", committed + 1)),
        );
    }
    committed
}

/// The view and head of the `StartView` that `node` adopted.
fn adopted_view(sim: &Simulator, node: u8) -> Option<(u32, u64)> {
    sim.metadata_consensus(usize::from(node))
        .and_then(VsrConsensus::adopted_view_head)
}

/// The checkpoint op of the superblock record of `node`, 0 without one.
fn recorded_checkpoint(sim: &Simulator, node: u8) -> u64 {
    sim.replicas[usize::from(node)]
        .superblock
        .read_latest_sync()
        .and_then(|record| consensus::VsrState::try_from(record.as_slice()).ok())
        .map_or(0, |state| state.checkpoint_op)
}

fn applied(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, VsrConsensus::commit_min)
}

fn start_learner(sim: &mut Simulator, client: &SimClient, node: u8) {
    let _admission = admit_and_bind(sim, client, node);
    let voter = &sim.replicas[0];
    let system_root = voter
        .data_dir
        .as_ref()
        .and_then(|_| voter.system_path.parent())
        .map(Path::to_path_buf);
    sim.start_replica(1, system_root.as_deref(), false);
    drive_membership(sim, node);
    assert!(
        sim.metadata_consensus(usize::from(node))
            .is_some_and(VsrConsensus::is_learner)
    );
}

/// The node that holds the store claim, or that takes it over.
fn claim_owner(sim: &Simulator, node: usize) -> Option<u8> {
    let claim = streams(sim, node).cluster_state().store.claim?;
    Some(claim.successor.unwrap_or(claim.node))
}

/// Whether the primary binds `disk` to the admission `operation`.
fn bind_disk(sim: &mut Simulator, operation: u64, disk: StorageIncarnation) -> bool {
    let primary = Rc::clone(&sim.replicas[0].shards[0]);
    let bound = Rc::new(Cell::new(None));
    let answer = Rc::clone(&bound);
    sim.executor.spawn(async move {
        let result = primary
            .plane
            .metadata()
            .submit_bind_node_in_process(operation, disk, None)
            .await;
        answer.set(Some(matches!(result, Ok(NodeBinding::Bound(_)))));
    });
    wait(sim, |_| bound.get().is_some());
    bound.get() == Some(true)
}

/// Commit a stream named `name` and step until the learner `node` applied it.
fn wait_for_learner(sim: &mut Simulator, client: &SimClient, node: u8, name: &str) {
    let leader = sim.metadata_primary_index().expect("a primary");
    commit_write(sim, client.client_id(), leader, client.create_stream(name));
    wait(sim, |sim| has_stream(sim, node, name));
    assert!(
        sim.metadata_consensus(usize::from(node))
            .is_some_and(VsrConsensus::is_learner)
    );
}

fn promote(sim: &mut Simulator, client: &SimClient, request_id: u128, nodes: &[u8]) -> u64 {
    manage(
        sim,
        client,
        request_id,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: nodes.to_vec(),
            primary_node: 0,
        }),
    )
}

fn remove(
    sim: &mut Simulator,
    client: &SimClient,
    request_id: u128,
    node: u8,
    primary_node: u8,
) -> u64 {
    manage(
        sim,
        client,
        request_id,
        WireClusterAction::RemoveMetadataVoter { node, primary_node },
    )
}

/// Remove node 2, so nodes 0 and 1 vote at epoch 1 and node 0 leads them.
fn shrink_to_two(sim: &mut Simulator, client: &SimClient) {
    remove(sim, client, 10, 2, 0);
    wait_for_voters(sim, 1, &[0, 1]);
    wait(sim, |sim| sim.is_crashed(2));
    assert_eq!(sim.metadata_primary_index(), Some(0));
}

/// Step until `node` applied the cut of transition `operation`.
fn wait_for_applied_cut(sim: &mut Simulator, node: u8, operation: u64) -> u64 {
    let cut = |sim: &Simulator| match streams(sim, usize::from(node))
        .cluster_state()
        .metadata_transitions
        .get(&operation)?
        .phase
    {
        BootstrapPhase::Cut { cut_op, .. } => Some(cut_op),
        BootstrapPhase::Authorized
        | BootstrapPhase::Confirmed { .. }
        | BootstrapPhase::Cancelled => None,
    };
    wait(sim, |sim| cut(sim).is_some());
    cut(sim).expect("the applied cut")
}

fn settle(sim: &mut Simulator, steps: u32) {
    for _ in 0..steps {
        sim.step();
    }
}

/// Step until `node` holds the committed cut and has not entered the target.
fn wait_for_held_cut(sim: &mut Simulator, node: u8) -> u64 {
    let held = |sim: &Simulator| {
        let group = sim.metadata_consensus(usize::from(node))?;
        streams(sim, usize::from(node))
            .cluster_state()
            .metadata_transitions
            .values()
            .next_back()
            .and_then(|record| match record.phase {
                BootstrapPhase::Cut { cut_op, .. } if group.commit_min() == cut_op => Some(cut_op),
                BootstrapPhase::Authorized
                | BootstrapPhase::Cut { .. }
                | BootstrapPhase::Confirmed { .. }
                | BootstrapPhase::Cancelled => None,
            })
    };
    wait(sim, |sim| held(sim).is_some());
    assert_eq!(epoch(sim, node), 0);
    held(sim).expect("the held cut")
}

fn wait_for_voters(sim: &mut Simulator, target_epoch: u64, voters: &[u8]) {
    wait(sim, |sim| {
        settled(sim, target_epoch, voters)
            && voters.iter().all(|node| {
                streams(sim, usize::from(*node))
                    .cluster_state()
                    .metadata_transitions
                    .values()
                    .next_back()
                    .is_some_and(MetadataTransitionRecord::is_confirmed)
            })
    });
}

fn settled(sim: &Simulator, target_epoch: u64, voters: &[u8]) -> bool {
    voters.iter().all(|node| {
        sim.metadata_consensus(usize::from(*node))
            .is_some_and(|group| {
                group.configuration_epoch() == target_epoch
                    && group.members().nodes() == voters
                    && group.recovery_view_awaited() == 0
                    && group.is_normal()
                    && group.may_acknowledge()
                    && !group.is_transferring()
            })
    })
}

fn epoch(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .expect("metadata")
        .configuration_epoch()
}

fn split(sim: &mut Simulator, left: &[u8], right: &[u8], connected: bool) {
    for &from in left {
        for &to in right {
            let (from, to) = (ProcessId::Replica(from), ProcessId::Replica(to));
            sim.network.set_link_filter(from, to, connected);
            sim.network.set_link_filter(to, from, connected);
        }
    }
}

fn holds(sim: &Simulator, node: u8, op: u64, checksum: u128) -> bool {
    sim.replicas[usize::from(node)]
        .metadata_journal
        .iter_headers_from(op)
        .iter()
        .any(|header| header.op == op && header.checksum == checksum)
}

fn has_stream(sim: &Simulator, node: u8, name: &str) -> bool {
    streams(sim, usize::from(node)).read(|inner| {
        inner
            .items
            .iter()
            .any(|(_, stream)| stream.name.as_ref() == name)
    })
}
