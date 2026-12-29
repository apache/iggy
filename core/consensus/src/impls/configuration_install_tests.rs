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
use crate::test_bus::{NoopBus, advance_and_tick, make_start_view_change};
use crate::{
    AuthorizedTransition, ConfigurationEpoch, EvictionContext, GroupAuthority, GroupConfiguration,
    GroupRole, Learner, LearnerSet, LocalPipeline, RecoveryReply, RestoredRole, VsrState,
    build_eviction_message, target_view_after,
};
use iggy_binary_protocol::{ConsensusHeader, EvictionReason};
use iggy_common::StorageIncarnation;
use server_common::sharding::METADATA_GROUP;
use std::rc::Rc;

const LEARNER_NODE: u8 = 3;
const CUT_VIEW: u32 = 4;
const CUT_OP: u64 = 7;
/// Moves out of [0, 1, 2] that retire slot 0 or slot 1, each seen from a node
/// whose member index moves and from one whose index stays.
const DEPARTING_SLOT_MOVES: [([u8; 3], u8); 4] = [
    ([2, 1, 3], 2),
    ([2, 1, 3], 1),
    ([0, 2, 3], 2),
    ([0, 2, 3], 0),
];

fn voter(self_node: u8, nodes: &[u8]) -> VsrConsensus<Rc<NoopBus>, LocalPipeline> {
    VsrConsensus::with_members(
        1,
        self_node,
        ReplicaSet::new(nodes).expect("members"),
        METADATA_GROUP,
        Rc::new(NoopBus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
}

fn target_configuration<const N: usize>(nodes: &[u8; N]) -> GroupConfiguration {
    GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(nodes).expect("members"),
        &nodes.map(|node| StorageIncarnation::from(100 + u128::from(node))),
    )
    .expect("target")
}

fn learners(members: &ReplicaSet) -> LearnerSet {
    LearnerSet::new(
        members,
        &[Learner {
            node: LEARNER_NODE,
            incarnation: StorageIncarnation::from(103),
        }],
    )
    .expect("learners")
}

fn learner() -> VsrConsensus<NoopBus, LocalPipeline> {
    let configuration = GroupConfiguration::derived(ReplicaSet::all(3));
    VsrConsensus::learner(
        1,
        LEARNER_NODE,
        configuration,
        learners(&configuration.members()),
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .expect("a learner of the group")
}

/// Recovering with a log it cannot vouch for, the state in which an
/// ordinary replica answers a vote with an empty `DoViewChange`.
fn barred_from_election<B: MessageBus>(consensus: &VsrConsensus<B, LocalPipeline>) {
    consensus.set_recovered_log_complete(false);
    consensus.set_recovery_election_allowed(false);
}

/// Node `node` of the static group [0, 1, 2] enters `target` at `entry_view`
/// and writes the superblock that makes the entry durable, then crashes
/// before it acknowledges anything. Returns the record its disk holds.
fn durable_target_install(node: u8, target: &GroupConfiguration, entry_view: u32) -> VsrState {
    let mut source = voter(node, &[0, 1, 2]);
    source.set_view(CUT_VIEW);
    source.log_view.set(CUT_VIEW);
    source.mark_superblock_durable(CUT_VIEW, CUT_VIEW);
    source.init();
    source.sequencer.set_sequence(CUT_OP);
    source.commit_min.set(CUT_OP);
    source.commit_max.set(CUT_OP);

    source
        .enter_configuration_in_place(*target, entry_view)
        .expect("enters the target");
    assert!(
        source.needs_superblock_persist(),
        "node {node} withholds every vote and ack until the target epoch is durable"
    );
    let written = source.vsr_state(CUT_OP, 0).to_bytes();
    VsrState::try_from(written.as_slice()).expect("the written superblock decodes")
}

/// The boot path of a restarted copy: committed metadata judges the record,
/// then consensus restores from it as a probing backup.
fn restart_from(
    node: u8,
    target: &GroupConfiguration,
    record: &VsrState,
) -> (RestoredRole, VsrConsensus<Rc<NoopBus>, LocalPipeline>) {
    let authority = GroupAuthority {
        group: METADATA_GROUP,
        partition_incarnation: 0,
        committed: GroupConfiguration::derived(ReplicaSet::all(3)),
        transition: Some(AuthorizedTransition {
            target: *target,
            cut_committed: true,
        }),
    };
    let role = authority
        .restore(
            node,
            StorageIncarnation::from(100 + u128::from(node)),
            record.configuration.as_deref(),
        )
        .expect("metadata authorizes the record");
    let durable_view = Some((record.view, record.log_view));
    let start = fresh_group_start(true, durable_view, 0);
    let timers = ConsensusTimers {
        heartbeat: HeartbeatSchedule::default(),
        prepare_ticks: TimeoutManager::PREPARE_TICKS,
        view_change_retransmit_ticks: TimeoutManager::START_VIEW_CHANGE_MESSAGE_TICKS,
        view_change_status_ticks: TimeoutManager::VIEW_CHANGE_STATUS_TICKS,
        request_start_view_ticks: TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS,
        probe_attempts_max: 3,
    };
    let restored = VsrConsensus::restored_voter(
        1,
        node,
        *target,
        LearnerSet::EMPTY,
        METADATA_GROUP,
        Rc::new(NoopBus),
        LocalPipeline::new(),
        VsrRestore {
            timers: &timers,
            durable_view,
            view_fallback: start.view_fallback,
            seed_view: start.seed_view,
            incarnation: None,
            join: start.join,
        },
    )
    .expect("a voter of the target");
    (role, restored)
}

#[test]
fn given_a_recovering_voter_when_entering_at_its_durable_cut_should_probe_the_target() {
    let consensus = voter(0, &[0, 1, 2]);
    consensus.require_recovery_view();
    consensus
        .enter_configuration_in_place(target_configuration(&[0, 3]), 2)
        .expect("enter");
    assert!(consensus.awaits_recovery_view());
    assert_eq!(consensus.recovery_view_awaited(), 1 << 1);
    assert!(consensus.is_storage_recovering());
}

#[test]
fn given_a_lost_voter_request_when_entering_at_the_durable_cut_should_keep_asking_to_retire_it() {
    const LOST: u8 = 2;
    let consensus = voter(1, &[0, 1, LOST]);
    consensus.set_retirement_requests(1 << LOST);
    consensus.set_storage_empty(true);
    consensus.require_recovery_view();
    consensus
        .enter_configuration_in_place(target_configuration(&[0, 1, LOST, 3]), 2)
        .expect("enter");
    assert!(consensus.awaits_recovery_view());
    assert_eq!(
        (consensus.retirement_requests(), consensus.storage_empty()),
        (1 << LOST, true),
        "the probe in the target epoch no longer asks to retire node {LOST}"
    );
}

/// A learner holds no member index, so the nodes it retired feed no vote
/// and no recovery view.
#[test]
fn given_a_learner_when_a_node_is_retired_should_record_it() {
    let learner = learner();

    learner.note_retired_nodes(1 << 2);

    assert_eq!(learner.retired_nodes(), 1 << 2);
}

#[test]
fn given_a_recovering_voter_when_entering_alone_should_prove_storage_at_the_cut() {
    let consensus = voter(0, &[0, 1]);
    consensus.sequencer.set_sequence(5);
    consensus.restore_commit_state(5, 5);
    consensus.require_recovery_view();
    consensus
        .enter_configuration_in_place(target_configuration(&[0]), 2)
        .expect("enter");
    assert!(!consensus.awaits_recovery_view());
    assert!(!consensus.is_storage_recovering());
    assert_eq!(consensus.storage_recovery_head(), Some(5));
}

#[test]
fn given_a_sole_voter_when_reopening_a_fenced_superblock_should_clear_the_fence() {
    let consensus = voter(0, &[0]);
    let mut state = consensus.vsr_state(0, 0);
    state.storage_recovering = true;
    consensus.restore_storage_recovery(Some(&state));
    assert!(!consensus.is_storage_recovering());
    assert!(consensus.storage_recovering_needs_persist());
}

#[test]
fn given_a_shared_group_when_entering_in_place_should_show_every_holder_the_target_members() {
    let mut consensus = voter(31, &[0, 7, 31]);
    consensus.set_view(2);
    consensus.log_view.set(2);
    consensus.init();
    consensus.sequencer.set_sequence(5);
    consensus.commit_min.set(5);
    consensus.commit_max.set(5);
    consensus.note_retired_nodes(1 << 0);
    consensus.begin_storage_recovery();
    consensus.finish_storage_recovery(5);
    let shared = Rc::new(consensus);
    let holder = Rc::clone(&shared);
    let target = target_configuration(&[7, 31]);

    shared
        .enter_configuration_in_place(target, 3)
        .expect("enters through a shared reference");

    assert_eq!(holder.members().nodes(), &[7, 31]);
    assert_eq!(
        (holder.replica(), holder.replica_count(), holder.node_id()),
        (1, 2, 31)
    );
    assert_eq!(holder.configuration_epoch(), 1);
    assert_eq!((holder.view(), holder.log_view()), (3, 3));
    assert_eq!(holder.primary_node(3), 31);
    assert!(holder.is_primary());
    assert_eq!(
        (holder.commit_min(), holder.sequencer.current_sequence()),
        (5, 5)
    );
    assert_eq!(holder.retired_nodes(), 1 << 0);
    assert_eq!(holder.storage_recovery_head(), Some(5));
    assert_eq!(
        holder.enter_configuration_in_place(target, 4),
        Err(EntryError::Epoch {
            installed: 1,
            target: 1
        })
    );
}

#[test]
fn given_an_entered_group_when_its_state_is_written_and_its_log_certified_should_acknowledge() {
    let consensus = voter(0, &[0, 1, 2]);
    consensus.mark_superblock_durable(0, 0);
    consensus.init();
    let target = target_configuration(&[0, 1, 2, 3, 4]);

    consensus
        .enter_configuration_in_place(target, 5)
        .expect("enters");
    assert!(consensus.needs_superblock_persist());
    let state = consensus.vsr_state(0, 0);
    consensus.mark_superblock_durable(state.view, state.log_view);
    consensus.mark_adopted_view_durable(state.adopted_view.as_ref());
    consensus.mark_storage_recovery_durable(state.storage_recovering);
    consensus.mark_history_certificate_durable(state.history_certificate());

    assert!(
        !consensus.needs_superblock_persist(),
        "view {} log view {} durable {:?} adopted dirty {} certificate dirty {} recovery dirty {}",
        consensus.view(),
        consensus.persisted_log_view(),
        (
            consensus.view_durable.get(),
            consensus.log_view_durable.get()
        ),
        consensus.adopted_view_dirty.get(),
        consensus.history_certificate_needs_persist(),
        consensus.storage_recovering_needs_persist()
    );
    assert!(consensus.may_acknowledge());
    assert!(
        !consensus.history_certified(),
        "the caller certifies the entered log from its WAL head"
    );
    consensus.certify_view_log(0, 0);
    assert!(consensus.history_certified() && !consensus.view_log_unproven());
}

#[test]
fn given_a_replica_that_still_installs_a_transfer_when_entering_the_target_should_wait_for_its_end()
{
    let mut consensus = voter(0, &[0, 1, 2]);
    let target = target_configuration(&[0, 1, 3]);
    for stage in [
        StateTransferStage::AwaitingTarget,
        StateTransferStage::Fetching,
        StateTransferStage::Installing,
    ] {
        consensus.set_state_transfer_stage(stage);
    }
    assert_eq!(
        consensus.enter_configuration(target, 1),
        Err(EntryError::Installing)
    );

    consensus.set_state_transfer_stage(StateTransferStage::Idle);
    consensus.enter_configuration(target, 1).expect("enters");
    assert_eq!(consensus.configuration(), target);
}

#[test]
fn given_a_source_that_committed_its_cut_when_entering_the_target_should_start_every_vote_over() {
    let mut consensus = voter(0, &[0, 1, 2]);
    consensus.set_view(4);
    consensus.log_view.set(4);
    consensus.init();
    consensus.sequencer.set_sequence(7);
    consensus.commit_min.set(7);
    consensus.commit_max.set(7);
    consensus.last_prepare_checksum.set(0xabc);
    assert!(
        consensus
            .start_view_change_from_all_replicas
            .borrow_mut()
            .insert(2)
    );
    consensus.member_unreachable.set(0b100);
    let installs = configuration_installs();
    let target = target_configuration(&[0, 1, 3]);

    consensus.sequencer.set_sequence(8);
    assert_eq!(
        consensus.enter_configuration(target, 6),
        Err(EntryError::Uncommitted { commit: 7, op: 8 })
    );
    consensus.sequencer.set_sequence(7);
    let elsewhere = target_configuration(&[1, 2, 3]);
    assert_eq!(
        consensus.enter_configuration(elsewhere, 6),
        Err(EntryError::NotInGroup { node: 0 })
    );

    consensus.enter_configuration(target, 6).expect("enters");
    assert_eq!(consensus.configuration(), target);
    assert_eq!(consensus.configuration_epoch(), 1);
    assert!(consensus.installed_at() > installs);
    assert_eq!((consensus.view(), consensus.log_view()), (6, 6));
    assert_eq!(consensus.status(), Status::Normal);
    assert!(consensus.is_primary());
    assert_eq!(
        (
            consensus.commit_min(),
            consensus.commit_max(),
            consensus.sequencer.current_sequence(),
            consensus.last_prepare_checksum()
        ),
        (7, 7, 7, 0xabc)
    );
    assert!(
        consensus
            .start_view_change_from_all_replicas
            .borrow()
            .is_empty()
    );
    assert_eq!(consensus.member_unreachable.get(), 0);
    assert_eq!(
        consensus.enter_configuration(target, 9),
        Err(EntryError::Epoch {
            installed: 1,
            target: 1
        })
    );
}

#[test]
fn given_a_learner_when_votes_arrive_should_answer_with_no_vote_or_empty_vote() {
    let vote = make_start_view_change(1, 2);
    let ordinary = voter(0, &[0, 1, 2]);
    barred_from_election(&ordinary);
    assert!(
        ordinary
            .handle_start_view_change(PlaneKind::Metadata, vote.header())
            .iter()
            .any(|action| matches!(action, VsrAction::SendDoViewChange { .. })),
        "an ordinary replica in this state answers with an empty vote"
    );

    let learner = learner();
    barred_from_election(&learner);
    assert!(learner.is_learner());
    assert_eq!(learner.node_id(), LEARNER_NODE);
    assert!(
        learner
            .handle_start_view_change(PlaneKind::Metadata, vote.header())
            .is_empty()
    );
    assert!(
        (0..8).all(|view| learner.primary_index(view) != learner.replica()),
        "no view names a learner its primary"
    );
    assert_eq!(
        learner.role_of(LEARNER_NODE),
        Some(GroupRole::Learner {
            incarnation: StorageIncarnation::from(103)
        })
    );
    assert_eq!(
        learner.role_of(2),
        Some(GroupRole::Voter { member: 2 }),
        "voters keep their member index beside a learner"
    );
}

#[test]
fn given_a_learner_when_every_timer_fires_should_send_nothing() {
    let learner = learner();
    learner.begin_view_probe();
    for _ in 0..10_000 {
        assert!(advance_and_tick(&learner, PlaneKind::Metadata).is_empty());
    }
    assert_eq!(learner.status(), Status::Recovering);
}

#[test]
fn given_a_restarted_learner_when_fenced_should_wait_for_no_recovery_view() {
    let learner = learner();
    learner.require_recovery_view();
    assert!(!learner.awaits_recovery_view());
    assert_eq!(learner.recovery_view_awaited(), 0);
    assert!(!learner.is_storage_recovering());
    for _ in 0..1_000 {
        assert!(advance_and_tick(&learner, PlaneKind::Partitions).is_empty());
    }
}

#[test]
fn given_a_learner_when_entering_as_a_voter_should_fence_only_a_disk_with_an_earlier_life() {
    for earlier_life in [false, true] {
        let mut learner = learner();
        if earlier_life {
            learner.fence_entry();
        }
        learner
            .enter_configuration(target_configuration(&[0, 1, 2, LEARNER_NODE]), 5)
            .expect("enter");

        assert_eq!(learner.is_storage_recovering(), earlier_life);
        assert_eq!(learner.awaits_recovery_view(), earlier_life);
        assert_eq!(
            learner.recovery_view_awaited(),
            if earlier_life { 0b0111 } else { 0 }
        );
        assert!(!learner.entry_fenced(), "a voter has entered");
    }
}

#[test]
fn given_a_learner_when_following_a_configuration_should_take_its_voters_without_a_vote() {
    let learner = learner();
    learner.fence_entry();
    let target = target_configuration(&[0, 1]);
    assert_eq!(
        voter(1, &[0, 1, 2]).follow_configuration_in_place(target, 5),
        Err(EntryError::NotInGroup { node: 1 })
    );
    assert_eq!(
        learner.follow_configuration_in_place(target_configuration(&[0, LEARNER_NODE]), 5),
        Err(EntryError::NotInGroup { node: LEARNER_NODE })
    );
    let installed = learner.installed_at();

    learner
        .follow_configuration_in_place(target, 5)
        .expect("follow");

    assert!(learner.is_learner());
    assert_eq!(learner.configuration(), target);
    assert_eq!(learner.view(), 5);
    assert_eq!(
        learner.role_of(LEARNER_NODE),
        Some(GroupRole::Learner {
            incarnation: StorageIncarnation::from(100 + u128::from(LEARNER_NODE))
        })
    );
    assert!(learner.installed_at() > installed);
    assert!(
        learner.needs_superblock_persist(),
        "the epoch is not durable"
    );
    assert!(learner.entry_fenced(), "a later vote stays fenced");
    assert!(!learner.is_storage_recovering());
    assert_eq!(
        learner.follow_configuration_in_place(target, 5),
        Err(EntryError::Epoch {
            installed: u64::from(target.epoch()),
            target: u64::from(target.epoch())
        })
    );
    for _ in 0..1_000 {
        assert!(advance_and_tick(&learner, PlaneKind::Metadata).is_empty());
    }
}

#[test]
fn given_a_static_group_when_snapshotting_its_state_should_record_no_configuration() {
    let consensus = voter(1, &[0, 1, 2]);
    assert_eq!(consensus.vsr_state(0, 0).configuration, None);
    assert_eq!(consensus.installed_at(), 0);
    assert_eq!(
        consensus.configuration(),
        GroupConfiguration::derived(ReplicaSet::all(3))
    );
}

#[test]
fn given_an_invalid_learner_set_when_registering_should_refuse_and_keep_the_learners() {
    let consensus = voter(1, &[0, 1, 2]);
    let voter_as_learner = LearnerSet::new(
        &ReplicaSet::all(2),
        &[Learner {
            node: 2,
            incarnation: StorageIncarnation::from(102),
        }],
    )
    .expect("a learner beside two voters");
    assert_eq!(
        consensus.register_learners(voter_as_learner),
        Err(ConfigurationInstallError::LearnerIsVoter { node: 2 })
    );
    assert!(consensus.learners().is_empty());

    let learner = learner();
    assert_eq!(
        learner.register_learners(LearnerSet::default()),
        Err(ConfigurationInstallError::NotInGroup { node: LEARNER_NODE })
    );
    assert!(learner.learners().learner(LEARNER_NODE).is_some());
}

#[test]
fn given_a_source_past_the_target_view_when_entering_should_enter_target_view_and_require_superblock_persist()
 {
    let mut group = voter(0, &[0, 1, 2]);
    group.set_view(8);
    group.log_view.set(8);
    group.mark_superblock_durable(8, 8);
    assert!(!group.needs_superblock_persist());

    group
        .enter_configuration(target_configuration(&[0, 1, 3]), 5)
        .expect("enter");

    assert_eq!(group.configuration_epoch(), 1);
    assert_eq!(group.view(), 5);
    assert_eq!(group.log_view(), 5);
    assert_eq!(group.status(), Status::Normal);
    assert!(!group.awaits_recovery_view());
    assert!(
        group.needs_superblock_persist(),
        "new epoch must persist before voting or acknowledging"
    );

    let state = group.vsr_state(0, 0);
    group.mark_superblock_durable(state.view, state.log_view);
    assert!(!group.needs_superblock_persist());
    assert_eq!(
        group.enter_configuration(target_configuration(&[0, 1, 3]), 5),
        Err(EntryError::Epoch {
            installed: 1,
            target: 1
        })
    );
}

#[test]
fn given_a_recovering_source_past_the_target_view_when_entering_should_keep_recovery_fence() {
    let mut group = voter(0, &[0, 1, 2]);
    group.set_view(8);
    group.require_recovery_view();

    group
        .enter_configuration(target_configuration(&[0, 1, 3]), 5)
        .expect("enter");

    assert_eq!(group.configuration_epoch(), 1);
    assert_eq!(group.view(), 5);
    assert_eq!(group.log_view(), 5);
    assert!(group.awaits_recovery_view());
    assert!(group.is_storage_recovering());
}

/// A voter keeps its role, so the learners it registers need not name it.
#[test]
fn given_a_static_voter_when_registering_learners_should_hold_them_beside_its_role() {
    let consensus = voter(1, &[0, 1, 2]);

    assert_eq!(
        consensus.register_learners(learners(&consensus.members())),
        Ok(())
    );

    assert_eq!(
        consensus.role_of(LEARNER_NODE),
        Some(GroupRole::Learner {
            incarnation: StorageIncarnation::from(103)
        })
    );
    assert_eq!(consensus.role_of(1), Some(GroupRole::Voter { member: 1 }));
    assert_eq!(consensus.installed_at(), 0, "the voters did not change");
}

#[test]
fn given_a_primary_with_learners_when_its_commit_advances_should_owe_them_each_commit_once() {
    let primary = voter(0, &[0, 1, 2]);
    primary.init();
    primary.commit_max.set(4);
    primary.commit_min.set(4);
    assert_eq!(primary.take_learner_commit(), None, "no learners");

    primary
        .register_learners(learners(&primary.members()))
        .expect("registers");
    let owed = primary
        .take_learner_commit()
        .expect("the learners lack commit 4");
    assert_eq!(
        (owed.group, owed.view, owed.commit, owed.replica),
        (METADATA_GROUP, 0, 4, 0)
    );
    assert_eq!(primary.take_learner_commit(), None, "commit 4 was sent");
    primary.commit_max.set(6);
    primary.commit_min.set(6);
    assert_eq!(
        primary.take_learner_commit().map(|entry| entry.commit),
        Some(6)
    );
    assert_eq!(primary.take_learner_commit(), None);

    primary
        .register_learners(learners(&primary.members()))
        .expect("registers again");
    assert_eq!(
        primary.take_learner_commit().map(|entry| entry.commit),
        Some(6),
        "a newly registered set learns the current commit"
    );

    let backup = voter(1, &[0, 1, 2]);
    backup.init();
    backup
        .register_learners(learners(&backup.members()))
        .expect("registers");
    backup.commit_max.set(4);
    backup.commit_min.set(4);
    assert_eq!(backup.take_learner_commit(), None, "only the primary sends");
}

/// Each install takes the next value of the process-wide counter, so a
/// router can tell work queued before an install from work queued after.
#[test]
fn given_two_installs_when_stamping_should_take_increasing_install_counts() {
    let before = configuration_installs();
    let first = learner();
    let second = learner();
    let after = configuration_installs();

    assert!(
        before < first.installed_at(),
        "{before} < {}",
        first.installed_at()
    );
    assert!(first.installed_at() < second.installed_at());
    assert!(
        second.installed_at() <= after,
        "{} <= {after}",
        second.installed_at()
    );
}

#[test]
fn given_each_install_error_when_displayed_should_name_the_node_and_the_conflict() {
    assert_eq!(
        ConfigurationInstallError::NotInGroup { node: 3 }.to_string(),
        "node 3 holds no role in the configuration"
    );
    assert_eq!(
        ConfigurationInstallError::LearnerIsVoter { node: 2 }.to_string(),
        "node 2 is a voter and cannot also be a learner"
    );
}

/// A configuration a transition installed, epoch above the static one, is
/// recorded in the superblock so a restart comes back with the same roles.
#[test]
fn given_a_transitioned_configuration_when_snapshotting_should_record_it() {
    let members = ReplicaSet::all(3);
    let configuration = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        members,
        &[11, 12, 13].map(StorageIncarnation::from),
    )
    .expect("a bound epoch-1 configuration");
    let consensus = VsrConsensus::learner(
        1,
        LEARNER_NODE,
        configuration,
        learners(&members),
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .expect("a learner of the group");

    assert_eq!(
        consensus
            .vsr_state(0, 0)
            .configuration
            .map(|recorded| recorded.configuration),
        Some(configuration)
    );
}

#[test]
fn given_a_target_install_durable_before_its_ack_when_the_node_restarts_should_resume_the_target_epoch_at_the_installed_view()
 {
    for (nodes, node) in DEPARTING_SLOT_MOVES {
        let target = target_configuration(&nodes);
        let entry_view = target_view_after(CUT_VIEW, &nodes, nodes[0]).expect("a target view");
        let record = durable_target_install(node, &target, entry_view);
        assert_eq!(
            record
                .configuration
                .as_ref()
                .map(|recorded| recorded.configuration),
            Some(target),
            "node {node} of {nodes:?}"
        );
        assert_eq!((record.view, record.log_view), (entry_view, entry_view));

        let (role, restored) = restart_from(node, &target, &record);

        assert_eq!(
            role,
            RestoredRole::Voter(target),
            "node {node} of {nodes:?}"
        );
        assert_eq!(restored.configuration(), target);
        assert_eq!(restored.configuration_epoch(), 1);
        assert_eq!(restored.node_id(), node);
        assert_eq!(Some(restored.replica()), target.members().member(node));
        assert_eq!(
            (restored.view(), restored.log_view()),
            (entry_view, entry_view),
            "node {node} of {nodes:?} resumes the installed view, not the cut view"
        );
        assert!(
            !restored.needs_superblock_persist(),
            "node {node} of {nodes:?} holds the target epoch durable"
        );
        assert_eq!(restored.status(), Status::Recovering);
    }
}

#[test]
fn given_a_node_restarted_in_the_target_epoch_when_the_entry_repeats_should_refuse_it_and_keep_its_view_and_votes()
 {
    for (nodes, node) in DEPARTING_SLOT_MOVES {
        let target = target_configuration(&nodes);
        let entry_view = target_view_after(CUT_VIEW, &nodes, nodes[0]).expect("a target view");
        let record = durable_target_install(node, &target, entry_view);
        let (_, restored) = restart_from(node, &target, &record);
        barred_from_election(&restored);
        let installed_at = restored.installed_at();

        for view in [CUT_VIEW, entry_view, entry_view + 3] {
            assert_eq!(
                restored.enter_configuration_in_place(target, view),
                Err(EntryError::Epoch {
                    installed: 1,
                    target: 1
                }),
                "node {node} of {nodes:?} at view {view}"
            );
        }
        assert_eq!(
            restored.enter_configuration_in_place(
                GroupConfiguration::derived(ReplicaSet::all(3)),
                entry_view + 1
            ),
            Err(EntryError::Epoch {
                installed: 1,
                target: 0
            }),
            "node {node} of {nodes:?} never returns to the source epoch"
        );
        assert_eq!(restored.installed_at(), installed_at, "no second install");
        assert_eq!(restored.configuration(), target);
        assert_eq!(
            (restored.view(), restored.log_view()),
            (entry_view, entry_view)
        );
        assert!(!restored.needs_superblock_persist());

        let peer = (0..3)
            .find(|member| Some(*member) != target.members().member(node))
            .expect("a peer member");
        for view in CUT_VIEW..entry_view {
            assert!(
                restored
                    .handle_start_view_change(
                        PlaneKind::Metadata,
                        make_start_view_change(view, peer).header()
                    )
                    .is_empty(),
                "node {node} of {nodes:?} votes in no view below {entry_view}, asked for {view}"
            );
        }
        let later = (entry_view + 1..=entry_view + 16)
            .find(|view| restored.primary_index(*view) != restored.replica())
            .expect("a later view this node does not lead");
        let answer = restored.handle_start_view_change(
            PlaneKind::Metadata,
            make_start_view_change(later, peer).header(),
        );
        assert!(
            matches!(
                answer.as_slice(),
                [VsrAction::SendDoViewChange {
                    view,
                    log_view: 0,
                    op: 0,
                    untrusted_log: true,
                    ..
                }] if *view == later
            ),
            "node {node} of {nodes:?} answers a later vote only with an empty one: {answer:?}"
        );
        assert_eq!(restored.view(), entry_view, "an empty vote moves no view");
    }
}

#[test]
fn given_a_learner_when_evicting_a_client_should_build_a_valid_frame() {
    let consensus = learner();
    let message = build_eviction_message(
        EvictionContext::from_consensus(&consensus),
        7,
        EvictionReason::NoSession,
    );
    let header = message.header();
    assert_eq!(
        (header.cluster, header.view, header.replica, header.client),
        (consensus.cluster(), consensus.view(), 0, 7)
    );
    assert_eq!(header.reason, EvictionReason::NoSession);
    assert!(header.validate().is_ok());
}

/// Node 2 is lost and the target replaces it with node 3, which never held it
/// as a voter and so never retires it.
#[test]
fn given_a_lost_voter_request_when_the_target_replaces_that_voter_should_bind() {
    const LOST: u8 = 2;
    let consensus = voter(1, &[0, 1, LOST]);
    consensus.set_incarnation(7);
    consensus.set_retirement_requests(1 << LOST);
    consensus.require_recovery_view();
    consensus
        .enter_configuration_in_place(target_configuration(&[0, 1, 3]), 2)
        .expect("enter");
    assert!(consensus.awaits_recovery_view());
    for member in [0, 2] {
        consensus.record_recovery_view(RecoveryReply {
            member,
            view: 2,
            trusted: true,
            history: CopyHistory::Recorded,
            unserved: false,
            retired: 0,
        });
    }
    assert!(
        !consensus.awaits_recovery_view(),
        "both voters of the target answered, still awaited: {:#b}",
        consensus.recovery_view_awaited()
    );
}
