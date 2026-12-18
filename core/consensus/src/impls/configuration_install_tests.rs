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
    ConfigurationEpoch, GroupConfiguration, GroupRole, Learner, LearnerSet, LocalPipeline,
};
use iggy_common::StorageIncarnation;

use server_common::sharding::METADATA_GROUP;
use std::rc::Rc;

const LEARNER_NODE: u8 = 3;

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
