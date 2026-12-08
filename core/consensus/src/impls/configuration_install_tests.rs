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

const LEARNER_NODE: u8 = 3;

fn voter(self_node: u8, nodes: &[u8]) -> VsrConsensus<NoopBus, LocalPipeline> {
    VsrConsensus::with_members(
        1,
        self_node,
        ReplicaSet::new(nodes).expect("members"),
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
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
fn barred_from_election(consensus: &VsrConsensus<NoopBus, LocalPipeline>) {
    consensus.set_recovered_log_complete(false);
    consensus.set_recovery_election_allowed(false);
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

/// A voter keeps its role, so the learners it registers need not name it.
#[test]
fn given_a_static_voter_when_registering_learners_should_hold_them_beside_its_role() {
    let consensus = voter(1, &[0, 1, 2]);

    assert_eq!(
        consensus.register_learners(learners(consensus.members())),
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
