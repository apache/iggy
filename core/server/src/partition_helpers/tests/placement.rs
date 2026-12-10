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

#[test]
fn given_a_static_group_without_a_move_when_resolving_should_keep_the_derived_voters() {
    let placement = GroupPlacement::from(ReplicaSet::all(REPLICAS));

    assert_eq!(
        resolve(&placement, 1, StorageIncarnation::default()),
        Ok(ResolvedGroup::voter(&placement.committed, None))
    );
    assert_eq!(
        resolve(&placement, 3, StorageIncarnation::default()),
        Err(ConfigurationMismatch::LocalNodeMissing { node: 3 })
    );
}

#[test]
fn given_a_staging_move_when_resolving_should_keep_sources_voting_and_stage_the_incoming_node() {
    let placement = moving(false, None);

    assert_eq!(
        resolve(&placement, 0, incarnation(0)),
        Ok(ResolvedGroup::voter(&placement.committed, None))
    );
    assert!(placement.stages(3));
    assert!(!placement.stages(0));
    let learner = resolve(&placement, 3, incarnation(3)).expect("learner");
    assert_eq!(learner.configuration, placement.committed);
    assert_eq!(learner.view_floor, None);
    assert_eq!(
        learner.learners.as_ref().map(LearnerSet::learners),
        Some(
            &[consensus::Learner {
                node: 3,
                incarnation: incarnation(3),
            }][..]
        )
    );
    assert!(
        resolve(&placement, 3, incarnation(9)).is_err(),
        "an incoming node on another disk is refused"
    );
}

#[test]
fn given_a_committed_cut_when_resolving_should_start_target_members_at_the_target_view() {
    let placement = moving(true, Some(TARGET_VIEW));
    let target = placement.transition.expect("transition").0.target;

    for node in [0, 3] {
        assert_eq!(
            resolve(&placement, node, incarnation(node)),
            Ok(ResolvedGroup::voter(&target, Some(TARGET_VIEW)))
        );
    }
    assert_eq!(
        resolve(&placement, 2, incarnation(2)),
        Ok(ResolvedGroup::voter(&placement.committed, None)),
        "a source-only copy keeps the sealed source until its release"
    );
}

const TARGET_VIEW: u32 = 7;

fn moving(cut_committed: bool, target_view: Option<u32>) -> GroupPlacement {
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[0, 1, 3]).expect("target"),
        &[incarnation(0), incarnation(1), incarnation(3)],
    )
    .expect("target configuration");
    GroupPlacement {
        committed: GroupConfiguration::derived(ReplicaSet::all(REPLICAS)),
        committed_view: None,
        transition: Some((
            AuthorizedTransition {
                target,
                cut_committed,
            },
            target_view,
        )),
    }
}

fn resolve(
    placement: &GroupPlacement,
    node: u8,
    storage: StorageIncarnation,
) -> Result<ResolvedGroup, ConfigurationMismatch> {
    placement.resolve(IggyNamespace::new(1, 1, 0), 5, node, storage, None)
}

fn incarnation(node: u8) -> StorageIncarnation {
    StorageIncarnation::from(u128::from(node) + 100)
}
