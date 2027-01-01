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
use crate::catalog::{compiled_matrix, historical_identities};
use crate::matrix::{
    ClientProtocol, Interruption, MatrixError, MigrationStep, Qualification, Rollback,
    RouteRefusal, StepConditions,
};
use crate::release::{
    ActivationLevel, ProtocolRange, ReleaseIdentity, SnapshotFormats, StorageMarker, WireRevision,
};
use iggy_binary_protocol::version::pack_protocol_version;

#[test]
fn given_stopped_revision_15_when_assessing_revision_16_should_choose_a_coordinated_restart() {
    let matrix = compiled_matrix().expect("catalog");
    let request = request(
        wire_key(16),
        &[StepMode::Rolling, StepMode::CoordinatedRestart],
    );

    let assessment = assess(&matrix, &request, &observation(15), &exclusive()).expect("assess");

    let selected = assessment.selected.as_ref().expect("a route");
    assert_eq!(selected.steps.len(), 1);
    assert_eq!(selected.steps[0].mode, StepMode::CoordinatedRestart);
    assert_eq!(selected.steps[0].from, wire_key(15));
    assert!(assessment.blockers.is_empty(), "{}", assessment.explain());
    assert!(assessment.is_executable());
}

#[test]
fn given_a_claimed_rolling_step_between_wire_revisions_when_assessing_should_refuse_mixed_service()
{
    let historical = historical_identities().expect("catalog");
    let mut steps = compiled_matrix().expect("catalog").steps().to_vec();
    steps.push(step(wire_key(15), wire_key(16), StepMode::Rolling, true));
    let matrix = SupportMatrix::new(steps, historical).unwrap();
    let request = request(wire_key(16), &[StepMode::Rolling]);

    let assessment = assess(&matrix, &request, &observation(15), &exclusive()).expect("assess");

    assert!(assessment.selected.is_none());
    assert!(
        assessment
            .routes
            .refused
            .iter()
            .any(|refused| refused.reason
                == RouteRefusal::MixedServiceRefused {
                    refusal: crate::release::LinkRefusal::WireRevision
                })
    );
    assert_eq!(assessment.blockers[0].kind, BlockerKind::NoRoute);
}

#[test]
fn given_adjacent_qualified_steps_when_assessing_a_skip_should_offer_the_chain_and_refuse_the_skip()
{
    let matrix = illustrative_matrix(true);
    let request = request(illustrative_key(1), &[StepMode::CoordinatedRestart]);
    let request = AssessmentRequest {
        target: illustrative_key(3),
        ..request
    };
    let observation = DeploymentObservation {
        slots: slots(&illustrative_key(1)),
        ..observation(15)
    };

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    let selected = assessment.selected.as_ref().expect("the chain");
    let hops: Vec<(ReleaseKey, ReleaseKey)> = selected
        .steps
        .iter()
        .map(|step| (step.from.clone(), step.to.clone()))
        .collect();
    assert_eq!(
        hops,
        vec![
            (illustrative_key(1), illustrative_key(2)),
            (illustrative_key(2), illustrative_key(3))
        ]
    );
    assert!(assessment.routes.refused.iter().any(|refused| {
        refused.steps
            == vec![(
                illustrative_key(1),
                illustrative_key(3),
                StepMode::CoordinatedRestart,
            )]
            && refused.reason == RouteRefusal::UnqualifiedStep
    }));
}

#[test]
fn given_a_chain_through_an_unknown_build_when_assessing_should_refuse_the_missing_dependency() {
    let complete = illustrative_matrix(true);
    let identities: Vec<ReleaseIdentity> = [1, 3]
        .into_iter()
        .filter_map(|release| complete.identity(&illustrative_key(release)).cloned())
        .collect();
    let matrix = SupportMatrix::new(complete.steps().to_vec(), identities).unwrap();
    let request = AssessmentRequest {
        target: illustrative_key(3),
        ..request(illustrative_key(3), &[StepMode::CoordinatedRestart])
    };
    let observation = DeploymentObservation {
        slots: slots(&illustrative_key(1)),
        ..observation(15)
    };

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    assert!(assessment.selected.is_none());
    assert!(assessment.routes.refused.iter().any(|refused| {
        refused.steps
            == vec![(
                illustrative_key(1),
                illustrative_key(2),
                StepMode::CoordinatedRestart,
            )]
            && refused.reason == RouteRefusal::UnknownIdentity(illustrative_key(2))
    }));
}

#[test]
fn given_a_shorter_pause_with_a_weaker_way_back_when_assessing_should_let_the_operator_choose() {
    let mut steps = illustrative_matrix(true).steps().to_vec();
    for step in &mut steps {
        if step.mode == StepMode::OnlineTransfer {
            step.conditions.interruption = Interruption::FinalPause;
            step.conditions.rollback = Rollback::ForwardOnly;
        }
    }
    let identities: Vec<ReleaseIdentity> = (1..=3)
        .filter_map(|release| {
            illustrative_matrix(true)
                .identity(&illustrative_key(release))
                .cloned()
        })
        .collect();
    let matrix = SupportMatrix::new(steps, identities).unwrap();
    let both = AssessmentRequest {
        target: illustrative_key(2),
        ..request(
            illustrative_key(2),
            &[StepMode::CoordinatedRestart, StepMode::OnlineTransfer],
        )
    };
    let observation = DeploymentObservation {
        slots: slots(&illustrative_key(1)),
        ..observation(15)
    };

    let open = assess(&matrix, &both, &observation, &exclusive()).expect("assess");
    let narrowed = AssessmentRequest {
        target: illustrative_key(2),
        ..request(illustrative_key(2), &[StepMode::OnlineTransfer])
    };
    let chosen = assess(&matrix, &narrowed, &observation, &exclusive()).expect("assess");

    assert_eq!(open.routes.feasible.len(), 2);
    assert!(open.selected.is_none());
    assert_eq!(open.blockers[0].kind, BlockerKind::RouteChoiceRequired);
    assert_eq!(open.blockers[0].next_action, NextAction::NarrowModes);
    let selected = chosen.selected.as_ref().expect("the narrowed route");
    assert_eq!(selected.steps[0].mode, StepMode::OnlineTransfer);
}

#[test]
fn given_a_source_without_an_exporter_when_assessing_an_online_transfer_should_refuse_it() {
    let matrix = illustrative_matrix(false);
    let request = AssessmentRequest {
        target: illustrative_key(2),
        ..request(illustrative_key(2), &[StepMode::OnlineTransfer])
    };
    let observation = DeploymentObservation {
        slots: slots(&illustrative_key(1)),
        ..observation(15)
    };

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    assert!(assessment.selected.is_none());
    assert!(assessment.routes.refused.iter().any(|refused| {
        refused.steps
            == vec![(
                illustrative_key(1),
                illustrative_key(2),
                StepMode::OnlineTransfer,
            )]
            && refused.reason == RouteRefusal::TransferUnsupported
    }));
}

#[test]
fn given_an_eligible_pair_on_an_unsafe_deployment_when_assessing_should_block_with_owners() {
    let matrix = compiled_matrix().expect("catalog");
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut observation = observation(15);
    observation.recovery_point = None;
    observation.slots[1].health = SlotHealth::Unreachable;
    observation.pending_operations = vec!["maintenance of node 2".to_owned()];
    observation.volumes[0].available = 10;

    let assessment = assess(&matrix, &request, &observation, &shared()).expect("assess");

    assert!(assessment.selected.is_some());
    let kinds: BTreeSet<BlockerKind> = assessment
        .blockers
        .iter()
        .map(|blocker| blocker.kind)
        .collect();
    assert_eq!(
        kinds,
        BTreeSet::from([
            BlockerKind::UnhealthySlot,
            BlockerKind::PendingOperation,
            BlockerKind::NoRecoveryPoint,
            BlockerKind::NoExclusiveControl,
            BlockerKind::InsufficientCapacity,
        ])
    );
    assert!(!assessment.is_executable());
    assert!(assessment.explain().contains("next restore_health"));
}

#[test]
fn given_a_same_build_roll_when_groups_are_unsafe_should_name_each_group() {
    let matrix = compiled_matrix().expect("catalog");
    let candidate = crate::catalog::candidate_identity().expect("catalog").key;
    let request = request(candidate.clone(), &[StepMode::Rolling]);
    let mut observation = DeploymentObservation {
        slots: slots(&candidate),
        ..observation(15)
    };
    observation.slots[2].rack = Some(1);
    observation.committed_groups = BTreeMap::from([
        (GroupNamespace(METADATA_GROUP), revision(METADATA_GROUP)),
        (GroupNamespace(2), revision(2)),
        (GroupNamespace(3), revision(3)),
    ]);
    observation.groups = vec![
        group(METADATA_GROUP, &[0, 1, 2], &[0, 1, 2]),
        group(2, &[0, 1], &[0, 1]),
        group(3, &[0, 1, 2], &[0, 2]),
    ];

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    let named: Vec<(BlockerKind, String)> = assessment
        .blockers
        .iter()
        .map(|blocker| (blocker.kind, blocker.subject.clone()))
        .collect();
    assert_eq!(
        named,
        vec![
            (
                BlockerKind::GroupDegraded,
                "stream 0 topic 0 partition 3".to_owned()
            ),
            (
                BlockerKind::RackLoss,
                GroupNamespace(METADATA_GROUP).to_string()
            ),
            (
                BlockerKind::GroupTooSmall,
                "stream 0 topic 0 partition 2".to_owned()
            ),
        ]
    );
}

#[test]
fn given_shuffled_pages_and_new_health_samples_when_reassessing_should_keep_the_digest() {
    let matrix = compiled_matrix().expect("catalog");
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let original = assess(&matrix, &request, &observation(15), &exclusive()).expect("assess");
    let mut shuffled = observation(15);
    shuffled.slots.reverse();
    shuffled.groups.reverse();
    shuffled.slots[0].health = SlotHealth::Recovering;
    shuffled.groups[0].eligible.clear();
    shuffled.volumes[0].available += 1;

    let replayed = assess(&matrix, &request, &shuffled, &exclusive()).expect("assess");

    assert_eq!(replayed.digest, original.digest);
    assert!(original.verify_unchanged(&replayed).is_ok());
}

#[test]
fn given_configuration_drift_when_reassessing_should_refuse_the_earlier_plan() {
    let matrix = compiled_matrix().expect("catalog");
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let original = assess(&matrix, &request, &observation(15), &exclusive()).expect("assess");
    let mut drifted = observation(15);
    drifted.slots[2].configuration = Digest::of(b"another configuration");

    let replayed = assess(&matrix, &request, &drifted, &exclusive()).expect("assess");

    assert_eq!(
        original.verify_unchanged(&replayed),
        Err(AssessmentDrift {
            planned: original.digest,
            current: replayed.digest
        })
    );
}

#[test]
fn given_slots_on_different_builds_when_assessing_should_block_before_any_route() {
    let matrix = compiled_matrix().expect("catalog");
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut observation = observation(15);
    observation.slots[0].release = Some(wire_key(14));

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    assert_eq!(assessment.source, None);
    assert_eq!(assessment.blockers[0].kind, BlockerKind::MixedSource);
    assert_eq!(assessment.routes.feasible, Vec::<Route>::new());
}

#[test]
fn given_an_activated_deployment_when_assessing_a_step_from_an_unactivated_build_should_refuse_it()
{
    let matrix = compiled_matrix().expect("catalog");
    let mut request = request(wire_key(13), &[StepMode::CoordinatedRestart]);
    request.profile.activation_level = ActivationLevel(2);
    let observation = DeploymentObservation {
        activation_level: ActivationLevel(2),
        slots: slots(&wire_key(12)),
        ..observation(15)
    };

    let assessment = assess(&matrix, &request, &observation, &exclusive()).expect("assess");

    assert!(
        assessment
            .routes
            .refused
            .iter()
            .any(|refused| matches!(refused.reason, RouteRefusal::ActivationLevelTooHigh { .. }))
    );
}

fn request(target: ReleaseKey, modes: &[StepMode]) -> AssessmentRequest {
    AssessmentRequest {
        target,
        profile: DeploymentProfile {
            replica_auth: true,
            activation_level: ActivationLevel(1),
            installed_client_protocols: BTreeSet::from([ClientProtocol::Fixed(
                pack_protocol_version(0, 12, 5),
            )]),
            accepted_modes: modes.iter().copied().collect(),
        },
    }
}

fn observation(wire: u32) -> DeploymentObservation {
    DeploymentObservation {
        lifetime: ClusterLifetime(7),
        activation_level: ActivationLevel(1),
        pending_activation: None,
        replica_auth: true,
        slots: slots(&wire_key(wire)),
        committed_groups: BTreeMap::from([
            (GroupNamespace(METADATA_GROUP), revision(METADATA_GROUP)),
            (GroupNamespace(9), revision(9)),
        ]),
        groups: vec![
            group(METADATA_GROUP, &[0, 1, 2], &[0, 1, 2]),
            group(9, &[0, 1, 2], &[0, 1, 2]),
        ],
        pending_operations: Vec::new(),
        volumes: vec![VolumeCapacity {
            slots: BTreeSet::from([NodeSlot(0), NodeSlot(1), NodeSlot(2)]),
            filesystem: 7,
            volume: "/var/lib/iggy".to_owned(),
            available: 1_000,
            required: 400,
            reserve: 100,
        }],
        recovery_point: Some(RecoveryPoint {
            label: "before-upgrade".to_owned(),
            metadata: MetadataPosition(42),
            lifetime: ClusterLifetime(7),
            disks: slots(&wire_key(wire))
                .into_iter()
                .map(|slot| (slot.slot, slot.disk))
                .collect(),
        }),
    }
}

fn slots(release: &ReleaseKey) -> Vec<SlotObservation> {
    (0..3)
        .map(|slot| SlotObservation {
            slot: NodeSlot(slot),
            disk: DiskIncarnation(u128::from(slot) + 100),
            release: Some(release.clone()),
            executable: Digest::of(release.to_string().as_bytes()),
            configuration: Digest::of(b"configuration"),
            role: SlotRole::Voter,
            rack: Some(0),
            health: SlotHealth::Ready,
        })
        .collect()
}

fn revision(namespace: u64) -> GroupRevision {
    GroupRevision {
        created_revision: if namespace == METADATA_GROUP {
            0
        } else {
            namespace
        },
        configuration_epoch: 1,
    }
}

fn group(namespace: u64, voters: &[u8], eligible: &[u8]) -> GroupEvidence {
    GroupEvidence {
        namespace: GroupNamespace(namespace),
        revision: revision(namespace),
        voters: voters.iter().copied().map(NodeSlot).collect(),
        unobserved: BTreeSet::new(),
        eligible: eligible.iter().copied().map(NodeSlot).collect(),
        busy: None,
    }
}

fn exclusive() -> ControlProof {
    ControlProof {
        supervision: Supervision::ExclusiveLocal,
        restart_policies_disabled: true,
    }
}

fn shared() -> ControlProof {
    ControlProof {
        supervision: Supervision::External,
        restart_policies_disabled: false,
    }
}

fn wire_key(wire: u32) -> ReleaseKey {
    historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire == WireRevision(wire))
        .map(|identity| identity.key)
        .expect("a historical wire revision")
}

fn illustrative_key(release: u64) -> ReleaseKey {
    ReleaseKey {
        server: semver::Version::new(release, 0, 0),
        wire: WireRevision(u32::try_from(release).expect("small release") + 100),
    }
}

/// Releases 1, 2 and 3 with qualified adjacent steps and an unqualified skip.
fn illustrative_matrix(first_exports: bool) -> SupportMatrix {
    let identity = |release: u64, exporter: bool| ReleaseIdentity {
        key: illustrative_key(release),
        protocol: ProtocolRange {
            minimum: pack_protocol_version(0, 12, 3),
            maximum: pack_protocol_version(0, 12, 5),
        },
        storage_marker: StorageMarker("IGGY-METADATA-SEGMENTS-1".to_owned()),
        snapshots: SnapshotFormats {
            min_readable: 21,
            written: 25,
            activated: 26,
            migration: 0,
        },
        checkpoints: crate::catalog::CANDIDATE_CHECKPOINTS,
        compatible_releases: BTreeSet::new(),
        client_table_magic: "ICT6".to_owned(),
        state_manifest_magic: "ISM1".to_owned(),
        activation_level: ActivationLevel(2),
        exporter,
        importer: true,
    };
    SupportMatrix::new(
        vec![
            step(
                illustrative_key(1),
                illustrative_key(2),
                StepMode::CoordinatedRestart,
                true,
            ),
            step(
                illustrative_key(2),
                illustrative_key(3),
                StepMode::CoordinatedRestart,
                true,
            ),
            step(
                illustrative_key(1),
                illustrative_key(3),
                StepMode::CoordinatedRestart,
                false,
            ),
            step(
                illustrative_key(1),
                illustrative_key(2),
                StepMode::OnlineTransfer,
                true,
            ),
        ],
        [
            identity(1, first_exports),
            identity(2, true),
            identity(3, true),
        ],
    )
    .unwrap()
}

fn step(from: ReleaseKey, to: ReleaseKey, mode: StepMode, qualified: bool) -> MigrationStep {
    MigrationStep {
        from,
        to,
        mode,
        conditions: StepConditions {
            requires_replica_auth: false,
            max_source_level: ActivationLevel(2),
            interruption: Interruption::FullStop,
            rollback: Rollback::CoordinatedRestore,
        },
        qualification: if qualified {
            Qualification::Qualified {
                evidence: vec!["fixture".to_owned()],
            }
        } else {
            Qualification::Unqualified
        },
    }
}

#[test]
fn given_revision_17_when_upgrading_to_revision_23_should_require_tested_activation_and_complete_observations()
 {
    let matrix = compiled_matrix().unwrap();
    let mut request = request(wire_key(23), &[StepMode::CoordinatedRestart]);
    let mut observed = observation(17);
    let check = |selection: &AssessmentRequest, observation: &DeploymentObservation| {
        assess(&matrix, selection, observation, &exclusive())
            .unwrap()
            .is_executable()
    };
    assert!(check(&request, &observed));
    request.profile.activation_level = ActivationLevel(2);
    assert!(!check(&request, &observed));
    request.profile.activation_level = ActivationLevel(1);
    observed.groups[0].busy = Some("move".into());
    assert!(!check(&request, &observed));
    observed.groups[0].busy = None;
    observed.volumes.clear();
    assert!(!check(&request, &observed));
    let mut missing = observation(17);
    let _removed = missing.slots.remove(1);
    assert!(!check(&request, &missing));
}

#[test]
fn given_duplicate_evidence_when_assessing_should_reject_ambiguous_inputs() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut observed = observation(15);
    observed.slots.push(observed.slots[0].clone());
    assert!(matches!(
        assess(&matrix, &request, &observed, &exclusive()),
        Err(AssessmentError::DuplicateSlot(_))
    ));
    let _removed = observed.slots.pop();
    observed.groups.push(observed.groups[0].clone());
    assert!(matches!(
        assess(&matrix, &request, &observed, &exclusive()),
        Err(AssessmentError::DuplicateGroup(_))
    ));
}

#[test]
fn given_missing_or_degraded_evidence_when_planning_a_restart_should_identify_who_can_clear_it() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let blockers = |snapshot: &DeploymentObservation| {
        assess(&matrix, &request, snapshot, &exclusive())
            .unwrap()
            .blockers
    };
    let mut observation = observation(15);
    observation.groups[0].eligible = BTreeSet::from([NodeSlot(1)]);
    assert!(
        blockers(&observation)
            .iter()
            .any(|blocker| blocker.kind == BlockerKind::GroupDegraded)
    );
    observation.groups[0].eligible.clear();
    assert!(
        blockers(&observation)
            .iter()
            .any(|blocker| blocker.kind == BlockerKind::GroupDegraded)
    );
    let _omitted = observation.groups.remove(0);
    assert!(observation.volumes[0].slots.remove(&NodeSlot(2)));
    let _absent = observation.slots.remove(1);
    let evidence = blockers(&observation);
    for subject in [
        &GroupNamespace(METADATA_GROUP).to_string(),
        "volume for node 2",
        "stream 0 topic 0 partition 9 on node 1",
    ] {
        assert!(
            evidence
                .iter()
                .any(|item| item.kind == BlockerKind::IncompleteObservation
                    && item.owner == BlockerOwner::Operator
                    && item.next_action == NextAction::ObserveAgain
                    && item.subject == subject),
            "{evidence:?}"
        );
    }
}

#[test]
fn given_a_foreign_or_replaced_disk_when_assessing_a_backup_should_require_another_backup() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut observed = observation(15);
    let original = observed.lifetime;
    observed.lifetime = ClusterLifetime(8);
    let refused = |input: &DeploymentObservation| {
        assess(&matrix, &request, input, &exclusive())
            .unwrap()
            .blockers
            .iter()
            .any(|blocker| blocker.kind == BlockerKind::NoRecoveryPoint)
    };
    assert!(refused(&observed));
    observed.lifetime = original;
    assert!(!refused(&observed));
    observed.slots[2].disk = DiskIncarnation(55);
    assert!(refused(&observed));
}

#[test]
fn given_conflicting_identity_or_step_definitions_when_compiling_should_name_the_conflict() {
    let source = illustrative_key(1);
    let target = illustrative_key(2);
    let first = step(
        source.clone(),
        target.clone(),
        StepMode::CoordinatedRestart,
        true,
    );
    let other = step(source.clone(), target, StepMode::CoordinatedRestart, false);
    let build = illustrative_matrix(true).identity(&source).unwrap().clone();
    let mut conflicting = build.clone();
    conflicting.exporter = false;
    assert!(matches!(
        SupportMatrix::new(vec![], [build.clone(), conflicting]),
        Err(MatrixError::Identity(_))
    ));
    assert!(matches!(
        SupportMatrix::new(vec![first.clone(), other], [build.clone()]),
        Err(MatrixError::Step { .. })
    ));
    let matrix = SupportMatrix::new(vec![first.clone(), first], [build.clone(), build]).unwrap();
    assert_eq!(matrix.steps().len(), 1);
}

#[test]
fn given_a_seventh_hop_when_searching_should_only_report_a_limit_for_an_eligible_step() {
    let initial = illustrative_matrix(true)
        .identity(&illustrative_key(1))
        .unwrap()
        .clone();
    for qualified in [false, true] {
        let steps = (1..=7)
            .map(|from| {
                step(
                    illustrative_key(from),
                    illustrative_key(from + 1),
                    StepMode::CoordinatedRestart,
                    from != 7 || qualified,
                )
            })
            .collect();
        let identities = (1..=8).map(|id| ReleaseIdentity {
            key: illustrative_key(id),
            ..initial.clone()
        });
        let matrix = SupportMatrix::new(steps, identities).unwrap();
        let request = request(illustrative_key(8), &[StepMode::CoordinatedRestart]);
        let routes = matrix.routes(&illustrative_key(1), &request.target, &request.profile);
        assert_eq!(routes.feasible.len(), 0);
        assert_eq!(
            routes
                .refused
                .iter()
                .any(|entry| entry.reason == RouteRefusal::LimitReached),
            qualified
        );
    }
}

#[test]
fn given_omitted_or_mismatched_metadata_voters_when_assessing_should_require_new_evidence() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let incomplete = |snapshot: &DeploymentObservation| {
        let assessment = assess(&matrix, &request, snapshot, &exclusive()).unwrap();
        assert!(
            assessment
                .blockers
                .iter()
                .any(|blocker| blocker.kind == BlockerKind::IncompleteObservation
                    && blocker.next_action == NextAction::ObserveAgain),
            "{assessment:?}"
        );
    };
    let mut missing = observation(15);
    let _omitted = missing.groups.remove(0);
    missing
        .committed_groups
        .retain(|namespace, _| namespace.0 == 9);
    incomplete(&missing);
    let mut mismatch = observation(15);
    mismatch.slots[2].role = SlotRole::Learner;
    incomplete(&mismatch);
    let mut unbound = observation(15);
    unbound.slots[2].disk = DiskIncarnation(0);
    let _old = unbound
        .recovery_point
        .as_mut()
        .unwrap()
        .disks
        .insert(NodeSlot(2), DiskIncarnation(0));
    incomplete(&unbound);
    let mut unknown = observation(15);
    unknown.slots[0].health = SlotHealth::Unknown;
    incomplete(&unknown);
}

#[test]
fn given_an_online_transfer_when_no_copy_is_eligible_should_block_it() {
    let matrix = illustrative_matrix(true);
    let request = request(illustrative_key(2), &[StepMode::OnlineTransfer]);
    let mut input = DeploymentObservation {
        slots: slots(&illustrative_key(1)),
        ..observation(15)
    };
    input.groups[1].eligible.clear();
    let assessment = assess(&matrix, &request, &input, &exclusive()).unwrap();
    assert!(
        assessment
            .blockers
            .iter()
            .any(|blocker| blocker.kind == BlockerKind::GroupDegraded)
    );
}

#[test]
fn given_an_unordered_or_conflicting_matrix_when_loading_should_canonicalize_or_refuse_it() {
    let matrix = compiled_matrix().unwrap();
    let mut value = serde_json::to_value(&matrix).unwrap();
    value["steps"].as_array_mut().unwrap().reverse();
    let identities = value["identities"].as_array_mut().unwrap();
    identities.reverse();
    assert_eq!(
        serde_json::from_value::<SupportMatrix>(value.clone()).unwrap(),
        matrix
    );
    let mut duplicate = value["identities"][0].clone();
    duplicate["protocol"]["maximum"] = serde_json::json!(1);
    value["identities"].as_array_mut().unwrap().push(duplicate);
    assert!(serde_json::from_value::<SupportMatrix>(value).is_err());
}

#[test]
fn given_reused_partition_ids_when_reassessing_should_require_current_creation_revisions() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let assessment = |evidence: &DeploymentObservation| {
        assess(&matrix, &request, evidence, &exclusive()).unwrap()
    };
    let original = assessment(&snapshot);
    let _old = snapshot
        .committed_groups
        .insert(GroupNamespace(9), revision(42));
    assert!(!assessment(&snapshot).is_executable());
    snapshot.groups[1].revision.created_revision = 42;
    let current = assessment(&snapshot);
    assert!(current.is_executable());
    assert!(original.verify_unchanged(&current).is_err());
    snapshot.volumes.push(snapshot.volumes[0].clone());
    assert!(matches!(
        assess(&matrix, &request, &snapshot, &exclusive()),
        Err(AssessmentError::DuplicateVolume(_))
    ));
}

#[test]
fn given_no_slots_when_assessing_should_request_another_observation() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    snapshot.slots.clear();
    let result = assess(&matrix, &request, &snapshot, &exclusive()).unwrap();
    assert_eq!(result.blockers[0].kind, BlockerKind::IncompleteObservation);
    assert_eq!(result.blockers[0].next_action, NextAction::ObserveAgain);
    assert!(!result.explain().contains("different builds"));
}

#[test]
fn given_a_new_volume_or_binding_when_reassessing_should_require_another_plan() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let assessment = |evidence: &DeploymentObservation| {
        assess(&matrix, &request, evidence, &exclusive()).unwrap()
    };
    let mut backup = snapshot.volumes[0].clone();
    backup.filesystem = 8;
    backup.volume = "/backup".to_owned();
    snapshot.volumes.push(backup);
    let original = assessment(&snapshot);
    snapshot.volumes.reverse();
    snapshot.volumes[0].available += 1;
    original.verify_unchanged(&assessment(&snapshot)).unwrap();
    snapshot.volumes[0].volume = "/new".to_owned();
    let renamed = assessment(&snapshot);
    assert!(renamed.is_executable());
    assert!(original.verify_unchanged(&renamed).is_err());
    assert!(snapshot.volumes[0].slots.remove(&NodeSlot(2)));
    let rebound = assessment(&snapshot);
    assert!(rebound.is_executable());
    assert!(renamed.verify_unchanged(&rebound).is_err());
}

#[test]
fn given_a_partition_voting_learner_when_assessing_should_refuse_the_report() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    snapshot.slots[2].role = SlotRole::Learner;
    assert!(snapshot.groups[0].voters.remove(&NodeSlot(2)));
    assert!(snapshot.groups[0].eligible.remove(&NodeSlot(2)));
    assert!(
        !assess(&matrix, &request, &snapshot, &exclusive())
            .unwrap()
            .is_executable()
    );
}

#[test]
fn given_an_out_of_range_slot_when_assessing_should_refuse_even_consistent_bindings() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let slot = NodeSlot(iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS);
    let mut extra = snapshot.slots[2].clone();
    extra.slot = slot;
    extra.disk = DiskIncarnation(200);
    extra.role = SlotRole::Learner;
    let _old = snapshot
        .recovery_point
        .as_mut()
        .unwrap()
        .disks
        .insert(slot, extra.disk);
    assert!(snapshot.volumes[0].slots.insert(slot));
    snapshot.slots.push(extra);
    assert!(
        !assess(&matrix, &request, &snapshot, &exclusive())
            .unwrap()
            .is_executable()
    );
}

#[test]
fn given_a_qualified_step_without_evidence_when_loading_should_refuse_it() {
    let mut value = serde_json::to_value(compiled_matrix().unwrap()).unwrap();
    value["steps"][0]["qualification"] = serde_json::json!({"qualified": {"evidence": []}});
    assert!(serde_json::from_value::<SupportMatrix>(value).is_err());
}

#[test]
fn given_epoch_aware_clients_when_assessing_revision_17_should_accept_the_login_flag() {
    let matrix = compiled_matrix().unwrap();
    let mut request = request(wire_key(17), &[StepMode::CoordinatedRestart]);
    let protocol = pack_protocol_version(0, 12, 5);
    let registration = protocol | iggy_binary_protocol::ROUTES_BY_EPOCH;
    for client in [
        ClientProtocol::Fixed(registration),
        ClientProtocol::Negotiated {
            registration,
            minimum: protocol,
            maximum: protocol,
        },
    ] {
        request.profile.installed_client_protocols = BTreeSet::from([client]);
        let result = assess(&matrix, &request, &observation(16), &exclusive()).unwrap();
        assert!(result.is_executable(), "{}", result.explain());
    }
}

#[test]
fn given_a_new_configuration_epoch_when_assessing_should_refuse_stale_evidence_and_change_the_digest()
 {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let assessment = |evidence: &DeploymentObservation| {
        assess(&matrix, &request, evidence, &exclusive()).unwrap()
    };
    let original = assessment(&snapshot);
    let partition = GroupNamespace(9);
    snapshot
        .committed_groups
        .get_mut(&partition)
        .unwrap()
        .configuration_epoch += 1;
    let stale = assessment(&snapshot);
    assert!(!stale.is_executable());
    assert!(original.verify_unchanged(&stale).is_err());
    snapshot.groups[1].revision.configuration_epoch += 1;
    let current = assessment(&snapshot);
    assert!(current.is_executable());
    assert!(stale.verify_unchanged(&current).is_err());
    snapshot
        .committed_groups
        .get_mut(&partition)
        .unwrap()
        .created_revision = 0;
    snapshot.groups[1].revision.created_revision = 0;
    assert!(!assessment(&snapshot).is_executable());
}

#[test]
fn given_negotiating_clients_when_assessing_revision_12_should_match_login_and_shared_protocols() {
    let matrix = compiled_matrix().unwrap();
    let mut request = request(wire_key(12), &[StepMode::CoordinatedRestart]);
    let source = observation(10);
    let check = |selection: &AssessmentRequest| {
        assess(&matrix, selection, &source, &exclusive())
            .unwrap()
            .is_executable()
    };
    assert!(!check(&request));
    let minimum = pack_protocol_version(0, 12, 3);
    let maximum = pack_protocol_version(0, 12, 5);
    for (registration, expected) in [(minimum, true), (maximum, false)] {
        request.profile.installed_client_protocols = BTreeSet::from([ClientProtocol::Negotiated {
            registration,
            minimum,
            maximum,
        }]);
        assert_eq!(check(&request), expected);
    }
}

#[test]
fn given_an_unknown_source_when_searching_should_name_the_missing_identity() {
    let source = illustrative_key(1);
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(17), &[StepMode::CoordinatedRestart]);
    let search = matrix.routes(&source, &request.target, &request.profile);
    assert_eq!(
        search.refused[0].reason,
        RouteRefusal::UnknownIdentity(source)
    );
}

#[test]
fn given_published_wire_17_sources_when_assessing_should_offer_a_tested_restart() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(23), &[StepMode::CoordinatedRestart]);
    for release in ["0.10.1-edge.9", "0.10.1-edge.10"] {
        let snapshot = DeploymentObservation {
            slots: slots(&ReleaseKey::parse(release, 17).unwrap()),
            ..observation(17)
        };
        let assessment = assess(&matrix, &request, &snapshot, &exclusive()).unwrap();
        assert!(assessment.is_executable(), "{}", assessment.explain());
        let route = assessment.selected.unwrap();
        assert_eq!(route.steps.len(), 1);
        assert_eq!(
            route.steps[0].qualification,
            Qualification::Qualified {
                evidence: vec![crate::catalog::STOPPED_VOTERS_EVIDENCE.to_owned()]
            }
        );
    }
}

#[test]
fn given_a_qualified_reverse_restart_when_assessing_should_refuse_the_wire_downgrade() {
    let matrix = SupportMatrix::new(
        vec![step(
            wire_key(17),
            wire_key(16),
            StepMode::CoordinatedRestart,
            true,
        )],
        historical_identities().unwrap(),
    )
    .unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let assessment = assess(&matrix, &request, &observation(17), &exclusive()).unwrap();
    assert!(!assessment.is_executable());
}

#[test]
fn given_an_unsupported_epoch_client_when_refused_should_show_only_the_login_version() {
    let matrix = compiled_matrix().unwrap();
    let mut request = request(wire_key(17), &[StepMode::CoordinatedRestart]);
    let protocol = pack_protocol_version(0, 12, 6);
    let registration = protocol | iggy_binary_protocol::ROUTES_BY_EPOCH;
    for client in [
        ClientProtocol::Fixed(registration),
        ClientProtocol::Negotiated {
            registration,
            minimum: protocol,
            maximum: protocol,
        },
    ] {
        request.profile.installed_client_protocols = BTreeSet::from([client]);
        let result = assess(&matrix, &request, &observation(16), &exclusive()).unwrap();
        assert!(result.explain().contains("protocol 0.12.6,"));
    }
}

#[test]
fn given_a_cloned_disk_when_the_backup_also_matches_should_refuse_the_second_slot() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let duplicate = snapshot.slots[0].disk;
    snapshot.slots[1].disk = duplicate;
    let _previous = snapshot
        .recovery_point
        .as_mut()
        .unwrap()
        .disks
        .insert(NodeSlot(1), duplicate);
    assert!(
        !assess(&matrix, &request, &snapshot, &exclusive())
            .unwrap()
            .is_executable()
    );
}

#[test]
fn given_an_aliased_volume_when_assessing_should_refuse_duplicate_capacity() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    let mut alias = snapshot.volumes[0].clone();
    alias.volume = "/alias".into();
    snapshot.volumes.push(alias);
    assert!(matches!(
        assess(&matrix, &request, &snapshot, &exclusive()),
        Err(AssessmentError::DuplicateVolume(_))
    ));
}

#[test]
fn given_multiple_unhealthy_copies_when_explaining_should_fold_slot_outages_only() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    snapshot.slots[0].health = SlotHealth::Unreachable;
    for group in &mut snapshot.groups {
        assert!(group.eligible.remove(&NodeSlot(0)));
    }
    assert!(snapshot.groups[1].eligible.remove(&NodeSlot(1)));
    let assessment = assess(&matrix, &request, &snapshot, &exclusive()).unwrap();
    assert_eq!(assessment.blockers.len(), 2);
    assert!(
        assessment
            .explain()
            .contains("group_degraded on stream 0 topic 0 partition 9, owner operator")
    );
    assert_eq!(
        assessment
            .explain()
            .matches("unhealthy_slot on node 0")
            .count(),
        1
    );
    assert_eq!(GroupNamespace(METADATA_GROUP).to_string(), "metadata group");
    assert_eq!(
        GroupNamespace(12_886_999_041).to_string(),
        "stream 3 topic 2 partition 1"
    );
}

#[test]
fn given_activation_or_auth_drift_when_reassessing_should_block_and_change_the_digest() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(23), &[StepMode::CoordinatedRestart]);
    for wire in [14, 17] {
        let baseline = observation(wire);
        let evaluate = |snapshot: &DeploymentObservation| {
            assess(&matrix, &request, snapshot, &exclusive()).unwrap()
        };
        let initial = evaluate(&baseline);
        assert!(initial.is_executable(), "{}", initial.explain());
        for changed in [
            DeploymentObservation {
                pending_activation: Some(ActivationLevel(2)),
                ..baseline.clone()
            },
            DeploymentObservation {
                activation_level: ActivationLevel(2),
                ..baseline.clone()
            },
            DeploymentObservation {
                replica_auth: false,
                ..baseline
            },
        ] {
            let reassessed = evaluate(&changed);
            assert!(!reassessed.is_executable());
            assert!(initial.verify_unchanged(&reassessed).is_err());
        }
    }
}

#[test]
fn given_an_unobserved_copy_on_a_ready_slot_when_assessing_should_request_another_observation() {
    let matrix = compiled_matrix().unwrap();
    let request = request(wire_key(16), &[StepMode::CoordinatedRestart]);
    let mut snapshot = observation(15);
    assert!(snapshot.groups[1].eligible.remove(&NodeSlot(1)));
    assert!(snapshot.groups[1].unobserved.insert(NodeSlot(1)));
    let assessment = assess(&matrix, &request, &snapshot, &exclusive()).unwrap();
    assert_eq!(assessment.blockers.len(), 1);
    assert_eq!(
        assessment.blockers[0].kind,
        BlockerKind::IncompleteObservation
    );
    assert_eq!(assessment.blockers[0].next_action, NextAction::ObserveAgain);
}

#[test]
fn given_an_unreadable_partition_checkpoint_when_planning_a_restart_should_refuse_it() {
    let source = wire_key(15);
    let target = wire_key(16);
    let mut identities = historical_identities().unwrap();
    let destination = identities
        .iter_mut()
        .find(|identity| identity.key == target)
        .unwrap();
    destination.checkpoints.min_readable = 10;
    let matrix = SupportMatrix::new(
        vec![step(
            source.clone(),
            target.clone(),
            StepMode::CoordinatedRestart,
            true,
        )],
        identities,
    )
    .unwrap();
    let request = request(target, &[StepMode::CoordinatedRestart]);
    let search = matrix.routes(&source, &request.target, &request.profile);
    assert_eq!(search.feasible, Vec::<Route>::new());
    assert_eq!(
        search.refused[0].reason,
        RouteRefusal::PersistedFormatChanged
    );
}

#[test]
fn given_a_source_that_writes_link_generations_when_the_target_cannot_read_them_should_refuse_a_restart()
 {
    let source = wire_key(15);
    let target = wire_key(16);
    let mut identities = historical_identities().unwrap();
    let origin = identities
        .iter_mut()
        .find(|identity| identity.key == source)
        .unwrap();
    origin.checkpoints.linked = 18;
    let matrix = SupportMatrix::new(
        vec![step(
            source.clone(),
            target.clone(),
            StepMode::CoordinatedRestart,
            true,
        )],
        identities,
    )
    .unwrap();
    let request = request(target, &[StepMode::CoordinatedRestart]);
    let search = matrix.routes(&source, &request.target, &request.profile);
    assert_eq!(search.feasible, Vec::<Route>::new());
    assert_eq!(
        search.refused[0].reason,
        RouteRefusal::PersistedFormatChanged
    );
}

#[test]
fn given_wire_18_and_a_new_client_protocol_when_planning_should_require_coordinated_restart() {
    let source = ReleaseKey::parse("0.10.1-edge.11", 18).unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.12", 18).unwrap();
    let matrix = compiled_matrix().unwrap();
    let from = matrix.identity(&source).unwrap();
    let to = matrix.identity(&target).unwrap();
    assert_eq!(
        from.link(to),
        crate::release::LinkVerdict::Incompatible(crate::release::LinkRefusal::ClientProtocol)
    );
    let rolling = request(target.clone(), &[StepMode::Rolling]);
    assert_eq!(
        matrix
            .routes(&source, &target, &rolling.profile)
            .feasible
            .len(),
        0
    );
    let both = request(
        target.clone(),
        &[StepMode::Rolling, StepMode::CoordinatedRestart],
    );
    let observation = DeploymentObservation {
        slots: slots(&source),
        ..observation(17)
    };
    let assessment = assess(&matrix, &both, &observation, &exclusive()).unwrap();
    assert!(assessment.is_executable(), "{}", assessment.explain());
    let selected = assessment.selected.unwrap();
    assert_eq!(selected.steps.len(), 1);
    let step = &selected.steps[0];
    assert_eq!(step.mode, StepMode::CoordinatedRestart);
    assert!(
        matches!(&step.qualification, Qualification::Qualified{evidence} if evidence.iter().any(|test| test == crate::catalog::PROTOCOL_RESTART_EVIDENCE))
    );
}

#[test]
fn given_historical_builds_when_qualifying_stopped_restarts_should_require_exact_directed_evidence()
{
    assert_direct_restarts(
        &ReleaseKey::parse("0.10.1-edge.16", 23).unwrap(),
        "edge_16_wire_23",
        &[4, 11, 12, 13, 14, 15],
        Some(crate::catalog::STOPPED_CHAIN_EVIDENCE),
    );
}

#[test]
fn given_published_builds_when_qualifying_wire_35_restarts_should_require_exact_directed_evidence()
{
    assert_direct_restarts(
        &ReleaseKey::parse("0.10.1-edge.20", 35).unwrap(),
        "edge_20_wire_35",
        &[4, 11, 12, 13, 14, 15, 16],
        None,
    );
}

fn assert_direct_restarts(
    target: &ReleaseKey,
    target_name: &str,
    edges: &[u32],
    chain: Option<&str>,
) {
    let matrix = compiled_matrix().unwrap();
    for &edge in edges {
        let wire = match edge {
            4 => 17,
            11 | 12 => 18,
            13 => 19,
            14 => 20,
            15 => 21,
            16 => 22,
            _ => unreachable!(),
        };
        let source = ReleaseKey::parse(&format!("0.10.1-edge.{edge}"), wire).unwrap();
        let direct = matrix
            .steps()
            .iter()
            .find(|step| step.from == source && step.to == *target)
            .unwrap();
        assert_eq!(direct.mode, StepMode::CoordinatedRestart);
        assert_eq!(direct.conditions.max_source_level, ActivationLevel(1));
        let Qualification::Qualified { evidence } = &direct.qualification else {
            panic!("missing evidence for {source}");
        };
        let expected = format!(
            "cluster::partition_move_storage::given_edge_{edge}_wire_{wire}_when_restarting_on_{target_name}_should_reopen_all_three_disks"
        );
        let mut expected_evidence = Vec::new();
        if edge == 4
            && let Some(chain) = chain
        {
            expected_evidence.push(chain.to_owned());
        }
        expected_evidence.push(expected);
        assert_eq!(evidence, &expected_evidence, "{source}");
        let mut profile = request(target.clone(), &[StepMode::CoordinatedRestart]).profile;
        assert!(
            matrix
                .routes(&source, target, &profile)
                .feasible
                .iter()
                .any(|route| route.steps.len() == 1)
        );
        assert_eq!(matrix.routes(target, &source, &profile).feasible.len(), 0);
        profile.activation_level = ActivationLevel(2);
        assert_eq!(matrix.routes(&source, target, &profile).feasible.len(), 0);
        let rolling = request(target.clone(), &[StepMode::Rolling]);
        assert_eq!(
            matrix
                .routes(&source, target, &rolling.profile)
                .feasible
                .len(),
            0
        );
    }
    let earlier = wire_key(14);
    let stopped = request(target.clone(), &[StepMode::CoordinatedRestart]);
    let routes = matrix.routes(&earlier, target, &stopped.profile);
    assert!(routes.feasible.iter().any(|route| route.steps.len() == 4));
    assert!(routes.feasible.iter().all(|route| route.steps.len() > 1));
}

#[test]
fn given_wire_32_when_assessing_cross_revision_upgrades_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.17", 32).unwrap();
    assert!(matrix.identity(&target).is_some());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.9", 17),
            ("0.10.1-edge.16", 22),
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
        ],
    );
    assert!(matrix.steps().iter().all(|step| {
        step.to != target || step.from == target || step.qualification == Qualification::Unqualified
    }));
}

#[test]
fn given_wire_33_when_assessing_development_sources_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.18", 33).unwrap();
    assert!(matrix.identity(&target).is_some());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.9", 17),
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
            ("0.10.1-edge.17", 32),
        ],
    );
}

#[test]
fn given_wire_34_when_assessing_development_sources_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.19", 34).unwrap();
    assert!(matrix.identity(&target).is_some());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.9", 17),
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
            ("0.10.1-edge.17", 32),
            ("0.10.1-edge.18", 33),
        ],
    );
}

#[test]
fn given_wire_35_when_assessing_development_sources_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.20", 35).unwrap();
    assert!(matrix.identity(&target).is_some());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
            ("0.10.1-edge.17", 32),
            ("0.10.1-edge.18", 33),
            ("0.10.1-edge.19", 34),
        ],
    );
    // Published builds up to edge.16 on wire 22 restart to edge.20 wire 35 on
    // evidence of the catalog.
    assert!(matrix.steps().iter().all(|step| {
        step.to != target
            || step.from == target
            || step.qualification == Qualification::Unqualified
            || step.from.wire <= WireRevision(22)
    }));
}

#[test]
fn given_wire_36_when_assessing_development_sources_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.20", 36).unwrap();
    assert!(matrix.identity(&target).is_some());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.16", 22),
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
            ("0.10.1-edge.17", 32),
            ("0.10.1-edge.18", 33),
            ("0.10.1-edge.19", 34),
            ("0.10.1-edge.20", 35),
        ],
    );
    assert!(matrix.steps().iter().all(|step| {
        step.to != target || step.from == target || step.qualification == Qualification::Unqualified
    }));
}

#[test]
fn given_wire_37_when_assessing_development_sources_should_require_a_manual_restart() {
    let matrix = compiled_matrix().unwrap();
    let target = crate::catalog::candidate_identity().unwrap().key;
    assert_eq!(target, ReleaseKey::parse("0.10.1-edge.20", 37).unwrap());
    assert_manual_restarts(
        &matrix,
        &target,
        &[
            ("0.10.1-edge.16", 22),
            ("0.10.1-edge.16", 23),
            ("0.10.1-edge.16", 24),
            ("0.10.1-edge.16", 25),
            ("0.10.1-edge.16", 26),
            ("0.10.1-edge.16", 27),
            ("0.10.1-edge.16", 28),
            ("0.10.1-edge.16", 29),
            ("0.10.1-edge.17", 27),
            ("0.10.1-edge.17", 28),
            ("0.10.1-edge.17", 30),
            ("0.10.1-edge.17", 31),
            ("0.10.1-edge.17", 32),
            ("0.10.1-edge.18", 33),
            ("0.10.1-edge.19", 34),
            ("0.10.1-edge.20", 35),
            ("0.10.1-edge.20", 36),
        ],
    );
    assert!(matrix.steps().iter().all(|step| {
        step.to != target || step.from == target || step.qualification == Qualification::Unqualified
    }));
}

/// Every source in `sources` finds no route to `target` at activation level 1.
fn assert_manual_restarts(matrix: &SupportMatrix, target: &ReleaseKey, sources: &[(&str, u32)]) {
    let request = request(
        target.clone(),
        &[
            StepMode::Rolling,
            StepMode::CoordinatedRestart,
            StepMode::OnlineTransfer,
        ],
    );
    for &(release, wire) in sources {
        let source = ReleaseKey::parse(release, wire).unwrap();
        // The catalog omits edge.16/28: two transfer formats share that key.
        let is_ambiguous = release == "0.10.1-edge.16" && wire == 28;
        assert_eq!(
            matrix.identity(&source).is_some(),
            !is_ambiguous,
            "{source}"
        );
        let snapshot = DeploymentObservation {
            slots: slots(&source),
            ..observation(17)
        };
        let assessment = assess(matrix, &request, &snapshot, &exclusive()).unwrap();
        assert!(!assessment.is_executable(), "{}", assessment.explain());
        assert!(
            assessment.routes.feasible.is_empty(),
            "{}",
            assessment.explain()
        );
    }
}

#[test]
fn given_wire_28_when_upgrading_should_only_offer_a_restart_from_published_edge_16() {
    let matrix = compiled_matrix().unwrap();
    let source = ReleaseKey::parse("0.10.1-edge.16", 22).unwrap();
    let target = ReleaseKey::parse("0.10.1-edge.17", 28).unwrap();
    let edge_16_wire_27 = ReleaseKey::parse("0.10.1-edge.16", 27).unwrap();
    let edge_17_wire_27 = ReleaseKey::parse("0.10.1-edge.17", 27).unwrap();
    assert_eq!(
        matrix
            .identity(&edge_16_wire_27)
            .unwrap()
            .link(matrix.identity(&edge_17_wire_27).unwrap()),
        crate::release::LinkVerdict::Incompatible(crate::release::LinkRefusal::EdgeBuild)
    );
    let mut upgrades = matrix
        .steps()
        .iter()
        .filter(|step| step.to == target && step.from != target);
    let step = upgrades.next().expect("edge.16 to edge.17");
    assert_eq!(step.from, source);
    assert_eq!(step.mode, StepMode::CoordinatedRestart);
    assert_eq!(step.conditions.max_source_level, ActivationLevel(1));
    let Qualification::Qualified { evidence } = &step.qualification else {
        panic!("missing evidence for {source}");
    };
    assert_eq!(
        evidence,
        &[
            "cluster::partition_move_storage::given_edge_16_wire_22_when_restarting_on_edge_17_wire_28_should_reopen_all_three_disks"
        ]
    );
    assert!(upgrades.next().is_none());
    let mut profile = request(target.clone(), &[StepMode::CoordinatedRestart]).profile;
    assert_eq!(matrix.routes(&source, &target, &profile).feasible.len(), 1);
    assert_eq!(matrix.routes(&target, &source, &profile).feasible, []);
    let wire_27 = ReleaseKey::parse("0.10.1-edge.17", 27).unwrap();
    assert_eq!(matrix.routes(&wire_27, &target, &profile).feasible, []);
    profile.activation_level = ActivationLevel(2);
    assert_eq!(matrix.routes(&source, &target, &profile).feasible, []);
}
