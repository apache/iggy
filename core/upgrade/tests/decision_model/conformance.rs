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

//! Cross-check the decision phase against the supervisor. The simulator's
//! transfer schedules separately submit both decisions through metadata.

use super::spec::Guard;
use super::{
    Action, Decision, Explorer, Model, PREPARED, Spec, Stop, World, decision_with_one_signature,
    scripted,
};
use iggy::prelude::{ClusterMigrationDecision, MigrationAttestation};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use std::time::Duration;
use upgrade::cluster_control::RequestKey;
use upgrade::ids::{Digest, PlanGeneration};
use upgrade::journal::StepNumber;
use upgrade::migrate::{
    MigrationEffect as Effect, MigrationIntent, MigrationOutcome as Outcome, MigrationStepState,
};

#[test]
fn given_a_decision_trace_when_replaying_should_agree_on_grant_final_and_signer_rules() {
    for decision in [Decision::Grant, Decision::Abort] {
        let spec = Spec::reference("supervisor admission");
        let prefix = decision_with_one_signature(decision);
        let root = scripted(&spec, &prefix);
        let mut history = before_attestation(decision);
        let model = Model { spec: &spec };
        let duplicate = Action::CollectSignature { voter: 0, decision };
        let mut rebooted = root;
        rebooted.metadata.voters[0].boot += 1;
        assert!(model.apply(&rebooted, duplicate, &mut false).is_none());
        let disabled = spec.disabling(Guard::DistinctSigners);
        let mutant = Model { spec: &disabled };
        let signed = mutant
            .apply(&rebooted, duplicate, &mut false)
            .expect("a disabled signer check admits another boot");
        let archive = Action::Archive { decision };
        assert!(mutant.apply(&signed, archive, &mut false).is_some());
        assert!(model.apply(&signed, archive, &mut false).is_none());
        assert!(proof(0).validate_certificate(&history).is_err());
        if decision == Decision::Grant {
            let mut abort = prefix;
            abort.push(Action::DeliverCompetingDecision {
                decision: Decision::Abort,
            });
            let applied = scripted(&spec, &abort);
            let reversible = spec.disabling(Guard::GrantFinal);
            assert!(
                Model { spec: &reversible }
                    .apply(&applied, Action::LateAbort, &mut false)
                    .is_some()
            );
            assert!(
                model
                    .apply(&applied, Action::LateAbort, &mut false)
                    .is_none()
            );
            assert!(Effect::Abort.admit(&history).is_err());
        }
        let report = Explorer::from_root(&spec, &root, Stop::Never).run();
        println!("{}", report.render());
        let trace = report.finish_trace.expect("finishing trace");
        replay(&model, root, &trace, &mut history);
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only supervisor transitions are projected from the full fault and replication trace"
)]
fn replay(
    model: &Model<'_>,
    mut world: World,
    trace: &[Action],
    history: &mut Vec<MigrationStepState>,
) {
    for &action in trace {
        world = model
            .apply(&world, action, &mut false)
            .expect("enabled action");
        match action {
            Action::Archive { .. } => {
                let certificate = proof(1);
                certificate
                    .validate_certificate(history)
                    .expect("two distinct signers");
                record(history, Effect::Attest, certificate);
                assert!(Effect::Open.admit(history).is_err());
            }
            Action::SelectSource => record(history, Effect::SelectSource, Outcome::Source),
            Action::SelectTarget => record(history, Effect::SelectTarget, Outcome::Target),
            Action::Open => record(history, Effect::Open, Outcome::Opened),
            Action::VerifyTarget => {
                record(
                    history,
                    Effect::Verify,
                    Outcome::Verified(Duration::from_secs(1)),
                );
            }
            _ => {}
        }
    }
    assert!(matches!(
        history.last().and_then(|step| step.outcome.as_ref()),
        Some(Outcome::Source | Outcome::Verified(_))
    ));
}

fn record(history: &mut Vec<MigrationStepState>, effect: Effect, outcome: Outcome) {
    effect
        .admit(history)
        .expect("the supervisor admits the model step");
    let step = u64::try_from(history.len() + 1).expect("short trace");
    history.push(MigrationStepState {
        intent: MigrationIntent {
            deadline_us: None,
            generation: PlanGeneration(1),
            step: StepNumber(step),
            request: RequestKey(u128::from(step)),
            expected_revision: (effect == Effect::Capture).then_some(1),
            effect,
        },
        outcome: Some(outcome),
        dispatched: true,
    });
}

fn before_attestation(decision: Decision) -> Vec<MigrationStepState> {
    let digest = Digest([1; 32]);
    let mut history = Vec::new();
    for (effect, outcome) in [
        (Effect::Reserve, Outcome::Reserved),
        (Effect::Capture, Outcome::Capturing(1)),
        (Effect::Export, Outcome::Manifest(digest)),
        (Effect::Close, Outcome::Closed(2)),
        (Effect::Copy, Outcome::Copied),
        (Effect::Seal, Outcome::Sealed(digest)),
        (
            Effect::Finish,
            Outcome::Finished {
                manifest: digest,
                root: digest,
            },
        ),
        (Effect::Prepare, Outcome::Prepared),
        (Effect::Fence, Outcome::Fenced(digest)),
    ] {
        record(&mut history, effect, outcome);
    }
    let record_decision = ClusterMigrationDecision {
        grant: decision == Decision::Grant,
        op: 10,
        checksum: 11,
        digest: digest.0.into(),
    };
    match decision {
        Decision::Grant => record(
            &mut history,
            Effect::Grant,
            Outcome::Granted(record_decision),
        ),
        Decision::Abort => record(
            &mut history,
            Effect::Abort,
            Outcome::Aborted(record_decision),
        ),
    }
    history
}

fn proof(other: u8) -> Outcome {
    let attestation = |slot: u8, boot| {
        MigrationAttestation::try_from(MigrationAttestationResponse {
            operation_id: 1,
            slot,
            disk: u128::from(slot) + 1,
            boot,
            decision_op: 10,
            decision_checksum: 11,
            configuration_epoch: 0,
            decision_digest: [1; 32],
            challenge: [2; 32],
            mac: [3; 32],
        })
        .expect("valid attestation")
    };
    Outcome::Certified(Box::new([attestation(0, 1), attestation(other, 2)]))
}

#[test]
fn given_a_capture_already_aborting_when_attesting_should_bind_the_source_operation() {
    let mut history = Vec::new();
    record(&mut history, Effect::Reserve, Outcome::Reserved);
    record(&mut history, Effect::Capture, Outcome::CaptureAborting(1));
    record(
        &mut history,
        Effect::Abort,
        Outcome::Aborted(ClusterMigrationDecision {
            grant: false,
            op: 10,
            checksum: 11,
            digest: [1; 32].into(),
        }),
    );
    let certificate = proof(1);
    certificate
        .validate_certificate(&history)
        .expect("the original capture is attested");
    record(&mut history, Effect::Attest, certificate);
    assert!(Effect::SelectSource.admit(&history).is_ok());
    assert!(Effect::SelectTarget.admit(&history).is_err());
}

#[test]
fn given_a_grant_intent_when_expiring_should_reconcile_the_committed_winner_before_selection() {
    let spec = Spec::reference("durable grant intent");
    let mut trace = PREPARED.to_vec();
    trace.push(Action::RequestDecision {
        decision: Decision::Grant,
    });
    let pending = scripted(&spec, &trace);
    let model = Model { spec: &spec };
    assert!(
        model
            .apply(
                &pending,
                Action::RequestDecision {
                    decision: Decision::Abort
                },
                &mut false
            )
            .is_none()
    );

    let mut history = before_attestation(Decision::Grant);
    let intent = history.pop().expect("grant recorded").intent;
    assert_eq!(intent.effect, Effect::Grant);
    assert!(Effect::Abort.admit(&history).is_ok());
    history.push(MigrationStepState {
        intent,
        outcome: None,
        dispatched: true,
    });
    assert!(Effect::Abort.admit(&history).is_err());
    let expired = model
        .apply(&pending, Action::ExpirePause, &mut false)
        .expect("a source can request abort with a grant in flight");
    assert!(expired.requested(expired.generation, Decision::Abort));
    assert!(expired.requested(expired.generation, Decision::Grant));
    let mut withheld = history.clone();
    withheld.last_mut().unwrap().outcome = Some(Outcome::Withheld);
    assert!(Effect::Abort.admit(&withheld).is_ok());
    for winner in [Decision::Abort, Decision::Grant] {
        let mut reconciled = history.clone();
        reconciled.last_mut().unwrap().outcome = before_attestation(winner).pop().unwrap().outcome;
        let certificate = proof(1);
        certificate.validate_certificate(&reconciled).unwrap();
        record(&mut reconciled, Effect::Attest, certificate);
        assert_eq!(
            Effect::SelectSource.admit(&reconciled).is_ok(),
            winner == Decision::Abort
        );
        assert_eq!(
            Effect::SelectTarget.admit(&reconciled).is_ok(),
            winner == Decision::Grant
        );
    }
}

#[test]
fn given_an_archived_certificate_when_one_field_changes_should_reject_it_without_live_verification()
{
    let history = before_attestation(Decision::Grant);
    let Outcome::Certified(pair) = proof(1) else {
        unreachable!()
    };
    let [first, second] = *pair;
    let check =
        |left, right| Outcome::Certified(Box::new([left, right])).validate_certificate(&history);
    assert!(check(first, second).is_ok());
    for altered in [
        MigrationAttestation {
            node_id: first.node_id,
            ..second
        },
        MigrationAttestation {
            storage_incarnation: first.storage_incarnation,
            ..second
        },
        MigrationAttestation { boot: 0, ..second },
        MigrationAttestation {
            operation_id: 2,
            ..second
        },
        MigrationAttestation {
            decision_op: 11,
            ..second
        },
        MigrationAttestation {
            decision_checksum: 12,
            ..second
        },
        MigrationAttestation {
            configuration_epoch: 1,
            ..second
        },
        MigrationAttestation {
            decision_digest: [4; 32].into(),
            ..second
        },
        MigrationAttestation {
            challenge: [4; 32].into(),
            ..second
        },
        MigrationAttestation {
            mac: [0; 32].into(),
            ..second
        },
    ] {
        assert!(check(first, altered).is_err(), "{altered:?}");
    }
    let empty = [0; 32].into();
    assert!(
        check(
            MigrationAttestation {
                challenge: empty,
                ..first
            },
            MigrationAttestation {
                challenge: empty,
                ..second
            }
        )
        .is_err()
    );
}
