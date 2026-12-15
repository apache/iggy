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
use super::{Action, Decision, Explorer, Model, PREPARED, Spec, Stop, World, scripted};
use iggy::prelude::{ClusterMigrationDecision, MigrationAttestation};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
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
        let mut prefix = PREPARED.to_vec();
        prefix.extend([
            Action::RequestDecision { decision },
            Action::Propose { voter: 0, decision },
            Action::Replicate {
                voter: 1,
                view: 0,
                decision,
            },
            Action::Commit { voter: 0 },
            Action::LearnCommit { voter: 1 },
            Action::Apply { voter: 0 },
            Action::Apply { voter: 1 },
            Action::CollectSignature { voter: 0, decision },
        ]);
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
            let mut abort = prefix.clone();
            abort.push(Action::RequestDecision {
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
            Action::Write { .. }
                if matches!(
                    history.last().and_then(|step| step.outcome.as_ref()),
                    Some(Outcome::Opened)
                ) =>
            {
                record(history, Effect::Verify, Outcome::Verified(1));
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
            generation: PlanGeneration(1),
            step: StepNumber(step),
            request: RequestKey(u128::from(step)),
            effect,
        },
        outcome: Some(outcome),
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
