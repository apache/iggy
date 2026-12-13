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

mod control;
mod live;
use self::MigrationEffect as Effect;
use crate::cluster_control::RequestKey;
use crate::ids::{Digest, PlanGeneration};
use crate::journal::StepNumber;
pub use control::{
    Action, MigrationError, ensure_available, execute, opened_operation, pending, status,
};
use iggy::prelude::{ClusterMigrationDecision, MigrationAttestation};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct MigrationIntent {
    pub generation: PlanGeneration,
    pub step: StepNumber,
    pub request: RequestKey,
    pub effect: MigrationEffect,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct MigrationStepState {
    pub intent: MigrationIntent,
    pub outcome: Option<MigrationOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
#[doc(hidden)]
pub enum MigrationEffect {
    Reserve,
    Capture,
    Export,
    Close,
    Copy,
    Seal,
    Finish,
    Prepare,
    Fence,
    Grant,
    Abort,
    Attest,
    SelectSource,
    SelectTarget,
    Open,
    Verify,
    Retire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
#[doc(hidden)]
pub enum MigrationOutcome {
    Reserved,
    NotStarted,
    Capturing(u64),
    Manifest(Digest),
    Closed(u64),
    Copied,
    Sealed(Digest),
    Finished { manifest: Digest, root: Digest },
    Prepared,
    Fenced(Digest),
    Granted(ClusterMigrationDecision),
    Aborted(ClusterMigrationDecision),
    Certified(Box<[MigrationAttestation; 2]>),
    Source,
    Target,
    Opened,
    Verified(u64),
    Retired,
    Withheld,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("The requested migration step does not follow the recorded decision")]
#[doc(hidden)]
pub struct MigrationRefusal;

impl MigrationEffect {
    pub(crate) const fn is_disruptive(self) -> bool {
        !matches!(self, Self::Abort | Self::Attest | Self::SelectSource)
    }

    pub(crate) fn admit(self, steps: &[MigrationStepState]) -> Result<(), MigrationRefusal> {
        if Self::next(steps, self == Self::Abort)? == Some(self)
            || (steps.is_empty() && self == Self::Retire)
        {
            Ok(())
        } else {
            Err(MigrationRefusal)
        }
    }

    fn next(steps: &[MigrationStepState], abort: bool) -> Result<Option<Self>, MigrationRefusal> {
        let Some(last) = steps.last() else {
            return Ok((!abort).then_some(Self::Reserve));
        };
        let granted = steps.iter().any(|step| step.intent.effect == Self::Grant);
        if abort && granted {
            return Err(MigrationRefusal);
        }
        let outcome = last.outcome.as_ref().ok_or(MigrationRefusal)?;
        Ok(match outcome {
            MigrationOutcome::Reserved => (!abort).then_some(Self::Capture),
            MigrationOutcome::Granted(_) | MigrationOutcome::Aborted(_) => Some(Self::Attest),
            MigrationOutcome::Certified(_) if granted => Some(Self::SelectTarget),
            MigrationOutcome::Certified(_) => Some(Self::SelectSource),
            MigrationOutcome::Target => Some(Self::Open),
            MigrationOutcome::Opened => Some(Self::Verify),
            MigrationOutcome::NotStarted
            | MigrationOutcome::Verified(_)
            | MigrationOutcome::Source
            | MigrationOutcome::Retired => None,
            MigrationOutcome::Withheld => Some(Self::Abort),
            _ if abort => Some(Self::Abort),
            MigrationOutcome::Capturing(_) => Some(Self::Export),
            MigrationOutcome::Manifest(_) => Some(Self::Close),
            MigrationOutcome::Closed(_) => Some(Self::Copy),
            MigrationOutcome::Copied => Some(Self::Seal),
            MigrationOutcome::Sealed(_) => Some(Self::Finish),
            MigrationOutcome::Finished { .. } => Some(Self::Prepare),
            MigrationOutcome::Prepared => Some(Self::Fence),
            MigrationOutcome::Fenced(_) => Some(Self::Grant),
        })
    }
}

impl MigrationOutcome {
    pub(crate) fn validate_certificate(
        &self,
        steps: &[MigrationStepState],
    ) -> Result<(), MigrationRefusal> {
        let Self::Certified(proof) = self else {
            return Ok(());
        };
        let [first, second] = proof.as_ref();
        let decision = steps
            .iter()
            .find_map(|step| {
                let (Self::Granted(record) | Self::Aborted(record)) = step.outcome.as_ref()? else {
                    return None;
                };
                Some(record)
            })
            .ok_or(MigrationRefusal)?;
        let operation = steps
            .iter()
            .find_map(|step| {
                let Self::Capturing(id) = step.outcome.as_ref()? else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationRefusal)?;
        if first.node_id == second.node_id
            || first.disk == second.disk
            || first.challenge != second.challenge
            || first.challenge.is_zero()
            || first.configuration_epoch != second.configuration_epoch
            || proof.iter().any(|signer| {
                signer.boot == 0
                    || signer.operation_id != operation
                    || signer.decision_op != decision.op
                    || signer.decision_checksum != decision.checksum
                    || signer.decision_digest != decision.digest
                    || signer.mac.is_zero()
            })
        {
            return Err(MigrationRefusal);
        }
        Ok(())
    }

    pub(crate) const fn answers(&self, effect: MigrationEffect) -> bool {
        matches!(
            (self, effect),
            (Self::Reserved, Effect::Reserve)
                | (Self::NotStarted, Effect::Reserve | Effect::Capture)
                | (Self::Capturing(_), Effect::Capture)
                | (Self::Manifest(_), Effect::Export)
                | (Self::Closed(_), Effect::Close)
                | (Self::Copied, Effect::Copy)
                | (Self::Sealed(_), Effect::Seal)
                | (Self::Finished { .. }, Effect::Finish)
                | (Self::Prepared, Effect::Prepare)
                | (Self::Fenced(_), Effect::Fence)
                | (
                    Self::Granted(ClusterMigrationDecision { grant: true, .. }),
                    Effect::Grant
                )
                | (
                    Self::Aborted(ClusterMigrationDecision { grant: false, .. }),
                    Effect::Abort
                )
                | (Self::Certified(_), Effect::Attest)
                | (Self::Source, Effect::SelectSource)
                | (Self::Target, Effect::SelectTarget)
                | (Self::Opened, Effect::Open)
                | (Self::Verified(_), Effect::Verify)
                | (Self::Retired, Effect::Retire)
                | (
                    Self::Withheld,
                    Effect::Export
                        | Effect::Close
                        | Effect::Copy
                        | Effect::Seal
                        | Effect::Finish
                        | Effect::Prepare
                        | Effect::Fence
                )
        )
    }
}

#[cfg(test)]
mod tests;
