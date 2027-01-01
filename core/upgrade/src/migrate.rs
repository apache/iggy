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

//! Drives a migration and records its decisions.
//!
//! The sibling [`crate::migration`]
//! module defines the canonical records and transfers their data.

mod control;
mod live;
use self::MigrationEffect as Effect;
use crate::cluster_control::RequestKey;
use crate::ids::{Digest, DiskIncarnation, NodeSlot, PlanGeneration};
use crate::journal::StepNumber;
pub use control::{
    Action, DeadlineRefusal, MigrationError, diagnostic, ensure_available, ensure_voter_start,
    execute, opened_operation, pending, stale_signing_key, status, status_prefix, summary,
};
use iggy::prelude::{
    ClusterMigrationDecision, MigrationAttestation, MigrationDecision, MigrationDigest,
};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use serde::{Deserialize, Deserializer, Serialize};
use std::time::Duration;

/// The expected source decision, retained independently of voter replies.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct AttestationVerifier {
    /// Source export operation.
    pub operation_id: u64,
    /// Identity of the migration.
    pub migration_id: u128,
    /// Generation of this attempt.
    pub generation: u64,
    /// Destination cluster UID.
    pub target_cluster: u128,
    /// Original source configuration epoch.
    pub configuration_epoch: u64,
    /// Grant evidence from the transfer journal, or an abort.
    pub decision: MigrationDecision,
}

/// One source voter from the frozen inventory.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct AttestationVoter {
    /// Slot expected to answer the challenge.
    pub slot: NodeSlot,
    /// Disk bound to the slot at capture.
    pub disk: DiskIncarnation,
    /// Digest of the attestation key recorded at capture.
    pub key_digest: Digest,
}

impl AttestationVerifier {
    fn digest(&self, op: u64, checksum: u128) -> MigrationDigest {
        let mut hash = blake3::Hasher::new_derive_key("apache.iggy migration decision v1");
        let _: &mut blake3::Hasher = hash
            .update(&self.operation_id.to_le_bytes())
            .update(&self.migration_id.to_le_bytes())
            .update(&self.generation.to_le_bytes())
            .update(&self.target_cluster.to_le_bytes());
        match self.decision {
            MigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } => {
                let _: &mut blake3::Hasher = hash
                    .update(&[1])
                    .update(evidence.as_bytes())
                    .update(final_manifest.as_bytes())
                    .update(target_root.as_bytes());
            }
            MigrationDecision::Abort => {
                let _: &mut blake3::Hasher = hash.update(&[2]).update(&[0; 96]);
            }
        }
        let _: &mut blake3::Hasher = hash
            .update(&op.to_le_bytes())
            .update(&checksum.to_le_bytes());
        (*hash.finalize().as_bytes()).into()
    }

    /// Check a single reply against the frozen voter and recomputed decision.
    /// The caller still needs a second, independent voter for a certificate.
    #[must_use]
    pub fn verify(
        &self,
        voter: AttestationVoter,
        key: &[u8; 32],
        record: ClusterMigrationDecision,
        challenge: MigrationDigest,
        reply: &MigrationAttestationResponse,
    ) -> bool {
        voter.key_digest == Digest::of(key)
            && voter.disk.0 == reply.disk
            && voter.slot.0 == reply.slot
            && reply.boot != 0
            && !challenge.is_zero()
            && reply.challenge == *challenge.as_bytes()
            && reply.operation_id == self.operation_id
            && reply.configuration_epoch == self.configuration_epoch
            && reply.decision_op == record.op
            && reply.decision_checksum == record.checksum
            && reply.decision_digest == *record.digest.as_bytes()
            && record.grant == matches!(self.decision, MigrationDecision::Grant { .. })
            && record.digest == self.digest(record.op, record.checksum)
            && blake3::keyed_hash(key, &reply.signed_bytes()) == reply.mac
    }
}

/// A migration action durably recorded before dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationIntent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Original deadline for the write pause, in Unix microseconds.
    pub deadline_us: Option<u64>,
    /// The generation that owns the request.
    pub generation: PlanGeneration,
    /// Its position in the transfer.
    pub step: StepNumber,
    /// Stable identity for reconciling lost replies.
    pub request: RequestKey,
    /// Membership revision used to begin capture. Resume must send the same request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    /// The intended action.
    pub effect: MigrationEffect,
}

/// A recorded intent and its result, if observed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationStepState {
    /// The recorded action.
    pub intent: MigrationIntent,
    /// The result, absent while reconciliation is pending.
    pub outcome: Option<MigrationOutcome>,
    /// Whether the step was dispatched before its outcome was recorded.
    #[serde(default)]
    pub dispatched: bool,
}

/// An operation the controller may perform on a transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
pub enum MigrationEffect {
    /// Reserve both deployment journals.
    Reserve,
    /// Freeze the source catalog.
    Capture,
    /// Persist the source manifest.
    Export,
    /// Begin an import closed to clients.
    Close,
    /// Copy the retained prefix.
    Copy,
    /// Pause writes and seal the source.
    Seal,
    /// Transfer the suffix and final offsets.
    Finish,
    /// Close import writes against the expected root.
    Prepare,
    /// Fence imported partitions and verify native destination reads.
    Fence,
    /// Grant write ownership to the destination.
    Grant,
    /// Retain ownership on the source.
    Abort,
    /// Collect two independent decision receipts.
    Attest,
    /// Release the source after a verified abort.
    SelectSource,
    /// Select the destination after a verified grant.
    SelectTarget,
    /// Open the destination with a signed statement.
    Open,
    /// Check the open destination against the grant.
    Verify,
    /// Archive the old source disks after the recovery window.
    Retire,
}

/// A durable result of a migration operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
pub enum MigrationOutcome {
    /// Both deployments were reserved.
    Reserved,
    /// The migration did not capture a source.
    NotStarted,
    /// The source froze its catalog under this operation.
    Capturing(u64),
    /// The source already decided to abort this capture.
    CaptureAborting(u64),
    /// The manifest was stored under this digest.
    Manifest(Digest),
    /// The destination opened a closed import under this operation.
    Closed(u64),
    /// The initial message prefix was installed.
    Copied,
    /// The source sealed the named manifest.
    Sealed(Digest),
    /// The sealed suffix and offsets are installed.
    Finished {
        /// Digest of the final manifest.
        manifest: Digest,
        /// Logical root of the sealed data.
        root: Digest,
    },
    /// The destination prepared the imported data.
    Prepared,
    /// The final offsets are fenced under this evidence digest.
    Fenced(Digest),
    /// The source granted ownership.
    Granted(ClusterMigrationDecision),
    /// The source aborted the transfer.
    Aborted(ClusterMigrationDecision),
    /// Two distinct source disks attested the same decision.
    Certified(Box<[MigrationAttestation; 2]>),
    /// The source is selected after an abort.
    Source,
    /// The destination is selected after a grant.
    Target,
    /// The destination accepted its signed opening.
    Opened,
    /// Time since the Unix epoch when native verification succeeded.
    Verified(#[serde(deserialize_with = "verification_time")] Duration),
    /// The source disks were archived.
    Retired,
    /// Cancellation prevented a disruptive dispatch.
    Withheld,
}

fn verification_time<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Timestamp {
        Exact(Duration),
        Seconds(u64),
    }
    Ok(match Timestamp::deserialize(deserializer)? {
        Timestamp::Exact(time) => time,
        // Older journals truncated seconds. Use the latest possible instant in that second.
        Timestamp::Seconds(seconds) => Duration::new(seconds, 999_999_999),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the requested migration step does not follow the recorded decision")]
/// An action or certificate conflicts with the journal.
pub struct MigrationRefusal;

impl MigrationEffect {
    pub(crate) const fn is_disruptive(self) -> bool {
        !matches!(self, Self::Abort | Self::Attest | Self::SelectSource)
    }

    /// Verify that this effect follows the recorded outcomes.
    ///
    /// The journal also checks that a retirement has its own plan.
    ///
    /// # Errors
    /// Returns [`MigrationRefusal`] on an out-of-order effect.
    pub fn admit(self, steps: &[MigrationStepState]) -> Result<(), MigrationRefusal> {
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
        let granted = steps
            .iter()
            .any(|step| matches!(step.outcome, Some(MigrationOutcome::Granted(_))));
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
            MigrationOutcome::Withheld | MigrationOutcome::CaptureAborting(_) => Some(Self::Abort),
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
    /// Check the two archived replies against the decision and source operation.
    ///
    /// The live attestation step checks the keys and the disk inventory.
    ///
    /// # Errors
    /// Returns [`MigrationRefusal`] when the replies repeat a signer or disagree with the decision.
    pub fn validate_certificate(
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
                let (Self::Capturing(id) | Self::CaptureAborting(id)) = step.outcome.as_ref()?
                else {
                    return None;
                };
                Some(*id)
            })
            .ok_or(MigrationRefusal)?;
        if first.node_id == second.node_id
            || first.storage_incarnation == second.storage_incarnation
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
                | (
                    Self::Capturing(_) | Self::CaptureAborting(_),
                    Effect::Capture
                )
                | (Self::Manifest(_), Effect::Export)
                | (Self::Closed(_), Effect::Close)
                | (Self::Copied, Effect::Copy)
                | (Self::Sealed(_), Effect::Seal)
                | (Self::Finished { .. }, Effect::Finish)
                | (Self::Prepared, Effect::Prepare)
                | (Self::Fenced(_), Effect::Fence)
                | (
                    Self::Granted(ClusterMigrationDecision { grant: true, .. })
                        | Self::Aborted(ClusterMigrationDecision { grant: false, .. }),
                    Effect::Abort | Effect::Grant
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
                        | Effect::Grant
                )
        )
    }
}

#[cfg(test)]
mod tests;
