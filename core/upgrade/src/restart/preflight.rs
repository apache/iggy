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

use super::{
    Action, CoordinatedEffect, CoordinatedOutcome, CoordinatedPlan, IntendedEffect, PlanState,
    PreflightBinding, Progress, RecoveryCause, RecoveryChoice, StepOutcome, set_halt,
};
use crate::assessment::{DeploymentObservation, GroupEvidence};
use crate::catalog::candidate_identity;
use crate::ids::{Digest, GroupNamespace, NodeSlot};
use crate::release::ReleaseKey;
use crate::rolling::METADATA_NAMESPACE;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    schema: u32,
    slot: u8,
    disk: String,
    wire: u32,
    build: String,
    checkpoint: u64,
    applied: u64,
    copies: Vec<CopyEvidence>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyEvidence {
    namespace: u64,
    creation: u64,
    epoch: u64,
    state: CopyState,
    head: Option<u64>,
    committed: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CopyState {
    Intact,
    Repairable,
    Awaiting,
    Unverified,
    Deferred,
    Fenced,
    Unmaterialized,
}

fn read_evidence(report: &str, slot: NodeSlot, target: &ReleaseKey) -> Result<Evidence, String> {
    let mut lines = report
        .lines()
        .filter_map(|line| line.strip_prefix("IGGY_PREFLIGHT "));
    let line = lines
        .next()
        .ok_or_else(|| format!("{slot} supplied no partition preflight evidence"))?;
    let evidence: Evidence =
        serde_json::from_str(line).map_err(|error| format!("{slot} invalid preflight: {error}"))?;
    let expected = if target.wire.0 < 20 {
        let marker = format!("Replica {}, storage marker ", slot.0);
        if !report
            .lines()
            .any(|header| header.contains("preflight passed.") && header.contains(&marker))
            || !report.contains("IGGY_PREFLIGHT_AUDIT")
        {
            return Err(format!("{slot} has no verified historical preflight"));
        }
        candidate_identity().map_err(|error| error.to_string())?.key
    } else {
        target.clone()
    };
    if lines.next().is_some()
        || evidence.schema != 1
        || evidence.slot != slot.0
        || evidence.wire != expected.wire.0
        || evidence.build != expected.server.to_string()
        || evidence.applied < evidence.checkpoint
    {
        return Err(format!("{slot} supplied conflicting preflight evidence"));
    }
    Ok(evidence)
}

/// The next preflight of a restart, or its halt on refused evidence.
///
/// A resume clears only the halt, and the refused reports can predate the
/// operator's fix, so refused evidence halts the plan only once this run
/// collected a report for every slot. A retry that the run starts needs a new
/// report from every slot before the plan selects the target, even after the
/// first corrected report clears the refusal and even after an interruption.
pub(super) fn next(
    plan: &PlanState<CoordinatedPlan>,
    preflighted_this_run: &BTreeSet<NodeSlot>,
) -> Option<Action> {
    let executable = plan.plan.target.digest;
    let unreported = |reported: &BTreeSet<NodeSlot>| {
        plan.plan
            .slots
            .keys()
            .find(|slot| !reported.contains(slot))
            .map(|slot| Action::preflight(*slot, executable))
    };
    unreported(&latest_round(plan))
        .or_else(|| refusal(plan).map(|halt| unreported(preflighted_this_run).unwrap_or(halt)))
}

/// Whether every slot reported in the latest round of preflights.
pub(super) fn round_complete(plan: &PlanState<CoordinatedPlan>) -> bool {
    let round = latest_round(plan);
    plan.plan.slots.keys().all(|slot| round.contains(slot))
}

/// The slots that reported in the latest round of preflights. Another report
/// of a slot the round already holds starts the next round, so a retry keeps
/// its round in the journal across an interruption.
fn latest_round(plan: &PlanState<CoordinatedPlan>) -> BTreeSet<NodeSlot> {
    let mut round = BTreeSet::new();
    for step in &plan.steps {
        if let Some(StepOutcome::Coordinated(CoordinatedOutcome::Preflighted { .. })) = step.outcome
        {
            let slot = step.intent.target.slot;
            if round.contains(&slot) {
                round.clear();
            }
            let _: bool = round.insert(slot);
        }
    }
    round
}

pub(super) fn refusal(plan: &PlanState<CoordinatedPlan>) -> Option<Action> {
    validate(plan).err().map(|detail| {
        Action::Halt(set_halt(
            RecoveryCause::PreflightRefused,
            RecoveryChoice::FixThenResumeOrCancel,
            detail,
        ))
    })
}

/// The binding the controller records with the preflight of `slot`, once the set was backed up and rehearsed.
pub(super) fn binding(
    progress: &Progress<'_>,
    slot: NodeSlot,
    executable: Digest,
) -> Option<PreflightBinding> {
    Some(PreflightBinding {
        executable,
        image: progress.backup?.slots.get(&slot)?.manifest,
        frontier: progress.rehearsal?.metadata,
    })
}

pub(super) fn verify_recovery(
    report: &str,
    slot: NodeSlot,
    plan: &CoordinatedPlan,
) -> Result<(), String> {
    let evidence = read_evidence(report, slot, &plan.source.identity.key)?;
    let root = &plan.slots.get(&slot).ok_or("missing slot")?.root;
    if root.disk.0.to_string() != evidence.disk
        || evidence.copies.iter().any(|copy| {
            !matches!(copy.state, CopyState::Intact | CopyState::Repairable)
                || copy.head.is_none()
                || copy.committed.is_none()
                || copy.head < copy.committed
        })
    {
        return Err(format!("{slot} has not proven a recoverable prefix"));
    }
    Ok(())
}

fn validate(plan: &PlanState<CoordinatedPlan>) -> Result<(), String> {
    let target = &plan.plan.target.identity.key;
    let inputs = plan
        .plan
        .assessment
        .as_ref()
        .ok_or("missing group inventory")?;
    let groups = &inputs.observation.groups;
    let progress = Progress::of(plan);
    let frontier = progress
        .rehearsal
        .ok_or("no rehearsal measured the metadata frontier")?
        .metadata;
    if frontier.0 == 0 {
        return Err(
            "the source reported no metadata position on the stopped set, a zero checkpoint is no proof"
                .to_owned(),
        );
    }
    let digest = plan.plan.target.digest;
    // A preflight repeated after a resume replaces the report of its slot.
    let newest: BTreeMap<_, _> = plan
        .steps
        .iter()
        .filter_map(|step| match &step.outcome {
            Some(StepOutcome::Coordinated(CoordinatedOutcome::Preflighted { report, binding })) => {
                Some((step.intent.target.slot, (step, report, binding)))
            }
            _ => None,
        })
        .collect();
    let mut highest = 0;
    let mut histories: BTreeMap<GroupNamespace, Vec<(NodeSlot, u64, u64)>> = BTreeMap::new();
    for (&slot, &(step, report, binding)) in &newest {
        if step.intent.effect
            != IntendedEffect::Coordinated(CoordinatedEffect::PreflightVolume {
                executable: digest,
            })
            || *binding != self::binding(&progress, slot, digest)
        {
            return Err(format!(
                "{slot} preflight evidence belongs to another stopped image, executable or metadata frontier"
            ));
        }
        let evidence = read_evidence(report, slot, target)?;
        highest = highest.max(evidence.applied);
        let root = &plan.plan.slots.get(&slot).ok_or("unexpected slot")?.root;
        if evidence.disk != root.disk.0.to_string() {
            return Err(format!("{slot} supplied conflicting preflight evidence"));
        }
        collect_slot_copies(slot, evidence, &inputs.observation, &mut histories)?;
    }
    if newest.len() != plan.plan.slots.len() {
        return Err("missing stopped disk evidence".to_owned());
    }
    if highest < frontier.0 {
        return Err(format!(
            "the preflight evidence reaches metadata op {highest}, below the stopped frontier {}",
            frontier.0
        ));
    }
    check_group_quorums(groups, &histories)
}

fn collect_slot_copies(
    slot: NodeSlot,
    evidence: Evidence,
    observation: &DeploymentObservation,
    histories: &mut BTreeMap<GroupNamespace, Vec<(NodeSlot, u64, u64)>>,
) -> Result<(), String> {
    let mut expected: BTreeSet<_> = observation
        .groups
        .iter()
        .filter(|group| group.namespace != METADATA_NAMESPACE && group.voters.contains(&slot))
        .map(|group| group.namespace)
        .collect();
    for copy in evidence.copies {
        let namespace = GroupNamespace(copy.namespace);
        let revision = observation
            .committed_groups
            .get(&namespace)
            .ok_or_else(|| format!("{slot} reported an unassigned group {namespace}"))?;
        if !expected.remove(&namespace)
            || copy.creation != revision.created_revision
            || copy.epoch != revision.configuration_epoch
        {
            return Err(format!(
                "{slot} reported a stale or duplicate copy of {namespace}"
            ));
        }
        match (copy.state, copy.head, copy.committed) {
            (CopyState::Intact | CopyState::Repairable, Some(head), Some(commit))
                if head >= commit =>
            {
                histories
                    .entry(namespace)
                    .or_default()
                    .push((slot, head, commit));
            }
            (CopyState::Awaiting, None, None) => {}
            _ => {
                return Err(format!(
                    "cannot prove local history of {namespace} on {slot}"
                ));
            }
        }
    }
    if !expected.is_empty() {
        return Err(format!("{slot} omitted assigned partitions {expected:?}"));
    }
    Ok(())
}

fn check_group_quorums(
    groups: &[GroupEvidence],
    histories: &BTreeMap<GroupNamespace, Vec<(NodeSlot, u64, u64)>>,
) -> Result<(), String> {
    for group in groups
        .iter()
        .filter(|group| group.namespace != METADATA_NAMESPACE)
    {
        let Some(copies) = histories.get(&group.namespace) else {
            return Err(format!("no proven history for {}", group.namespace));
        };
        let latest = copies
            .iter()
            .map(|(_, _, commit)| *commit)
            .max()
            .ok_or("no partition history")?;
        let covered = copies.iter().filter(|(_, head, _)| *head >= latest).count();
        let size = group.voters.len();
        if covered < size / 2 + 1 || covered < size.saturating_sub(2) {
            return Err(format!(
                "{} has {covered} of {size} copies through op {latest}",
                group.namespace
            ));
        }
    }
    Ok(())
}
