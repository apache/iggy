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

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};

use iggy::prelude::Durability;
use iggy_common::UserHeaders;

/// The workload as the test submitted it, kept outside every tested disk.
///
/// Actions hold what the client attempted and what it was told. What a reader
/// later sees is an [`Observation`], which only [`Ledger::reconcile`] relates
/// to the actions.
#[derive(Debug, Clone)]
pub(super) struct Ledger {
    branch: u32,
    actions: Vec<Action>,
    submissions: u64,
    completions: u64,
}

/// One logical action, named before it is submitted. A fork numbers its
/// actions on another branch, so two histories never share an id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct ActionId {
    branch: u32,
    sequence: u64,
}

/// A partition by numeric ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct PartitionKey {
    pub(super) stream: u32,
    pub(super) topic: u32,
    pub(super) partition: u32,
}

/// The process set and the entry node that received an action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TargetIncarnation {
    pub(super) boot: u32,
    pub(super) build: String,
    pub(super) entry_node: usize,
}

/// The effect an action asks for. Appends are plain sends without a producer
/// identity, so nothing deduplicates a retry of one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Effect {
    Append {
        partition: PartitionKey,
        payload: Vec<u8>,
        headers: UserHeaders,
    },
    StoreOffset {
        partition: PartitionKey,
        consumer: u32,
        offset: u64,
    },
    CreateStream {
        name: String,
    },
}

/// What an acknowledgement promises about the effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AcknowledgementClass {
    /// Quorum commit backed by stable-storage copies.
    Persisted,
    /// Quorum commit without a stable-storage barrier.
    Replicated,
    /// A committed metadata operation.
    MetadataCommit,
}

/// What the client learned about an action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Outcome {
    InFlight,
    Acknowledged {
        class: AcknowledgementClass,
        base_offset: Option<u64>,
    },
    Refused {
        error: String,
    },
    /// The client cannot tell whether the effect took place.
    Unknown {
        reason: String,
    },
}

/// How reconciliation settled an unknown effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Resolution {
    Present { offset: u64, evidence: Evidence },
    Absent { evidence: Evidence },
}

/// The reads that settled an unknown effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Evidence {
    pub(super) boot: u32,
    pub(super) nodes: Vec<usize>,
    pub(super) records_read: usize,
}

#[derive(Debug, Clone)]
pub(super) struct Action {
    pub(super) id: ActionId,
    pub(super) effect: Effect,
    pub(super) target: TargetIncarnation,
    pub(super) submitted: u64,
    pub(super) completed: Option<u64>,
    pub(super) outcome: Outcome,
    pub(super) resolution: Option<Resolution>,
}

/// One record as a reader returned it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ObservedRecord {
    pub(super) offset: u64,
    pub(super) timestamp: u64,
    pub(super) payload: Vec<u8>,
    pub(super) headers: UserHeaders,
}

/// Every record of one partition as one entry node served it.
#[derive(Debug, Clone)]
pub(super) struct Observation {
    pub(super) node: usize,
    pub(super) records: Vec<ObservedRecord>,
}

/// The settlements of unknown effects that every entry node agreed on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Reconciliation {
    resolutions: BTreeMap<ActionId, Resolution>,
}

/// A way an observation contradicts the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Mismatch {
    /// An append the ledger places at `offset` is not there.
    Missing {
        node: usize,
        action: ActionId,
        offset: u64,
    },
    /// Another payload occupies the offset of an append.
    Divergent {
        node: usize,
        action: ActionId,
        offset: u64,
        observed: Vec<u8>,
    },
    /// The record carries other headers than the action sent.
    Headers {
        node: usize,
        action: ActionId,
        offset: u64,
    },
    /// A node returned multiple records for one offset.
    DuplicateOffset { node: usize, offset: u64 },
    /// One action's payload sits at more than one offset.
    Duplicate {
        node: usize,
        action: ActionId,
        offsets: Vec<u64>,
    },
    /// No action of the ledger explains the record.
    Unexplained {
        node: usize,
        offset: u64,
        payload: Vec<u8>,
    },
    /// Entry nodes disagree on whether an unknown effect took place.
    Disagreement {
        action: ActionId,
        present_on: Vec<usize>,
        absent_on: Vec<usize>,
    },
}

/// A position that two histories fill with different appends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Divergence {
    pub(super) offset: u64,
    pub(super) ours: ActionId,
    pub(super) theirs: ActionId,
}

/// The stored offset the ledger expects for one consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StoredOffset {
    Never,
    At(u64),
    /// A later store has an unknown outcome, so either position is valid.
    Open {
        settled: Option<u64>,
        unknown: u64,
    },
}

/// Stream names the ledger requires, and those an unsettled create may add.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StreamExpectation {
    pub(super) present: BTreeSet<String>,
    pub(super) open: BTreeSet<String>,
}

/// An append of one partition with the parts reconciliation compares.
#[derive(Debug, Clone, Copy)]
pub(super) struct AppendRecord<'a> {
    pub(super) action: &'a Action,
    pub(super) payload: &'a [u8],
    pub(super) headers: &'a UserHeaders,
}

impl Ledger {
    pub(super) const fn new() -> Self {
        Self {
            branch: 0,
            actions: Vec::new(),
            submissions: 0,
            completions: 0,
        }
    }

    /// A copy that records a separate history from here on.
    pub(super) fn fork(&self, branch: u32) -> Self {
        assert_ne!(branch, self.branch, "a fork needs its own branch");
        Self {
            branch,
            ..self.clone()
        }
    }

    pub(super) fn submit(&mut self, effect: Effect, target: TargetIncarnation) -> ActionId {
        if let Effect::Append {
            partition, payload, ..
        } = &effect
        {
            assert!(
                self.appends(*partition)
                    .all(|append| append.payload != payload.as_slice()),
                "an append payload must name one action: {}",
                String::from_utf8_lossy(payload)
            );
        }
        let id = ActionId {
            branch: self.branch,
            sequence: self.submissions,
        };
        self.submissions += 1;
        self.actions.push(Action {
            id,
            effect,
            target,
            submitted: id.sequence,
            completed: None,
            outcome: Outcome::InFlight,
            resolution: None,
        });
        id
    }

    pub(super) fn acknowledge(
        &mut self,
        id: ActionId,
        class: AcknowledgementClass,
        base_offset: Option<u64>,
    ) {
        if matches!(self.action(id).effect, Effect::Append { .. }) {
            assert!(
                base_offset.is_some(),
                "acknowledged append {id} needs its offset"
            );
        }
        self.complete(id, Outcome::Acknowledged { class, base_offset });
    }

    pub(super) fn refuse(&mut self, id: ActionId, error: String) {
        self.complete(id, Outcome::Refused { error });
    }

    /// Record that the client gave up without learning the outcome.
    pub(super) fn abandon(&mut self, id: ActionId, reason: String) {
        let action = self.action_mut(id);
        assert_eq!(action.outcome, Outcome::InFlight, "{id} already completed");
        action.outcome = Outcome::Unknown { reason };
    }

    pub(super) fn action(&self, id: ActionId) -> &Action {
        self.actions
            .iter()
            .find(|action| action.id == id)
            .unwrap_or_else(|| panic!("no {id}"))
    }

    /// Relate what every entry node served for `partition` to the ledger.
    ///
    /// # Errors
    /// Every contradiction between a node's records and the ledger, and every
    /// unknown effect the nodes disagree on.
    pub(super) fn reconcile(
        &self,
        partition: PartitionKey,
        boot: u32,
        observations: &[Observation],
    ) -> Result<Reconciliation, Vec<Mismatch>> {
        let mut mismatches = Vec::new();
        let mut reports: BTreeMap<ActionId, Vec<(usize, Option<u64>)>> = BTreeMap::new();
        for observation in observations {
            for (action, offset) in self.check_observation(partition, observation, &mut mismatches)
            {
                reports
                    .entry(action)
                    .or_default()
                    .push((observation.node, offset));
            }
        }
        let records_read = observations
            .iter()
            .map(|observation| observation.records.len())
            .max()
            .unwrap_or_default();
        let mut resolutions = BTreeMap::new();
        for (action, sightings) in reports {
            let nodes_where = |present: bool| -> Vec<usize> {
                sightings
                    .iter()
                    .filter(|(_, offset)| offset.is_some() == present)
                    .map(|(node, _)| *node)
                    .collect()
            };
            let offsets: BTreeSet<Option<u64>> =
                sightings.iter().map(|(_, offset)| *offset).collect();
            let evidence = Evidence {
                boot,
                nodes: sightings.iter().map(|(node, _)| *node).collect(),
                records_read,
            };
            let resolution = match offsets.into_iter().collect::<Vec<_>>().as_slice() {
                [Some(offset)] => Resolution::Present {
                    offset: *offset,
                    evidence,
                },
                [None] => Resolution::Absent { evidence },
                _ => {
                    mismatches.push(Mismatch::Disagreement {
                        action,
                        present_on: nodes_where(true),
                        absent_on: nodes_where(false),
                    });
                    continue;
                }
            };
            let _: Option<Resolution> = resolutions.insert(action, resolution);
        }
        if mismatches.is_empty() {
            Ok(Reconciliation { resolutions })
        } else {
            Err(mismatches)
        }
    }

    /// Settle the unknown effects a reconciliation agreed on.
    pub(super) fn resolve(&mut self, reconciliation: Reconciliation) {
        for (id, resolution) in reconciliation.resolutions {
            self.action_mut(id).resolution = Some(resolution);
        }
    }

    /// The append the ledger places at `offset`.
    pub(super) fn record_at(
        &self,
        partition: PartitionKey,
        offset: u64,
    ) -> Option<AppendRecord<'_>> {
        self.placed(partition)
            .into_iter()
            .find(|(placed, _)| *placed == offset)
            .map(|(_, append)| append)
    }

    /// The offset the next append must get, or `None` while an unsettled
    /// effect could still occupy one.
    pub(super) fn next_offset(&self, partition: PartitionKey) -> Option<u64> {
        if self.unsettled(partition).next().is_some() {
            return None;
        }
        Some(
            self.placed(partition)
                .last()
                .map_or(0, |(offset, _)| offset + 1),
        )
    }

    pub(super) fn stored_offset(&self, partition: PartitionKey, consumer: u32) -> StoredOffset {
        let mut settled = None;
        let mut unknown = None;
        for action in &self.actions {
            let Effect::StoreOffset {
                partition: target,
                consumer: owner,
                offset,
            } = action.effect
            else {
                continue;
            };
            if target != partition || owner != consumer {
                continue;
            }
            match action.outcome {
                Outcome::Acknowledged { .. } => {
                    settled = Some(offset);
                    unknown = None;
                }
                Outcome::InFlight | Outcome::Unknown { .. } => unknown = Some(offset),
                Outcome::Refused { .. } => {}
            }
        }
        match (settled, unknown) {
            (settled, Some(unknown)) => StoredOffset::Open { settled, unknown },
            (Some(offset), None) => StoredOffset::At(offset),
            (None, None) => StoredOffset::Never,
        }
    }

    pub(super) fn streams(&self) -> StreamExpectation {
        let mut expectation = StreamExpectation {
            present: BTreeSet::new(),
            open: BTreeSet::new(),
        };
        for action in &self.actions {
            let Effect::CreateStream { name } = &action.effect else {
                continue;
            };
            match action.outcome {
                Outcome::Acknowledged { .. } => {
                    let _: bool = expectation.present.insert(name.clone());
                }
                Outcome::InFlight | Outcome::Unknown { .. } => {
                    let _: bool = expectation.open.insert(name.clone());
                }
                Outcome::Refused { .. } => {}
            }
        }
        expectation
    }

    /// The offsets where `other` placed a different append than this ledger.
    pub(super) fn divergence(&self, other: &Self, partition: PartitionKey) -> Vec<Divergence> {
        let theirs: BTreeMap<u64, AppendRecord<'_>> = other.placed(partition).into_iter().collect();
        self.placed(partition)
            .into_iter()
            .filter_map(|(offset, ours)| {
                let theirs = theirs.get(&offset)?;
                (ours.payload != theirs.payload).then_some(Divergence {
                    offset,
                    ours: ours.action.id,
                    theirs: theirs.action.id,
                })
            })
            .collect()
    }

    fn complete(&mut self, id: ActionId, outcome: Outcome) {
        let completion = self.completions;
        self.completions += 1;
        let action = self.action_mut(id);
        assert_eq!(action.outcome, Outcome::InFlight, "{id} already completed");
        action.outcome = outcome;
        action.completed = Some(completion);
    }

    fn action_mut(&mut self, id: ActionId) -> &mut Action {
        self.actions
            .iter_mut()
            .find(|action| action.id == id)
            .unwrap_or_else(|| panic!("no {id}"))
    }

    fn appends(&self, partition: PartitionKey) -> impl Iterator<Item = AppendRecord<'_>> {
        self.actions
            .iter()
            .filter_map(move |action| match &action.effect {
                Effect::Append {
                    partition: target,
                    payload,
                    headers,
                } if *target == partition => Some(AppendRecord {
                    action,
                    payload,
                    headers,
                }),
                Effect::Append { .. }
                | Effect::StoreOffset { .. }
                | Effect::CreateStream { .. } => None,
            })
    }

    /// Appends of `partition` with a known offset, ordered by offset.
    fn placed(&self, partition: PartitionKey) -> Vec<(u64, AppendRecord<'_>)> {
        let mut placed: Vec<(u64, AppendRecord<'_>)> = self
            .appends(partition)
            .filter_map(|append| {
                let offset = match (&append.action.outcome, &append.action.resolution) {
                    (
                        Outcome::Acknowledged {
                            base_offset: Some(offset),
                            ..
                        },
                        _,
                    )
                    | (_, Some(Resolution::Present { offset, .. })) => *offset,
                    _ => return None,
                };
                Some((offset, append))
            })
            .collect();
        placed.sort_by_key(|(offset, _)| *offset);
        placed
    }

    /// Appends of `partition` whose effect no reconciliation settled yet.
    fn unsettled(&self, partition: PartitionKey) -> impl Iterator<Item = AppendRecord<'_>> {
        self.appends(partition).filter(|append| {
            append.action.resolution.is_none()
                && matches!(
                    append.action.outcome,
                    Outcome::InFlight | Outcome::Unknown { .. }
                )
        })
    }

    /// Check one node's records and report where each unsettled append is.
    fn check_observation(
        &self,
        partition: PartitionKey,
        observation: &Observation,
        mismatches: &mut Vec<Mismatch>,
    ) -> Vec<(ActionId, Option<u64>)> {
        let node = observation.node;
        let mut by_offset = BTreeMap::new();
        for record in &observation.records {
            let std::collections::btree_map::Entry::Vacant(entry) = by_offset.entry(record.offset)
            else {
                mismatches.push(Mismatch::DuplicateOffset {
                    node,
                    offset: record.offset,
                });
                return Vec::new();
            };
            let _: &mut &ObservedRecord = entry.insert(record);
        }
        let mut explained = BTreeSet::new();
        let mut locate = |append: AppendRecord<'_>, mismatches: &mut Vec<Mismatch>| {
            let offsets: Vec<u64> = observation
                .records
                .iter()
                .filter(|record| record.payload == append.payload)
                .map(|record| record.offset)
                .collect();
            if offsets.len() > 1 {
                mismatches.push(Mismatch::Duplicate {
                    node,
                    action: append.action.id,
                    offsets: offsets.clone(),
                });
            }
            let offset = offsets.first().copied()?;
            let _: bool = explained.insert(offset);
            if by_offset
                .get(&offset)
                .is_some_and(|record| &record.headers != append.headers)
            {
                mismatches.push(Mismatch::Headers {
                    node,
                    action: append.action.id,
                    offset,
                });
            }
            Some(offset)
        };
        for (offset, append) in self.placed(partition) {
            match by_offset.get(&offset) {
                None => mismatches.push(Mismatch::Missing {
                    node,
                    action: append.action.id,
                    offset,
                }),
                Some(record) if record.payload != append.payload => {
                    mismatches.push(Mismatch::Divergent {
                        node,
                        action: append.action.id,
                        offset,
                        observed: record.payload.clone(),
                    });
                }
                Some(_) => {}
            }
            let _: Option<u64> = locate(append, mismatches);
        }
        let unsettled: Vec<(ActionId, Option<u64>)> = self
            .unsettled(partition)
            .map(|append| (append.action.id, locate(append, mismatches)))
            .collect();
        for record in &observation.records {
            if !explained.contains(&record.offset) {
                mismatches.push(Mismatch::Unexplained {
                    node,
                    offset: record.offset,
                    payload: record.payload.clone(),
                });
            }
        }
        unsettled
    }
}

/// Outcome counts, completion order and the settlement of every unknown
/// effect, for the test report.
impl Display for Ledger {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let count = |matches: fn(&Outcome) -> bool| {
            self.actions
                .iter()
                .filter(|action| matches(&action.outcome))
                .count()
        };
        let mut completed: Vec<&Action> = self
            .actions
            .iter()
            .filter(|action| action.completed.is_some())
            .collect();
        completed.sort_by_key(|action| action.completed);
        let in_submission_order = completed
            .windows(2)
            .all(|pair| pair[0].submitted < pair[1].submitted);
        let boots: BTreeSet<u32> = self
            .actions
            .iter()
            .map(|action| action.target.boot)
            .collect();
        let entry_nodes: BTreeSet<usize> = self
            .actions
            .iter()
            .map(|action| action.target.entry_node)
            .collect();
        write!(
            formatter,
            "branch {} holds {} actions over boots {boots:?} through entry nodes {entry_nodes:?}: {} persisted, {} replicated, {} metadata commits, {} refused, {} unknown, completions {} submission order",
            self.branch,
            self.actions.len(),
            count(|outcome| matches!(
                outcome,
                Outcome::Acknowledged {
                    class: AcknowledgementClass::Persisted,
                    ..
                }
            )),
            count(|outcome| matches!(
                outcome,
                Outcome::Acknowledged {
                    class: AcknowledgementClass::Replicated,
                    ..
                }
            )),
            count(|outcome| matches!(
                outcome,
                Outcome::Acknowledged {
                    class: AcknowledgementClass::MetadataCommit,
                    ..
                }
            )),
            count(|outcome| matches!(outcome, Outcome::Refused { .. })),
            count(|outcome| matches!(outcome, Outcome::Unknown { .. })),
            if in_submission_order {
                "follow"
            } else {
                "break"
            },
        )?;
        for action in &self.actions {
            match (&action.outcome, &action.resolution) {
                (Outcome::Refused { error }, _) => {
                    write!(
                        formatter,
                        ", {} on {} refused: {error}",
                        action.id, action.target.build
                    )?;
                }
                (Outcome::Unknown { reason }, resolution) => {
                    write!(
                        formatter,
                        ", {} on {} unknown ({reason}) ",
                        action.id, action.target.build
                    )?;
                    match resolution {
                        Some(Resolution::Present { offset, evidence }) => write!(
                            formatter,
                            "settled present at offset {offset} by boot {} on nodes {:?} after reading {} records",
                            evidence.boot, evidence.nodes, evidence.records_read
                        )?,
                        Some(Resolution::Absent { evidence }) => write!(
                            formatter,
                            "settled absent by boot {} on nodes {:?} after reading {} records",
                            evidence.boot, evidence.nodes, evidence.records_read
                        )?,
                        None => write!(formatter, "still unsettled")?,
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl Display for ActionId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "action {}.{}", self.branch, self.sequence)
    }
}

impl From<Durability> for AcknowledgementClass {
    fn from(durability: Durability) -> Self {
        match durability {
            Durability::Persisted => Self::Persisted,
            Durability::Replicated => Self::Replicated,
        }
    }
}

impl Mismatch {
    /// A mismatch that a node still catching up after a restart can show.
    pub(super) const fn is_lag(&self) -> bool {
        matches!(self, Self::Missing { .. } | Self::Disagreement { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AcknowledgementClass, ActionId, Divergence, Effect, Evidence, Ledger, Mismatch,
        Observation, ObservedRecord, PartitionKey, Resolution, TargetIncarnation,
    };
    use iggy_common::UserHeaders;

    const PARTITION: PartitionKey = PartitionKey {
        stream: 1,
        topic: 1,
        partition: 0,
    };

    #[test]
    fn given_an_acknowledged_append_when_another_payload_holds_its_offset_should_report_divergence()
    {
        let mut ledger = Ledger::new();
        let first = append(&mut ledger, "first", Some(0));

        let mismatches = ledger
            .reconcile(PARTITION, 1, &[observation(0, &[(0, "other")])])
            .expect_err("a different payload at offset 0");

        assert_eq!(
            mismatches,
            vec![
                Mismatch::Divergent {
                    node: 0,
                    action: first,
                    offset: 0,
                    observed: b"other".to_vec(),
                },
                Mismatch::Unexplained {
                    node: 0,
                    offset: 0,
                    payload: b"other".to_vec(),
                },
            ]
        );
    }

    #[test]
    fn given_two_payloads_at_one_offset_when_reconciling_should_refuse_the_duplicate() {
        let mut ledger = Ledger::new();
        append(&mut ledger, "expected", Some(0));
        let records = [(0, "other"), (0, "expected")];
        let mismatches = ledger
            .reconcile(PARTITION, 1, &[observation(0, &records)])
            .expect_err("duplicate offset");
        assert_eq!(
            mismatches,
            vec![Mismatch::DuplicateOffset { node: 0, offset: 0 }]
        );
        assert!(!mismatches[0].is_lag());
    }

    #[test]
    fn given_an_unknown_append_when_every_node_reads_it_once_should_settle_it_present() {
        let mut ledger = Ledger::new();
        append(&mut ledger, "acknowledged", Some(0));
        let unknown = append(&mut ledger, "unknown", None);
        assert_eq!(ledger.next_offset(PARTITION), None);
        let records = [(0, "acknowledged"), (1, "unknown")];

        let reconciliation = ledger
            .reconcile(
                PARTITION,
                1,
                &[observation(0, &records), observation(1, &records)],
            )
            .expect("both nodes agree");
        ledger.resolve(reconciliation);

        assert_eq!(
            ledger.action(unknown).resolution,
            Some(Resolution::Present {
                offset: 1,
                evidence: Evidence {
                    boot: 1,
                    nodes: vec![0, 1],
                    records_read: 2,
                },
            })
        );
        assert_eq!(ledger.next_offset(PARTITION), Some(2));
    }

    #[test]
    fn given_an_unknown_append_when_no_node_reads_it_should_settle_it_absent() {
        let mut ledger = Ledger::new();
        append(&mut ledger, "acknowledged", Some(0));
        let unknown = append(&mut ledger, "unknown", None);

        let reconciliation = ledger
            .reconcile(PARTITION, 2, &[observation(0, &[(0, "acknowledged")])])
            .expect("an absent unknown effect is valid");
        ledger.resolve(reconciliation);

        assert!(matches!(
            ledger.action(unknown).resolution,
            Some(Resolution::Absent { .. })
        ));
        assert_eq!(ledger.next_offset(PARTITION), Some(1));
    }

    #[test]
    fn given_an_unknown_append_when_nodes_disagree_should_refuse_to_settle_it() {
        let mut ledger = Ledger::new();
        let unknown = append(&mut ledger, "unknown", None);

        let mismatches = ledger
            .reconcile(
                PARTITION,
                1,
                &[observation(0, &[(0, "unknown")]), observation(1, &[])],
            )
            .expect_err("the nodes disagree");

        assert_eq!(
            mismatches,
            vec![Mismatch::Disagreement {
                action: unknown,
                present_on: vec![0],
                absent_on: vec![1],
            }]
        );
        assert_eq!(ledger.action(unknown).resolution, None);
    }

    #[test]
    fn given_a_payload_at_two_offsets_when_reconciling_should_report_a_duplicate() {
        let mut ledger = Ledger::new();
        let unknown = append(&mut ledger, "retried", None);

        let mismatches = ledger
            .reconcile(
                PARTITION,
                1,
                &[observation(0, &[(0, "retried"), (1, "retried")])],
            )
            .expect_err("one action appended twice");

        assert_eq!(
            mismatches,
            vec![
                Mismatch::Duplicate {
                    node: 0,
                    action: unknown,
                    offsets: vec![0, 1],
                },
                Mismatch::Unexplained {
                    node: 0,
                    offset: 1,
                    payload: b"retried".to_vec(),
                },
            ]
        );
    }

    #[test]
    fn given_two_branches_when_both_append_after_the_fork_should_report_each_reused_offset() {
        let mut later = Ledger::new();
        append(&mut later, "shared", Some(0));
        let mut restored = later.fork(1);
        let later_append = append(&mut later, "later", Some(1));
        let restored_append = append(&mut restored, "restored", Some(1));

        assert_eq!(
            restored.divergence(&later, PARTITION),
            vec![Divergence {
                offset: 1,
                ours: restored_append,
                theirs: later_append,
            }]
        );
        assert_ne!(restored_append, later_append);
    }

    fn append(ledger: &mut Ledger, payload: &str, offset: Option<u64>) -> ActionId {
        let id = ledger.submit(
            Effect::Append {
                partition: PARTITION,
                payload: payload.as_bytes().to_vec(),
                headers: UserHeaders::new(),
            },
            TargetIncarnation {
                boot: 0,
                build: "candidate".to_owned(),
                entry_node: 0,
            },
        );
        match offset {
            Some(offset) => ledger.acknowledge(id, AcknowledgementClass::Persisted, Some(offset)),
            None => ledger.abandon(id, "the reply was lost".to_owned()),
        }
        id
    }

    fn observation(node: usize, records: &[(u64, &str)]) -> Observation {
        Observation {
            node,
            records: records
                .iter()
                .map(|(offset, payload)| ObservedRecord {
                    offset: *offset,
                    timestamp: *offset,
                    payload: payload.as_bytes().to_vec(),
                    headers: UserHeaders::new(),
                })
                .collect(),
        }
    }
}
