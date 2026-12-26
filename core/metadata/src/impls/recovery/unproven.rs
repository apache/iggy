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

use super::RecoveryError;
use crate::stm::shadow::ShadowTopicRequest;
use crate::stm::stream::StreamsInner;
use iggy_binary_protocol::consensus::{Operation, PrepareHeader};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterResolvedRequest, ReportClusterTransitionRequest, WireClusterAction,
    WireImportStep, WirePlacementStep,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::DeleteStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{WireDecode, WireError, WireIdentifier};
use journal::prepare_journal::PrepareJournal;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};

/// Hints from prepare bodies whose commit is still unknown on this replica.
#[derive(Debug, Default)]
pub struct UnprovenAssignments {
    node: u8,
    namespaces: BTreeMap<IggyNamespace, u64>,
    transitions: Vec<MoveHint>,
    creates: Vec<Creation>,
    deletes: Vec<(u64, WireIdentifier)>,
    unresolved: Vec<u64>,
}

#[derive(Debug)]
struct Creation {
    op: u64,
    scope: Scope,
    partitions: Vec<u32>,
}

#[derive(Debug)]
enum Scope {
    New {
        stream: WireIdentifier,
    },
    Grow {
        stream: WireIdentifier,
        topic: WireIdentifier,
    },
    Fixed {
        stream: usize,
        topic: usize,
    },
}

impl Scope {
    fn base(&self, state: &StreamsInner) -> Option<(usize, usize, usize)> {
        // The group id is allocated independently. New topic slots and the
        // base of an extension are chosen by apply, never by the allocator.
        match self {
            Self::New { stream } => {
                let stream = state.resolve_stream_id(stream)?;
                let topic = state.items.get(stream)?.topics.vacant_key();
                Some((stream, topic, 0))
            }
            Self::Grow { stream, topic } => {
                let stream = state.resolve_stream_id(stream)?;
                let topic = state.resolve_topic_id(stream, topic)?;
                let partitions = &state.items.get(stream)?.topics.get(topic)?.partitions;
                let first = partitions
                    .last()
                    .map_or(0, |partition| partition.id.saturating_add(1));
                Some((stream, topic, first))
            }
            Self::Fixed { stream, topic } => Some((*stream, *topic, 0)),
        }
    }
}

#[derive(Debug)]
struct MoveHint {
    op: u64,
    operation_id: u64,
    namespace: u64,
    partition_incarnation: u64,
}

impl UnprovenAssignments {
    /// Resolve possible local namespaces against committed metadata alone.
    ///
    /// The map gives each namespace's earliest prepare. The second result
    /// lists operations with unreadable bodies or unresolved assignments.
    /// No earlier tentative create advances a slab or partition counter.
    #[must_use]
    pub fn local(mut self, state: &StreamsInner) -> (BTreeMap<IggyNamespace, u64>, Vec<u64>) {
        // A delete may free a topic slot or shorten the partition tail before a later create.
        let mut first_delete = BTreeMap::new();
        for (op, stream) in self.deletes {
            if let Some(stream) = state.resolve_stream_id(&stream) {
                let _first = first_delete.entry(stream).or_insert(op);
            }
        }
        let mut assigned = BTreeSet::new();
        for hint in self.creates {
            let Some((stream, topic, first)) = hint.scope.base(state) else {
                self.unresolved.push(hint.op);
                continue;
            };
            if first_delete.get(&stream).is_some_and(|&op| op < hint.op)
                || !assigned.insert((stream, topic, first))
            {
                if !hint.partitions.is_empty() {
                    self.unresolved.push(hint.op);
                }
                continue;
            }
            for relative in hint.partitions {
                let Some(namespace) =
                    IggyNamespace::try_new(stream, topic, first.saturating_add(relative as usize))
                else {
                    self.unresolved.push(hint.op);
                    break;
                };
                let _first = self
                    .namespaces
                    .entry(namespace)
                    .and_modify(|first_op| *first_op = (*first_op).min(hint.op))
                    .or_insert(hint.op);
            }
        }
        let cluster = &state.cluster;
        for hint in self.transitions {
            if cluster
                .moves
                .get(&hint.operation_id)
                .is_some_and(|movement| {
                    movement.namespace == hint.namespace
                        && movement.partition_incarnation == hint.partition_incarnation
                        && movement.target.members.contains(&self.node)
                })
            {
                let _first = self
                    .namespaces
                    .entry(IggyNamespace::from_raw(hint.namespace))
                    .and_modify(|first| *first = (*first).min(hint.op))
                    .or_insert(hint.op);
            }
        }
        self.unresolved.sort_unstable();
        (self.namespaces, self.unresolved)
    }

    pub(super) async fn collect(
        journal: &PrepareJournal,
        headers: &[PrepareHeader],
        node: u8,
        applied: u64,
        last: Option<u64>,
    ) -> Result<Self, RecoveryError> {
        let mut hints = Self {
            node,
            ..Self::default()
        };
        let Some(last) = last.filter(|end| *end > applied) else {
            return Ok(hints);
        };
        for header in headers.iter().filter(|header| {
            header.op > applied
                && header.op <= last
                && matches!(
                    header.operation,
                    Operation::CreateTopicWithAssignments
                        | Operation::CreatePartitionsWithAssignments
                        | Operation::DeleteStream
                        | Operation::DeleteTopic
                        | Operation::DeletePartitions
                        | Operation::ShadowTopic
                        | Operation::ManageClusterResolved
                        | Operation::ReportClusterTransition
                )
        }) {
            let Some(entry) = journal.entry_at(header).await? else {
                hints.unresolved.push(header.op);
                continue;
            };
            if hints.record(header, entry.body()).is_err() {
                hints.unresolved.push(header.op);
            }
        }
        Ok(hints)
    }

    fn record(&mut self, header: &PrepareHeader, body: &[u8]) -> Result<(), WireError> {
        let op = header.op;
        if header.operation == Operation::CreateTopicWithAssignments {
            let create = CreateTopicWithAssignmentsRequest::decode_from(body)?;
            self.created(
                op,
                Scope::New {
                    stream: create.request.stream_id,
                },
                &create.partitions,
            );
        } else if header.operation == Operation::CreatePartitionsWithAssignments {
            let create = CreatePartitionsWithAssignmentsRequest::decode_from(body)?;
            self.created(
                op,
                Scope::Grow {
                    stream: create.request.stream_id,
                    topic: create.request.topic_id,
                },
                &create.partitions,
            );
        } else if header.operation == Operation::DeleteStream {
            self.deletes
                .push((op, DeleteStreamRequest::decode_from(body)?.stream_id));
        } else if header.operation == Operation::DeleteTopic {
            self.deletes
                .push((op, DeleteTopicRequest::decode_from(body)?.stream_id));
        } else if header.operation == Operation::DeletePartitions {
            self.deletes
                .push((op, DeletePartitionsRequest::decode_from(body)?.stream_id));
        } else if header.operation == Operation::ShadowTopic {
            self.shadow(op, ShadowTopicRequest::decode_from(body)?);
        } else if header.operation == Operation::ManageClusterResolved {
            let resolved = ManageClusterResolvedRequest::decode_from(body)?;
            self.management(op, &resolved.request.action);
        } else if header.operation == Operation::ReportClusterTransition {
            let report = ReportClusterTransitionRequest::decode_from(body)?;
            if let ReportClusterTransitionRequest::AdvancePlacement {
                step: WirePlacementStep::Move { namespace, to, .. },
                ..
            } = report
                && to == self.node
            {
                let _first = self
                    .namespaces
                    .entry(IggyNamespace::from_raw(namespace))
                    .or_insert(op);
            }
            if let ReportClusterTransitionRequest::CutCommitted {
                operation_id,
                namespace,
                partition_incarnation,
                ..
            }
            | ReportClusterTransitionRequest::Confirmed {
                operation_id,
                namespace,
                partition_incarnation,
                ..
            }
            | ReportClusterTransitionRequest::Staged {
                operation_id,
                namespace,
                partition_incarnation,
                ..
            } = report
            {
                self.transitions.push(MoveHint {
                    op,
                    operation_id,
                    namespace,
                    partition_incarnation,
                });
            }
        }
        Ok(())
    }

    fn shadow(&mut self, op: u64, shadow: ShadowTopicRequest) {
        let shadow = shadow.into_operation();
        if let ShadowTopicRequest::RemoveTopic { target } = shadow {
            self.deletes
                .push((op, WireIdentifier::numeric(target.stream_id)));
        } else if let ShadowTopicRequest::RemoveStream { stream_id, .. } = shadow {
            self.deletes.push((op, WireIdentifier::numeric(stream_id)));
        } else if let ShadowTopicRequest::AdoptTopic { target, create, .. }
        | ShadowTopicRequest::RestoreTopic { target, create, .. } = shadow
        {
            self.created(
                op,
                Scope::Fixed {
                    stream: target.stream_id as usize,
                    topic: target.topic_id as usize,
                },
                &create.partitions,
            );
        } else if let ShadowTopicRequest::AddPartitions { target, create, .. }
        | ShadowTopicRequest::RestorePartitions { target, create, .. } = shadow
        {
            self.created(
                op,
                Scope::Grow {
                    stream: WireIdentifier::numeric(target.stream_id),
                    topic: WireIdentifier::numeric(target.topic_id),
                },
                &create.partitions,
            );
        }
    }

    fn management(&mut self, op: u64, action: &WireClusterAction) {
        if let WireClusterAction::ImportCatalog(catalog) = action
            && let WireImportStep::Topic(topic) = &catalog.step
        {
            let WireIdentifier::Numeric(stream) = topic.request.stream_id else {
                self.unresolved.push(op);
                return;
            };
            self.created(
                op,
                Scope::Fixed {
                    stream: stream as usize,
                    topic: topic.topic_id as usize,
                },
                &topic.partitions,
            );
        }
        if let WireClusterAction::MovePartition(movement) = action
            && movement.target_nodes.contains(&self.node)
            && let Some(namespace) = IggyNamespace::try_new(
                movement.stream_id as usize,
                movement.topic_id as usize,
                movement.partition_id as usize,
            )
        {
            let _first = self.namespaces.entry(namespace).or_insert(op);
        }
    }

    fn created(&mut self, op: u64, scope: Scope, assignments: &[CreatedPartitionAssignment]) {
        let partitions: Vec<_> = assignments
            .iter()
            .filter(|assignment| {
                assignment.members.is_empty() || assignment.members.contains(&self.node)
            })
            .map(|assignment| assignment.partition_id)
            .collect();
        if !assignments.is_empty() {
            self.creates.push(Creation {
                op,
                scope,
                partitions,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stm::stream::Streams;
    use iggy_binary_protocol::WireEncode;
    use iggy_binary_protocol::requests::cluster::{WireImportCatalog, WireImportTopic};
    use iggy_binary_protocol::requests::topics::CreateTopicRequest;
    use iggy_binary_protocol::{WireName, WireOptions};

    #[test]
    fn given_unproven_deletes_when_resolving_creates_should_skip_reused_slots_in_the_same_stream() {
        let streams = Streams::default();
        streams.seed_namespace(IggyNamespace::new(1, 2, 4), 99, 0);
        streams.seed_namespace(IggyNamespace::new(2, 2, 4), 100, 0);
        let assignment = CreatedPartitionAssignment {
            partition_id: 0,
            consensus_group_id: 700,
            initial_view: 0,
            members: vec![0],
        };
        let mut hints = UnprovenAssignments::default();
        let topic = |stream| Scope::New {
            stream: WireIdentifier::numeric(stream),
        };
        let growth = |stream| Scope::Grow {
            stream: WireIdentifier::numeric(stream),
            topic: WireIdentifier::numeric(2),
        };
        hints.created(1, growth(1), std::slice::from_ref(&assignment));
        hints
            .record(
                &PrepareHeader {
                    op: 2,
                    operation: Operation::DeleteTopic,
                    ..Default::default()
                },
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(1),
                    topic_id: WireIdentifier::numeric(0),
                }
                .to_bytes(),
            )
            .unwrap();
        hints.created(3, topic(1), std::slice::from_ref(&assignment));
        hints.created(4, topic(2), std::slice::from_ref(&assignment));
        hints
            .record(
                &PrepareHeader {
                    op: 5,
                    operation: Operation::DeletePartitions,
                    ..Default::default()
                },
                &DeletePartitionsRequest {
                    stream_id: WireIdentifier::numeric(2),
                    topic_id: WireIdentifier::numeric(2),
                    partitions_count: 1,
                }
                .to_bytes(),
            )
            .unwrap();
        hints.created(6, growth(2), &[assignment]);
        let (namespaces, unresolved) = streams.read(|inner| hints.local(inner));
        assert_eq!(unresolved, [3, 6]);
        assert_eq!(
            namespaces,
            BTreeMap::from([
                (IggyNamespace::new(1, 2, 5), 1),
                (IggyNamespace::new(2, 3, 0), 4)
            ])
        );
    }

    #[test]
    fn given_an_unproven_import_topic_when_inspecting_should_keep_its_explicit_namespace() {
        let mut hints = UnprovenAssignments::default();
        hints.management(
            9,
            &WireClusterAction::ImportCatalog(WireImportCatalog {
                operation_id: 1,
                generation: 2,
                step: WireImportStep::Topic(WireImportTopic {
                    topic_id: 17,
                    created_at_us: 1,
                    request: CreateTopicRequest {
                        stream_id: WireIdentifier::numeric(8),
                        partitions_count: 1,
                        name: WireName::new("prepared").unwrap(),
                        options: WireOptions::empty(),
                    },
                    deleted_up_to_offsets: vec![0; 1],
                    derived_options: WireOptions::empty(),
                    partitions: vec![CreatedPartitionAssignment {
                        partition_id: 0,
                        consensus_group_id: 700,
                        initial_view: 0,
                        members: vec![0, 1, 2],
                    }],
                }),
            }),
        );
        let streams = Streams::default();
        let (namespaces, unresolved) = streams.read(|inner| hints.local(inner));
        assert_eq!(
            namespaces,
            BTreeMap::from([(IggyNamespace::new(8, 17, 0), 9)])
        );
        assert_eq!(unresolved, Vec::<u64>::new());
    }

    #[test]
    fn given_assigned_creates_when_resolving_hints_should_use_committed_slots_and_relative_offsets()
    {
        let streams = Streams::default();
        streams.seed_namespace(IggyNamespace::new(1, 2, 4), 99, 0);
        let mut hints = UnprovenAssignments::default();
        let assignment = |partition_id, members| CreatedPartitionAssignment {
            partition_id,
            consensus_group_id: 700 + u64::from(partition_id),
            initial_view: 0,
            members,
        };
        hints.created(
            4,
            Scope::New {
                stream: WireIdentifier::numeric(1),
            },
            &[assignment(0, vec![0]), assignment(1, vec![1])],
        );
        hints.created(
            5,
            Scope::Grow {
                stream: WireIdentifier::numeric(1),
                topic: WireIdentifier::numeric(2),
            },
            &[assignment(0, vec![0, 1]), assignment(1, vec![])],
        );
        hints.created(
            6,
            Scope::New {
                stream: WireIdentifier::numeric(1),
            },
            &[assignment(0, vec![0])],
        );
        let (namespaces, unresolved) = streams.read(|inner| hints.local(inner));
        assert_eq!(unresolved, [6]);
        assert_eq!(
            namespaces,
            BTreeMap::from([
                (IggyNamespace::new(1, 3, 0), 4),
                (IggyNamespace::new(1, 2, 5), 5),
                (IggyNamespace::new(1, 2, 6), 5)
            ])
        );
        assert!(streams.read(|inner| {
            inner
                .committed_partition(IggyNamespace::new(1, 2, 5))
                .is_none()
        }));
    }
}
