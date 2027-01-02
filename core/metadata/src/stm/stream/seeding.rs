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

#![expect(
    clippy::expect_used,
    reason = "the seed helpers build fixtures for tests and the simulator, and a seed that does \
              not apply is a broken fixture that must stop the run"
)]

use crate::stm::ApplyContext;
use crate::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use crate::stm::stream::{Streams, StreamsCommand};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
    WireClusterAction, WireMovePartition,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{WireIdentifier, WireName, WireOptions};
use iggy_common::{IggyTimestamp, MATERIALIZED_SEGMENTS_FLOOR};

use server_common::sharding::IggyNamespace;

impl Streams {
    /// Name of the stream that [`Self::seed_namespace`] creates at `slab`.
    #[must_use]
    pub fn seeded_stream_name(slab: usize) -> String {
        format!("sim-stream-{slab}")
    }

    /// Name of the topic that [`Self::seed_namespace`] creates at `slab` under
    /// stream slab `stream_slab`.
    #[must_use]
    pub fn seeded_topic_name(stream_slab: usize, slab: usize) -> String {
        format!("sim-topic-{stream_slab}-{slab}")
    }

    /// Create stream slabs `0..=stream_slab`, skipping those already present.
    fn seed_stream_slabs(&self, stream_slab: usize) {
        for slab in 0..=stream_slab {
            if self.read(|inner| inner.items.contains(slab)) {
                continue;
            }
            self.inner
                .try_apply(StreamsCommand::CreateStream(
                    CreateStreamRequest {
                        name: WireName::new(Self::seeded_stream_name(slab))
                            .expect("sim stream name is valid"),
                        options: WireOptions::empty(),
                    },
                    IggyTimestamp::from(1),
                    ApplyContext::default(),
                ))
                .expect("sim stream seed applies on the metadata writer");
        }
    }

    /// Create topic slabs `0..=topic_slab` under `stream_slab`, skipping those
    /// already present. Only the last slab receives `target_partitions`.
    fn seed_topic_slabs(
        &self,
        stream_slab: usize,
        topic_slab: usize,
        target_partitions: &[CreatedPartitionAssignment],
        durability: iggy_common::Durability,
    ) {
        let stream_wire =
            WireIdentifier::numeric(u32::try_from(stream_slab).expect("sim stream slab fits u32"));
        for slab in 0..=topic_slab {
            let present = self.read(|inner| {
                inner
                    .items
                    .get(stream_slab)
                    .is_some_and(|stream| stream.topics.contains(slab))
            });
            if present {
                continue;
            }
            let partitions = if slab == topic_slab {
                target_partitions.to_vec()
            } else {
                Vec::new()
            };
            let replication_factor = partitions
                .first()
                .filter(|partition| !partition.members.is_empty())
                .map(|partition| {
                    u32::try_from(partition.members.len()).expect("member count fits u32")
                });
            self.inner
                .try_apply(StreamsCommand::CreateTopicWithAssignments(
                    CreateTopicWithAssignmentsRequest {
                        request: CreateTopicRequest {
                            stream_id: stream_wire.clone(),
                            partitions_count: u32::try_from(partitions.len())
                                .expect("sim partition count fits u32"),
                            name: WireName::new(Self::seeded_topic_name(stream_slab, slab))
                                .expect("sim topic name is valid"),
                            options: iggy_common::TopicCreateOptions {
                                durability,
                                consumer_offset_durability: durability,
                                replication_factor,
                                ..Default::default()
                            }
                            .to_wire()
                            .expect("valid simulator durability options"),
                        },
                        derived_options: WireOptions::empty(),
                        partitions,
                        initial_segments_count: MATERIALIZED_SEGMENTS_FLOOR,
                    },
                    IggyTimestamp::from(1),
                    ApplyContext::default(),
                ))
                .expect("sim topic seed applies on the metadata writer");
        }
    }

    /// Seed the stream / topic / partition that `namespace` denotes straight
    /// into the STM so a simulator or test namespace resolves without driving
    /// the metadata consensus + reconciler chain (which the simulator does not
    /// wire).
    ///
    /// Slab keys are handed out in creation order, so landing on stream slab
    /// `s` / topic slab `t` means creating every slab below it too; those
    /// fillers carry no partitions and are inert. Each level is skipped when
    /// already present, so seeding sibling partitions of one topic adds only
    /// the missing partition. Mirrors [`Users::ensure_root_user`](crate::stm::user::Users::ensure_root_user): a seed
    /// helper that bypasses consensus, never a production runtime path.
    ///
    /// `created_view` supplies each seeded assignment's initial view;
    /// see [`Partition::created_view`](super::Partition::created_view).
    ///
    /// # Panics
    /// Panics if the apply is attempted on a reader handle rather than the
    /// writer (never for the simulator's writer-backed STM), or if a slab id
    /// exceeds the `u32` wire identifier space.
    pub fn seed_namespace(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
    ) {
        self.seed_namespace_with_durability(
            namespace,
            consensus_group_id,
            created_view,
            iggy_common::Durability::Persisted,
        );
    }

    /// [`Self::seed_namespace`] with the topic's message and consumer-offset
    /// durability set to `durability`. Only a topic the call creates takes it.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    pub fn seed_namespace_with_durability(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
        durability: iggy_common::Durability,
    ) {
        self.seed_namespace_on(namespace, consensus_group_id, created_view, durability, &[]);
    }

    /// [`Self::seed_namespace_with_durability`] storing the partitions on
    /// `members`, in member order, with a topic whose replication factor is
    /// their count. Empty `members` seeds the every-node layout.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    pub fn seed_namespace_on(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
        durability: iggy_common::Durability,
        members: &[u8],
    ) {
        let stream_slab = namespace.stream_id();
        let topic_slab = namespace.topic_id();
        let partition_id =
            u32::try_from(namespace.partition_id()).expect("sim partition id fits u32");
        let stream_wire = || {
            WireIdentifier::numeric(u32::try_from(stream_slab).expect("sim stream slab fits u32"))
        };
        let topic_wire =
            || WireIdentifier::numeric(u32::try_from(topic_slab).expect("sim topic slab fits u32"));
        // Filler partitions created to keep the id range dense get the group id
        // their own namespace would carry, so the addressed one keeps the
        // caller's value.
        let sibling_group_id = |id: u32| {
            if id == partition_id {
                consensus_group_id
            } else {
                IggyNamespace::new(stream_slab, topic_slab, id as usize).inner()
            }
        };

        // Only the addressed topic carries partitions; the fillers below it
        // exist purely to advance the slab counter. Ids are absolute on the
        // topic-create command, but the additive path below can only append
        // above the current maximum, so seed the whole dense range up front and
        // leave no gap for a later sibling to fall into.
        let target_partitions: Vec<_> = (0..=partition_id)
            .map(|id| CreatedPartitionAssignment {
                initial_view: created_view,
                partition_id: id,
                consensus_group_id: sibling_group_id(id),
                members: members.to_vec(),
            })
            .collect();
        self.seed_stream_slabs(stream_slab);
        self.seed_topic_slabs(stream_slab, topic_slab, &target_partitions, durability);

        if self.created_revision_for_namespace(namespace).is_some() {
            return;
        }
        // Sibling partition of a topic seeded by an earlier call. Ids on this
        // command are relative to `max(existing) + 1`, so append the whole run
        // up to the addressed id rather than the single id itself.
        let base = self.read(|inner| {
            inner
                .items
                .get(stream_slab)
                .and_then(|stream| stream.topics.get(topic_slab))
                .and_then(|topic| topic.partitions.iter().map(|partition| partition.id).max())
                .map_or(0, |highest| highest + 1)
        });
        let base = u32::try_from(base).expect("sim partition base fits u32");
        let partitions = (base..=partition_id)
            .map(|id| CreatedPartitionAssignment {
                initial_view: created_view,
                partition_id: id - base,
                consensus_group_id: sibling_group_id(id),
                members: members.to_vec(),
            })
            .collect::<Vec<_>>();
        self.inner
            .try_apply(StreamsCommand::CreatePartitionsWithAssignments(
                CreatePartitionsWithAssignmentsRequest {
                    request: CreatePartitionsRequest {
                        stream_id: stream_wire(),
                        topic_id: topic_wire(),
                        partitions_count: u32::try_from(partitions.len())
                            .expect("sim partition count fits u32"),
                    },
                    partitions,
                },
                IggyTimestamp::from(1),
                ApplyContext::default(),
            ))
            .expect("sim partition seed applies on the metadata writer");
    }

    /// Start moving the partition that [`Self::seed_namespace_on`] stored on
    /// static nodes to `target_nodes`, as committed static disk reports and a
    /// committed `MovePartition` do at ops `first_op` and on. Every node of
    /// `static_roster` binds disk `0x10 + slot`.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`], or if metadata refuses the move.
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_partition_move(
        &self,
        namespace: IggyNamespace,
        static_roster: u32,
        target_nodes: &[u8],
        first_op: u64,
    ) {
        let server = |metadata_op| ApplyContext {
            metadata_op,
            ..ApplyContext::default()
        };
        let mut op = first_op;
        for slot in (0..CLUSTER_NODE_SLOTS).filter(|slot| static_roster & (1 << slot) != 0) {
            self.seed_cluster_report(
                ReportClusterTransitionRequest::BindStaticDisk {
                    slot,
                    incarnation: 0x10 + u128::from(slot),
                },
                op,
            );
            op += 1;
        }
        let movement = ManageClusterResolvedRequest {
            static_roster,
            request: ManageClusterRequest {
                request_id: u128::from(op),
                expected_revision: self.read(|inner| inner.cluster.revision),
                action: WireClusterAction::MovePartition(WireMovePartition {
                    stream_id: u32::try_from(namespace.stream_id()).expect("sim stream fits u32"),
                    topic_id: u32::try_from(namespace.topic_id()).expect("sim topic fits u32"),
                    partition_id: u32::try_from(namespace.partition_id())
                        .expect("sim partition fits u32"),
                    target_nodes: target_nodes.to_vec(),
                    primary_node: target_nodes[0],
                }),
            },
        };
        self.inner
            .try_apply(StreamsCommand::ManageClusterResolved(
                movement,
                IggyTimestamp::from(1),
                server(op),
            ))
            .expect("sim move seed applies on the metadata writer");
        assert!(
            self.requires_epoch_routes(namespace),
            "metadata refused the seeded move"
        );
    }

    /// Open a maintenance window on `node` of `static_roster` as the
    /// committed `ManageClusterResolved` at metadata op `metadata_op`.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`], or if metadata refuses the window.
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_maintenance(&self, node: u8, static_roster: u32, metadata_op: u64) {
        let maintenance = ManageClusterResolvedRequest {
            static_roster,
            request: ManageClusterRequest {
                request_id: u128::from(metadata_op),
                expected_revision: self.read(|inner| inner.cluster.revision),
                action: WireClusterAction::MaintainNode { node },
            },
        };
        self.inner
            .try_apply(StreamsCommand::ManageClusterResolved(
                maintenance,
                IggyTimestamp::from(1),
                ApplyContext {
                    metadata_op,
                    ..ApplyContext::default()
                },
            ))
            .expect("sim maintenance seed applies on the metadata writer");
        assert!(
            self.read(|inner| inner.cluster.maintained_nodes()) & (1_u32 << node) != 0,
            "metadata refused the seeded maintenance window"
        );
    }

    /// Delete the topic of `namespace` straight through the STM and complete
    /// its lifecycle fence so a follow-up [`Self::seed_namespace`] recreates
    /// the same slab slot with a higher `created_revision`.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_delete_topic(&self, namespace: IggyNamespace) {
        let stream_id = WireIdentifier::numeric(
            u32::try_from(namespace.stream_id()).expect("sim stream slab fits u32"),
        );
        let topic_id = WireIdentifier::numeric(
            u32::try_from(namespace.topic_id()).expect("sim topic slab fits u32"),
        );
        let op = self.read(|inner| inner.revision).saturating_add(1);
        self.inner
            .try_apply(StreamsCommand::DeleteTopic(
                DeleteTopicRequest {
                    stream_id,
                    topic_id,
                },
                IggyTimestamp::from(1),
                ApplyContext {
                    metadata_op: op,
                    ..ApplyContext::default()
                },
            ))
            .expect("sim topic delete applies on the metadata writer");
        let intent = self.read(|inner| inner.lifecycle_intents.get(&op).cloned());
        if let Some(intent) = intent {
            let completions: Vec<_> = intent
                .partitions
                .iter()
                .enumerate()
                .map(|(index, partition)| LifecycleCompletion {
                    topic_id: partition.topic_id,
                    partition_id: partition.partition_id,
                    partition_op: u64::try_from(index).expect("partition index fits u64") + 1,
                })
                .collect();
            self.inner
                .try_apply(StreamsCommand::CompleteLifecycle(
                    CompleteLifecycleRequest::new(op, intent.stream_id, completions)
                        .expect("sim lifecycle completion request is valid"),
                    IggyTimestamp::from(1),
                    ApplyContext {
                        metadata_op: op.saturating_add(1),
                        ..ApplyContext::default()
                    },
                ))
                .expect("sim lifecycle completion applies on the metadata writer");
        }
    }

    /// Apply `report` as the committed `ReportClusterTransition` at metadata
    /// op `metadata_op`. Metadata can refuse the report, so the caller reads
    /// the state that it expects.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_cluster_report(&self, report: ReportClusterTransitionRequest, metadata_op: u64) {
        self.inner
            .try_apply(StreamsCommand::ReportClusterTransition(
                report,
                IggyTimestamp::from(1),
                ApplyContext {
                    metadata_op,
                    ..ApplyContext::default()
                },
            ))
            .expect("sim cluster report applies on the metadata writer");
    }
}
