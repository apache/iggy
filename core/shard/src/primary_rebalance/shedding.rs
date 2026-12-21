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

//! An overloaded node gives up the partition primaries it leads, with the
//! pass that a node that leaves runs, and takes them again once it recovered.

use super::{
    HANDOFF_NODES, HeartbeatAnswers, PrimaryHandoff, partition_kept_up, partition_log_ready,
};
use crate::IggyShard;
use consensus::PartitionsHandle;
use iggy_binary_protocol::CommitReplyEntry;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::IggyPartition;
use server_common::sharding::IggyNamespace;
use std::time::{Duration, Instant};

/// How long an overloaded shard waits after a pass before it looks for
/// partitions that elections gave it since.
pub const SHED_PASS_INTERVAL: Duration = Duration::from_secs(5);

/// How long the drain of one handoff of an overloaded shard may take. Its pump
/// runs each step of the drain late, and clients keep sending to the partition
/// until the view changes, so the drain outlasts the grant of a node that
/// leaves and the primary never moves.
pub(super) const SHED_GRANT_TIMEOUT: Duration = Duration::from_secs(10);

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The state after a pass visited every partition and its view changes
    /// ended: an overloaded node passes again later, a node that leaves is done.
    pub(super) fn ended_primary_handoff(
        &self,
        shedding: bool,
        requested: u32,
        now: Instant,
    ) -> PrimaryHandoff {
        if shedding {
            tracing::info!(
                shard = self.id,
                requested,
                "ended a primary handoff of this overloaded shard"
            );
            return PrimaryHandoff::Shed {
                next_pass: now + SHED_PASS_INTERVAL,
            };
        }
        tracing::info!(
            shard = self.id,
            requested,
            "ended the primary handoff of this shard before shutdown"
        );
        PrimaryHandoff::Done
    }

    /// Start a pass over the partitions this shard leads while the node is
    /// overloaded, and stop passing once it recovered. A node that leaves
    /// keeps its own pass.
    pub(crate) fn tick_primary_shedding(&self) {
        let overloaded = self.node_overloaded();
        let mut handoff = self.primary_handoff.borrow_mut();
        let now = self.bus.monotonic_now();
        let pass_due = match &*handoff {
            PrimaryHandoff::Off => overloaded,
            PrimaryHandoff::Shed { next_pass } => {
                if !overloaded {
                    *handoff = PrimaryHandoff::Off;
                    return;
                }
                now >= *next_pass
            }
            PrimaryHandoff::Walking { shedding: true, .. } => {
                if !overloaded {
                    tracing::info!(
                        shard = self.id,
                        "stopped the primary handoff of this shard: the node recovered"
                    );
                    *handoff = PrimaryHandoff::Off;
                }
                return;
            }
            PrimaryHandoff::Walking {
                shedding: false, ..
            }
            | PrimaryHandoff::Done => return,
        };
        if !pass_due {
            return;
        }
        let led = self.local_primaries();
        if led.is_empty() {
            *handoff = PrimaryHandoff::Shed {
                next_pass: now + SHED_PASS_INTERVAL,
            };
            return;
        }
        tracing::info!(
            shard = self.id,
            partitions = led.len(),
            "began a primary handoff of this shard: the node is overloaded"
        );
        *handoff = PrimaryHandoff::Walking {
            shedding: true,
            answers_due_at: self.heartbeat_answers_due_at(&led),
            remaining: led.into(),
            handed_off: Vec::new(),
            given: Box::new([0; HANDOFF_NODES]),
            leaving: 0,
            answers: HeartbeatAnswers::default(),
        };
    }

    /// What asked for the primary transfer of `namespace`, as logs name it.
    pub(super) fn primary_transfer_origin(&self, namespace: IggyNamespace) -> &'static str {
        match &*self.primary_handoff.borrow() {
            PrimaryHandoff::Walking {
                shedding,
                handed_off,
                ..
            } if handed_off.iter().any(|(handed, _)| *handed == namespace) => {
                if *shedding {
                    "overload"
                } else {
                    "shutdown"
                }
            }
            PrimaryHandoff::Off
            | PrimaryHandoff::Walking { .. }
            | PrimaryHandoff::Done
            | PrimaryHandoff::Shed { .. } => "coordinator",
        }
    }

    pub(super) fn local_primaries(&self) -> Vec<IggyNamespace> {
        let partitions = self.plane.partitions();
        partitions
            .namespaces()
            .filter(|namespace| {
                partitions
                    .peek_by_ns(namespace)
                    .is_some_and(|partition| partition.consensus().is_primary())
            })
            .copied()
            .collect()
    }

    /// What every partition of this node shares when a primary asks for a
    /// handoff.
    pub(crate) fn node_handoff_state(&self) -> NodeHandoffState {
        NodeHandoffState {
            overloaded: self.node_overloaded(),
            leaving: self.is_leaving(),
            probation: self.primary_probation(),
        }
    }
}

/// The node-wide part of the answer to a partition handoff. It is read from
/// every shard of the node, so a batch of heartbeats reads it once.
#[derive(Debug, Clone, Copy)]
pub struct NodeHandoffState {
    pub overloaded: bool,
    leaving: bool,
    probation: bool,
}

impl NodeHandoffState {
    /// Whether the node turns down every partition handoff.
    pub(crate) const fn refuses_handoffs(self) -> bool {
        self.overloaded || self.leaving
    }

    pub(crate) const fn metadata_reply_flags(self) -> u8 {
        if self.refuses_handoffs() {
            CommitReplyEntry::LEAVING
        } else {
            0
        }
    }

    /// A healthy copy can still decline primaryship until the node recovers from overload or probation.
    pub(crate) fn partition_reply_flags<B: MessageBus, SB: SuperblockStore>(
        self,
        partition: &IggyPartition<B, SB>,
    ) -> u8 {
        // A commit announced by this heartbeat may still await application. Only its absence matters.
        if self.leaving
            || !partition_log_ready(partition)
            || partition.repair().is_some()
            || !partition.holds_known_commits()
        {
            CommitReplyEntry::COPY_UNAVAILABLE | CommitReplyEntry::LEAVING
        } else if self.overloaded || !partition_kept_up(partition, self.probation) {
            CommitReplyEntry::LEAVING
        } else {
            0
        }
    }
}
