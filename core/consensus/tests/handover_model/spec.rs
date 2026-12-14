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

use consensus::{ReplicaSet, quorum_nack_prepare, quorum_replication, quorum_view_change};
use strum::{Display, EnumIter};

/// Configuration epoch of the group before the move.
pub const SOURCE: u8 = 0;
/// Configuration epoch of the group after the move.
pub const TARGET: u8 = 1;

/// A safety check of the handover. Each one is disabled alone to show the
/// explorer finds the error it prevents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Guard {
    /// A target that has not durably entered casts no vote, empty vote, absence nack or ack.
    UnenteredExcluded,
    /// The source configuration appends nothing after a committed handover point.
    SealAfterCut,
    /// A target enters only once every header and body through the cut is durable.
    EntryAfterDurableInstall,
    /// A write completion marks durable only the exact entry it wrote.
    CompletionMatchesEntry,
    /// A source copy retires only after the confirmation has `E + f` durable witnesses.
    RetireAfterConfirmation,
    /// A retirement witness holds every body through the confirmation, not only headers.
    WitnessHoldsBodies,
    /// Prepares, acks, commits and votes count only in the configuration that sent them.
    VotesBoundToConfiguration,
    /// The handover point is acknowledged only once it and every predecessor are durable.
    HandoverDurable,
    /// A source offers the cut to targets only once it knows the cut committed.
    InstallCommittedCut,
    /// A cancel request takes effect only through what the source commits at
    /// the cut. Replicas keep serving the move until then.
    CancelSettledByCut,
    /// A replica that lost storage takes the donor's whole log and votes
    /// untrusted until it holds every body of the view it adopted.
    LostStorageUntrusted,
    /// A replica knows it lost storage, so it never comes back as a fresh voter.
    StorageLossDetected,
    /// A vote counts only from the sender life its receiver registered.
    StaleVotesRefused,
    /// Registering a peer from a recovery reply clears the challenge
    /// outstanding for it, so an earlier life's late answer cannot register.
    FillClearsChallenge,
    /// A replica acknowledges no prepare in a view below one it voted for in this life.
    VotedViewFencesAcks,
    /// Registering a peer's new life unseats every vote seated from its earlier life.
    NewLifeUnseatsVotes,
    /// A primary whose unfenced members, itself included, fall short of a write
    /// quorum steps down, so every backup votes for the next view.
    RefusalLeavesView,
}

/// How ordinary writes reach a replica's acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display)]
#[strum(serialize_all = "snake_case")]
pub enum UserDurability {
    /// Acknowledged once buffered. A restart can lose it, as `replicated` allows today.
    Replicated,
    /// Acknowledged once durable.
    Persisted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFault {
    WholeDisk,
    DataBlock,
}

/// Search limits. Hitting one marks the state as part of the unexplored frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// View changes allowed in each configuration beyond its first view.
    pub view_changes: u32,
    /// Process crashes across the whole run.
    pub crashes: u8,
    /// Detected storage losses across the whole run.
    pub storage_losses: u8,
    /// States explored before the search stops as incomplete.
    pub states_max: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessagePruning {
    Enabled,
    Disabled,
}

/// One partition moving from `source` to `target`.
#[derive(Debug, Clone)]
pub struct Spec {
    pub name: &'static str,
    pub source: ReplicaSet,
    pub target: ReplicaSet,
    /// Node that leads the first target view. Distinct from the source primary
    /// in the reference scenarios.
    pub target_primary: u8,
    /// Ordinary appends before the cut, zero or one.
    pub user_appends: u8,
    pub user_durability: UserDurability,
    /// Additional failures the retirement policy must survive, `f` in `E + f`.
    pub retirement_margin: usize,
    pub bounds: Bounds,
    pub disabled: Option<Guard>,
    pub pruning: MessagePruning,
    /// Let the coordinator ask the source to reopen the cut at any time.
    pub cancellation: bool,
    /// Issue and complete each write as two steps, so a stale completion exists.
    pub split_writes: bool,
    pub storage_fault: StorageFault,
    pub stage_expirations: u8,
    /// Let any voter suspect a live primary. Off, a view change starts only
    /// when the primary of the voter's view is down or not serving it, which
    /// is a perfect failure detector: no deposed primary still sends.
    pub spontaneous_view_changes: bool,
    /// Source members that never built the partition, so they hold no history
    /// record and wait for a state transfer.
    pub unbuilt: Vec<u8>,
}

impl Spec {
    #[must_use]
    pub fn reference(name: &'static str, source: &[u8], target: &[u8], target_primary: u8) -> Self {
        Self {
            name,
            source: ReplicaSet::new(source).expect("valid source set"),
            target: ReplicaSet::new(target).expect("valid target set"),
            target_primary,
            user_appends: 1,
            user_durability: UserDurability::Persisted,
            retirement_margin: 0,
            bounds: Bounds {
                view_changes: 1,
                crashes: 1,
                storage_losses: 0,
                states_max: 4_000_000,
            },
            disabled: None,
            pruning: MessagePruning::Enabled,
            cancellation: false,
            split_writes: false,
            storage_fault: StorageFault::WholeDisk,
            stage_expirations: 0,
            spontaneous_view_changes: false,
            unbuilt: Vec::new(),
        }
    }

    #[must_use]
    pub fn guarded(&self, guard: Guard) -> bool {
        self.disabled != Some(guard)
    }

    #[must_use]
    pub const fn configuration(&self, epoch: u8) -> &ReplicaSet {
        if epoch == SOURCE {
            &self.source
        } else {
            &self.target
        }
    }

    /// Physical identities in the union of both configurations, counted apart
    /// from either group's size.
    #[must_use]
    pub fn nodes(&self) -> usize {
        let highest = self
            .source
            .nodes()
            .iter()
            .chain(self.target.nodes())
            .copied()
            .max()
            .unwrap_or(0);
        usize::from(highest) + 1
    }

    #[must_use]
    pub fn union_size(&self) -> usize {
        let mut seen = [false; consensus::REPLICAS_MAX];
        for node in self.source.nodes().iter().chain(self.target.nodes()) {
            seen[usize::from(*node)] = true;
        }
        seen.iter().filter(|present| **present).count()
    }

    #[must_use]
    pub const fn op_cut(&self) -> u64 {
        self.user_appends as u64 + 1
    }

    #[must_use]
    pub const fn op_confirm(&self) -> u64 {
        self.op_cut() + 1
    }

    #[must_use]
    pub const fn op_max(&self) -> u64 {
        self.op_confirm()
    }

    /// First view of `epoch`. The target starts at the view its designated
    /// primary leads, so no election precedes the confirmation.
    #[must_use]
    pub fn start_view(&self, epoch: u8) -> u32 {
        if epoch == SOURCE {
            0
        } else {
            u32::from(
                self.target
                    .member(self.target_primary)
                    .expect("target primary is a target member"),
            )
        }
    }

    #[must_use]
    pub fn last_view(&self, epoch: u8) -> u32 {
        self.start_view(epoch) + self.bounds.view_changes
    }

    #[must_use]
    pub const fn write_quorum(&self, epoch: u8) -> usize {
        quorum_replication(self.configuration(epoch).len())
    }

    #[must_use]
    pub const fn election_quorum(&self, epoch: u8) -> usize {
        quorum_view_change(self.configuration(epoch).len())
    }

    #[must_use]
    pub const fn absence_quorum(&self, epoch: u8) -> usize {
        quorum_nack_prepare(self.configuration(epoch).len())
    }

    /// Durable target witnesses through the confirmation before a source retires.
    #[must_use]
    pub const fn retirement_witnesses(&self) -> usize {
        self.election_quorum(TARGET) + self.retirement_margin
    }

    #[must_use]
    pub fn is_source(&self, node: u8) -> bool {
        self.source.member(node).is_some()
    }

    #[must_use]
    pub fn is_target(&self, node: u8) -> bool {
        self.target.member(node).is_some()
    }

    #[must_use]
    pub fn primary(&self, epoch: u8, view: u32) -> u8 {
        let configuration = self.configuration(epoch);
        let member = u8::try_from(view % u32::from(configuration.len())).expect("member fits");
        configuration.node(member).expect("member in range")
    }
}
