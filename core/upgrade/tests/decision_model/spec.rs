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

use strum::{Display, EnumIter};

/// Partition groups every deployment holds.
pub const GROUPS: usize = 2;
/// Frozen source metadata voters.
pub const VOTERS: usize = 3;
/// `quorum_replication(3)` of the consensus crate, also the signer quorum of the initial profile.
pub const QUORUM: usize = 2;
/// The original source, the first destination and the destination of an outbound second attempt.
pub const DEPLOYMENTS: usize = 3;
pub const ORIGINAL: u8 = 0;
pub const FIRST_DESTINATION: u8 = 1;
pub const SECOND_DESTINATION: u8 = 2;

/// A safety check of the migration protocol. Each one is disabled alone to
/// show the explorer finds the error it prevents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Guard {
    /// The final source manifest commits only after every group ordered its seal.
    ManifestAfterEverySeal,
    /// The importer publishes progress only after the imported data is durable.
    ProgressAfterData,
    /// Cancellation persists the floor and the aborted disposition in every group, sealed or not.
    CancellationTombstone,
    /// The source metadata rejects an Abort once a Grant applied.
    GrantFinal,
    /// Abort effects need the archived Abort certificate, never a timeout.
    AbortNeedsProof,
    /// An import applies only while the destination import phase is open.
    ImportClosure,
    /// A stop dispatch takes effect only for the boot it names under the current owner term.
    DispatchFenced,
    /// A restored image serves only with the authority of the external record.
    RestoreNeedsRecord,
    /// Cleanup erases a shared object only when nothing references it.
    EraseUnreferenced,
    /// A voter signs only a decision it applied from its committed log.
    SignAppliedDecision,
    /// A certificate counts each frozen voter once across boots.
    DistinctSigners,
    /// A certificate needs a replication quorum of signers, not every voter.
    SignerQuorum,
    /// Survivors establish a committed decision through view change and repair.
    RecoverCommittedDecision,
    /// A source group persists its sealed disposition together with its generation floor.
    DispositionWithFloor,
    /// Seals and imports at or below the generation floor are refused.
    GenerationFloor,
    /// The destination accepts a proof only after the external record selects it.
    AcceptAfterSelection,
    /// A repeated Grant returns the original receipt without reinstalling data.
    GrantReplayIdempotent,
    /// The source retires only after the destination opened and served a write.
    RetireAfterVerification,
}

/// Fault budgets and search limits. Budgets are assumptions, the view and
/// state limits cut the search short and mark the frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Highest metadata view an election may start.
    pub views: u8,
    pub voter_crashes: u8,
    /// Voters lost permanently, at most one of three.
    pub voter_losses: u8,
    /// Elections started while the incumbent primary still serves.
    pub suspicions: u8,
    pub coordinator_crashes: u8,
    /// Partition group restarts, which drop in-flight import writes.
    pub group_restarts: u8,
    pub target_crashes: u8,
    /// Startups of an old source backup.
    pub restores: u8,
    /// States expanded before the search stops as incomplete.
    pub states_max: usize,
}

/// One migration scenario.
#[derive(Debug, Clone)]
pub struct Spec {
    pub name: &'static str,
    /// Successive attempts, one or two. The second follows the first outcome:
    /// a retry into the same destination after Abort, an outbound move from
    /// the opened destination after Grant.
    pub generations: u8,
    pub bounds: Bounds,
    pub disabled: Option<Guard>,
    /// The coordinator restarts the destination after import closure through stop dispatches.
    pub dispatch: bool,
    /// The destination import of group 0 references an immutable object the source owns.
    pub shared_object: bool,
}

impl Spec {
    /// A fault-free single attempt.
    #[must_use]
    pub const fn reference(name: &'static str) -> Self {
        Self {
            name,
            generations: 1,
            bounds: Bounds {
                views: 0,
                voter_crashes: 0,
                voter_losses: 0,
                suspicions: 0,
                coordinator_crashes: 0,
                group_restarts: 0,
                target_crashes: 0,
                restores: 0,
                states_max: 4_000_000,
            },
            disabled: None,
            dispatch: false,
            shared_object: false,
        }
    }

    #[must_use]
    pub fn guarded(&self, guard: Guard) -> bool {
        self.disabled != Some(guard)
    }

    #[must_use]
    pub fn disabling(&self, guard: Guard) -> Self {
        let mut spec = self.clone();
        spec.disabled = Some(guard);
        spec
    }
}
