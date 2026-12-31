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

use crate::invariants::Violation;
use crate::spec::{DEPLOYMENTS, FIRST_DESTINATION, GROUPS, ORIGINAL, Spec, VOTERS};
use strum::{Display, EnumIter};

/// Boots of one voter the signature bitmap can name.
pub const VOTER_BOOTS: usize = 4;
/// Owner terms and target boots the stop bitmap can name.
pub const STOP_SLOTS: u8 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Decision {
    Abort,
    Grant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VoterStatus {
    Up,
    /// Crashed with its disk intact. Restarts with a new boot.
    Down,
    /// Gone for good with its disk.
    Lost,
}

/// One frozen source metadata voter and its copy of the decision slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Voter {
    pub status: VoterStatus,
    pub boot: u8,
    pub view: u8,
    /// View of the log this voter holds, as a view change compares them.
    pub log_view: u8,
    /// The prepared decision in the log.
    pub entry: Option<Decision>,
    /// An unsynced backup write. Only `entry` has been acknowledged.
    pub pending: Option<Decision>,
    /// Volatile knowledge that the entry committed. A crash keeps it only once applied.
    pub commit_known: bool,
    /// Applied and durable, so it survives a restart and log rotation.
    pub applied: Option<Decision>,
}

/// Lifecycle of one partition group on one deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    Absent,
    /// Private destination state for an attempt, closed to applications.
    Staging {
        generation: u8,
    },
    /// Admits application writes. Global admission alone cannot stop it.
    Serving,
    Sealed {
        generation: u8,
    },
    Cancelled {
        generation: u8,
    },
    /// Permanently sealed by a Grant.
    Granted {
        generation: u8,
    },
    Retired,
}

/// Seal or terminal outcome a group persists next to its generation floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Disposition {
    Undecided,
    Sealed { generation: u8 },
    Aborted,
    Granted,
}

/// One acknowledged application write, named by who accepted it and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Write {
    pub deployment: u8,
    pub generation: u8,
}

/// Records of one group: the baseline followed by acknowledged writes in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Content {
    pub baseline: bool,
    pub captured: u8,
    pub writes: [Option<Write>; 2],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Group {
    pub phase: Phase,
    pub content: Content,
    pub floor: u8,
    pub disposition: Disposition,
    /// The generation and cut admitted for this write. A restart drops it.
    pub in_flight: Option<(u8, Content)>,
    /// Highest generation whose import receipt is durable.
    pub progress: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stage {
    Idle,
    Importing,
    Closed,
    Prepared,
    Accepted,
    Opened,
    Reprovisioned,
}

/// Destination metadata for its current attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Target {
    pub stage: Stage,
    pub generation: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Selection {
    Reserved,
    Source,
    Target,
}

/// The compare-and-set record outside both deployments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Record {
    pub selection: Selection,
    pub generation: u8,
}

/// Source metadata for the current attempt. Only the decision slot is replicated voter by voter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Metadata {
    pub sealing: bool,
    pub manifest: bool,
    pub voters: [Voter; VOTERS],
    /// Prepares sent, bit per view and decision. Delivery is volatile and may never happen.
    pub prepares: u16,
    /// Commit notices sent, bit per view.
    pub commits: u8,
}

/// The supervising coordinator and its synchronized journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Coordinator {
    pub up: bool,
    /// Owner term recorded in the journal.
    pub term: u8,
    /// The coordinator's durable decision intent, separate from competing network requests.
    pub intent: Option<Decision>,
    /// Replies from the current attempt, durable only after archival.
    pub signatures: u32,
    /// Certificate archived outside both deployments for the current attempt.
    pub archive: Option<Decision>,
    /// A successful status read of the opened destination by this coordinator.
    pub verified: bool,
    /// Volatile belief drawn from a timeout. Only a disabled guard acts on it.
    pub inferred_abort: bool,
    /// Durable cancellation receipts per source group.
    pub cancelled: [bool; GROUPS],
    /// Owner term of the last restart dispatch.
    pub dispatched: Option<u8>,
}

/// The destination process the coordinator restarts after import closure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Process {
    pub up: bool,
    pub boot: u8,
    /// Booted again after import closure, so it serves only verified state.
    pub restarted: bool,
}

/// An image started on either the recorded source disk or a separate disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Restored {
    Absent,
    Isolated,
    /// The original disk serves through its existing source groups.
    Source,
    /// An independent writable copy is a distinct owner.
    Serving,
}

/// An immutable object the source owns and the destination import references.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SharedObject {
    pub present: bool,
    pub source_reference: bool,
    pub destination_reference: bool,
}

/// Messages are never removed, so any of them can arrive late, twice or never.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Network {
    /// Decision requests, bit per generation and decision.
    pub requests: u8,
    /// Seal commands, bit per generation and group.
    pub seals: u8,
    /// Captured ranges for the importer, bit per generation and group.
    pub imports: u8,
    /// Archived Grant proofs, bit per generation.
    pub proofs: u8,
    /// Stop dispatches, bit per owner term and target boot.
    pub stops: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Budget {
    pub voter_crashes: u8,
    pub voter_losses: u8,
    pub suspicions: u8,
    pub coordinator_crashes: u8,
    pub group_restarts: u8,
    pub target_crashes: u8,
    pub restores: u8,
    pub timeouts: u8,
    pub late_aborts: u8,
}

/// Independent record of what happened, never advanced by what a participant
/// believes. Indexed by `generation - 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ledger {
    pub sources: [u8; 2],
    pub destinations: [u8; 2],
    /// Deployment holding application authority.
    pub owner: u8,
    /// Source content each attempt must reproduce, per group.
    pub cuts: [[Content; GROUPS]; 2],
    pub sealed: [[bool; GROUPS]; 2],
    pub cancelled: [[bool; GROUPS]; 2],
    /// Decision durable on a write quorum of one view, whoever knows it.
    pub committed: [Option<Decision>; 2],
    /// Deployment that acknowledged the one write of each attempt.
    pub acknowledged: [Option<u8>; 2],
    pub captured: u8,
    pub breach: Option<Violation>,
    pub promise: Option<Violation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct World {
    pub generation: u8,
    pub groups: [[Group; GROUPS]; DEPLOYMENTS],
    pub targets: [Target; DEPLOYMENTS],
    pub record: Record,
    pub metadata: Metadata,
    pub coordinator: Coordinator,
    pub process: Process,
    pub restored: Restored,
    pub object: SharedObject,
    pub network: Network,
    pub budget: Budget,
    pub ledger: Ledger,
}

impl Content {
    pub const EMPTY: Self = Self {
        baseline: false,
        captured: 0,
        writes: [None; 2],
    };
    pub const BASELINE: Self = Self {
        baseline: true,
        captured: 0,
        writes: [None; 2],
    };

    #[must_use]
    pub fn contains(self, write: Write) -> bool {
        self.writes.contains(&Some(write))
    }

    /// Appends `write`, or returns `false` when the bounded history is full.
    pub fn append(&mut self, write: Write) -> bool {
        let Some(slot) = self.writes.iter_mut().find(|slot| slot.is_none()) else {
            return false;
        };
        *slot = Some(write);
        true
    }
}

impl Group {
    const fn new(phase: Phase, content: Content) -> Self {
        Self {
            phase,
            content,
            floor: 0,
            disposition: Disposition::Undecided,
            in_flight: None,
            progress: 0,
        }
    }
}

impl Voter {
    pub const FRESH: Self = Self {
        status: VoterStatus::Up,
        boot: 0,
        view: 0,
        log_view: 0,
        entry: None,
        pending: None,
        commit_known: false,
        applied: None,
    };
}

impl Metadata {
    pub const FRESH: Self = Self {
        sealing: false,
        manifest: false,
        voters: [Voter::FRESH; VOTERS],
        prepares: 0,
        commits: 0,
    };
}

impl World {
    /// Attempt 1 reserved with capture running: the original source serves,
    /// the first destination stages privately and the captured ranges flow.
    #[must_use]
    pub fn initial(spec: &Spec) -> Self {
        let serving = Group::new(Phase::Serving, Content::BASELINE);
        let staging = Group::new(Phase::Staging { generation: 1 }, Content::EMPTY);
        let absent = Group::new(Phase::Absent, Content::EMPTY);
        let idle = Target {
            stage: Stage::Idle,
            generation: 0,
        };
        let mut targets = [idle; DEPLOYMENTS];
        targets[usize::from(FIRST_DESTINATION)] = Target {
            stage: Stage::Importing,
            generation: 1,
        };
        Self {
            generation: 1,
            groups: [[serving; GROUPS], [staging; GROUPS], [absent; GROUPS]],
            targets,
            record: Record {
                selection: Selection::Reserved,
                generation: 1,
            },
            metadata: Metadata::FRESH,
            coordinator: Coordinator {
                up: true,
                term: 0,
                intent: None,
                signatures: 0,
                archive: None,
                verified: false,
                inferred_abort: false,
                cancelled: [false; GROUPS],
                dispatched: None,
            },
            process: Process {
                up: true,
                boot: 0,
                restarted: false,
            },
            restored: Restored::Absent,
            object: SharedObject {
                present: spec.shared_object,
                source_reference: spec.shared_object,
                destination_reference: false,
            },
            network: Network {
                requests: 0,
                seals: 0,
                imports: generation_bits(1),
                proofs: 0,
                stops: 0,
            },
            budget: Budget {
                voter_crashes: spec.bounds.voter_crashes,
                voter_losses: spec.bounds.voter_losses,
                suspicions: spec.bounds.suspicions,
                coordinator_crashes: spec.bounds.coordinator_crashes,
                group_restarts: spec.bounds.group_restarts,
                target_crashes: spec.bounds.target_crashes,
                restores: spec.bounds.restores,
                timeouts: 1,
                late_aborts: 1,
            },
            ledger: Ledger {
                sources: [ORIGINAL; 2],
                destinations: [FIRST_DESTINATION; 2],
                owner: ORIGINAL,
                cuts: [[Content::BASELINE; GROUPS]; 2],
                sealed: [[false; GROUPS]; 2],
                cancelled: [[false; GROUPS]; 2],
                committed: [None; 2],
                acknowledged: [None; 2],
                captured: 0,
                breach: None,
                promise: None,
            },
        }
    }

    #[must_use]
    pub const fn slot(&self) -> usize {
        self.generation as usize - 1
    }

    #[must_use]
    pub const fn source(&self) -> u8 {
        self.ledger.sources[self.slot()]
    }

    #[must_use]
    pub const fn destination(&self) -> u8 {
        self.ledger.destinations[self.slot()]
    }

    #[must_use]
    pub const fn group(&self, deployment: u8, group: usize) -> &Group {
        &self.groups[deployment as usize][group]
    }

    pub const fn group_mut(&mut self, deployment: u8, group: usize) -> &mut Group {
        &mut self.groups[deployment as usize][group]
    }

    #[must_use]
    pub const fn target(&self, deployment: u8) -> &Target {
        &self.targets[deployment as usize]
    }

    pub const fn target_mut(&mut self, deployment: u8) -> &mut Target {
        &mut self.targets[deployment as usize]
    }

    #[must_use]
    pub const fn cut(&self, generation: u8, group: usize) -> Content {
        self.ledger.cuts[generation as usize - 1][group]
    }

    #[must_use]
    pub const fn requested(&self, generation: u8, decision: Decision) -> bool {
        self.network.requests & decision_bit(generation, decision) != 0
    }

    /// The record selects a terminal outcome for the current attempt.
    #[must_use]
    pub fn decided(&self) -> bool {
        self.record.generation == self.generation && self.record.selection != Selection::Reserved
    }

    /// Distinct voters, or distinct voter boots, that signed `decision`.
    #[must_use]
    pub fn signers(&self, decision: Decision, per_boot: bool) -> usize {
        (0..VOTERS)
            .map(|voter| {
                let boots = (0..VOTER_BOOTS)
                    .filter(|boot| {
                        self.coordinator.signatures & signature_bit(voter, *boot, decision) != 0
                    })
                    .count();
                if per_boot {
                    boots
                } else {
                    usize::from(boots > 0)
                }
            })
            .sum()
    }
}

#[must_use]
pub const fn generation_bits(generation: u8) -> u8 {
    0b11 << ((generation - 1) * 2)
}

#[must_use]
pub const fn group_bit(generation: u8, group: usize) -> u8 {
    1 << ((generation as usize - 1) * GROUPS + group)
}

#[must_use]
pub const fn decision_bit(generation: u8, decision: Decision) -> u8 {
    1 << ((generation as usize - 1) * 2 + decision as usize)
}

#[must_use]
pub const fn prepare_bit(view: u8, decision: Decision) -> u16 {
    1 << (view as usize * 2 + decision as usize)
}

#[must_use]
pub const fn signature_bit(voter: usize, boot: usize, decision: Decision) -> u32 {
    1 << ((voter * VOTER_BOOTS + boot) * 2 + decision as usize)
}

#[must_use]
pub const fn stop_bit(term: u8, boot: u8) -> u16 {
    1 << (term * STOP_SLOTS + boot)
}
