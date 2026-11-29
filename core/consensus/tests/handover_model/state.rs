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

use crate::headers::{CopyHistory, HeaderId, Vote};
use crate::spec::{SOURCE, Spec};
use std::collections::{BTreeMap, BTreeSet};
use strum::Display;

/// Replica status in the group the node currently serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display)]
#[strum(serialize_all = "snake_case")]
pub enum Status {
    Normal,
    ViewChange,
    /// Restarted or lost storage, waiting for a `StartView` or a state transfer.
    Recovering,
    /// Holds no voting position. Stages the target copy.
    Learner,
}

/// One log entry. `body` says the bytes are held, `durable` that the write
/// completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Entry {
    pub header: HeaderId,
    pub body: bool,
    pub durable: bool,
}

/// What survives a restart.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Disk {
    /// Index `op - 1`. A slot without a body holds only the header.
    pub log: Vec<Option<(HeaderId, bool)>>,
    /// The voter configuration this disk entered. `None` for a learner.
    pub epoch: Option<u8>,
    pub view: u32,
    pub log_view: u32,
    pub commit: u64,
    /// Entry evidence: the disk recorded that the handover point committed.
    pub cut_committed: bool,
    /// Local copy generation. A wipe or reinstall starts a new one.
    pub generation: u8,
    /// The node detected storage loss and must not vote on what it lost.
    pub history: CopyHistory,
    pub damaged_body: Option<u64>,
}

/// An outstanding write. Completes against the generation it was issued in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Write {
    pub generation: u8,
    pub entries: Vec<(u64, HeaderId, bool)>,
}

/// Volatile replica state, cleared by a crash.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent consensus evidence is part of the explored state"
)]
pub struct Memory {
    pub status: Status,
    pub epoch: Option<u8>,
    pub view: u32,
    pub log_view: u32,
    pub commit: u64,
    pub log: Vec<Option<Entry>>,
    pub untrusted: bool,
    /// Lost storage it may have acknowledged from. Votes untrusted until repaired.
    pub recovering: bool,
    pub rejoined: bool,
    pub cut_committed: bool,
    /// Per op, the member bitmask that acknowledged it in the current view.
    pub acks: Vec<u32>,
    /// Votes the candidate of the current view collected, by member.
    pub votes: Vec<Option<Vote>>,
    pub write: Option<Write>,
    /// The life this node registered for each node, as the production peer
    /// registry holds an incarnation. Empty after a restart.
    pub known: Vec<Option<u8>>,
    /// The challenge outstanding for each node, by mint order.
    pub challenges: Vec<Option<u8>>,
    /// Highest view this life sent any vote for in its current configuration,
    /// placeholders included.
    pub voted: u32,
    /// The recovery view floor, bound once every other voter answered.
    pub floor: Option<u32>,
    pub fresh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Node {
    pub up: bool,
    /// Boots of this node, standing for the incarnation its frames carry.
    pub life: u8,
    pub retired: bool,
    pub disk: Disk,
    pub memory: Memory,
}

/// Messages are never removed, so any of them can be delivered late, twice,
/// out of order or never.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Message {
    Prepare {
        epoch: u8,
        view: u32,
        header: HeaderId,
    },
    PrepareOk {
        epoch: u8,
        view: u32,
        header: HeaderId,
        member: u8,
    },
    Commit {
        epoch: u8,
        view: u32,
        commit: u64,
    },
    DoViewChange(Vote),
    StartView {
        epoch: u8,
        view: u32,
        log: Vec<HeaderId>,
        commit: u64,
    },
    /// The committed cut, headers through the handover point.
    Install {
        log: Vec<HeaderId>,
    },
    /// One body a retained source serves for the cut.
    Body {
        header: HeaderId,
    },
    /// The coordinator's request that the source reopen the cut. A source
    /// primary acts on it when it proposes, so it is never delivered alone.
    Cancel,
    /// The answer of `from`'s `life` to the registration challenge `to` sent it.
    Registration {
        to: u8,
        from: u8,
        challenge: u8,
        life: u8,
    },
}

/// What the coordinator recorded.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Coordinator {
    /// The coordinator sent [`Message::Cancel`].
    pub cancelled: bool,
}

/// Independent append-only history. Advanced only by commits, never by what a
/// replica reports about its progress.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct History {
    pub conflicting_commit: Option<(u64, HeaderId, HeaderId)>,
    /// First header committed at each op, `op - 1`.
    pub committed: Vec<Option<HeaderId>>,
    /// Epoch in which each op first committed.
    pub committed_in: Vec<Option<u8>>,
    /// Producer acknowledgements, by partition incarnation and user offset.
    /// One incarnation mirrors `committed`. The key keeps offsets apart across a re-creation.
    pub acknowledged: BTreeMap<(u64, u64), HeaderId>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Budget {
    pub stage_expirations: u8,
    pub crashes: u8,
    pub storage_losses: u8,
    /// Registration challenges minted so far, so each one is unique.
    pub challenges_minted: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct World {
    pub nodes: Vec<Node>,
    pub network: BTreeSet<Message>,
    pub coordinator: Coordinator,
    pub history: History,
    pub budget: Budget,
}

impl Memory {
    #[must_use]
    pub fn empty(spec: &Spec) -> Self {
        let ops = usize::try_from(spec.op_max()).expect("op fits");
        let members = usize::from(spec.source.len().max(spec.target.len()));
        Self {
            status: Status::Learner,
            epoch: None,
            view: 0,
            log_view: 0,
            commit: 0,
            log: vec![None; ops],
            untrusted: false,
            recovering: false,
            rejoined: false,
            cut_committed: false,
            acks: vec![0; ops],
            votes: vec![None; members],
            write: None,
            known: vec![None; spec.nodes()],
            challenges: vec![None; spec.nodes()],
            voted: 0,
            floor: None,
            fresh: false,
        }
    }

    #[must_use]
    pub fn head(&self) -> u64 {
        self.log
            .iter()
            .rposition(Option::is_some)
            .map_or(0, |index| index as u64 + 1)
    }

    #[must_use]
    pub fn entry(&self, op: u64) -> Option<&Entry> {
        let index = usize::try_from(op.checked_sub(1)?).ok()?;
        self.log.get(index)?.as_ref()
    }

    pub fn entry_mut(&mut self, op: u64) -> Option<&mut Entry> {
        let index = usize::try_from(op.checked_sub(1)?).ok()?;
        self.log.get_mut(index)?.as_mut()
    }

    pub fn set_entry(&mut self, op: u64, entry: Option<Entry>) {
        let index = usize::try_from(op - 1).expect("op fits");
        self.log[index] = entry;
    }

    pub fn truncate_above(&mut self, op: u64) {
        let keep = usize::try_from(op).expect("op fits");
        for slot in self.log.iter_mut().skip(keep) {
            *slot = None;
        }
    }

    pub fn reset_view_state(&mut self) {
        self.acks.fill(0);
        self.votes.fill(None);
    }
}

impl Disk {
    #[must_use]
    pub fn empty(spec: &Spec) -> Self {
        Self {
            log: vec![None; usize::try_from(spec.op_max()).expect("op fits")],
            epoch: None,
            view: 0,
            log_view: 0,
            commit: 0,
            cut_committed: false,
            generation: 0,
            history: CopyHistory::Recorded,
            damaged_body: None,
        }
    }

    #[must_use]
    pub fn entry(&self, op: u64) -> Option<(HeaderId, bool)> {
        let index = usize::try_from(op.checked_sub(1)?).ok()?;
        *self.log.get(index)?
    }
}

impl World {
    /// Static bootstrap of the source group plus idle target-only nodes.
    #[must_use]
    pub fn initial(spec: &Spec) -> Self {
        let mut nodes = Vec::with_capacity(spec.nodes());
        for node in 0..spec.nodes() {
            let node = u8::try_from(node).expect("node fits");
            let mut disk = Disk::empty(spec);
            let mut memory = Memory::empty(spec);
            for (peer, known) in memory.known.iter_mut().enumerate() {
                if peer != usize::from(node) {
                    *known = Some(0);
                }
            }
            if spec.is_source(node) {
                disk.epoch = Some(SOURCE);
                memory.epoch = Some(SOURCE);
                memory.status = Status::Normal;
            }
            if spec.unbuilt.contains(&node) {
                disk.history = CopyHistory::Unbuilt;
                memory.status = Status::Recovering;
            }
            nodes.push(Node {
                up: spec.is_source(node) || spec.is_target(node),
                life: 0,
                retired: false,
                disk,
                memory,
            });
        }
        let ops = usize::try_from(spec.op_max()).expect("op fits");
        Self {
            nodes,
            network: BTreeSet::new(),
            coordinator: Coordinator { cancelled: false },
            history: History {
                conflicting_commit: None,
                committed: vec![None; ops],
                committed_in: vec![None; ops],
                acknowledged: BTreeMap::new(),
            },
            budget: Budget {
                stage_expirations: spec.stage_expirations,
                crashes: spec.bounds.crashes,
                storage_losses: spec.bounds.storage_losses,
                challenges_minted: 0,
            },
        }
    }

    #[must_use]
    pub fn node(&self, node: u8) -> &Node {
        &self.nodes[usize::from(node)]
    }

    pub fn node_mut(&mut self, node: u8) -> &mut Node {
        &mut self.nodes[usize::from(node)]
    }
}
