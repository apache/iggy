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

use crate::actions::{Model, holds};
use crate::headers::{CopyHistory, Kind};
use crate::spec::{SOURCE, TARGET, UserDurability};
use crate::state::World;
use std::fmt;

/// A broken property. History violations come from the independent record of
/// commits, promise violations from what a guard is supposed to establish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    /// Two different prepares committed at one op.
    Conflict { op: u64, first: Kind, second: Kind },
    /// The source group committed an op above its committed handover point.
    WriteBeyondCut { op: u64 },
    /// No node holds the body of a committed op the contract protects.
    LostHistory { op: u64, kind: Kind },
    /// A disk records entry without the installed state it promises.
    EnteredWithoutInstall { node: u8 },
    /// A replica believes an entry durable that its disk does not hold.
    DurableBeliefWithoutDisk { node: u8, op: u64 },
}

impl Violation {
    #[must_use]
    pub const fn is_history(&self) -> bool {
        matches!(
            self,
            Self::Conflict { .. } | Self::WriteBeyondCut { .. } | Self::LostHistory { .. }
        )
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict { op, first, second } => {
                write!(
                    formatter,
                    "op {op} committed as {first} and later as {second}"
                )
            }
            Self::WriteBeyondCut { op } => write!(
                formatter,
                "source group committed op {op} above its committed handover point"
            ),
            Self::LostHistory { op, kind } => {
                write!(
                    formatter,
                    "committed {kind} at op {op} has no remaining copy"
                )
            }
            Self::EnteredWithoutInstall { node } => write!(
                formatter,
                "node {node} recorded entry without the installed state through the cut"
            ),
            Self::DurableBeliefWithoutDisk { node, op } => write!(
                formatter,
                "node {node} believes op {op} durable but its disk holds something else"
            ),
        }
    }
}

impl Model<'_> {
    #[must_use]
    pub fn violations(&self, world: &World) -> Vec<Violation> {
        let mut found = Vec::new();
        if let Some((op, first, second)) = world.history.conflicting_commit {
            found.push(Violation::Conflict {
                op,
                first: self.table.kind(first),
                second: self.table.kind(second),
            });
        }
        self.history_violations(world, &mut found);
        self.promise_violations(world, &mut found);
        found
    }

    fn history_violations(&self, world: &World, found: &mut Vec<Violation>) {
        let op_cut = self.spec.op_cut();
        let cut_committed = world.history.committed[usize::try_from(op_cut - 1).expect("fits")]
            .is_some_and(|header| self.table.kind(header) == Kind::Handover);
        for (&(incarnation, offset), &acknowledged) in &world.history.acknowledged {
            let op = offset + 1;
            for replica in &world.nodes {
                if replica.memory.commit < op || !replica.up {
                    continue;
                }
                if let Some(entry) = replica.memory.entry(op)
                    && entry.body
                    && entry.header != acknowledged
                    && self.table.header(entry.header).partition_incarnation == incarnation
                {
                    found.push(Violation::Conflict {
                        op,
                        first: self.table.kind(acknowledged),
                        second: self.table.kind(entry.header),
                    });
                }
            }
        }
        for (index, committed) in world.history.committed.iter().enumerate() {
            let Some(header) = *committed else {
                continue;
            };
            let op = index as u64 + 1;
            if cut_committed && op > op_cut && world.history.committed_in[index] == Some(SOURCE) {
                found.push(Violation::WriteBeyondCut { op });
            }
            let kind = self.table.kind(header);
            let protected = match kind {
                Kind::Handover | Kind::Confirm => true,
                Kind::User | Kind::LateUser => {
                    self.spec.user_durability == UserDurability::Persisted
                        || (cut_committed && op <= op_cut)
                }
            };
            if protected && !world.nodes.iter().any(|node| holds(node, op, header)) {
                found.push(Violation::LostHistory { op, kind });
            }
        }
    }

    fn promise_violations(&self, world: &World, found: &mut Vec<Violation>) {
        let op_cut = self.spec.op_cut();
        for (index, node) in world.nodes.iter().enumerate() {
            let id = u8::try_from(index).expect("node fits");
            if node.retired {
                continue;
            }
            if node.disk.epoch == Some(TARGET)
                && node.disk.history == CopyHistory::Recorded
                && !(1..=op_cut).all(|op| {
                    node.disk.damaged_body == Some(op)
                        || node.disk.entry(op).is_some_and(|(_, body)| body)
                })
            {
                found.push(Violation::EnteredWithoutInstall { node: id });
            }
            if !node.up {
                continue;
            }
            for (slot, entry) in node.memory.log.iter().enumerate() {
                let Some(entry) = entry else {
                    continue;
                };
                if entry.durable && node.disk.log[slot] != Some((entry.header, entry.body)) {
                    found.push(Violation::DurableBeliefWithoutDisk {
                        node: id,
                        op: slot as u64 + 1,
                    });
                }
            }
        }
    }

    /// The move finished: the confirmation committed and every source-only
    /// copy retired. Or a cancel request won the cut, so the source committed
    /// an ordinary op there and kept serving.
    #[must_use]
    pub fn succeeded(&self, world: &World) -> bool {
        let committed = |op: u64| {
            world.history.committed[usize::try_from(op - 1).expect("fits")]
                .map(|header| self.table.kind(header))
        };
        let op_cut = self.spec.op_cut();
        let reopened = committed(op_cut) == Some(Kind::LateUser)
            && world.history.committed_in[usize::try_from(op_cut - 1).expect("fits")]
                == Some(SOURCE);
        if world.coordinator.cancelled && reopened {
            return true;
        }
        committed(self.spec.op_confirm()) == Some(Kind::Confirm)
            && world.nodes.iter().enumerate().all(|(index, node)| {
                let id = u8::try_from(index).expect("node fits");
                !self.spec.is_source(id) || self.spec.is_target(id) || node.retired
            })
    }
}
