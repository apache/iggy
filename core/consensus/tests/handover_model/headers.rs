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

use crate::spec::Spec;
use aligned_vec::{AVec, ConstAlign};
use consensus::{DvcSuffix, StoredDvc, dvc_blank, dvc_suffix_decode};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};
use strum::{Display, EnumIter, IntoEnumIterator};

/// Index into [`HeaderTable`]. States carry these instead of 256-byte headers.
pub type HeaderId = u8;

const BODY_ALIGN: usize = align_of::<PrepareHeader>();

/// What an entry of the partition log is in the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Kind {
    /// An ordinary append acknowledged to a producer before the cut.
    User,
    /// The source group's terminal handover record.
    Handover,
    /// The target group's first confirmation.
    Confirm,
    /// An ordinary append proposed after a cancellation, above the cut, or by a
    /// target primary whose log lacks the cut.
    LateUser,
    /// A source decision to abandon the authorized move.
    Abandon,
}

/// Every prepare header the scenario can produce, built with the production
/// layout and identity checksum and chained by `parent`.
pub struct HeaderTable {
    headers: Vec<PrepareHeader>,
    kinds: Vec<Kind>,
    parents: Vec<Option<HeaderId>>,
}

impl HeaderTable {
    #[must_use]
    pub fn new(spec: &Spec) -> Self {
        let mut table = Self {
            headers: Vec::new(),
            kinds: Vec::new(),
            parents: Vec::new(),
        };
        let mut previous: Vec<Option<HeaderId>> = vec![None];
        for op in 1..=spec.op_max() {
            let mut current = Vec::new();
            for kind in Kind::iter().filter(|kind| kind_allowed(spec, *kind, op)) {
                for parent in &previous {
                    current.push(Some(table.push(kind, op, *parent)));
                }
            }
            previous = current;
        }
        table
    }

    fn push(&mut self, kind: Kind, op: u64, parent: Option<HeaderId>) -> HeaderId {
        let parent_checksum = parent.map_or(0, |id| self.headers[usize::from(id)].checksum);
        let mut header = PrepareHeader {
            command: Command::Prepare,
            operation: match kind {
                Kind::User | Kind::LateUser => Operation::SendMessages,
                Kind::Handover | Kind::Confirm | Kind::Abandon => Operation::StateMachineCommand,
            },
            op,
            parent: parent_checksum,
            client: kind as u128 + 1,
            checksum_body: kind as u128 + 101,
            request: op,
            timestamp: op,
            group: 1,
            partition_incarnation: 1,
            ..PrepareHeader::default()
        };
        header.checksum = header.identity_checksum();
        let id = HeaderId::try_from(self.headers.len()).expect("header table fits a u8");
        self.headers.push(header);
        self.kinds.push(kind);
        self.parents.push(parent);
        id
    }

    #[must_use]
    pub fn header(&self, id: HeaderId) -> &PrepareHeader {
        &self.headers[usize::from(id)]
    }

    #[must_use]
    pub fn kind(&self, id: HeaderId) -> Kind {
        self.kinds[usize::from(id)]
    }

    #[must_use]
    pub fn op(&self, id: HeaderId) -> u64 {
        self.header(id).op
    }

    #[must_use]
    pub fn parent(&self, id: HeaderId) -> Option<HeaderId> {
        self.parents[usize::from(id)]
    }

    /// The header of `kind` at `op` whose parent is `parent`.
    #[must_use]
    pub fn find(&self, kind: Kind, op: u64, parent: Option<HeaderId>) -> Option<HeaderId> {
        (0..self.headers.len()).find_map(|index| {
            let id = HeaderId::try_from(index).ok()?;
            (self.kinds[index] == kind && self.op(id) == op && self.parents[index] == parent)
                .then_some(id)
        })
    }

    #[must_use]
    pub fn id_of(&self, header: &PrepareHeader) -> Option<HeaderId> {
        self.headers
            .iter()
            .position(|candidate| candidate.checksum == header.checksum)
            .and_then(|index| HeaderId::try_from(index).ok())
    }
}

const fn kind_allowed(spec: &Spec, kind: Kind, op: u64) -> bool {
    let op_cut = spec.op_cut();
    match kind {
        Kind::User => op < op_cut,
        Kind::Handover => op == op_cut,
        Kind::Abandon => spec.cancellation && op == op_cut,
        Kind::Confirm => op == spec.op_confirm(),
        Kind::LateUser => true,
    }
}

/// One slot of a `DoViewChange` suffix before encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SuffixSlot {
    Header { id: HeaderId, present: bool },
    Blank { nack: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CopyHistory {
    Recorded,
    Unbuilt,
    Gone,
}

/// A `DoViewChange` as the model sends it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Vote {
    pub epoch: u8,
    pub view: u32,
    pub member: u8,
    pub log_view: u32,
    pub op: u64,
    pub commit: u64,
    pub untrusted: bool,
    /// Built from the sender's own journal. Unset on the log-less vote of a
    /// replica barred from electing.
    pub scanned: bool,
    /// High-to-low op, as the wire carries it.
    pub slots: Vec<SuffixSlot>,
    /// The sender's life, standing for the incarnation the frame carries.
    pub life: u8,
    pub history: CopyHistory,
}

impl Vote {
    /// Encode through the production suffix layout and decode it back, so the
    /// merge reads exactly what a peer would.
    ///
    /// # Panics
    /// When the production decoder refuses a suffix the model built.
    #[must_use]
    pub fn decode(&self, table: &HeaderTable) -> StoredDvc {
        let suffix = self.suffix(table);
        let mut body: AVec<u8, ConstAlign<BODY_ALIGN>> = AVec::new(BODY_ALIGN);
        body.resize(suffix.encoded_len(), 0);
        suffix.encode_into(&mut body);
        let decoded = dvc_suffix_decode(
            &body,
            self.op,
            suffix.nack_bitset(),
            suffix.present_bitset(),
        )
        .expect("production decoder accepts the model suffix");
        StoredDvc {
            replica: self.member,
            log_view: self.log_view,
            op: self.op,
            commit: self.commit,
            suffix: decoded,
            untrusted_log: self.untrusted,
            log_scanned: self.scanned,
        }
    }

    fn suffix(&self, table: &HeaderTable) -> DvcSuffix {
        let mut headers = Vec::with_capacity(self.slots.len());
        let mut nack_bitset = 0u128;
        let mut present_bitset = 0u128;
        for (index, slot) in self.slots.iter().enumerate() {
            let op = self.op - index as u64;
            match *slot {
                SuffixSlot::Header { id, present } => {
                    let mut header = *table.header(id);
                    header.view = self.log_view;
                    headers.push(header);
                    if present {
                        present_bitset |= 1u128 << index;
                    }
                }
                SuffixSlot::Blank { nack } => {
                    headers.push(dvc_blank(op));
                    if nack {
                        nack_bitset |= 1u128 << index;
                    }
                }
            }
        }
        DvcSuffix::new(headers, nack_bitset, present_bitset)
    }
}
