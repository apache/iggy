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

//! The partition transfers that the coordinator granted lately, so it can
//! tell the view changes they cause from the loss of a primary.

use super::{PROBE_TIMEOUT, TRANSFER_TIMEOUT};
use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use consensus::{MetadataHandle, ReplicaSet};
use iggy_binary_protocol::{PrepareHeader, PrimaryRebalanceHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::{PartitionPlacementView, PartitionPrimaryTransfer};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

/// How long after its grant a transfer still explains a view change.
const GRANT_RETENTION: Duration = TRANSFER_TIMEOUT.saturating_add(PROBE_TIMEOUT);

/// The view that a transfer of the primary of `view` to `target` asks for:
/// the first one after it that `members` give to `target`, as consensus picks
/// it. `None` where consensus refuses the transfer, for a target that is no
/// member or that leads `view` already.
pub(super) fn aimed_view(members: &ReplicaSet, view: u32, target: u8) -> Option<u32> {
    let replicas = u32::from(members.len());
    let target = u32::from(members.member(target)?);
    let distance = (target + replicas - view % replicas) % replicas;
    (distance > 0).then(|| view.checked_add(distance)).flatten()
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// Whether `report` shows the view that the transfer of `plan` asks for,
    /// or a later one, under the voters of `plan`. A view of other voters, or
    /// one below that view, came from an election or a move of the partition
    /// before the transfer ran, so it says nothing about the target.
    pub(super) fn reaches_aimed_view(
        &self,
        plan: &PartitionPrimaryTransfer,
        report: &PartitionPlacementView,
    ) -> bool {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return false;
        };
        let nodes = consensus.replica_count();
        report.configuration_epoch == plan.configuration_epoch
            && metadata
                .mux_stm
                .streams()
                .with_committed_partition(plan.namespace, |partition| {
                    (partition.created_revision == plan.created_revision
                        && partition.configuration_epoch == plan.configuration_epoch)
                        .then(|| partition.replica_set(nodes))
                })
                .flatten()
                .and_then(|members| aimed_view(&members, plan.view, plan.target))
                .is_some_and(|aimed| report.view >= aimed)
    }
}

/// The primary that a transfer takes away: one view of one incarnation of a
/// partition under one voter set. A partition created again or moved to other
/// voters can run through the same view numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CededView {
    namespace: IggyNamespace,
    created_revision: u64,
    configuration_epoch: u64,
    view: u32,
}

impl From<&PartitionPlacementView> for CededView {
    fn from(placement: &PartitionPlacementView) -> Self {
        Self {
            namespace: placement.namespace,
            created_revision: placement.created_revision,
            configuration_epoch: placement.configuration_epoch,
            view: placement.view,
        }
    }
}

impl From<&PartitionPrimaryTransfer> for CededView {
    fn from(plan: &PartitionPrimaryTransfer) -> Self {
        Self {
            namespace: plan.namespace,
            created_revision: plan.created_revision,
            configuration_epoch: plan.configuration_epoch,
            view: plan.view,
        }
    }
}

/// Reads a `PrimaryTransfer` frame.
impl From<&PrimaryRebalanceHeader> for CededView {
    fn from(grant: &PrimaryRebalanceHeader) -> Self {
        Self {
            namespace: IggyNamespace::from_raw(grant.namespace),
            created_revision: grant.created_revision,
            configuration_epoch: grant.configuration_epoch,
            view: grant.partition_view,
        }
    }
}

/// The grants of the last [`GRANT_RETENTION`]. Every changed view of a report
/// looks its partition up here.
#[derive(Default)]
pub(super) struct GrantLog {
    /// How many grants of `expiry` cede each view, by the view that each one
    /// asks for. A transfer that timed out can be granted again before its
    /// first grant expires, to the same target or another.
    ceded: BTreeMap<(CededView, u32), usize>,
    /// The subset of `ceded` whose source answered as not ready when granted,
    /// so a later loss reads the readiness at the grant rather than a stale one.
    shed: BTreeMap<(CededView, u32), usize>,
    /// Oldest first, each with the view it asks for and whether its source shed.
    expiry: VecDeque<(Instant, CededView, u32, bool)>,
}

impl GrantLog {
    /// Note `grant`, a `PrimaryTransfer` frame, of a partition with the voters
    /// `members`. `source_shed` records that its source answered as not ready
    /// when granted. Consensus refuses a transfer with no view to aim at, so
    /// such a grant explains no view change.
    pub(super) fn record_grant(
        &mut self,
        grant: &PrimaryRebalanceHeader,
        members: &ReplicaSet,
        now: Instant,
        source_shed: bool,
    ) {
        if let Some(aimed) = aimed_view(members, grant.partition_view, grant.target) {
            self.record(CededView::from(grant), aimed, now, source_shed);
        }
    }

    pub(super) fn record(
        &mut self,
        ceded: CededView,
        aimed_view: u32,
        now: Instant,
        source_shed: bool,
    ) {
        *self.ceded.entry((ceded, aimed_view)).or_default() += 1;
        if source_shed {
            *self.shed.entry((ceded, aimed_view)).or_default() += 1;
        }
        self.expiry.push_back((now, ceded, aimed_view, source_shed));
    }

    /// Drop the latest grant of `ceded`, which never reached the source.
    pub(super) fn forget(&mut self, ceded: CededView) {
        if let Some(latest) = self
            .expiry
            .iter()
            .rposition(|(_, grant, _, _)| *grant == ceded)
            && let Some((_, _, aimed_view, source_shed)) = self.expiry.remove(latest)
        {
            self.release(ceded, aimed_view, source_shed);
        }
    }

    pub(super) fn expire(&mut self, now: Instant) {
        while let Some(&(granted_at, ceded, aimed_view, source_shed)) = self.expiry.front()
            && now.duration_since(granted_at) > GRANT_RETENTION
        {
            let _: Option<(Instant, CededView, u32, bool)> = self.expiry.pop_front();
            self.release(ceded, aimed_view, source_shed);
        }
    }

    /// Whether a grant explains the change of the view `ceded` to `view`: one
    /// of its transfers asks for `view` or an earlier one. A lower view came
    /// from an election or from a handoff of the source before any transfer
    /// ran.
    pub(super) fn explains(&self, ceded: CededView, view: u32) -> bool {
        self.ceded
            .range((ceded, 0)..=(ceded, view))
            .next()
            .is_some()
    }

    /// Whether a grant that [`Self::explains`] the change of `ceded` to `view`
    /// had a source that answered as not ready when it was granted.
    pub(super) fn explains_shed(&self, ceded: CededView, view: u32) -> bool {
        self.shed.range((ceded, 0)..=(ceded, view)).next().is_some()
    }

    #[cfg(test)]
    pub(super) fn contains(&self, ceded: CededView) -> bool {
        self.explains(ceded, u32::MAX)
    }

    fn release(&mut self, ceded: CededView, aimed_view: u32, source_shed: bool) {
        let key = (ceded, aimed_view);
        if let Some(grants) = self.ceded.get_mut(&key) {
            *grants -= 1;
            if *grants == 0 {
                let _: Option<usize> = self.ceded.remove(&key);
            }
        }
        if source_shed && let Some(grants) = self.shed.get_mut(&key) {
            *grants -= 1;
            if *grants == 0 {
                let _: Option<usize> = self.shed.remove(&key);
            }
        }
    }
}
