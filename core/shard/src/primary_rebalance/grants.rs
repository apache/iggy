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
use iggy_binary_protocol::PrimaryRebalanceHeader;
use metadata::impls::metadata::{PartitionPlacementView, PartitionPrimaryTransfer};
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

/// How long after its grant a transfer still explains a view change.
const GRANT_RETENTION: Duration = TRANSFER_TIMEOUT.saturating_add(PROBE_TIMEOUT);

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
    /// How many grants of `expiry` cede each view. A transfer that timed out
    /// can be granted again before its first grant expires.
    ceded: BTreeMap<CededView, usize>,
    /// Oldest first.
    expiry: VecDeque<(Instant, CededView)>,
}

impl GrantLog {
    pub(super) fn record(&mut self, ceded: CededView, now: Instant) {
        *self.ceded.entry(ceded).or_default() += 1;
        self.expiry.push_back((now, ceded));
    }

    /// Drop the latest grant of `ceded`, which never reached the source.
    pub(super) fn forget(&mut self, ceded: CededView) {
        if let Some(latest) = self.expiry.iter().rposition(|(_, grant)| *grant == ceded) {
            let _: Option<(Instant, CededView)> = self.expiry.remove(latest);
            self.release(ceded);
        }
    }

    pub(super) fn expire(&mut self, now: Instant) {
        while let Some(&(granted_at, ceded)) = self.expiry.front()
            && now.duration_since(granted_at) > GRANT_RETENTION
        {
            let _: Option<(Instant, CededView)> = self.expiry.pop_front();
            self.release(ceded);
        }
    }

    pub(super) fn contains(&self, ceded: CededView) -> bool {
        self.ceded.contains_key(&ceded)
    }

    fn release(&mut self, ceded: CededView) {
        if let Some(grants) = self.ceded.get_mut(&ceded) {
            *grants -= 1;
            if *grants == 0 {
                let _: Option<usize> = self.ceded.remove(&ceded);
            }
        }
    }
}
