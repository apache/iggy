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

use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use std::collections::BTreeSet;

/// Session, partition creation revision and partition ID, followed by the alias lookup number.
pub type RefusalKey = ((u64, u64, u32), u64);

/// Evidence that the primary refused this position.
#[derive(Debug, Clone, Copy)]
pub struct RouteRefusal {
    /// Identifies the refusal that preceded a confirming lookup.
    pub token: u64,
    /// Metadata watermark of the refused attempt, including attempts through another alias.
    pub metadata_op: u64,
}

/// A position survives session replacement. Its refusal only applies to the session that observed it.
#[derive(Debug, Clone, Copy)]
pub struct CachedRoute {
    /// Latest known route, including the metadata watermark and topic size.
    pub route: PartitionEpochRouteResponse,
    /// Session that supplied this observation.
    pub fence: u64,
    /// A refusal requires a newer position or a fresh confirmation by the moved primary.
    pub refusal: Option<RouteRefusal>,
}

/// Only a name can be remapped to an older partition incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteKey {
    /// Both IDs are numeric.
    Numeric,
    /// The stream or topic was looked up by name.
    Named,
}

impl CachedRoute {
    /// Merge a lookup and inherit outstanding refusals from other spellings of the same partition.
    pub fn merge(
        mut self,
        cached: Option<Self>,
        key: RouteKey,
        confirmation: Option<u64>,
        partition_id: u32,
        refused: &BTreeSet<RefusalKey>,
        alias: impl Fn(u64) -> Option<Self>,
    ) -> Option<Self> {
        if let Some(previous) = cached {
            if self.fence < previous.fence {
                return None;
            }
            if self.route.incarnation == previous.route.incarnation {
                self.merge_position(previous, confirmation)?;
                if self.fence == previous.fence {
                    return Some(self);
                }
            } else if self.route.metadata_op < previous.route.metadata_op
                || (self.route.incarnation < previous.route.incarnation
                    && (self.route.metadata_op == previous.route.metadata_op
                        || key == RouteKey::Numeric))
            {
                return None;
            }
        }
        let history = (self.fence, self.route.incarnation, partition_id);
        if let Some(prior) = refused
            .range((history, 0)..=(history, u64::MAX))
            .filter_map(|&(_, lookup)| alias(lookup))
            .filter(|other| other.position() >= self.position())
            .max_by_key(|other| (other.position(), other.refusal.map(|item| item.token)))
        {
            self.route.configuration_epoch = prior.route.configuration_epoch;
            self.route.view = prior.route.view;
            self.route.primary_replica = prior.route.primary_replica;
            self.refusal = prior.refusal;
        }
        Some(self)
    }

    const fn position(self) -> (u64, u32) {
        (self.route.configuration_epoch, self.route.view)
    }

    fn merge_position(&mut self, cached: Self, confirmation: Option<u64>) -> Option<()> {
        if self.position() < cached.position() {
            return None;
        }
        if self.position() == cached.position() {
            if self.route.primary_replica != cached.route.primary_replica {
                return None;
            }
            if cached.fence == self.fence
                && let Some(refusal) = cached.refusal
                && (self.route.configuration_epoch == 0
                    || confirmation != Some(refusal.token)
                    || self.route.metadata_op < cached.route.metadata_op.max(refusal.metadata_op))
            {
                return None;
            }
        }
        if self.route.metadata_op < cached.route.metadata_op {
            self.route.metadata_op = cached.route.metadata_op;
            self.route.partitions_count = cached.route.partitions_count;
        }
        Some(())
    }
}
