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

//! What the positions of the peers that pull a `geo_link` topic keep of
//! each of its partitions whose primary is on this shard.

use super::ShardMetrics;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// Label of the hold of one peer on one partition of a `geo_link` topic:
/// the peer's origin and the partition's ids in this cluster.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub struct LinkHoldLabel {
    pub(crate) origin: String,
    pub(crate) stream_id: u32,
    pub(crate) topic_id: u32,
    pub(crate) partition_id: u32,
}

#[derive(Clone, Default)]
pub(super) struct LinkHoldMetrics {
    held_bytes: Family<LinkHoldLabel, Gauge>,
}

impl LinkHoldMetrics {
    pub(super) fn register(&self, registry: &mut Registry) {
        registry.register(
            "geo_link_hold_bytes",
            "Bytes of the segments of the geo_link partition that the position of the peer \
             keeps past the topic's own retention",
            self.held_bytes.clone(),
        );
    }
}

impl ShardMetrics {
    pub(crate) fn set_geo_link_hold_bytes(&self, label: &LinkHoldLabel, bytes: u64) {
        let _: i64 = self
            .link_holds
            .held_bytes
            .get_or_create(label)
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    /// Drop the series of a hold that this shard no longer judges.
    pub(crate) fn forget_geo_link_hold(&self, label: &LinkHoldLabel) {
        let _: bool = self.link_holds.held_bytes.remove(label);
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn geo_link_hold_bytes_value(&self, label: &LinkHoldLabel) -> Option<i64> {
        let family = &self.link_holds.held_bytes;
        family.get(label).map(|gauge| gauge.get())
    }
}
