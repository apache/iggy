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

//! The holds of the peers on the `geo_link` partitions stored here.
//!
//! The peers that pull a `geo_link` topic hold its retention through their
//! positions. This keeps which peers may hold, how far past the topic's own
//! limits, and what each hold keeps, as the primaries here judge it. Every
//! replica also stops a committed truncation at the holds it applied.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use consensus::MetadataHandle;
use iggy_common::IggyTimestamp;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::GeoLinkHolder;
use partitions::{HeldRetention, IggyPartition, LinkHoldCap, partition_size_budget};
use server_common::sharding::IggyNamespace;
use tracing::{debug, warn};

use crate::IggyShard;
use crate::metrics::LinkHoldLabel;
use crate::shards_table::ShardsTable;

/// Which peers hold the retention of this cluster's `geo_link` topics, and
/// how far.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkHoldSettings {
    /// The origins of the node's `[[geo.peers]]`. The link group of any
    /// other peer holds nothing.
    pub peers: Vec<String>,
    /// Maximum age and bytes that a peer may retain beyond the topic's own retention limits.
    pub cap: LinkHoldCap,
}

/// The settings of the holds, and what the primaries here last reported of
/// them per partition.
#[derive(Default)]
pub(crate) struct LinkHolds {
    settings: RefCell<Rc<LinkHoldSettings>>,
    reported: RefCell<HashMap<IggyNamespace, ReportedHolds>>,
}

#[derive(Default)]
struct ReportedHolds {
    origins: Vec<String>,
    released: bool,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Give this shard the peers whose positions hold the `geo_link` topics
    /// it leads, and the cap of their holds. Without settings no position
    /// holds anything.
    pub fn set_link_hold_settings(&self, settings: LinkHoldSettings) {
        *self.link_holds.settings.borrow_mut() = Rc::new(settings);
    }

    pub(crate) fn link_hold_settings(&self) -> Rc<LinkHoldSettings> {
        Rc::clone(&self.link_holds.settings.borrow())
    }

    /// Report what the holds of `holders` keep of the partition of
    /// `namespace`, as `retention` judged them, and warn once when the cap
    /// releases one. `None` when this replica no longer judges the
    /// partition.
    pub(crate) fn report_link_holds(
        &self,
        namespace: IggyNamespace,
        holders: &[GeoLinkHolder],
        retention: Option<&HeldRetention>,
    ) {
        let Some(retention) = retention.filter(|_| !holders.is_empty()) else {
            self.forget_link_holds(namespace);
            return;
        };
        let mut reported = self.link_holds.reported.borrow_mut();
        let entry = reported.entry(namespace).or_default();
        for origin in &entry.origins {
            if !holders.iter().any(|holder| holder.origin == *origin) {
                self.metrics
                    .forget_geo_link_hold(&hold_label(namespace, origin));
            }
        }
        for (holder, hold) in holders.iter().zip(&retention.holds) {
            self.metrics
                .set_geo_link_hold_bytes(&hold_label(namespace, &holder.origin), hold.kept_bytes);
        }
        entry.origins = holders.iter().map(|holder| holder.origin.clone()).collect();
        let released = retention.released();
        if released && !entry.released {
            let origins: Vec<&str> = holders
                .iter()
                .zip(&retention.holds)
                .filter(|(_, hold)| hold.released)
                .map(|(holder, _)| holder.origin.as_str())
                .collect();
            let cap = self.link_hold_settings().cap;
            warn!(
                target: "shard",
                shard = self.id,
                stream_id = namespace.stream_id(),
                topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                ?origins,
                up_to_offset = retention.end,
                link_hold_max_age = ?cap.max_age,
                link_hold_max_bytes = ?cap.max_bytes,
                "retention of a geo_link partition passes the position of a peer that held it \
                 past [geo] link_hold_max_age or link_hold_max_size; the peer skips the removed \
                 messages when it pulls again"
            );
        }
        entry.released = released;
    }

    /// Drop what the primary here reported of the holds of `namespace`.
    pub(crate) fn forget_link_holds(&self, namespace: IggyNamespace) {
        let Some(reported) = self.link_holds.reported.borrow_mut().remove(&namespace) else {
            return;
        };
        for origin in &reported.origins {
            self.metrics
                .forget_geo_link_hold(&hold_label(namespace, origin));
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Where a committed truncation through `up_to_offset` stops on this
    /// replica's copy of the partition of `namespace`: below what the peers
    /// that pull a `geo_link` topic hold, as this replica applied their
    /// positions, up to the cap. The primary that asked for the truncation
    /// judged the holds from its own copy, which can lack one.
    pub(crate) fn link_held_truncation(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        up_to_offset: u64,
    ) -> u64
    where
        M: StreamsFrontend,
    {
        let settings = self.link_hold_settings();
        let streams = self.plane.metadata().mux_stm.streams();
        let holders = streams.geo_link_holders(namespace, &settings.peers);
        if holders.is_empty() {
            return up_to_offset;
        }
        let Some((message_expiry, max_topic_size, partition_count, segment_size)) =
            streams.topic_retention_config(namespace.stream_id(), namespace.topic_id())
        else {
            return up_to_offset;
        };
        let max_bytes = partition_size_budget(
            max_topic_size,
            partition_count,
            segment_size,
            u64::try_from(self.bus_max_message_size()).unwrap_or(u64::MAX),
            partition.keeps_long_term_log(),
        )
        .map(|budget| budget.max_bytes);
        let group_ids: Vec<u32> = holders.iter().map(|holder| holder.group_id).collect();
        let Some(limit) = partition
            .link_hold_limit(
                IggyTimestamp::from(self.bus.realtime_micros()),
                message_expiry,
                max_bytes,
                &group_ids,
                settings.cap,
            )
            .filter(|limit| *limit < up_to_offset)
        else {
            return up_to_offset;
        };
        // Debug, not warn: the same truncation comes back while the hold
        // stands.
        debug!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            up_to_offset,
            limit,
            "a peer's hold keeps part of a committed truncation of a geo_link partition"
        );
        limit
    }
}

fn hold_label(namespace: IggyNamespace, origin: &str) -> LinkHoldLabel {
    let id = |id: usize| u32::try_from(id).unwrap_or(u32::MAX);
    LinkHoldLabel {
        origin: origin.to_owned(),
        stream_id: id(namespace.stream_id()),
        topic_id: id(namespace.topic_id()),
        partition_id: id(namespace.partition_id()),
    }
}

#[cfg(test)]
mod tests {
    use partitions::HoldEffect;

    use super::*;
    use crate::partition_placement_tests::owner;

    fn holder(group_id: u32, origin: &str) -> GeoLinkHolder {
        GeoLinkHolder {
            group_id,
            origin: origin.to_owned(),
        }
    }

    fn hold(kept_bytes: u64, released: bool) -> HoldEffect {
        HoldEffect {
            kept_bytes,
            released,
        }
    }

    #[test]
    fn given_holds_when_reported_should_show_each_peer_until_it_goes() {
        let (shard, _inbox) = owner(0);
        let namespace = IggyNamespace::new(1, 2, 3);
        let gauge = |origin: &str| {
            shard
                .metrics
                .geo_link_hold_bytes_value(&hold_label(namespace, origin))
        };
        let released = || shard.link_holds.reported.borrow()[&namespace].released;
        let both = [holder(4, "dc-b"), holder(5, "dc-c")];

        let capped = HeldRetention {
            end: Some(9),
            holds: vec![hold(200, true), hold(100, false)],
        };
        shard.report_link_holds(namespace, &both, Some(&capped));
        assert_eq!((gauge("dc-b"), gauge("dc-c")), (Some(200), Some(100)));
        assert!(released());

        let within = HeldRetention {
            end: None,
            holds: vec![hold(300, false)],
        };
        shard.report_link_holds(namespace, &both[..1], Some(&within));
        assert_eq!((gauge("dc-b"), gauge("dc-c")), (Some(300), None));
        assert!(!released(), "a later release warns again");

        shard.report_link_holds(namespace, &both[..1], None);
        assert_eq!(gauge("dc-b"), None);
        assert!(shard.link_holds.reported.borrow().is_empty());
    }
}
