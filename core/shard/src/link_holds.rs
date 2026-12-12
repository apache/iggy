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

//! The holds of the peers on the `geo_link` partitions led here.
//!
//! The peers that pull a `geo_link` topic hold its retention through their
//! positions. This keeps which peers may hold, how far past the topic's own
//! limits, and what each hold keeps, as the primaries here judge it.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::stm::stream::GeoLinkHolder;
use partitions::{HeldRetention, LinkHoldCap};
use server_common::sharding::IggyNamespace;
use tracing::warn;

use crate::IggyShard;
use crate::metrics::LinkHoldLabel;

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
