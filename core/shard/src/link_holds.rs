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

use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::IggyTimestamp;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::GeoLinkHolder;
use partitions::{
    HeldRetention, HoldEffect, IggyPartition, LinkHold, LinkHoldCap, partition_size_budget,
};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use tracing::{error, warn};

use crate::metrics::LinkHoldLabel;
use crate::shards_table::ShardsTable;
use crate::{IggyShard, RestorableMetadataStm, channel};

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
    /// The origins whose hold was released while their peer had pulled
    /// nothing, and which still pulled nothing. Only this report remembers
    /// their loss, see [`HoldEffect::pulled_nothing`].
    released_unpulled: Vec<String>,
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
        let released_holders: Vec<(&GeoLinkHolder, &HoldEffect)> = holders
            .iter()
            .zip(&retention.holds)
            .filter(|(holder, hold)| {
                hold.released
                    || (hold.pulled_nothing && entry.released_unpulled.contains(&holder.origin))
            })
            .collect();
        let released = !released_holders.is_empty();
        if released && !entry.released {
            let origins: Vec<&str> = released_holders
                .iter()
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
        entry.released_unpulled = released_holders
            .iter()
            .filter(|(_, hold)| hold.pulled_nothing)
            .map(|(holder, _)| holder.origin.clone())
            .collect();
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
    /// What stops a committed truncation of the partition of `namespace` on
    /// this replica: the positions of the peers that pull its `geo_link`
    /// topic, as this replica applied them, up to the cap. `None` for any
    /// other topic, and when this node names no peer. A hold without holders
    /// still removes nothing past the trim that the partition's log
    /// committed, because this copy can lag a link group and its position.
    pub(crate) fn link_hold(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> Option<LinkHold>
    where
        M: StreamsFrontend,
    {
        let settings = self.link_hold_settings();
        if settings.peers.is_empty() {
            return None;
        }
        let streams = self.plane.metadata().mux_stm.streams();
        let group_ids_end = streams.geo_link_group_ids_end(namespace)?;
        let holders = streams.geo_link_holders(namespace, &settings.peers);
        let (message_expiry, max_topic_size, partition_count, segment_size) =
            streams.topic_retention_config(namespace.stream_id(), namespace.topic_id())?;
        let max_bytes = partition_size_budget(
            max_topic_size,
            partition_count,
            segment_size,
            u64::try_from(self.bus_max_message_size()).unwrap_or(u64::MAX),
            partition.keeps_long_term_log(),
        )
        .map(|budget| budget.max_bytes);
        Some(LinkHold {
            now: IggyTimestamp::from(self.bus.realtime_micros()),
            message_expiry,
            max_bytes,
            holders: holders.iter().map(|holder| holder.group_id).collect(),
            group_ids_end,
            cap: settings.cap,
        })
    }

    /// Whether the partition of `namespace` still owes a trim for a
    /// truncation through `watermark` that only its log can commit: peers
    /// may hold its `geo_link` topic, and the committed trim trails the front
    /// that this copy removed. Such a partition needs its truncation enforced
    /// again even when this copy holds nothing at or below the watermark.
    pub fn link_trim_owed(&self, namespace: IggyNamespace, watermark: u64) -> bool
    where
        M: StreamsFrontend,
    {
        let partitions = self.plane.partitions();
        let Some(partition) = partitions.get_by_ns(&namespace) else {
            return false;
        };
        partition.link_trim_trails(watermark) && self.link_hold(namespace, partition).is_some()
    }

    /// Whether the partition of `namespace` applied the position of an
    /// external group that the metadata here has not created yet. The two
    /// replicate apart, so until the metadata catches up this replica cannot
    /// tell whether that group is a peer's link group and holds the
    /// partition.
    pub(crate) fn link_holders_pending(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .geo_link_group_ids_end(namespace)
            .is_some_and(|ids_end| partition.stores_external_group_from(ids_end))
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// On the primary of the partition of `namespace`, commit how far a
    /// truncation through `watermark` may reach while `hold` stands, as the
    /// partition's own log orders it after every hold applied here. Nothing
    /// waits for the reply: a trim refused or lost is judged again on the
    /// next pass.
    pub(crate) async fn propose_link_trim(
        &self,
        namespace: IggyNamespace,
        watermark: u64,
        hold: &LinkHold,
    ) {
        let request = {
            let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
                return;
            };
            let Some(trim) = partition.link_trim(watermark, hold) else {
                return;
            };
            let number = self.floor_advance_requests.get().wrapping_add(1);
            self.floor_advance_requests.set(number);
            match partition.trim_linked_segments_request(&trim, number) {
                Ok(request) => request,
                Err(error) => {
                    error!(
                        target: "shard",
                        shard = self.id,
                        namespace_raw = namespace.inner(),
                        %error,
                        "a link trim cannot be encoded as a command"
                    );
                    return;
                }
            }
        };
        let (reply, _unread) = channel(1);
        self.dispatch_partition_submit(request, reply, None, None)
            .await;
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
            pulled_nothing: false,
        }
    }

    /// The hold of a peer that pulled nothing yet.
    fn empty_hold(released: bool) -> HoldEffect {
        HoldEffect {
            pulled_nothing: true,
            ..hold(0, released)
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

    #[test]
    fn given_a_released_hold_of_a_peer_that_pulled_nothing_when_the_released_segments_left_should_not_warn_again()
     {
        let (shard, _inbox) = owner(0);
        let namespace = IggyNamespace::new(1, 2, 3);
        let released = || shard.link_holds.reported.borrow()[&namespace].released;
        let peers = [holder(4, "dc-b"), holder(5, "dc-c")];
        let judged = |end, holds| HeldRetention { end, holds };

        shard.report_link_holds(
            namespace,
            &peers,
            Some(&judged(Some(9), vec![empty_hold(true), empty_hold(true)])),
        );
        assert!(released());

        shard.report_link_holds(
            namespace,
            &peers,
            Some(&judged(None, vec![empty_hold(false), empty_hold(false)])),
        );
        assert!(
            released(),
            "the peers still lack what the cap released, so a later release warns no more"
        );

        // dc-b pulled on past the gap, and dc-c still lacks it.
        shard.report_link_holds(
            namespace,
            &peers,
            Some(&judged(None, vec![hold(0, false), empty_hold(false)])),
        );
        assert!(released());

        shard.report_link_holds(
            namespace,
            &peers,
            Some(&judged(None, vec![hold(0, false), hold(0, false)])),
        );
        assert!(!released(), "both peers passed the gap");
    }
}
