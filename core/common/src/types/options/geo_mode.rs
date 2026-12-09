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

use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display, EnumString};

use super::Durability;

/// How a geo topic writes its messages and how they reach the other
/// datacenters. Only a geo topic has a mode. An update can switch a live
/// topic between `geo` and `geo_tiered`, see [`GeoMode::may_switch_to`], and
/// a `geo_link` topic keeps its mode.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Display,
    EnumString,
    AsRefStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub enum GeoMode {
    /// Upload first: a batch goes to the object store before it commits, and
    /// consensus replicates where it sits there, not its messages.
    #[default]
    Geo,
    /// Replicate first, upload later: a send commits as a whole batch in the
    /// partition's replicated log, and the partition's background rewrite
    /// puts it into the long-term segments that the other datacenters read,
    /// the same segments a `geo` topic publishes.
    GeoTiered,
    /// Replicate first, as a local log that tiers its sealed segments into
    /// this cluster's own store. Each peer cluster pulls the committed
    /// messages over the client protocol and appends them to its shadow
    /// topic, so no upload is on the way to another datacenter.
    GeoLink,
}

impl GeoMode {
    /// The durability of the messages and of the consumer offsets of a geo
    /// topic in this mode, whatever its create names, or `None` when the mode
    /// leaves both to the topic. It applies to each of [`Durability::KEYS`].
    ///
    /// A `geo` send already waits for its upload, but the record that places
    /// its batch is in the local journal, and a replicated acknowledgement
    /// does not wait for that record to reach disk. A crash of every node at
    /// once then loses the batch in every datacenter.
    ///
    /// A replica that acknowledges an offset store before it is on disk can
    /// restart without it, so after a crash of every node the partition
    /// trusts no replica's log and elects only once every replica is back.
    ///
    /// A `geo_link` send waits for no upload, and a peer reads a message as
    /// soon as it commits. With `replicated`, a crash of every node can take
    /// back a committed message that a peer already copied, and the peer's
    /// shadow would then hold what its origin lost. `persisted` commits a
    /// message only once it is on disk on a quorum, so what the link hands
    /// over survives that crash. The shadow topic runs the same durability
    /// for the copy it appends.
    #[must_use]
    pub const fn fixed_durability(self) -> Option<Durability> {
        match self {
            Self::Geo | Self::GeoLink => Some(Durability::Persisted),
            Self::GeoTiered => None,
        }
    }

    /// Whether a topic in this mode travels over the link between clusters:
    /// its partitions keep a replicated local log that peers pull from.
    #[must_use]
    pub const fn is_link(self) -> bool {
        matches!(self, Self::GeoLink)
    }

    /// Whether the partitions of a topic in this mode place their batches:
    /// a send goes to the object store first, and consensus replicates where
    /// it sits there.
    #[must_use]
    pub const fn places_batches(self) -> bool {
        matches!(self, Self::Geo)
    }

    /// Whether a topic in this mode always tiers its sealed segments into
    /// its cluster's own store, whatever `tiered_storage` its create names.
    #[must_use]
    pub const fn fixes_tiered_storage(self) -> bool {
        matches!(self, Self::GeoLink)
    }

    /// Whether an update may switch a live topic from this mode to `target`.
    ///
    /// `geo` and `geo_tiered` write the same long-term segments, and each
    /// batch of a partition says itself whether it was placed, so a
    /// partition reads and rewrites the batches of both periods in offset
    /// order. A `geo_link` topic is read by its peers over the link, not from
    /// those segments, so no switch leads into or out of it. Asking for the
    /// mode a topic has is no switch, and is allowed.
    #[must_use]
    pub const fn may_switch_to(self, target: Self) -> bool {
        matches!(
            (self, target),
            (Self::Geo, Self::Geo | Self::GeoTiered)
                | (Self::GeoTiered, Self::Geo | Self::GeoTiered)
                | (Self::GeoLink, Self::GeoLink)
        )
    }
}

/// The prefix of the names of the consumer groups that a link between two
/// clusters keeps on the `geo_link` topics of the cluster it pulls from, see
/// [`link_group_name`]. Every group under the prefix holds that cluster's
/// retention for the link, and is no consumer's position, so it never travels
/// to another datacenter.
pub const LINK_GROUP_PREFIX: &str = "__link_";

/// The consumer group of a `geo_link` topic under which the peer `origin`
/// keeps the position of what it pulled, as an external group offset of each
/// partition. The topic keeps every message above the lowest such position.
/// Deleting the group releases what it holds.
///
/// A client that joins the group, or polls and commits through it, stores
/// consumer group offsets, which are kept apart from the external group
/// offsets and hold nothing.
#[must_use]
pub fn link_group_name(origin: &str) -> String {
    format!("{LINK_GROUP_PREFIX}{origin}")
}

/// Whether `name` is the name of a group that a link keeps, see
/// [`LINK_GROUP_PREFIX`].
#[must_use]
pub fn is_link_group_name(name: &str) -> bool {
    name.starts_with(LINK_GROUP_PREFIX)
}

/// The origin of the peer that keeps the link group `name`, as
/// [`link_group_name`] named it. `None` for a name that is not a link
/// group's, and for the bare prefix, which names no peer.
#[must_use]
pub fn link_group_origin(name: &str) -> Option<&str> {
    name.strip_prefix(LINK_GROUP_PREFIX)
        .filter(|origin| !origin.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_each_mode_when_round_tripped_through_text_should_keep_its_name() {
        for (mode, text) in [
            (GeoMode::Geo, "geo"),
            (GeoMode::GeoTiered, "geo_tiered"),
            (GeoMode::GeoLink, "geo_link"),
        ] {
            assert_eq!(mode.as_ref(), text);
            assert_eq!(text.parse::<GeoMode>(), Ok(mode));
            assert_eq!(text.to_uppercase().parse::<GeoMode>(), Ok(mode));
        }
    }

    #[test]
    fn given_each_mode_when_asked_for_its_durability_should_fix_persisted_for_geo_and_geo_link() {
        assert_eq!(GeoMode::Geo.fixed_durability(), Some(Durability::Persisted));
        assert_eq!(GeoMode::GeoTiered.fixed_durability(), None);
        assert_eq!(
            GeoMode::GeoLink.fixed_durability(),
            Some(Durability::Persisted)
        );
    }

    #[test]
    fn given_each_mode_when_asked_how_it_writes_should_place_batches_only_for_geo_and_tier_only_for_geo_link()
     {
        for (mode, places_batches, fixes_tiered_storage, is_link) in [
            (GeoMode::Geo, true, false, false),
            (GeoMode::GeoTiered, false, false, false),
            (GeoMode::GeoLink, false, true, true),
        ] {
            assert_eq!(mode.places_batches(), places_batches, "{mode}");
            assert_eq!(mode.fixes_tiered_storage(), fixes_tiered_storage, "{mode}");
            assert_eq!(mode.is_link(), is_link, "{mode}");
        }
    }

    #[test]
    fn given_each_pair_of_modes_when_asked_for_a_switch_should_allow_only_geo_and_geo_tiered() {
        let modes = [GeoMode::Geo, GeoMode::GeoTiered, GeoMode::GeoLink];
        for from in modes {
            for to in modes {
                let allowed = from == to || (!from.is_link() && !to.is_link());
                assert_eq!(from.may_switch_to(to), allowed, "{from} -> {to}");
            }
        }
    }

    #[test]
    fn given_group_names_when_asked_whether_a_link_keeps_them_should_match_only_the_prefix() {
        assert!(is_link_group_name("__link_dc-b"));
        assert!(is_link_group_name(LINK_GROUP_PREFIX));
        for name in ["billing", "_link_dc-b", "__linkdc-b", "x__link_dc-b", ""] {
            assert!(!is_link_group_name(name), "{name}");
        }
    }

    #[test]
    fn given_group_names_when_asked_for_the_peer_of_a_link_group_should_name_only_that_origin() {
        assert_eq!(link_group_origin(&link_group_name("dc-b")), Some("dc-b"));
        assert_eq!(link_group_origin("__link___link_x"), Some("__link_x"));
        for name in [
            LINK_GROUP_PREFIX,
            "billing",
            "_link_dc-b",
            "x__link_dc-b",
            "",
        ] {
            assert_eq!(link_group_origin(name), None, "{name}");
        }
    }

    #[test]
    fn given_a_normal_topic_mode_when_parsed_should_fail() {
        for text in ["local", "tiered", "normal", ""] {
            assert!(text.parse::<GeoMode>().is_err(), "{text} must not parse");
        }
    }

    #[test]
    fn given_an_origin_when_naming_its_link_group_should_be_recognised_as_one() {
        let name = link_group_name("eu-west");
        assert_eq!(name, "__link_eu-west");
        assert!(is_link_group_name(&name));
        for other in ["link_eu-west", "orders", "__shadow_eu-west"] {
            assert!(!is_link_group_name(other), "{other}");
        }
    }
}
