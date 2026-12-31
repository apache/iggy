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

//! The consumer positions of `geo_link` topics, which travel over the link
//! between the clusters instead of through the buckets.
//!
//! The partitions keep them in the same state machine as the positions of
//! `geo` topics, and the rounds of [`crate::geo_positions`] fold them the same
//! way. What a round found of the logs of `geo_link` topics goes to the
//! node's [`LinkPositions`] instead of the node's store: the positions of the
//! partitions the node leads, and the last ones it held of those it led
//! before, as the node's object of a log in a bucket holds them. A peer reads
//! them with `GetGeoPositions` from every node of this cluster and keeps the
//! highest of each holder, then the primaries there adopt the ones that win,
//! as they adopt what they read from a bucket.
//!
//! The consumer groups whose names start with
//! [`LINK_GROUP_PREFIX`](iggy_common::LINK_GROUP_PREFIX) belong to
//! the link itself, such as the group that holds the retention of a topic for
//! a peer that pulls it. They are not consumer positions: they are neither
//! folded, served nor adopted.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use iggy_binary_protocol::responses::consumer_offsets::geo_positions::{
    GEO_POSITIONS_PAGE_BYTES, positions_marker,
};
use iggy_binary_protocol::responses::consumer_offsets::{
    GeoHolder, GeoPartitionPositions, GeoPositionEntry, GeoPositionValue, GeoPositionsResponse,
};
use iggy_common::is_link_group_name;
use iggy_object_store::{GeoLog, GeoPosition, PositionHolder, PositionValue};
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use server_common::sharding::IggyNamespace;

use crate::geo_positions::{LocalLog, LogPositions, followed_needs_refresh};

/// The log of a `geo_link` topic, with the `cluster_uid` of the cluster that
/// writes it. A cluster built again under the same origin writes another log,
/// so a node answers for a log only when both match.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LinkLog {
    /// Origin, stream, topic and creation revision of the log.
    pub log: GeoLog,
    /// Identifies the incarnation of the cluster that owns the log.
    pub origin_cluster_uid: u128,
}

/// A log of a `geo_link` topic that a topic of this cluster holds: one of
/// its own `geo_link` topics, or a linked shadow topic of a peer's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkLocalLog {
    /// Log identity sent to the peer when requesting positions.
    pub link: LinkLog,
    /// The topic in this cluster that holds the log.
    pub local: LocalLog,
}

/// The node did not read the positions of its partitions of the log since it
/// started, so what it would answer may miss positions that they hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the node did not read the positions of its partitions yet")]
pub struct LinkPositionsNotReady;

/// What the node holds of the positions of the logs of `geo_link` topics,
/// for every shard: the round shard writes it after each round, and the
/// shard that takes a `GetGeoPositions` request reads it.
#[derive(Debug, Clone, Default)]
pub struct LinkPositions {
    board: Arc<Mutex<Board>>,
}

#[derive(Debug, Default)]
struct Board {
    /// The held logs that a round since the node started read every replica
    /// of here, see [`LinkPositions::record_with_followed`].
    read: BTreeSet<LinkLog>,
    /// What the node holds of the positions of each held log.
    logs: BTreeMap<LinkLog, HeldLog>,
}

/// Active and recently forgotten positions of one `geo_link` log, by partition id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkLogSnapshot {
    /// Active positions held by each partition.
    pub positions: LogPositions,
    /// Bounded recently forgotten ended holders published for peer confirmation.
    pub forgotten: LogPositions,
}

#[derive(Debug)]
struct HeldLog {
    positions: LogPositions,
    forgotten: LogPositions,
    partitions: Vec<GeoPartitionPositions>,
    marker: u64,
}

/// Every log of a `geo_link` topic that a topic of this cluster holds, see
/// [`topic_link_log`], with its partitions.
#[must_use]
pub fn link_logs(
    inner: &StreamsInner,
    origin: &str,
    own_cluster_uid: Option<u128>,
) -> Vec<LinkLocalLog> {
    let mut logs = Vec::new();
    for (stream_id, stream) in &inner.items {
        for (topic_id, topic) in &stream.topics {
            let Some(link) =
                topic_link_log(stream_id, stream, topic_id, topic, origin, own_cluster_uid)
            else {
                continue;
            };
            let partitions = topic
                .partitions
                .iter()
                .filter_map(|partition| {
                    Some((
                        u32::try_from(partition.id).ok()?,
                        IggyNamespace::try_new(stream_id, topic_id, partition.id)?,
                        partition.created_revision,
                    ))
                })
                .collect();
            logs.push(LinkLocalLog {
                local: LocalLog {
                    log: link.log.clone(),
                    stream_id,
                    topic_id,
                    partitions,
                },
                link,
            });
        }
    }
    logs
}

/// The log of a `geo_link` topic that the topic `topic_id` of the stream
/// `stream_id` holds, `None` for a topic that holds none.
///
/// A `geo_link` topic of this cluster holds one once the cluster has a
/// `cluster_uid`, `own_cluster_uid`. A linked shadow topic holds the log of
/// the topic it shadows, written by the cluster that its stream names, until
/// it is detached: its origin deleted the topic, so no group of another
/// cluster resumes from its positions.
#[must_use]
pub fn topic_link_log(
    stream_id: usize,
    stream: &Stream,
    topic_id: usize,
    topic: &Topic,
    origin: &str,
    own_cluster_uid: Option<u128>,
) -> Option<LinkLog> {
    if !holds_link_log(stream, topic) {
        return None;
    }
    match (&stream.shadow, &topic.shadow) {
        (Some(source), Some(shadow)) => Some(LinkLog {
            log: GeoLog {
                origin: source.origin.clone(),
                stream_id: source.stream_id,
                topic_id: topic_id as u64,
                created_revision: shadow.created_revision,
            },
            origin_cluster_uid: source.cluster_uid,
        }),
        _ if origin.is_empty() => None,
        _ => {
            let first = topic.partitions.first()?;
            if topic
                .partitions
                .iter()
                .any(|partition| partition.created_revision != first.created_revision)
            {
                return None;
            }
            Some(LinkLog {
                log: GeoLog {
                    origin: origin.to_owned(),
                    stream_id: stream_id as u64,
                    topic_id: topic_id as u64,
                    created_revision: first.created_revision,
                },
                origin_cluster_uid: own_cluster_uid?,
            })
        }
    }
}

/// Whether `topic` of `stream` carries its positions over the link: a
/// `geo_link` topic of this cluster, or a linked shadow topic that its peer
/// is known to hold.
#[must_use]
pub const fn holds_link_log(stream: &Stream, topic: &Topic) -> bool {
    match (&stream.shadow, &topic.shadow) {
        (Some(_), Some(shadow)) => shadow.follows_link(),
        (None, None) => topic.resolved.runtime.geo_link_origin,
        _ => false,
    }
}

/// Whether the partition of `namespace` belongs to a topic that carries its
/// positions over the link, see [`holds_link_log`].
#[must_use]
pub fn is_link_namespace(inner: &StreamsInner, namespace: IggyNamespace) -> bool {
    inner
        .items
        .get(namespace.stream_id())
        .and_then(|stream| {
            let topic = stream.topics.get(namespace.topic_id())?;
            Some(holds_link_log(stream, topic))
        })
        .unwrap_or(false)
}

/// Whether `holder` is a group of the link itself, see
/// [`LINK_GROUP_PREFIX`](iggy_common::LINK_GROUP_PREFIX).
#[must_use]
pub fn is_link_holder(holder: &PositionHolder) -> bool {
    holder.group_name().is_some_and(is_link_group_name)
}

impl LinkPositions {
    /// Take what a round of every log found: `found`, the positions of the
    /// partitions the node leads, by log. `held` names every log that a
    /// topic of this cluster holds now. A log that is no longer held is
    /// forgotten. `unread` names the logs that the round did not read every
    /// replica of, see [`Self::record_with_followed`].
    pub fn record(
        &self,
        found: BTreeMap<LinkLog, LogPositions>,
        held: &BTreeSet<LinkLog>,
        unread: &BTreeSet<LinkLog>,
    ) {
        let snapshots = found
            .into_iter()
            .map(|(link, positions)| {
                (
                    link,
                    LinkLogSnapshot {
                        positions,
                        forgotten: LogPositions::new(),
                    },
                )
            })
            .collect();
        self.record_with_followed(snapshots, BTreeMap::new(), None, held, unread);
    }

    /// Take what a round of every log found for led partitions (`found`),
    /// refresh already-held followed partitions (`followed`) when a reset
    /// advanced or an entry left, and drop partitions outside `hosted` (when
    /// supplied).
    ///
    /// `unread` names the logs that the round did not read every replica of
    /// here: a shard did not scan the log, the storage was not verified, a
    /// committed replica was not built at the current revision of its
    /// partition, a primary had commits left to fold or an in-flight command,
    /// or a replica was neither leading a running view nor following one nor
    /// awaiting state transfer for missing local data. Such a replica may lead
    /// its partition later, as after a restart. So a log is answered only
    /// after a round that did not name it.
    pub fn record_with_followed(
        &self,
        mut found: BTreeMap<LinkLog, LinkLogSnapshot>,
        mut followed: BTreeMap<LinkLog, LinkLogSnapshot>,
        hosted: Option<&BTreeMap<LinkLog, BTreeSet<u32>>>,
        held: &BTreeSet<LinkLog>,
        unread: &BTreeSet<LinkLog>,
    ) {
        let mut board = self.board.lock().unwrap_or_else(PoisonError::into_inner);
        board.logs.retain(|link, _| held.contains(link));
        board.read.retain(|link| held.contains(link));
        board.read.extend(held.difference(unread).cloned());
        let empty_hosted = BTreeSet::new();
        let mut candidate_links: BTreeSet<LinkLog> = found
            .keys()
            .chain(followed.keys())
            .filter(|link| held.contains(*link))
            .cloned()
            .collect();
        if hosted.is_some() {
            candidate_links.extend(board.logs.keys().cloned());
        }
        for link in candidate_links {
            let led = found.remove(&link).unwrap_or_default();
            let followed_log = followed.remove(&link);
            let hosted_set = hosted.map(|map| map.get(&link).unwrap_or(&empty_hosted));
            match board.logs.entry(link) {
                std::collections::btree_map::Entry::Occupied(mut occupied) => {
                    let entry = occupied.get_mut();
                    let changed = merge_link_log_in_place(
                        &mut entry.positions,
                        &mut entry.forgotten,
                        led,
                        followed_log,
                        hosted_set,
                    );
                    if !changed {
                        continue;
                    }
                    if entry.positions.is_empty() && entry.forgotten.is_empty() {
                        let _: HeldLog = occupied.remove();
                    } else {
                        entry.partitions = to_wire_snapshot(&entry.positions, &entry.forgotten);
                        entry.marker = positions_marker(&entry.partitions);
                    }
                }
                std::collections::btree_map::Entry::Vacant(vacant) => {
                    let mut positions = LogPositions::new();
                    let mut forgotten = LogPositions::new();
                    let _: bool = merge_link_log_in_place(
                        &mut positions,
                        &mut forgotten,
                        led,
                        followed_log,
                        hosted_set,
                    );
                    if !positions.is_empty() || !forgotten.is_empty() {
                        let partitions = to_wire_snapshot(&positions, &forgotten);
                        let marker = positions_marker(&partitions);
                        let _: &mut HeldLog = vacant.insert(HeldLog {
                            positions,
                            forgotten,
                            partitions,
                            marker,
                        });
                    }
                }
            }
        }
    }

    /// The answer to a `GetGeoPositions` request for `link` from a caller
    /// that holds the answer of `known_marker`: the page of the partitions
    /// from `from_partition_id`, see [`GEO_POSITIONS_PAGE_BYTES`].
    ///
    /// # Errors
    /// [`LinkPositionsNotReady`] until a round read the log, see
    /// [`Self::record_with_followed`]. The node's metadata may hold a log
    /// that no round found yet, whose replicas here may hold positions.
    pub fn answer(
        &self,
        link: &LinkLog,
        known_marker: u64,
        from_partition_id: u32,
    ) -> Result<GeoPositionsResponse, LinkPositionsNotReady> {
        let board = self.board.lock().unwrap_or_else(PoisonError::into_inner);
        if !board.read.contains(link) {
            return Err(LinkPositionsNotReady);
        }
        let marker = board
            .logs
            .get(link)
            .map_or_else(|| positions_marker(&[]), |held| held.marker);
        if marker == known_marker {
            return Ok(GeoPositionsResponse::Unchanged { marker });
        }
        let held = board
            .logs
            .get(link)
            .map_or(&[][..], |held| held.partitions.as_slice());
        let (partitions, next_partition_id) = page(held, from_partition_id);
        drop(board);
        Ok(GeoPositionsResponse::Positions {
            marker,
            partitions,
            next_partition_id,
        })
    }
}

fn merge_link_log_in_place(
    positions: &mut LogPositions,
    forgotten: &mut LogPositions,
    mut led: LinkLogSnapshot,
    followed: Option<LinkLogSnapshot>,
    hosted: Option<&BTreeSet<u32>>,
) -> bool {
    let empty_holders = BTreeMap::new();
    let mut changed = false;
    if let Some(kept) = hosted {
        let before_pos = positions.len();
        let before_forg = forgotten.len();
        positions.retain(|partition_id, _| kept.contains(partition_id));
        forgotten.retain(|partition_id, _| kept.contains(partition_id));
        changed |= positions.len() != before_pos || forgotten.len() != before_forg;
    }
    let led_partitions: BTreeSet<u32> = led.positions.keys().copied().collect();
    for (partition_id, holders) in led.positions {
        let cleaned = without_link_holders(holders);
        if positions.get(&partition_id) != Some(&cleaned) {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(partition_id, cleaned);
            changed = true;
        }
        let cleaned_forgotten = led
            .forgotten
            .remove(&partition_id)
            .map_or_default(without_link_holders);
        if cleaned_forgotten.is_empty() {
            if forgotten.remove(&partition_id).is_some() {
                changed = true;
            }
        } else if forgotten.get(&partition_id) != Some(&cleaned_forgotten) {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                forgotten.insert(partition_id, cleaned_forgotten);
            changed = true;
        }
    }
    if let Some(mut followed_log) = followed {
        for (partition_id, holders) in followed_log.positions {
            if led_partitions.contains(&partition_id) {
                continue;
            }
            let Some(prior_positions) = positions.get(&partition_id) else {
                continue;
            };
            let prior_forgotten = forgotten.get(&partition_id).unwrap_or(&empty_holders);
            let current_positions = without_link_holders(holders);
            let current_forgotten = followed_log
                .forgotten
                .remove(&partition_id)
                .map_or_default(without_link_holders);
            if followed_needs_refresh(
                prior_positions,
                prior_forgotten,
                &current_positions,
                &current_forgotten,
            ) {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    positions.insert(partition_id, current_positions);
                if current_forgotten.is_empty() {
                    let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                        forgotten.remove(&partition_id);
                } else {
                    let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                        forgotten.insert(partition_id, current_forgotten);
                }
                changed = true;
            }
        }
    }
    changed
}

/// The partitions of `held` from `from_partition_id` that fit one answer,
/// at least one, with the id the next page starts from.
fn page(
    held: &[GeoPartitionPositions],
    from_partition_id: u32,
) -> (Vec<GeoPartitionPositions>, Option<u32>) {
    let start = held.partition_point(|partition| partition.partition_id < from_partition_id);
    let rest = &held[start..];
    let mut size = 0;
    let mut end = 0;
    for partition in rest {
        size += partition.encoded_size();
        if end > 0 && size > GEO_POSITIONS_PAGE_BYTES {
            break;
        }
        end += 1;
    }
    let next_partition_id = rest.get(end).map(|partition| partition.partition_id);
    (rest[..end].to_vec(), next_partition_id)
}

/// The positions of a log as `GetGeoPositions` carries them, without the
/// groups of the link itself.
#[must_use]
pub fn to_wire(positions: &LogPositions) -> Vec<GeoPartitionPositions> {
    to_wire_snapshot(positions, &LogPositions::new())
}

/// The active and recently forgotten positions of a log as `GetGeoPositions`
/// carries them, without the groups of the link itself.
#[must_use]
pub fn to_wire_snapshot(
    positions: &LogPositions,
    forgotten: &LogPositions,
) -> Vec<GeoPartitionPositions> {
    let partition_ids: BTreeSet<u32> = positions.keys().chain(forgotten.keys()).copied().collect();
    partition_ids
        .into_iter()
        .map(|partition_id| {
            let mut entries: BTreeMap<GeoHolder, GeoPositionEntry> = BTreeMap::new();
            if let Some(holders) = positions.get(&partition_id) {
                for (holder, position) in holders {
                    if is_link_holder(holder) {
                        continue;
                    }
                    let wire_holder = to_wire_holder(holder);
                    let value = match position.value {
                        PositionValue::Deleted => GeoPositionValue::Deleted,
                        PositionValue::Unset => GeoPositionValue::Unset,
                        PositionValue::Offset(offset) => GeoPositionValue::Offset(offset),
                    };
                    let _: Option<GeoPositionEntry> = entries.insert(
                        wire_holder.clone(),
                        GeoPositionEntry {
                            holder: wire_holder,
                            reset: position.reset,
                            value,
                        },
                    );
                }
            }
            if let Some(holders) = forgotten.get(&partition_id) {
                for (holder, position) in holders {
                    if is_link_holder(holder) {
                        continue;
                    }
                    let wire_holder = to_wire_holder(holder);
                    if entries.contains_key(&wire_holder) {
                        continue;
                    }
                    let value = match position.value {
                        PositionValue::Deleted => GeoPositionValue::ForgottenDeleted,
                        PositionValue::Unset => GeoPositionValue::ForgottenUnset,
                        PositionValue::Offset(_) => continue,
                    };
                    let _: Option<GeoPositionEntry> = entries.insert(
                        wire_holder.clone(),
                        GeoPositionEntry {
                            holder: wire_holder,
                            reset: position.reset,
                            value,
                        },
                    );
                }
            }
            GeoPartitionPositions {
                partition_id,
                entries: entries.into_values().collect(),
            }
        })
        .collect()
}

fn to_wire_holder(holder: &PositionHolder) -> GeoHolder {
    match holder {
        PositionHolder::Group(name) => GeoHolder::Group(name.clone()),
        PositionHolder::ExternalGroup(name) => GeoHolder::ExternalGroup(name.clone()),
        PositionHolder::Consumer(id) => GeoHolder::Consumer(*id),
    }
}

/// The active positions of a log that a peer's node answered, without the
/// groups of the link itself.
#[must_use]
pub fn from_wire(partitions: Vec<GeoPartitionPositions>) -> LogPositions {
    from_wire_snapshot(partitions).positions
}

/// The active and recently forgotten positions of a log that a peer's node
/// answered, without the groups of the link itself.
#[must_use]
pub fn from_wire_snapshot(partitions: Vec<GeoPartitionPositions>) -> LinkLogSnapshot {
    let mut positions = LogPositions::new();
    let mut forgotten = LogPositions::new();
    for partition in partitions {
        let mut active = BTreeMap::new();
        let mut dropped = BTreeMap::new();
        for entry in partition.entries {
            let holder = match entry.holder {
                GeoHolder::Group(name) => PositionHolder::Group(name),
                GeoHolder::ExternalGroup(name) => PositionHolder::ExternalGroup(name),
                GeoHolder::Consumer(id) => PositionHolder::Consumer(id),
            };
            if is_link_holder(&holder) {
                continue;
            }
            let (target, value) = match entry.value {
                GeoPositionValue::Deleted => (&mut active, PositionValue::Deleted),
                GeoPositionValue::Unset => (&mut active, PositionValue::Unset),
                GeoPositionValue::Offset(offset) => (&mut active, PositionValue::Offset(offset)),
                GeoPositionValue::ForgottenDeleted => (&mut dropped, PositionValue::Deleted),
                GeoPositionValue::ForgottenUnset => (&mut dropped, PositionValue::Unset),
            };
            let _: Option<GeoPosition> = target.insert(
                holder,
                GeoPosition {
                    reset: entry.reset,
                    value,
                },
            );
        }
        let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
            positions.insert(partition.partition_id, active);
        if !dropped.is_empty() {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                forgotten.insert(partition.partition_id, dropped);
        }
    }
    LinkLogSnapshot {
        positions,
        forgotten,
    }
}

/// `holders` without the groups of the link itself.
#[must_use]
pub fn without_link_holders(
    mut holders: BTreeMap<PositionHolder, GeoPosition>,
) -> BTreeMap<PositionHolder, GeoPosition> {
    holders.retain(|holder, _| !is_link_holder(holder));
    holders
}

#[cfg(test)]
mod tests {
    #![expect(
        clippy::shadow_unrelated,
        unused_results,
        reason = "tests check the resulting state at each step"
    )]

    use iggy_binary_protocol::WireEncode;
    use iggy_common::LINK_GROUP_PREFIX;

    use super::*;

    fn link(topic_id: u64) -> LinkLog {
        LinkLog {
            log: GeoLog {
                origin: "dc-a".to_owned(),
                stream_id: 1,
                topic_id,
                created_revision: 9,
            },
            origin_cluster_uid: 0xA,
        }
    }

    fn at(offset: u64) -> GeoPosition {
        GeoPosition {
            reset: 0,
            value: PositionValue::Offset(offset),
        }
    }

    fn partition(entries: &[(PositionHolder, GeoPosition)]) -> LogPositions {
        BTreeMap::from([(0, entries.iter().cloned().collect())])
    }

    fn billing() -> PositionHolder {
        PositionHolder::Group("billing".to_owned())
    }

    fn reserved() -> PositionHolder {
        PositionHolder::Group(format!("{LINK_GROUP_PREFIX}dc-b"))
    }

    fn positions_of(response: GeoPositionsResponse) -> (u64, LogPositions) {
        match response {
            GeoPositionsResponse::Positions {
                marker,
                partitions,
                next_partition_id: None,
            } => (marker, from_wire(partitions)),
            other @ (GeoPositionsResponse::NotHeld
            | GeoPositionsResponse::Unchanged { .. }
            | GeoPositionsResponse::Positions { .. }) => {
                panic!("expected positions, got {other:?}")
            }
        }
    }

    #[test]
    fn given_a_log_larger_than_a_page_when_answering_should_hand_it_out_in_pages_under_the_bound() {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1)]);
        let holders: BTreeMap<_, _> = (0..8_000)
            .map(|index| (PositionHolder::Group(format!("{index:0>250}")), at(index)))
            .collect();
        let positions: LogPositions = (0..5).map(|id| (id, holders.clone())).collect();
        board.record(
            BTreeMap::from([(link(1), positions.clone())]),
            &held,
            &BTreeSet::new(),
        );

        let mut collected = LogPositions::new();
        let mut markers = BTreeSet::new();
        let mut from = 0;
        let mut pages = 0;
        loop {
            let response = board.answer(&link(1), 0, from).unwrap();
            assert!(response.encoded_size() <= GEO_POSITIONS_PAGE_BYTES + 64);
            let GeoPositionsResponse::Positions {
                marker,
                partitions,
                next_partition_id,
            } = response
            else {
                panic!("expected positions");
            };
            pages += 1;
            markers.insert(marker);
            collected.extend(from_wire(partitions));
            match next_partition_id {
                Some(next) => from = next,
                None => break,
            }
        }
        assert!(pages > 1);
        assert_eq!(markers.len(), 1);
        assert_eq!(collected, positions);
        let marker = markers.pop_first().unwrap();
        assert_eq!(
            board.answer(&link(1), marker, 3).unwrap(),
            GeoPositionsResponse::Unchanged { marker }
        );
    }

    #[test]
    fn given_no_round_yet_when_answering_should_refuse() {
        let board = LinkPositions::default();
        assert_eq!(board.answer(&link(1), 0, 0), Err(LinkPositionsNotReady));
    }

    #[test]
    fn given_a_round_when_answering_should_hand_out_the_positions_then_only_the_marker() {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1)]);
        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(7))]))]),
            &held,
            &BTreeSet::new(),
        );
        let (marker, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_eq!(positions, partition(&[(billing(), at(7))]));
        assert_eq!(
            board.answer(&link(1), marker, 0).unwrap(),
            GeoPositionsResponse::Unchanged { marker }
        );
        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(8))]))]),
            &held,
            &BTreeSet::new(),
        );
        let (changed, positions) = positions_of(board.answer(&link(1), marker, 0).unwrap());
        assert_ne!(changed, marker);
        assert_eq!(positions, partition(&[(billing(), at(8))]));
    }

    #[test]
    fn given_a_log_the_node_leads_nothing_of_when_answering_should_hand_out_no_positions() {
        let board = LinkPositions::default();
        board.record(
            BTreeMap::new(),
            &BTreeSet::from([link(1)]),
            &BTreeSet::new(),
        );
        let (marker, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert!(positions.is_empty());
        assert_ne!(marker, 0);
    }

    #[test]
    fn given_a_round_that_did_not_read_a_log_when_answering_should_refuse_it_until_a_round_reads_it()
     {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1), link(2)]);
        board.record(BTreeMap::new(), &held, &BTreeSet::from([link(1)]));

        assert_eq!(board.answer(&link(1), 0, 0), Err(LinkPositionsNotReady));
        let (_, positions) = positions_of(board.answer(&link(2), 0, 0).unwrap());
        assert!(positions.is_empty(), "the round read every replica of it");

        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(12))]))]),
            &held,
            &BTreeSet::new(),
        );
        let (_, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_eq!(positions, partition(&[(billing(), at(12))]));

        board.record(BTreeMap::new(), &held, &BTreeSet::from([link(1)]));
        let (_, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_eq!(
            positions,
            partition(&[(billing(), at(12))]),
            "a later view change keeps what the node read"
        );
    }

    #[test]
    fn given_a_log_held_after_the_last_round_when_answering_should_refuse_it_until_a_round_reads_it()
     {
        let board = LinkPositions::default();
        board.record(
            BTreeMap::new(),
            &BTreeSet::from([link(1)]),
            &BTreeSet::new(),
        );

        assert_eq!(board.answer(&link(2), 0, 0), Err(LinkPositionsNotReady));

        board.record(
            BTreeMap::from([(link(2), partition(&[(billing(), at(6))]))]),
            &BTreeSet::from([link(1), link(2)]),
            &BTreeSet::new(),
        );
        let (_, positions) = positions_of(board.answer(&link(2), 0, 0).unwrap());
        assert_eq!(positions, partition(&[(billing(), at(6))]));
    }

    #[test]
    fn given_a_partition_the_node_stopped_leading_when_recording_should_keep_its_last_positions() {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1)]);
        let mut first = partition(&[(billing(), at(3))]);
        first.insert(1, BTreeMap::from([(billing(), at(4))]));
        board.record(BTreeMap::from([(link(1), first)]), &held, &BTreeSet::new());
        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(5))]))]),
            &held,
            &BTreeSet::new(),
        );
        let (_, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_eq!(positions[&0][&billing()], at(5));
        assert_eq!(positions[&1][&billing()], at(4));
    }

    #[test]
    fn given_a_log_the_cluster_no_longer_holds_when_recording_should_forget_it() {
        let board = LinkPositions::default();
        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(3))]))]),
            &BTreeSet::from([link(1)]),
            &BTreeSet::new(),
        );
        board.record(BTreeMap::new(), &BTreeSet::new(), &BTreeSet::new());
        assert_eq!(board.answer(&link(1), 0, 0), Err(LinkPositionsNotReady));
    }

    #[test]
    fn given_another_cluster_of_the_same_origin_when_answering_should_refuse() {
        let board = LinkPositions::default();
        board.record(
            BTreeMap::from([(link(1), partition(&[(billing(), at(3))]))]),
            &BTreeSet::from([link(1)]),
            &BTreeSet::new(),
        );
        let rebuilt = LinkLog {
            origin_cluster_uid: 0xB,
            ..link(1)
        };
        assert_eq!(board.answer(&rebuilt, 0, 0), Err(LinkPositionsNotReady));
    }

    #[test]
    fn given_a_group_of_the_link_when_recording_should_leave_it_out() {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1)]);
        board.record(
            BTreeMap::from([(
                link(1),
                partition(&[(billing(), at(3)), (reserved(), at(9))]),
            )]),
            &held,
            &BTreeSet::new(),
        );
        let (_, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_eq!(positions, partition(&[(billing(), at(3))]));
    }

    #[test]
    fn given_a_group_of_the_link_in_an_answer_when_reading_it_should_leave_it_out() {
        let external = PositionHolder::ExternalGroup(format!("{LINK_GROUP_PREFIX}x"));
        let wire = vec![GeoPartitionPositions {
            partition_id: 2,
            entries: vec![
                GeoPositionEntry {
                    holder: GeoHolder::Group("billing".to_owned()),
                    reset: 1,
                    value: GeoPositionValue::Deleted,
                },
                GeoPositionEntry {
                    holder: GeoHolder::ExternalGroup(format!("{LINK_GROUP_PREFIX}x")),
                    reset: 0,
                    value: GeoPositionValue::Offset(4),
                },
                GeoPositionEntry {
                    holder: GeoHolder::Consumer(5),
                    reset: 2,
                    value: GeoPositionValue::Unset,
                },
            ],
        }];
        let positions = from_wire(wire);
        let holders = &positions[&2];
        assert!(!holders.contains_key(&external));
        assert_eq!(
            holders[&billing()],
            GeoPosition {
                reset: 1,
                value: PositionValue::Deleted
            }
        );
        assert_eq!(
            holders[&PositionHolder::Consumer(5)],
            GeoPosition {
                reset: 2,
                value: PositionValue::Unset
            }
        );
    }

    #[test]
    fn given_positions_when_converting_to_the_wire_and_back_should_keep_them() {
        let mut positions = partition(&[
            (billing(), at(3)),
            (PositionHolder::ExternalGroup("billing".to_owned()), at(2)),
            (
                PositionHolder::Consumer(7),
                GeoPosition {
                    reset: 4,
                    value: PositionValue::Unset,
                },
            ),
        ]);
        positions.insert(
            3,
            BTreeMap::from([(
                billing(),
                GeoPosition {
                    reset: 2,
                    value: PositionValue::Deleted,
                },
            )]),
        );
        assert_eq!(from_wire(to_wire(&positions)), positions);
    }

    #[test]
    fn given_followed_and_unhosted_linked_partitions_when_recording_should_refresh_resets_and_drop_unhosted()
     {
        let board = LinkPositions::default();
        let held = BTreeSet::from([link(1)]);
        let mut initial = partition(&[(billing(), at(3))]);
        initial.insert(1, BTreeMap::from([(billing(), at(4))]));
        board.record_with_followed(
            BTreeMap::from([(
                link(1),
                LinkLogSnapshot {
                    positions: initial,
                    forgotten: LogPositions::new(),
                },
            )]),
            BTreeMap::new(),
            Some(&BTreeMap::from([(link(1), BTreeSet::from([0, 1]))])),
            &held,
            &BTreeSet::new(),
        );

        // Node stops leading both; partition 0 advances forward only (no rewrite),
        // partition 1 is no longer hosted (dropped).
        let (before_marker, _) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        board.record_with_followed(
            BTreeMap::new(),
            BTreeMap::from([(
                link(1),
                LinkLogSnapshot {
                    positions: partition(&[(billing(), at(9))]),
                    forgotten: LogPositions::new(),
                },
            )]),
            Some(&BTreeMap::from([(link(1), BTreeSet::from([0]))])),
            &held,
            &BTreeSet::new(),
        );
        let (after_drop_marker, positions) = positions_of(board.answer(&link(1), 0, 0).unwrap());
        assert_ne!(after_drop_marker, before_marker);
        assert_eq!(positions.keys().copied().collect::<Vec<_>>(), [0]);
        assert_eq!(
            positions[&0][&billing()],
            at(3),
            "forward advance on followed partition does not rewrite"
        );

        // A reset or forgotten drop on followed partition 0 refreshes the board.
        let dead = GeoPosition {
            reset: 1,
            value: PositionValue::Deleted,
        };
        board.record_with_followed(
            BTreeMap::new(),
            BTreeMap::from([(
                link(1),
                LinkLogSnapshot {
                    positions: BTreeMap::from([(0, BTreeMap::new())]),
                    forgotten: BTreeMap::from([(0, BTreeMap::from([(billing(), dead)]))]),
                },
            )]),
            Some(&BTreeMap::from([(link(1), BTreeSet::from([0]))])),
            &held,
            &BTreeSet::new(),
        );
        let GeoPositionsResponse::Positions { partitions, .. } =
            board.answer(&link(1), after_drop_marker, 0).unwrap()
        else {
            panic!("expected refreshed positions");
        };
        let decoded = from_wire_snapshot(partitions);
        assert!(decoded.positions[&0].is_empty());
        assert_eq!(decoded.forgotten[&0][&billing()], dead);
    }
}
