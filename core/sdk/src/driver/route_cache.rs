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

//! The routes of one client. A route needs a lookup again, which starts at the
//! metadata primary, once [`ROUTE_IDLE_MAX`] passed since its own lookup and
//! since its primary answered any request routed to it. A route goes stale
//! after a refusal or a failure, and a stale route keeps its epoch and view as
//! the lowest that its next lookup accepts while that partition stays in the
//! cache (eviction past [`MAX_CACHED_ROUTES`] drops that floor, and the server's
//! `NotPrimary` refusal still redirects to the current primary). A move starts
//! a new epoch whose views can be lower than those of the sealed source, so
//! routes of one history order by epoch, then by view.

use iggy_binary_protocol::requests::messages::GetPartitionRouteRequest;
use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use iggy_common::partition_route::{CachedRoute, RefusalKey, RouteKey, RouteRefusal};
use iggy_common::wire_conversions::identifier_to_wire;
use iggy_common::{IdKind, Identifier, IdleRoute, IggyError, RoutedCount};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;
use tokio::time::Instant;

use super::{PartitionTarget, ROUTE_PROGRESS_INTERVAL};

/// The most routes that one client keeps. A new route beyond it evicts the
/// oldest lookup.
pub const MAX_CACHED_ROUTES: usize = 4096;

/// How long a route serves after its lookup or the last reply of its primary
/// to a request routed to it. A node too slow to keep its partitions hands
/// them all off and then answers nothing as a primary, yet it can take
/// seconds to refuse a request. So the lookup of an idle route asks the
/// metadata primary first, not the primary of the route. A reply for any
/// partition counts, since a client that spreads its writes revisits each
/// partition only now and then and would otherwise look up before each write.
pub const ROUTE_IDLE_MAX: Duration = Duration::from_secs(5);

/// A partition as its caller spelled it. A stream or topic named by number
/// and the same one named by name are two keys.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_field_names,
    reason = "the fields carry the names of the request fields that they fill"
)]
pub struct PartitionKey {
    pub(crate) stream_id: Identifier,
    pub(crate) topic_id: Identifier,
    pub(crate) partition_id: u32,
}

impl From<&PartitionTarget<'_>> for PartitionKey {
    fn from(target: &PartitionTarget<'_>) -> Self {
        Self {
            stream_id: target.stream_id.clone(),
            topic_id: target.topic_id.clone(),
            partition_id: target.partition_id,
        }
    }
}

impl TryFrom<&PartitionKey> for GetPartitionRouteRequest {
    type Error = IggyError;

    fn try_from(key: &PartitionKey) -> Result<Self, Self::Error> {
        Ok(Self {
            stream_id: identifier_to_wire(&key.stream_id)?,
            topic_id: identifier_to_wire(&key.topic_id)?,
            partition_id: key.partition_id,
        })
    }
}

#[derive(Debug)]
struct Entry {
    cached: CachedRoute,
    stale: bool,
    /// The replica that the next lookup asks first. The ids after it follow.
    ask_first: Option<u8>,
    /// Orders the entries for eviction.
    lookup: u64,
    looked_up_at: Instant,
    /// When the primary of the route last answered a call routed to this
    /// partition, `None` before the first reply.
    answered_at: Option<Instant>,
}

impl Entry {
    fn refusal_key(&self, partition_id: u32) -> Option<RefusalKey> {
        self.cached.refusal.is_some().then_some((
            (
                self.cached.fence,
                self.cached.route.incarnation,
                partition_id,
            ),
            self.lookup,
        ))
    }

    /// Whether the route serves the session of `fence` and is not stale or
    /// older than the metadata `watermark` that the session saw.
    const fn is_usable(&self, fence: u64, watermark: u64) -> bool {
        !self.stale && self.cached.fence == fence && self.cached.route.metadata_op >= watermark
    }
}

const fn kind_index(kind: IdKind) -> usize {
    match kind {
        IdKind::Numeric => 0,
        IdKind::String => 1,
    }
}

const fn opposite_kind(kind: IdKind) -> IdKind {
    match kind {
        IdKind::Numeric => IdKind::String,
        IdKind::String => IdKind::Numeric,
    }
}

/// Refreshed partition count learned from `GET_TOPIC` for one `(stream_id, topic_id)` spelling.
#[derive(Debug, Clone, Copy)]
struct ObservedCount {
    partitions_count: u32,
    metadata_op: u64,
    fence: u64,
    lookup: u64,
    observed_at: Instant,
}

impl ObservedCount {
    fn is_usable(&self, fence: u64, watermark: u64) -> bool {
        self.fence == fence
            && self.metadata_op >= watermark
            && self.observed_at.elapsed() <= ROUTE_IDLE_MAX
    }
}

/// Cached per-topic partition count verdict invalidated whenever route or observed-count state
/// mutates, making steady-state keyed and balanced sends O(1) even with mixed topic spellings.
#[derive(Debug, Clone, Copy)]
struct CachedCountVerdict {
    version: u64,
    fence: u64,
    watermark: u64,
    count: Option<u32>,
    observed_expires_at: Option<Instant>,
    live_route: Option<(u8, Instant)>,
}

/// Heap-boxed alias indices and refreshed `GET_TOPIC` counts, kept out of line so
/// `RouteCache` stays compact inside `OperationDriver` and `ClientWrapper`.
#[derive(Debug, Default)]
struct AliasIndex {
    /// Topics per stream partitioned by topic `IdKind`, for O(1) same-stream alias lookups.
    topics_by_stream_kind: HashMap<Identifier, [HashSet<Identifier>; 2]>,
    /// Streams per topic partitioned by stream `IdKind`, for O(1) same-topic alias lookups.
    streams_by_topic_kind: HashMap<Identifier, [HashSet<Identifier>; 2]>,
    /// Topics grouped by `(stream_id.kind, topic_id.kind)` for opposite-kind alias lookups.
    topics_by_kinds: [[HashSet<(Identifier, Identifier)>; 2]; 2],
    /// Refreshed partition counts from `GET_TOPIC`, keyed by stream then topic, so an unrelated
    /// potential alias with a newer route does not trigger repeated `GET_TOPIC` calls.
    observed_counts: HashMap<Identifier, HashMap<Identifier, ObservedCount>>,
    /// Memoized alias-aware partition count verdicts per `(stream_id, topic_id)`.
    verdicts: HashMap<Identifier, HashMap<Identifier, CachedCountVerdict>>,
}

/// The routes of one topic as its caller spelled it, by partition.
type TopicRoutes = HashMap<u32, Entry>;

#[derive(Debug, Default)]
pub struct RouteCache {
    /// The routes by stream, then by topic, so the partition count of a
    /// topic reads only the routes of that topic.
    streams: HashMap<Identifier, HashMap<Identifier, TopicRoutes>>,
    /// Indexed candidate aliases and refreshed `GET_TOPIC` counts.
    aliases: Box<AliasIndex>,
    /// The key of every entry by its lookup, so an eviction at capacity
    /// finds the oldest entry without a scan.
    by_lookup: BTreeMap<u64, PartitionKey>,
    /// Only aliases with an outstanding refusal are indexed, until replacement or eviction.
    refused: BTreeSet<RefusalKey>,
    /// When each replica last answered a request routed to it as a primary.
    answered: HashMap<u8, Instant>,
    /// All `(stream_id, topic_id)` spellings currently holding a route for each topic incarnation,
    /// so `partition_count` sees the newest usable count learned under any spelling of that topic.
    incarnation_spellings: HashMap<u64, Vec<(Identifier, Identifier)>>,
    /// Bumped whenever a route lookup replaces an entry with a different topic incarnation or
    /// discovers a second spelling for an existing incarnation.
    incarnation_changes: u64,
    /// Bumped on every route or observed-count mutation to invalidate memoized count verdicts.
    version: u64,
    lookups: u64,
    refusals: u64,
}

impl RouteCache {
    pub(crate) const fn incarnation_changes(&self) -> u64 {
        self.incarnation_changes
    }

    const fn bump_version(&mut self) {
        self.version = self.version.wrapping_add(1);
    }

    pub(super) fn observe_partition_count(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        details: &iggy_common::TopicDetails,
        fence: u64,
    ) {
        self.bump_version();
        let max_metadata_op = details
            .partitions
            .iter()
            .map(|partition| partition.context.metadata_op)
            .max()
            .unwrap_or(0);
        let mut verified_aliases = Vec::new();
        if self
            .streams
            .get(stream_id)
            .is_some_and(|topics| topics.contains_key(topic_id))
        {
            verified_aliases.push((stream_id.clone(), topic_id.clone()));
        }
        for partition in &details.partitions {
            let context = partition.context;
            let Some(aliases) = self.incarnation_spellings.get(&context.incarnation) else {
                continue;
            };
            for (stream, topic) in aliases {
                if stream == stream_id && topic == topic_id {
                    continue;
                }
                if !verified_aliases
                    .iter()
                    .any(|(s, t)| s == stream && t == topic)
                    && self
                        .streams
                        .get(stream)
                        .and_then(|topics| topics.get(topic))
                        .and_then(|routes| routes.get(&partition.id))
                        .is_some_and(|entry| entry.cached.route.incarnation == context.incarnation)
                {
                    verified_aliases.push((stream.clone(), topic.clone()));
                }
            }
        }
        let contexts: HashMap<_, _> = details
            .partitions
            .iter()
            .map(|partition| (partition.id, partition.context.incarnation))
            .collect();
        for (stream, topic) in verified_aliases {
            if details.partitions_count > 0 && max_metadata_op > 0 {
                self.record_observed_count(
                    &stream,
                    &topic,
                    details.partitions_count,
                    max_metadata_op,
                    fence,
                );
            }
            if let Some(routes) = self
                .streams
                .get_mut(&stream)
                .and_then(|topics| topics.get_mut(&topic))
            {
                for (id, entry) in routes {
                    let route = &entry.cached.route;
                    if route.metadata_op <= max_metadata_op
                        && (route.partitions_count != details.partitions_count
                            || contexts.get(id).is_none_or(|&incarnation| {
                                incarnation != 0 && incarnation != route.incarnation
                            }))
                    {
                        entry.stale = true;
                        entry.ask_first = None;
                    }
                }
            }
        }
    }

    fn record_observed_count(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
        metadata_op: u64,
        fence: u64,
    ) {
        let should_update = self
            .observed_count(stream_id, topic_id)
            .is_none_or(|prev| prev.fence != fence || metadata_op >= prev.metadata_op);
        if !should_update {
            return;
        }
        self.lookups += 1;
        let observed = ObservedCount {
            partitions_count,
            metadata_op,
            fence,
            lookup: self.lookups,
            observed_at: Instant::now(),
        };
        let _: Option<ObservedCount> = self
            .aliases
            .observed_counts
            .entry(stream_id.clone())
            .or_default()
            .insert(topic_id.clone(), observed);
        self.bump_version();
    }

    fn observed_count(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Option<ObservedCount> {
        self.aliases
            .observed_counts
            .get(stream_id)?
            .get(topic_id)
            .copied()
    }

    fn remove_observed_count(&mut self, stream_id: &Identifier, topic_id: &Identifier) {
        let mut removed = false;
        if let Some(topics) = self.aliases.observed_counts.get_mut(stream_id) {
            removed = topics.remove(topic_id).is_some();
            if topics.is_empty() {
                let _: Option<HashMap<Identifier, ObservedCount>> =
                    self.aliases.observed_counts.remove(stream_id);
            }
        }
        if removed {
            self.bump_version();
        }
    }

    fn index_topic(&mut self, stream_id: &Identifier, topic_id: &Identifier) {
        let stream_idx = kind_index(stream_id.kind);
        let topic_idx = kind_index(topic_id.kind);
        let _: bool = self
            .aliases
            .topics_by_stream_kind
            .entry(stream_id.clone())
            .or_default()[topic_idx]
            .insert(topic_id.clone());
        let _: bool = self
            .aliases
            .streams_by_topic_kind
            .entry(topic_id.clone())
            .or_default()[stream_idx]
            .insert(stream_id.clone());
        let _: bool = self.aliases.topics_by_kinds[stream_idx][topic_idx]
            .insert((stream_id.clone(), topic_id.clone()));
    }

    fn unindex_topic(&mut self, stream_id: &Identifier, topic_id: &Identifier) {
        let stream_idx = kind_index(stream_id.kind);
        let topic_idx = kind_index(topic_id.kind);
        if let Some(by_kind) = self.aliases.topics_by_stream_kind.get_mut(stream_id) {
            let _: bool = by_kind[topic_idx].remove(topic_id);
            if by_kind.iter().all(HashSet::is_empty) {
                let _: Option<[HashSet<Identifier>; 2]> =
                    self.aliases.topics_by_stream_kind.remove(stream_id);
            }
        }
        if let Some(by_kind) = self.aliases.streams_by_topic_kind.get_mut(topic_id) {
            let _: bool = by_kind[stream_idx].remove(stream_id);
            if by_kind.iter().all(HashSet::is_empty) {
                let _: Option<[HashSet<Identifier>; 2]> =
                    self.aliases.streams_by_topic_kind.remove(topic_id);
            }
        }
        let _: bool = self.aliases.topics_by_kinds[stream_idx][topic_idx]
            .remove(&(stream_id.clone(), topic_id.clone()));
        if let Some(topics) = self.aliases.verdicts.get_mut(stream_id) {
            let _: Option<CachedCountVerdict> = topics.remove(topic_id);
            if topics.is_empty() {
                let _: Option<HashMap<Identifier, CachedCountVerdict>> =
                    self.aliases.verdicts.remove(stream_id);
            }
        }
    }

    /// Evaluates one candidate alias topic against `own_routes`, updating `best` if verified to
    /// be the same topic or recording it in `unmatched_newer` if disjoint and possibly newer.
    #[expect(
        clippy::too_many_arguments,
        reason = "evaluates one candidate alias without allocating a helper struct per call"
    )]
    fn inspect_alias(
        &self,
        own_routes: &TopicRoutes,
        other_stream: &Identifier,
        other_topic: &Identifier,
        fence: u64,
        watermark: u64,
        best: &mut (u64, u64, u32),
        unmatched_newer: &mut Vec<(u64, u32)>,
        observed_expires_at: &mut Option<Instant>,
    ) {
        let Some(other_routes) = self.topic(other_stream, other_topic) else {
            return;
        };
        let mut matched = false;
        let mut conflict = false;
        let mut other_best: Option<(u64, u64, u32)> = None;
        for (&partition_id, entry) in other_routes {
            if !entry.is_usable(fence, watermark) {
                continue;
            }
            let candidate = (
                entry.cached.route.metadata_op,
                entry.lookup,
                entry.cached.route.partitions_count,
            );
            if other_best.is_none_or(|current| (candidate.0, candidate.1) > (current.0, current.1))
            {
                other_best = Some(candidate);
            }
            if let Some(ours) = own_routes
                .get(&partition_id)
                .filter(|own_entry| own_entry.is_usable(fence, watermark))
            {
                if ours.cached.route.incarnation != 0
                    && ours.cached.route.incarnation == entry.cached.route.incarnation
                {
                    matched = true;
                } else {
                    conflict = true;
                }
            }
        }
        if matched
            && !conflict
            && let Some(observed) = self
                .observed_count(other_stream, other_topic)
                .filter(|observed| observed.is_usable(fence, watermark))
        {
            let expires = observed.observed_at + ROUTE_IDLE_MAX;
            *observed_expires_at =
                Some(observed_expires_at.map_or(expires, |current| current.min(expires)));
            let candidate = (
                observed.metadata_op,
                observed.lookup,
                observed.partitions_count,
            );
            if other_best.is_none_or(|current| (candidate.0, candidate.1) > (current.0, current.1))
            {
                other_best = Some(candidate);
            }
        }
        let Some(other_best) = other_best else {
            return;
        };
        if matched && !conflict {
            if (other_best.0, other_best.1) > (best.0, best.1) {
                *best = other_best;
            }
        } else if !conflict {
            unmatched_newer.push((other_best.0, other_best.2));
        }
    }

    /// The partition count that the newest usable route of a topic names, unless all usable
    /// routes of the topic are idle for longer than [`ROUTE_IDLE_MAX`]. Shares counts across
    /// spellings verified to refer to the same topic through a common partition incarnation, and
    /// returns `None` to trigger a refresh when an unmatched spelling that could alias this topic
    /// holds a newer differing count.
    pub(crate) fn partition_count(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        fence: u64,
        watermark: u64,
    ) -> Option<u32> {
        if let Some(verdict) = self.cached_partition_count(stream_id, topic_id, fence, watermark) {
            return verdict.count;
        }
        let verdict = self.compute_partition_count(stream_id, topic_id, fence, watermark)?;
        let count = verdict.count;
        let _: Option<CachedCountVerdict> = self
            .aliases
            .verdicts
            .entry(stream_id.clone())
            .or_default()
            .insert(topic_id.clone(), verdict);
        count
    }

    fn cached_partition_count(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        fence: u64,
        watermark: u64,
    ) -> Option<CachedCountVerdict> {
        let verdict = self
            .aliases
            .verdicts
            .get(stream_id)
            .and_then(|topics| topics.get(topic_id))
            .copied()?;
        (verdict.version == self.version
            && verdict.fence == fence
            && verdict.watermark == watermark
            && verdict
                .observed_expires_at
                .is_none_or(|expires| Instant::now() <= expires)
            && verdict
                .live_route
                .is_none_or(|(replica, time)| self.is_confirmed(replica, time)))
        .then_some(verdict)
    }

    fn compute_partition_count(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        fence: u64,
        watermark: u64,
    ) -> Option<CachedCountVerdict> {
        let own_routes = self.topic(stream_id, topic_id)?;
        let usable = own_routes
            .values()
            .filter(|entry| entry.is_usable(fence, watermark));
        let live_route = usable
            .clone()
            .filter(|entry| self.confirmed(entry))
            .max_by_key(|entry| self.last_confirmed_at(entry))
            .map(|entry| (entry.cached.route.primary_replica, entry.looked_up_at));
        let observed = self
            .observed_count(stream_id, topic_id)
            .filter(|value| value.is_usable(fence, watermark));
        if live_route.is_none() && observed.is_none() {
            return None;
        }
        let mut observed_expires_at = observed.map(|value| value.observed_at + ROUTE_IDLE_MAX);
        let mut best = usable
            .map(|entry| {
                (
                    entry.cached.route.metadata_op,
                    entry.lookup,
                    entry.cached.route.partitions_count,
                )
            })
            .chain(observed.map(|value| (value.metadata_op, value.lookup, value.partitions_count)))
            .max()?;
        let opp_stream = kind_index(opposite_kind(stream_id.kind));
        let opp_topic = kind_index(opposite_kind(topic_id.kind));
        let mut unmatched_newer = Vec::new();
        if let Some(by_kind) = self.aliases.topics_by_stream_kind.get(stream_id) {
            for other_topic in &by_kind[opp_topic] {
                self.inspect_alias(
                    own_routes,
                    stream_id,
                    other_topic,
                    fence,
                    watermark,
                    &mut best,
                    &mut unmatched_newer,
                    &mut observed_expires_at,
                );
            }
        }
        if let Some(by_kind) = self.aliases.streams_by_topic_kind.get(topic_id) {
            for other_stream in &by_kind[opp_stream] {
                self.inspect_alias(
                    own_routes,
                    other_stream,
                    topic_id,
                    fence,
                    watermark,
                    &mut best,
                    &mut unmatched_newer,
                    &mut observed_expires_at,
                );
            }
        }
        for (other_stream, other_topic) in &self.aliases.topics_by_kinds[opp_stream][opp_topic] {
            self.inspect_alias(
                own_routes,
                other_stream,
                other_topic,
                fence,
                watermark,
                &mut best,
                &mut unmatched_newer,
                &mut observed_expires_at,
            );
        }
        let count = (!unmatched_newer
            .into_iter()
            .any(|(metadata_op, count)| metadata_op > best.0 && count != best.2))
        .then_some(best.2);
        Some(CachedCountVerdict {
            version: self.version,
            fence,
            watermark,
            count,
            observed_expires_at,
            live_route,
        })
    }

    /// [`Self::partition_count`] for one send, with the hash of its key if it has one.
    pub(crate) fn routed_count(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        key_hash: Option<u32>,
        fence: u64,
        watermark: u64,
    ) -> RoutedCount {
        let Some(partitions_count) = self.partition_count(stream_id, topic_id, fence, watermark)
        else {
            return RoutedCount::Unknown;
        };
        let Some(partition_id) = key_hash.and_then(|hash| hash.checked_rem(partitions_count))
        else {
            return RoutedCount::Known(partitions_count);
        };
        let route = self
            .topic(stream_id, topic_id)
            .and_then(|routes| routes.get(&partition_id));
        match route {
            Some(entry) if entry.is_usable(fence, watermark) && self.confirmed(entry) => {
                RoutedCount::Known(partitions_count)
            }
            // The partition can be without a primary for long, and the other sends to the topic
            // must not wait for its route.
            Some(entry) if entry.stale => RoutedCount::Unknown,
            _ => RoutedCount::Idle(IdleRoute { partition_id }),
        }
    }

    /// The route of `key`, unless it is stale, idle for longer than
    /// [`ROUTE_IDLE_MAX`], from another session, or older than the metadata
    /// `watermark` that the session saw.
    ///
    /// The watermark is global: one metadata write of the session costs every
    /// cached route one more lookup at its next use, even for topics that the
    /// write did not touch. A fence per topic needs trusted provenance of the
    /// topics that each metadata commit touched, and the client has none. A
    /// reply names only its commit. A request names its stream and topic as
    /// the caller spelled them, by number or by name, or names only the stream
    /// for a change to all of its topics. A fence keyed by those spellings
    /// would miss a route cached under another spelling of the same topic, so
    /// a route from before the write could stay usable.
    pub(crate) fn usable(
        &self,
        key: &PartitionKey,
        fence: u64,
        watermark: u64,
    ) -> Option<PartitionEpochRouteResponse> {
        self.entry(key)
            .filter(|entry| entry.is_usable(fence, watermark) && self.confirmed(entry))
            .map(|entry| entry.cached.route)
    }

    /// [`Self::usable`] without the idle check, for a read that goes to a
    /// replica. Such a read never routes to the primary, so the primary of its
    /// route never answers and the route would otherwise go idle after
    /// [`ROUTE_IDLE_MAX`] and force one lookup per partition on the metadata
    /// primary every few seconds. The replica validates the route, and a moved
    /// primary marks it stale through [`Self::may_have_moved`], so an idle one
    /// still serves the read.
    pub(crate) fn usable_for_replica(
        &self,
        key: &PartitionKey,
        fence: u64,
        watermark: u64,
    ) -> Option<PartitionEpochRouteResponse> {
        self.entry(key)
            .filter(|entry| entry.is_usable(fence, watermark))
            .map(|entry| entry.cached.route)
    }

    /// Keeps every route whose primary is `replica` usable after it answered a
    /// request routed to it at `now`.
    pub(crate) fn confirm(&mut self, replica: u8, now: Instant) {
        let _: Option<Instant> = self.answered.insert(replica, now);
    }

    /// Renews the route of `key` as a hint of [`TopicPrimaries::fresh_primary`]
    /// after its primary `replica` answered a call routed to that partition at
    /// `now`.
    pub(crate) fn confirm_partition(&mut self, key: &PartitionKey, replica: u8, now: Instant) {
        if let Some(entry) = self
            .streams
            .get_mut(&key.stream_id)
            .and_then(|topics| topics.get_mut(&key.topic_id))
            .and_then(|routes| routes.get_mut(&key.partition_id))
            .filter(|entry| entry.cached.route.primary_replica == replica)
        {
            entry.answered_at = Some(now);
        }
    }

    /// The first replica to ask and the current session’s refusal token. A new refusal supersedes the token, so a lookup already in flight cannot clear it.
    pub(crate) fn lookup_hint(&self, key: &PartitionKey, fence: u64) -> (Option<u8>, Option<u64>) {
        self.entry(key)
            .filter(|entry| entry.cached.fence == fence)
            .map_or((None, None), |entry| {
                (
                    entry.ask_first,
                    entry
                        .cached
                        .refusal
                        .filter(|_| entry.cached.route.configuration_epoch != 0)
                        .map(|item| item.token),
                )
            })
    }

    /// Only the moved primary can confirm its refused position using a token captured before this lookup. A newer position needs no token, even when the previous view was `u32::MAX`.
    pub(crate) fn merge_lookup(
        &mut self,
        key: &PartitionKey,
        answer: PartitionEpochRouteResponse,
        fence: u64,
        confirmation: Option<u64>,
    ) -> Option<PartitionEpochRouteResponse> {
        let kind = if key.stream_id.kind == IdKind::Numeric && key.topic_id.kind == IdKind::Numeric
        {
            RouteKey::Numeric
        } else {
            RouteKey::Named
        };
        let merged = CachedRoute {
            route: answer,
            fence,
            refusal: None,
        }
        .merge(
            self.entry(key).map(|entry| entry.cached),
            kind,
            confirmation,
            key.partition_id,
            &self.refused,
            |lookup| {
                self.entry(self.by_lookup.get(&lookup)?)
                    .map(|entry| entry.cached)
            },
        )?;
        let route = merged.route;
        let refused = merged.refusal;
        if self.entry(key).is_none() && self.by_lookup.len() >= MAX_CACHED_ROUTES {
            self.evict_oldest();
        }
        self.lookups += 1;
        let is_new_topic = self.topic(&key.stream_id, &key.topic_id).is_none();
        let replaced = self
            .streams
            .entry(key.stream_id.clone())
            .or_default()
            .entry(key.topic_id.clone())
            .or_default()
            .insert(
                key.partition_id,
                Entry {
                    cached: merged,
                    stale: refused.is_some(),
                    ask_first: refused.map(|_| route.primary_replica),
                    lookup: self.lookups,
                    looked_up_at: Instant::now(),
                    answered_at: None,
                },
            );
        if is_new_topic {
            self.index_topic(&key.stream_id, &key.topic_id);
        }
        if let Some(replaced) = replaced {
            if let Some(index) = replaced.refusal_key(key.partition_id) {
                let _: bool = self.refused.remove(&index);
            }
            let _: Option<PartitionKey> = self.by_lookup.remove(&replaced.lookup);
            if replaced.cached.route.incarnation != route.incarnation {
                self.incarnation_changes = self.incarnation_changes.wrapping_add(1);
                self.remove_observed_count(&key.stream_id, &key.topic_id);
                let still_present =
                    self.topic(&key.stream_id, &key.topic_id)
                        .is_some_and(|routes| {
                            routes.values().any(|entry| {
                                entry.cached.route.incarnation == replaced.cached.route.incarnation
                            })
                        });
                if !still_present
                    && let Some(spellings) = self
                        .incarnation_spellings
                        .get_mut(&replaced.cached.route.incarnation)
                {
                    spellings.retain(|(s, t)| s != &key.stream_id || t != &key.topic_id);
                    if spellings.is_empty() {
                        let _: Option<Vec<(Identifier, Identifier)>> = self
                            .incarnation_spellings
                            .remove(&replaced.cached.route.incarnation);
                    }
                }
            }
        }
        if refused.is_some() {
            let _: bool = self
                .refused
                .insert(((fence, route.incarnation, key.partition_id), self.lookups));
        }
        let _: Option<PartitionKey> = self.by_lookup.insert(self.lookups, key.clone());
        let spellings = self
            .incarnation_spellings
            .entry(route.incarnation)
            .or_default();
        if !spellings
            .iter()
            .any(|(s, t)| s == &key.stream_id && t == &key.topic_id)
        {
            spellings.push((key.stream_id.clone(), key.topic_id.clone()));
            if spellings.len() > 1 {
                self.incarnation_changes = self.incarnation_changes.wrapping_add(1);
            }
        }
        self.bump_version();
        refused.is_none().then_some(route)
    }

    /// Marks the history of `route` stale after the history changed or the
    /// owner moved. The next lookup starts at the metadata primary.
    pub(crate) fn invalidate(&mut self, route: &PartitionEpochRouteResponse, partition_id: u32) {
        if let Some(spellings) = self.incarnation_spellings.get(&route.incarnation).cloned() {
            for (stream, topic) in spellings {
                self.remove_observed_count(&stream, &topic);
            }
        }
        self.update_aliases(route, partition_id, |entry| {
            entry.stale = true;
            entry.ask_first = None;
        });
    }

    /// Notes that the primary of `route` refused a request with
    /// `TransientNotAccepted` in `view`. A partition primary names its own
    /// view, so a view above that of the route means that the primary went
    /// into a view change, and the next lookup asks the metadata primary.
    /// Otherwise the primary holds its admission for a while, as it does while
    /// it drains a planned primary transfer or catches up on metadata, and a
    /// lookup would name it again. So the route keeps serving until
    /// [`ROUTE_PROGRESS_INTERVAL`] passed since its lookup.
    pub(crate) fn refused(
        &mut self,
        route: &PartitionEpochRouteResponse,
        partition_id: u32,
        view: Option<u32>,
    ) {
        match view {
            Some(view) if view > route.view => self.invalidate(route, partition_id),
            Some(_) => {
                let now = Instant::now();
                self.update_aliases(route, partition_id, |entry| {
                    if now.duration_since(entry.looked_up_at) >= ROUTE_PROGRESS_INTERVAL {
                        entry.stale = true;
                        entry.ask_first = Some(route.primary_replica.wrapping_add(1));
                    }
                });
            }
            None => self.failed(route, partition_id),
        }
    }

    /// Marks the history of `route` stale after its primary refused or failed
    /// a request on it. The next lookup starts after that replica.
    pub(crate) fn failed(&mut self, route: &PartitionEpochRouteResponse, partition_id: u32) {
        self.update_aliases(route, partition_id, |entry| {
            entry.stale = true;
            entry.ask_first = Some(route.primary_replica.wrapping_add(1));
        });
    }

    /// Ask the refusing primary first. At a nonzero epoch it can confirm the
    /// same position with a fresh refusal token and metadata at least as
    /// recent as the refusal and the session watermark. Other replies must advance.
    pub(crate) fn not_primary(
        &mut self,
        route: &PartitionEpochRouteResponse,
        partition_id: u32,
        fence: u64,
    ) {
        self.refusals += 1;
        let refusal = self.refusals;
        self.update_aliases(route, partition_id, |entry| {
            if entry.cached.fence > fence
                || (
                    entry.cached.route.configuration_epoch,
                    entry.cached.route.view,
                ) > (route.configuration_epoch, route.view)
            {
                return;
            }
            entry.cached.route.configuration_epoch = route.configuration_epoch;
            entry.cached.route.view = route.view;
            entry.cached.route.primary_replica = route.primary_replica;
            entry.stale = true;
            entry.cached.fence = fence;
            entry.cached.refusal = Some(RouteRefusal {
                token: refusal,
                metadata_op: route.metadata_op,
            });
            entry.ask_first = Some(route.primary_replica);
        });
    }

    /// Marks the routes of `partitions` stale after a primary answered that
    /// it is not the primary of one of them. The answer does not name that
    /// partition, so every floor stays, and each next lookup asks the primary
    /// of its route first.
    pub(crate) fn may_have_moved(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[u32],
    ) {
        for &partition_id in partitions {
            let Some(route) = self.route_of(stream_id, topic_id, partition_id) else {
                continue;
            };
            self.update_aliases(&route, partition_id, |entry| {
                entry.stale = true;
                entry.ask_first = Some(route.primary_replica);
            });
        }
    }

    /// [`Self::invalidate`] for the cached route of each of `partitions`.
    pub(crate) fn invalidate_partitions(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[u32],
    ) {
        for &partition_id in partitions {
            if let Some(route) = self.route_of(stream_id, topic_id, partition_id) {
                self.invalidate(&route, partition_id);
            }
        }
    }

    /// Every spelling of one partition history shares its staleness.
    fn update_aliases(
        &mut self,
        route: &PartitionEpochRouteResponse,
        partition_id: u32,
        mut update: impl FnMut(&mut Entry),
    ) {
        let mut changed = false;
        let partitions = self
            .streams
            .values_mut()
            .flat_map(HashMap::values_mut)
            .filter_map(|routes| routes.get_mut(&partition_id));
        for entry in partitions {
            if entry.cached.route.incarnation == route.incarnation {
                changed = true;
                let previous = entry.refusal_key(partition_id);
                update(entry);
                let next = entry.refusal_key(partition_id);
                if previous != next {
                    if let Some(index) = previous {
                        let _: bool = self.refused.remove(&index);
                    }
                    if let Some(index) = next {
                        let _: bool = self.refused.insert(index);
                    }
                }
            }
        }
        if changed {
            self.bump_version();
        }
    }

    /// Removes the oldest entry, and the maps of its topic and stream once
    /// they hold no route.
    fn evict_oldest(&mut self) {
        let Some((_, oldest)) = self.by_lookup.pop_first() else {
            return;
        };
        self.bump_version();
        let Some(topics) = self.streams.get_mut(&oldest.stream_id) else {
            return;
        };
        if let Some(routes) = topics.get_mut(&oldest.topic_id) {
            let mut removed_incarnation = None;
            if let Some(entry) = routes.remove(&oldest.partition_id) {
                removed_incarnation = Some(entry.cached.route.incarnation);
                if let Some(index) = entry.refusal_key(oldest.partition_id) {
                    let _: bool = self.refused.remove(&index);
                }
            }
            if let Some(incarnation) = removed_incarnation
                && !routes
                    .values()
                    .any(|entry| entry.cached.route.incarnation == incarnation)
                && let Some(spellings) = self.incarnation_spellings.get_mut(&incarnation)
            {
                spellings.retain(|(s, t)| s != &oldest.stream_id || t != &oldest.topic_id);
                if spellings.is_empty() {
                    let _: Option<Vec<(Identifier, Identifier)>> =
                        self.incarnation_spellings.remove(&incarnation);
                }
            }
            let topic_empty = routes.is_empty();
            if topic_empty {
                let _: Option<TopicRoutes> = topics.remove(&oldest.topic_id);
            }
            if topics.is_empty() {
                let _: Option<HashMap<Identifier, TopicRoutes>> =
                    self.streams.remove(&oldest.stream_id);
            }
            if topic_empty {
                self.unindex_topic(&oldest.stream_id, &oldest.topic_id);
                self.remove_observed_count(&oldest.stream_id, &oldest.topic_id);
            }
        } else if topics.is_empty() {
            let _: Option<HashMap<Identifier, TopicRoutes>> =
                self.streams.remove(&oldest.stream_id);
        }
    }

    fn topic(&self, stream_id: &Identifier, topic_id: &Identifier) -> Option<&TopicRoutes> {
        self.streams.get(stream_id)?.get(topic_id)
    }

    /// The cached routes of one topic, found once for all the partitions
    /// that a read or a send picks among.
    pub(crate) fn primaries(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> TopicPrimaries<'_> {
        TopicPrimaries(self.topic(stream_id, topic_id))
    }

    /// The cached route of a partition, also a stale one.
    fn route_of(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: u32,
    ) -> Option<PartitionEpochRouteResponse> {
        self.topic(stream_id, topic_id)?
            .get(&partition_id)
            .map(|entry| entry.cached.route)
    }

    fn entry(&self, key: &PartitionKey) -> Option<&Entry> {
        self.topic(&key.stream_id, &key.topic_id)?
            .get(&key.partition_id)
    }

    fn last_confirmed_at(&self, entry: &Entry) -> Instant {
        let looked_up_at = entry.looked_up_at;
        self.answered
            .get(&entry.cached.route.primary_replica)
            .map_or(looked_up_at, |answered| (*answered).max(looked_up_at))
    }

    fn is_confirmed(&self, replica: u8, looked_up_at: Instant) -> bool {
        self.answered
            .get(&replica)
            .map_or(looked_up_at, |answered| (*answered).max(looked_up_at))
            .elapsed()
            <= ROUTE_IDLE_MAX
    }

    /// Whether the lookup of the route of `entry` or the last reply of its
    /// primary came within [`ROUTE_IDLE_MAX`].
    fn confirmed(&self, entry: &Entry) -> bool {
        self.last_confirmed_at(entry).elapsed() <= ROUTE_IDLE_MAX
    }
}

/// The primaries of the cached routes of one topic, as hints only: the call
/// itself still routes by its own lookup.
pub struct TopicPrimaries<'a>(Option<&'a TopicRoutes>);

impl TopicPrimaries<'_> {
    /// The primary of the cached route of a partition, of any age. A read in
    /// the rack of the client takes it, because the replica validates the
    /// route of the read and a moved primary marks it stale.
    pub(crate) fn primary(&self, partition_id: u32) -> Option<u8> {
        self.0?
            .get(&partition_id)
            .map(|entry| entry.cached.route.primary_replica)
    }

    /// [`Self::primary`] while the route is usable for the session of `fence`
    /// and the metadata `watermark`, and its lookup, or the last reply of its
    /// primary to a call routed to this partition, came within `max_age`
    /// before `now`, else `None`. A balanced send prefers the partitions by
    /// it, and an older or stale route counts as unknown, so a send goes
    /// there again and learns of a primary that moved into the rack of the
    /// client. A reply for another partition of the same primary tells
    /// nothing of this one.
    pub(crate) fn fresh_primary(
        &self,
        partition_id: u32,
        fence: u64,
        watermark: u64,
        max_age: Duration,
        now: Instant,
    ) -> Option<u8> {
        let entry = self
            .0?
            .get(&partition_id)
            .filter(|entry| entry.is_usable(fence, watermark))?;
        let fresh_since = entry.answered_at.map_or(entry.looked_up_at, |answered| {
            answered.max(entry.looked_up_at)
        });
        (now.saturating_duration_since(fresh_since) <= max_age)
            .then_some(entry.cached.route.primary_replica)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;

    const FENCE: u64 = 1;
    const METADATA_OP: u64 = 10;
    const INCARNATION: u64 = 7;
    const PARTITION_ID: u32 = 3;
    const PARTITIONS_COUNT: u32 = 4;

    impl RouteCache {
        fn merge(
            &mut self,
            key: &PartitionKey,
            answer: PartitionEpochRouteResponse,
            fence: u64,
        ) -> Option<PartitionEpochRouteResponse> {
            self.merge_lookup(key, answer, fence, None)
        }
    }

    fn key(partition_id: u32) -> PartitionKey {
        PartitionKey {
            stream_id: Identifier::numeric(1).unwrap(),
            topic_id: Identifier::numeric(2).unwrap(),
            partition_id,
        }
    }

    fn answer(
        incarnation: u64,
        metadata_op: u64,
        view: u32,
        primary: u8,
    ) -> PartitionEpochRouteResponse {
        PartitionEpochRouteResponse {
            incarnation,
            configuration_epoch: 0,
            metadata_op,
            view,
            partitions_count: PARTITIONS_COUNT,
            primary_replica: primary,
        }
    }

    /// [`answer`] of the history of [`INCARNATION`] in `configuration_epoch`.
    fn epoch_answer(
        configuration_epoch: u64,
        view: u32,
        primary: u8,
    ) -> PartitionEpochRouteResponse {
        PartitionEpochRouteResponse {
            configuration_epoch,
            ..answer(INCARNATION, METADATA_OP, view, primary)
        }
    }

    fn cached(view: u32, primary: u8) -> (RouteCache, PartitionEpochRouteResponse) {
        let mut cache = RouteCache::default();
        let route = cache
            .merge(
                &key(PARTITION_ID),
                answer(INCARNATION, METADATA_OP, view, primary),
                FENCE,
            )
            .unwrap();
        (cache, route)
    }

    /// Every route in the maps by stream and topic.
    fn cached_routes(cache: &RouteCache) -> usize {
        cache
            .streams
            .values()
            .flat_map(HashMap::values)
            .map(HashMap::len)
            .sum()
    }

    #[test]
    fn given_lower_or_conflicting_hints_when_merging_should_keep_the_highest_view_and_newest_metadata()
     {
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);

        let lower_view = answer(INCARNATION, METADATA_OP, 4, 1);
        let conflict = answer(INCARNATION, METADATA_OP, 5, 1);
        let older_history = answer(INCARNATION - 1, METADATA_OP, 9, 0);
        for refused in [lower_view, conflict, older_history] {
            assert_eq!(cache.merge(&partition, refused, FENCE), None, "{refused:?}");
        }
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), Some(route));

        let lagging = PartitionEpochRouteResponse {
            partitions_count: PARTITIONS_COUNT - 1,
            ..answer(INCARNATION, METADATA_OP - 1, 5, 2)
        };
        let kept = cache.merge(&partition, lagging, FENCE);
        assert_eq!(
            kept,
            Some(route),
            "a lagging replica keeps the newer metadata"
        );
        let later_view = answer(INCARNATION, METADATA_OP, 6, 0);
        let moved = cache.merge(&partition, later_view, FENCE);
        assert_eq!(moved, Some(later_view));
        let new_history = answer(INCARNATION + 1, METADATA_OP + 1, 1, 1);
        let reset = cache.merge(&partition, new_history, FENCE);
        assert_eq!(
            reset,
            Some(new_history),
            "a new history starts its own views"
        );
    }

    #[test]
    fn given_a_refused_max_view_when_a_backup_repeats_it_should_require_a_new_epoch() {
        let partition = key(PARTITION_ID);
        let (mut cache, route) = cached(u32::MAX, 1);
        cache.not_primary(&route, PARTITION_ID, FENCE);
        assert!(cache.merge(&partition, route, FENCE).is_none());
        let next = epoch_answer(1, 0, 1);
        assert_eq!(cache.merge(&partition, next, FENCE), Some(next));
    }

    #[test]
    fn given_a_not_primary_refusal_when_looking_up_again_should_ask_that_replica_first_above_the_view()
     {
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);

        cache.not_primary(&route, PARTITION_ID, FENCE);

        assert_eq!(cache.lookup_hint(&partition, FENCE).0, Some(2));
        let same_view = answer(INCARNATION, METADATA_OP, 5, 2);
        assert_eq!(cache.merge(&partition, same_view, FENCE), None);
        let next_view = answer(INCARNATION, METADATA_OP, 6, 0);
        assert!(cache.merge(&partition, next_view, FENCE).is_some());
        assert_eq!(cache.lookup_hint(&partition, FENCE).0, None);
    }

    /// A sealed source keeps running view changes after its cut, so its
    /// views can pass those of the voters that replaced it.
    #[test]
    fn given_a_moved_partition_when_its_sealed_source_answers_a_higher_view_should_keep_the_new_epoch()
     {
        let mut cache = RouteCache::default();
        let partition = key(PARTITION_ID);
        let source = epoch_answer(0, 9, 0);
        let target = epoch_answer(1, 3, 2);
        cache.merge(&partition, source, FENCE).unwrap();

        assert_eq!(
            cache.merge(&partition, target, FENCE),
            Some(target),
            "a new epoch wins over a higher view of the old one"
        );
        assert_eq!(cache.merge(&partition, epoch_answer(0, 10, 1), FENCE), None);
        let next_view = epoch_answer(1, 4, 0);
        assert_eq!(cache.merge(&partition, next_view, FENCE), Some(next_view));
    }

    #[test]
    fn given_a_new_session_when_a_delayed_answer_of_the_sealed_source_arrives_should_refuse_it() {
        let mut cache = RouteCache::default();
        let partition = key(PARTITION_ID);
        let target = epoch_answer(1, 3, 2);
        cache.merge(&partition, target, FENCE).unwrap();

        assert_eq!(
            cache.merge(&partition, epoch_answer(0, 9, 0), FENCE + 1),
            None,
            "the floor outlives the session"
        );
        assert_eq!(cache.usable(&partition, FENCE + 1, METADATA_OP), None);
        assert_eq!(cache.merge(&partition, target, FENCE + 1), Some(target));
        assert_eq!(
            cache.usable(&partition, FENCE + 1, METADATA_OP),
            Some(target)
        );
    }

    #[test]
    fn given_a_not_primary_refusal_in_a_new_epoch_when_looking_up_again_should_refuse_the_old_epoch()
     {
        let mut cache = RouteCache::default();
        let partition = key(PARTITION_ID);
        let target = epoch_answer(1, 3, 2);
        cache.merge(&partition, target, FENCE).unwrap();

        cache.not_primary(&target, PARTITION_ID, FENCE);

        for refused in [epoch_answer(0, 9, 0), target] {
            assert_eq!(cache.merge(&partition, refused, FENCE), None, "{refused:?}");
        }
        let next_view = epoch_answer(1, 4, 0);
        assert_eq!(cache.merge(&partition, next_view, FENCE), Some(next_view));
    }

    #[test]
    fn given_a_refused_new_primary_when_reconfirming_should_require_a_current_lookup_of_the_same_route()
     {
        let partition = key(PARTITION_ID);
        let mut cache = RouteCache::default();
        let target = epoch_answer(1, 2, 2);
        cache.merge(&partition, target, FENCE).unwrap();
        let before = cache.lookup_hint(&partition, FENCE).1;
        cache.not_primary(&target, PARTITION_ID, FENCE);
        let first = cache.lookup_hint(&partition, FENCE).1.unwrap();
        assert_eq!(cache.merge_lookup(&partition, target, FENCE, before), None);
        cache.not_primary(&target, PARTITION_ID, FENCE);
        let current = cache.lookup_hint(&partition, FENCE).1;
        assert_eq!(
            cache.merge_lookup(&partition, target, FENCE, Some(first)),
            None
        );
        assert_eq!(cache.lookup_hint(&partition, FENCE + 1), (None, None));
        for stale in [
            epoch_answer(0, 99, 2),
            epoch_answer(1, 1, 2),
            epoch_answer(1, 2, 0),
            PartitionEpochRouteResponse {
                metadata_op: METADATA_OP - 1,
                ..target
            },
        ] {
            assert_eq!(cache.merge_lookup(&partition, stale, FENCE, current), None);
        }
        assert_eq!(
            cache.merge_lookup(&partition, target, FENCE, current),
            Some(target)
        );
        let next = epoch_answer(1, 3, 0);
        assert_eq!(cache.merge(&partition, next, FENCE), Some(next));
        assert_eq!(cache.merge_lookup(&partition, target, FENCE, current), None);
        let (mut legacy, route) = cached(2, 2);
        legacy.not_primary(&route, PARTITION_ID, FENCE);
        assert_eq!(legacy.lookup_hint(&partition, FENCE).1, None);
    }

    #[test]
    fn given_a_reused_name_when_the_new_mapping_is_older_should_require_a_newer_metadata_op() {
        let mut cache = RouteCache::default();
        let numeric = key(PARTITION_ID);
        let named = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            ..numeric.clone()
        };
        let original = epoch_answer(1, 2, 2);
        let renamed = answer(INCARNATION - 1, METADATA_OP + 1, 0, 0);
        for alias in [&named, &numeric] {
            cache.merge(alias, original, FENCE).unwrap();
            assert_eq!(
                cache.merge(alias, answer(INCARNATION - 1, METADATA_OP, 0, 0), FENCE),
                None
            );
        }
        assert_eq!(cache.merge(&named, renamed, FENCE), Some(renamed));
        assert_eq!(cache.merge(&numeric, renamed, FENCE), None);
        assert_eq!(cache.merge(&named, original, FENCE), None);
    }

    #[test]
    fn given_a_refused_route_when_the_session_changes_should_only_keep_the_observed_position() {
        let partition = key(PARTITION_ID);
        let mut cache = RouteCache::default();
        let route = epoch_answer(1, 2, 2);
        cache.merge(&partition, route, FENCE).unwrap();
        cache.not_primary(&route, PARTITION_ID, FENCE);
        let next = FENCE + 1;
        assert_eq!(cache.lookup_hint(&partition, next).1, None);
        assert_eq!(cache.lookup_hint(&partition, next).0, None);
        for stale in [
            epoch_answer(0, 9, 2),
            epoch_answer(1, 1, 2),
            epoch_answer(1, 2, 1),
        ] {
            assert_eq!(cache.merge(&partition, stale, next), None);
        }
        assert_eq!(cache.merge(&partition, route, next), Some(route));
        cache.not_primary(&route, PARTITION_ID, FENCE);
        assert_eq!(cache.merge(&partition, epoch_answer(2, 1, 1), FENCE), None);
        assert_eq!(cache.usable(&partition, next, METADATA_OP), Some(route));
    }

    #[test]
    fn given_a_refused_route_when_replaced_or_evicted_should_drop_its_index_entry() {
        let numeric = key(PARTITION_ID);
        let named = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            ..numeric.clone()
        };
        for epoch in [0, 1] {
            let mut cache = RouteCache::default();
            let route = epoch_answer(epoch, 2, 2);
            cache.merge(&numeric, route, FENCE).unwrap();
            cache.not_primary(&route, PARTITION_ID, FENCE);
            assert_eq!(cache.merge(&named, route, FENCE), None);
            assert_eq!(cache.refused.len(), 2);
            cache.evict_oldest();
            assert_eq!(cache.refused.len(), 1);
            let next = epoch_answer(epoch, 3, 0);
            assert_eq!(cache.merge(&named, next, FENCE), Some(next));
            assert!(cache.refused.is_empty());
        }
    }

    #[test]
    fn given_a_new_alias_after_refusal_when_a_backup_answers_should_require_confirmation() {
        let mut cache = RouteCache::default();
        let numeric = key(PARTITION_ID);
        let named = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            ..numeric.clone()
        };
        let moved = epoch_answer(1, 2, 2);
        cache.merge(&numeric, moved, FENCE).unwrap();
        cache.not_primary(&moved, PARTITION_ID, FENCE);
        assert_eq!(cache.merge(&named, moved, FENCE), None);
        let confirmation = cache.lookup_hint(&named, FENCE).1;
        assert_eq!(
            cache.merge_lookup(&named, moved, FENCE, confirmation),
            Some(moved)
        );
        let current = PartitionEpochRouteResponse {
            metadata_op: METADATA_OP + 1,
            ..moved
        };
        cache.not_primary(&current, PARTITION_ID, FENCE);
        let renamed = answer(INCARNATION - 1, METADATA_OP + 1, 0, 0);
        assert_eq!(cache.merge(&named, renamed, FENCE), Some(renamed));
    }

    #[test]
    fn given_an_older_alias_when_the_primary_refuses_should_confirm_the_moved_route_by_either_key()
    {
        let mut cache = RouteCache::default();
        let numeric = key(PARTITION_ID);
        let named = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            ..key(PARTITION_ID)
        };
        let old = epoch_answer(0, 10, 0);
        let moved = epoch_answer(1, 2, 2);
        cache.merge(&named, old, FENCE).unwrap();
        cache.merge(&numeric, moved, FENCE).unwrap();
        cache.not_primary(&moved, PARTITION_ID, FENCE);
        let refusal = cache.lookup_hint(&numeric, FENCE).1.unwrap();
        for alias in [&named, &numeric] {
            assert_eq!(cache.usable(alias, FENCE, METADATA_OP), None);
            assert_eq!(cache.lookup_hint(alias, FENCE).1, Some(refusal));
            assert_eq!(cache.merge(alias, moved, FENCE), None);
            assert_eq!(cache.merge_lookup(alias, old, FENCE, Some(refusal)), None);
            assert_eq!(
                cache.merge_lookup(alias, moved, FENCE, Some(refusal)),
                Some(moved)
            );
        }
    }

    #[test]
    fn given_two_spellings_of_one_history_when_one_fails_should_mark_both_stale() {
        let (mut cache, route) = cached(5, 2);
        let named = PartitionKey {
            stream_id: Identifier::named("stream").unwrap(),
            ..key(PARTITION_ID)
        };
        let neighbor = key(PARTITION_ID + 1);
        for other in [&named, &neighbor] {
            cache
                .merge(other, answer(INCARNATION, METADATA_OP, 5, 2), FENCE)
                .unwrap();
        }

        cache.failed(&route, PARTITION_ID);

        assert_eq!(cache.usable(&key(PARTITION_ID), FENCE, METADATA_OP), None);
        assert_eq!(cache.usable(&named, FENCE, METADATA_OP), None);
        assert_eq!(cache.lookup_hint(&named, FENCE).0, Some(3));
        assert!(cache.usable(&neighbor, FENCE, METADATA_OP).is_some());

        cache.invalidate(&route, PARTITION_ID);
        assert_eq!(cache.lookup_hint(&named, FENCE).0, None);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_idle_route_when_reading_it_should_need_a_lookup_unless_its_primary_answered()
    {
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);
        tokio::time::advance(ROUTE_IDLE_MAX).await;
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), Some(route));

        let neighbor = key(PARTITION_ID + 1);
        let other_primary = route.primary_replica + 1;
        let moved = answer(INCARNATION, METADATA_OP, route.view, other_primary);
        cache.merge(&neighbor, moved, FENCE).unwrap();
        tokio::time::advance(ROUTE_IDLE_MAX).await;
        cache.confirm(route.primary_replica, Instant::now());
        tokio::time::advance(ROUTE_IDLE_MAX).await;
        assert_eq!(
            cache.usable(&partition, FENCE, METADATA_OP),
            Some(route),
            "a reply of its primary for any partition keeps the route"
        );
        assert_eq!(cache.usable(&neighbor, FENCE, METADATA_OP), None);
        cache.confirm(other_primary, Instant::now());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), None);
        assert_eq!(
            cache.lookup_hint(&partition, FENCE),
            (None, None),
            "the lookup starts at the metadata primary"
        );

        assert_eq!(cache.merge(&partition, route, FENCE), Some(route));
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), Some(route));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_reply_for_another_partition_of_its_primary_when_balancing_should_age_the_route_from_its_own_lookup()
     {
        const MAX_AGE: Duration = Duration::from_secs(30);
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);
        let neighbor = key(PARTITION_ID + 1);
        tokio::time::advance(MAX_AGE).await;
        cache.merge(&neighbor, route, FENCE).unwrap();
        cache.confirm(route.primary_replica, Instant::now());
        cache.confirm_partition(&neighbor, route.primary_replica, Instant::now());
        tokio::time::advance(MAX_AGE).await;

        let fresh = |routes: &RouteCache, partition_id| {
            routes
                .primaries(&partition.stream_id, &partition.topic_id)
                .fresh_primary(partition_id, FENCE, METADATA_OP, MAX_AGE, Instant::now())
        };
        assert_eq!(fresh(&cache, PARTITION_ID + 1), Some(route.primary_replica));
        assert_eq!(
            fresh(&cache, PARTITION_ID),
            None,
            "a reply for another partition says nothing of where this one moved"
        );
        assert_eq!(
            cache
                .primaries(&partition.stream_id, &partition.topic_id)
                .primary(PARTITION_ID),
            Some(route.primary_replica),
            "a read in the rack takes a route of any age"
        );

        cache.confirm_partition(&partition, route.primary_replica + 1, Instant::now());
        assert_eq!(
            fresh(&cache, PARTITION_ID),
            None,
            "another primary answered"
        );
        cache.confirm_partition(&partition, route.primary_replica, Instant::now());
        assert_eq!(fresh(&cache, PARTITION_ID), Some(route.primary_replica));
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_idle_route_when_reading_it_for_a_replica_should_serve_without_a_lookup() {
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);
        tokio::time::advance(ROUTE_IDLE_MAX + Duration::from_millis(1)).await;
        // A read that goes to the primary needs a fresh lookup once the route
        // is idle, because its primary never answered to confirm it.
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), None);
        // A read that goes to a replica takes the idle route without a lookup.
        assert_eq!(
            cache.usable_for_replica(&partition, FENCE, METADATA_OP),
            Some(route)
        );
        // A moved primary marks the route stale, and then even a replica read
        // needs a fresh lookup.
        cache.may_have_moved(&partition.stream_id, &partition.topic_id, &[PARTITION_ID]);
        assert_eq!(
            cache.usable_for_replica(&partition, FENCE, METADATA_OP),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_transient_refusals_when_noting_their_view_should_keep_the_route_until_a_newer_view_or_the_progress_interval()
     {
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);

        cache.refused(&route, PARTITION_ID, Some(route.view));
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), Some(route));
        tokio::time::advance(ROUTE_PROGRESS_INTERVAL).await;
        cache.refused(&route, PARTITION_ID, Some(route.view));
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), None);
        assert_eq!(
            cache.lookup_hint(&partition, FENCE),
            (Some(route.primary_replica + 1), None)
        );

        cache.merge(&partition, route, FENCE).unwrap();
        cache.refused(&route, PARTITION_ID, Some(0));
        assert_eq!(
            cache.usable(&partition, FENCE, METADATA_OP),
            Some(route),
            "a refusal before the partition names no view"
        );
        cache.refused(&route, PARTITION_ID, None);
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), None);
        assert_eq!(
            cache.lookup_hint(&partition, FENCE),
            (Some(route.primary_replica + 1), None),
            "a refusal without a reply fails the route"
        );

        cache.merge(&partition, route, FENCE).unwrap();
        cache.refused(&route, PARTITION_ID, Some(route.view + 1));
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), None);
        assert_eq!(
            cache.lookup_hint(&partition, FENCE),
            (None, None),
            "a primary in a newer view sends the lookup to the metadata primary"
        );
    }

    #[test]
    fn given_a_new_fence_or_a_higher_watermark_when_reading_a_route_should_refuse_it() {
        let (cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);

        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP), Some(route));
        assert_eq!(cache.usable(&partition, FENCE + 1, METADATA_OP), None);
        assert_eq!(cache.usable(&partition, FENCE, METADATA_OP + 1), None);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_stale_route_or_a_new_session_or_metadata_when_balancing_should_count_its_primary_as_unknown()
     {
        const MAX_AGE: Duration = Duration::from_secs(30);
        let (mut cache, route) = cached(5, 2);
        let partition = key(PARTITION_ID);
        let fresh = |routes: &RouteCache, fence, watermark| {
            routes
                .primaries(&partition.stream_id, &partition.topic_id)
                .fresh_primary(PARTITION_ID, fence, watermark, MAX_AGE, Instant::now())
        };

        assert_eq!(
            fresh(&cache, FENCE, METADATA_OP),
            Some(route.primary_replica)
        );
        assert_eq!(fresh(&cache, FENCE + 1, METADATA_OP), None);
        assert_eq!(fresh(&cache, FENCE, METADATA_OP + 1), None);

        cache.may_have_moved(&partition.stream_id, &partition.topic_id, &[PARTITION_ID]);
        assert_eq!(
            fresh(&cache, FENCE, METADATA_OP),
            None,
            "a route that failover marked stale names no primary to prefer"
        );
    }

    #[test]
    fn given_routes_for_one_topic_when_selecting_should_use_the_newest_usable_partition_count() {
        let (mut cache, old) = cached(1, 0);
        let newest = PartitionEpochRouteResponse {
            partitions_count: PARTITIONS_COUNT + 2,
            metadata_op: METADATA_OP + 1,
            ..old
        };
        let other = key(PARTITION_ID + 1);
        cache.merge(&other, newest, FENCE).unwrap();
        let topic = key(PARTITION_ID);
        assert_eq!(
            cache.partition_count(&topic.stream_id, &topic.topic_id, FENCE, METADATA_OP),
            Some(newest.partitions_count)
        );
        cache.failed(&newest, other.partition_id);
        assert_eq!(
            cache.partition_count(&topic.stream_id, &topic.topic_id, FENCE, METADATA_OP),
            Some(PARTITIONS_COUNT)
        );
        assert_eq!(
            cache.partition_count(&topic.stream_id, &topic.topic_id, FENCE, METADATA_OP + 1),
            None
        );
        assert_eq!(
            cache.partition_count(&topic.stream_id, &topic.topic_id, FENCE + 1, METADATA_OP),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_idle_routes_when_counting_partitions_should_need_a_lookup_unless_a_primary_answered()
     {
        let (mut cache, old) = cached(1, 0);
        let newest = PartitionEpochRouteResponse {
            partitions_count: PARTITIONS_COUNT + 2,
            metadata_op: METADATA_OP + 1,
            primary_replica: old.primary_replica + 1,
            ..old
        };
        cache.merge(&key(PARTITION_ID + 1), newest, FENCE).unwrap();
        let topic = key(PARTITION_ID);
        let count = |routes: &mut RouteCache| {
            routes.partition_count(&topic.stream_id, &topic.topic_id, FENCE, METADATA_OP)
        };
        tokio::time::advance(ROUTE_IDLE_MAX).await;
        assert_eq!(count(&mut cache), Some(newest.partitions_count));

        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(count(&mut cache), None);

        cache.confirm(old.primary_replica, Instant::now());
        assert_eq!(
            count(&mut cache),
            Some(newest.partitions_count),
            "a topic in use keeps the newest count that it saw"
        );
    }

    #[test]
    fn given_newer_routes_of_other_topics_when_selecting_should_count_only_the_asked_topic() {
        let (mut cache, route) = cached(1, 0);
        let newer = PartitionEpochRouteResponse {
            incarnation: INCARNATION + 1,
            partitions_count: PARTITIONS_COUNT + 5,
            metadata_op: METADATA_OP + 1,
            ..route
        };
        let other_topic = PartitionKey {
            topic_id: Identifier::numeric(3).unwrap(),
            ..key(PARTITION_ID)
        };
        let other_stream = PartitionKey {
            stream_id: Identifier::numeric(9).unwrap(),
            ..key(PARTITION_ID)
        };
        let other_spelling = PartitionKey {
            topic_id: Identifier::named("topic").unwrap(),
            ..key(PARTITION_ID)
        };
        for other in [&other_topic, &other_stream, &other_spelling] {
            cache.merge(other, newer, FENCE).unwrap();
        }

        let topic = key(PARTITION_ID);
        assert_eq!(
            cache.partition_count(&topic.stream_id, &topic.topic_id, FENCE, METADATA_OP),
            Some(PARTITIONS_COUNT)
        );
        assert_eq!(
            cache.partition_count(
                &other_topic.stream_id,
                &other_topic.topic_id,
                FENCE,
                METADATA_OP
            ),
            Some(newer.partitions_count)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_key_when_its_partition_has_no_confirmed_route_should_ask_for_its_lookup() {
        let (mut cache, idle) = cached(1, 0);
        let busy = PartitionEpochRouteResponse {
            primary_replica: idle.primary_replica + 1,
            ..idle
        };
        cache.merge(&key(PARTITION_ID - 1), busy, FENCE).unwrap();
        let topic = key(PARTITION_ID);
        let count = |routes: &mut RouteCache, hash| {
            routes.routed_count(&topic.stream_id, &topic.topic_id, hash, FENCE, METADATA_OP)
        };
        let hash_of = |partition_id| Some(PARTITIONS_COUNT + partition_id);
        let known = RoutedCount::Known(PARTITIONS_COUNT);
        let idle_at = |partition_id| RoutedCount::Idle(IdleRoute { partition_id });
        assert_eq!(count(&mut cache, hash_of(PARTITION_ID)), known);

        tokio::time::advance(ROUTE_IDLE_MAX + Duration::from_millis(1)).await;
        assert_eq!(
            count(&mut cache, hash_of(PARTITION_ID)),
            RoutedCount::Unknown
        );
        cache.confirm(busy.primary_replica, Instant::now());

        assert_eq!(
            count(&mut cache, hash_of(PARTITION_ID)),
            idle_at(PARTITION_ID),
            "only the other primary answered"
        );
        assert_eq!(count(&mut cache, hash_of(PARTITION_ID - 1)), known);
        assert_eq!(
            count(&mut cache, hash_of(PARTITION_ID - 2)),
            idle_at(PARTITION_ID - 2),
            "the partition has no route"
        );
        assert_eq!(count(&mut cache, None), known);
        cache.failed(&idle, PARTITION_ID);
        assert_eq!(
            count(&mut cache, hash_of(PARTITION_ID)),
            RoutedCount::Unknown,
            "the partition can have no primary"
        );
    }

    #[test]
    fn given_an_identifier_read_back_by_serde_when_counting_partitions_should_find_no_route() {
        let (mut cache, _) = cached(1, 0);
        let topic = key(PARTITION_ID);
        let read_back = |id: &Identifier| -> Identifier {
            serde_json::from_str(&serde_json::to_string(id).unwrap()).unwrap()
        };

        assert_eq!(
            cache.partition_count(
                &read_back(&topic.stream_id),
                &topic.topic_id,
                FENCE,
                METADATA_OP
            ),
            None
        );
        assert_eq!(
            cache.partition_count(
                &topic.stream_id,
                &read_back(&topic.topic_id),
                FENCE,
                METADATA_OP
            ),
            None
        );
    }

    #[test]
    fn given_a_full_route_cache_when_a_new_lookup_arrives_should_evict_only_the_oldest() {
        let mut cache = RouteCache::default();
        let capacity = u32::try_from(MAX_CACHED_ROUTES).unwrap();
        for partition_id in 0..capacity {
            cache
                .merge(
                    &key(partition_id),
                    answer(INCARNATION, METADATA_OP, 1, 0),
                    FENCE,
                )
                .unwrap();
        }
        let first = key(0);
        cache
            .merge(&first, answer(INCARNATION, METADATA_OP, 2, 1), FENCE)
            .unwrap();

        let newcomers = [key(capacity), key(capacity + 1)];
        for newcomer in &newcomers {
            cache
                .merge(newcomer, answer(INCARNATION, METADATA_OP, 1, 0), FENCE)
                .unwrap();
        }

        assert_eq!(cached_routes(&cache), MAX_CACHED_ROUTES);
        assert_eq!(cache.by_lookup.len(), MAX_CACHED_ROUTES);
        for evicted in [key(1), key(2)] {
            assert_eq!(
                cache.usable(&evicted, FENCE, METADATA_OP),
                None,
                "the oldest lookups go"
            );
        }
        for kept in [&first, &key(3)].into_iter().chain(&newcomers) {
            assert!(cache.usable(kept, FENCE, METADATA_OP).is_some(), "{kept:?}");
        }
    }

    #[test]
    fn given_the_last_route_of_a_stream_when_evicted_should_drop_the_maps_of_its_stream() {
        let mut cache = RouteCache::default();
        let lone = PartitionKey {
            stream_id: Identifier::numeric(9).unwrap(),
            ..key(PARTITION_ID)
        };
        cache
            .merge(&lone, answer(INCARNATION, METADATA_OP, 1, 0), FENCE)
            .unwrap();
        let capacity = u32::try_from(MAX_CACHED_ROUTES).unwrap();
        for partition_id in 0..capacity {
            cache
                .merge(
                    &key(partition_id),
                    answer(INCARNATION, METADATA_OP, 1, 0),
                    FENCE,
                )
                .unwrap();
        }

        assert_eq!(cache.usable(&lone, FENCE, METADATA_OP), None);
        assert!(!cache.streams.contains_key(&lone.stream_id));
        assert_eq!(cache.streams.len(), 1);
        assert_eq!(cached_routes(&cache), MAX_CACHED_ROUTES);
    }

    #[test]
    fn given_the_last_route_of_a_topic_when_evicted_should_keep_the_other_topics_of_its_stream() {
        let mut cache = RouteCache::default();
        let lone = PartitionKey {
            topic_id: Identifier::numeric(3).unwrap(),
            ..key(PARTITION_ID)
        };
        cache
            .merge(&lone, answer(INCARNATION, METADATA_OP, 1, 0), FENCE)
            .unwrap();
        let capacity = u32::try_from(MAX_CACHED_ROUTES).unwrap();
        for partition_id in 0..capacity {
            cache
                .merge(
                    &key(partition_id),
                    answer(INCARNATION, METADATA_OP, 1, 0),
                    FENCE,
                )
                .unwrap();
        }

        assert_eq!(cache.usable(&lone, FENCE, METADATA_OP), None);
        let topics = cache
            .streams
            .get(&lone.stream_id)
            .expect("the stream keeps its other topic");
        assert!(!topics.contains_key(&lone.topic_id));
        assert_eq!(topics.len(), 1);
        assert!(cache.usable(&key(0), FENCE, METADATA_OP).is_some());
        assert_eq!(cached_routes(&cache), MAX_CACHED_ROUTES);
    }

    #[test]
    fn given_a_grown_topic_when_aliases_share_a_partition_incarnation_should_share_the_newer_count()
    {
        let mut cache = RouteCache::default();
        let by_id = key(0);
        let by_name = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            ..key(0)
        };
        let initial = PartitionEpochRouteResponse {
            partitions_count: 2,
            ..answer(INCARNATION, METADATA_OP, 1, 0)
        };
        cache.merge(&by_id, initial, FENCE).unwrap();
        cache.merge(&by_name, initial, FENCE).unwrap();

        let added_partition = PartitionKey {
            partition_id: 2,
            ..by_name.clone()
        };
        let grown = PartitionEpochRouteResponse {
            incarnation: INCARNATION + 10,
            metadata_op: METADATA_OP + 5,
            partitions_count: 4,
            ..initial
        };
        cache.merge(&added_partition, grown, FENCE).unwrap();

        assert_eq!(
            cache.partition_count(&by_id.stream_id, &by_id.topic_id, FENCE, METADATA_OP),
            Some(4),
            "verified alias sharing partition 0 incarnation must see the grown partition count"
        );
        assert_eq!(
            cache.partition_count(&by_name.stream_id, &by_name.topic_id, FENCE, METADATA_OP),
            Some(4)
        );
    }

    #[test]
    fn given_a_grown_topic_when_aliases_have_disjoint_partitions_should_refresh_the_older_count() {
        let mut cache = RouteCache::default();
        let by_id = key(0);
        let by_name_other_partition = PartitionKey {
            topic_id: Identifier::named("events").unwrap(),
            partition_id: 1,
            ..key(0)
        };
        let initial = PartitionEpochRouteResponse {
            partitions_count: 2,
            ..answer(INCARNATION, METADATA_OP, 1, 0)
        };
        cache.merge(&by_id, initial, FENCE).unwrap();
        let grown = PartitionEpochRouteResponse {
            incarnation: INCARNATION + 10,
            metadata_op: METADATA_OP + 5,
            partitions_count: 4,
            ..initial
        };
        cache.merge(&by_name_other_partition, grown, FENCE).unwrap();

        assert_eq!(
            cache.partition_count(&by_id.stream_id, &by_id.topic_id, FENCE, METADATA_OP),
            None,
            "disjoint potential alias with a newer count must force a refresh of the older count"
        );
        assert_eq!(
            cache.partition_count(
                &by_name_other_partition.stream_id,
                &by_name_other_partition.topic_id,
                FENCE,
                METADATA_OP
            ),
            Some(4)
        );
    }

    fn topic_details() -> iggy_common::TopicDetails {
        iggy_common::TopicDetails {
            id: 2,
            created_at: iggy_common::IggyTimestamp::now(),
            name: "topic-a".to_owned(),
            size: iggy_common::IggyByteSize::default(),
            messages_count: 0,
            partitions_count: 2,
            partitions: vec![iggy_common::Partition {
                id: 0,
                created_at: iggy_common::IggyTimestamp::now(),
                segments_count: 0,
                current_offset: 0,
                size: iggy_common::IggyByteSize::default(),
                messages_count: 0,
                context: iggy_common::PartitionContext {
                    incarnation: INCARNATION,
                    metadata_op: METADATA_OP + 5,
                    owner_generation: 0,
                },
                members: Vec::new(),
                in_sync_members: Vec::new(),
            }],
            options: iggy_common::ResourceOptions::default(),
        }
    }

    #[test]
    fn given_a_count_change_when_observing_the_topic_should_retire_old_routes_and_skip_uncached_topics()
     {
        let topic_a = key(0);
        let mut details = topic_details();
        let mut empty = RouteCache::default();
        empty.observe_partition_count(&topic_a.stream_id, &topic_a.topic_id, &details, FENCE);
        assert!(empty.aliases.observed_counts.is_empty());
        for count in [1, 3] {
            details.partitions_count = count;
            let mut routes = RouteCache::default();
            for id in [0, 1] {
                routes
                    .merge(
                        &key(id),
                        PartitionEpochRouteResponse {
                            partitions_count: 2,
                            ..answer(INCARNATION, METADATA_OP, 1, 0)
                        },
                        FENCE,
                    )
                    .unwrap();
            }
            routes.observe_partition_count(&topic_a.stream_id, &topic_a.topic_id, &details, FENCE);
            assert!(routes.entry(&key(0)).unwrap().stale);
            assert!(routes.entry(&key(1)).unwrap().stale);
        }
    }

    #[test]
    fn given_a_newer_unrelated_topic_route_when_refreshed_by_get_topic_should_cache_count_until_newer_route()
     {
        let mut cache = RouteCache::default();
        let topic_a = key(0);
        let unrelated = PartitionKey {
            topic_id: Identifier::named("unrelated").unwrap(),
            partition_id: 1,
            ..key(0)
        };
        cache
            .merge(
                &topic_a,
                PartitionEpochRouteResponse {
                    partitions_count: 2,
                    ..answer(INCARNATION, METADATA_OP, 1, 0)
                },
                FENCE,
            )
            .unwrap();
        cache
            .merge(
                &unrelated,
                PartitionEpochRouteResponse {
                    incarnation: INCARNATION + 100,
                    metadata_op: METADATA_OP + 5,
                    partitions_count: 4,
                    ..answer(INCARNATION, METADATA_OP, 1, 0)
                },
                FENCE,
            )
            .unwrap();

        // Before GET_TOPIC, the newer disjoint potential alias triggers a refresh.
        assert_eq!(
            cache.partition_count(&topic_a.stream_id, &topic_a.topic_id, FENCE, METADATA_OP),
            None
        );

        let details = topic_details();
        cache.observe_partition_count(&topic_a.stream_id, &topic_a.topic_id, &details, FENCE);

        // Cached refreshed count satisfies subsequent sends without repeating GET_TOPIC.
        assert_eq!(
            cache.partition_count(&topic_a.stream_id, &topic_a.topic_id, FENCE, METADATA_OP),
            Some(2)
        );

        // A still-newer potential alias route invalidates the cached count and refreshes again.
        let newer = PartitionKey {
            topic_id: Identifier::named("newer").unwrap(),
            partition_id: 2,
            ..key(0)
        };
        cache
            .merge(
                &newer,
                PartitionEpochRouteResponse {
                    incarnation: INCARNATION + 200,
                    metadata_op: METADATA_OP + 10,
                    partitions_count: 4,
                    ..answer(INCARNATION, METADATA_OP, 1, 0)
                },
                FENCE,
            )
            .unwrap();
        assert_eq!(
            cache.partition_count(&topic_a.stream_id, &topic_a.topic_id, FENCE, METADATA_OP),
            None
        );
    }
}
