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

use iggy_binary_protocol::WireIdentifier;
use iggy_binary_protocol::responses::messages::partition_route::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_common::partition_route::{CachedRoute, RefusalKey, RouteKey, RouteRefusal};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};

/// Routes the cache keeps. A link that reads more partitions asks again for
/// the ones that fell out.
const MAX_CACHED_ROUTES: usize = 4096;

/// A partition of the peer cluster, as the caller names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionKey {
    /// The stream ID or name on the peer.
    pub stream_id: WireIdentifier,
    /// The topic ID or name within that stream.
    pub topic_id: WireIdentifier,
    /// The partition number within that topic.
    pub partition_id: u32,
}

impl Hash for PartitionKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for identifier in [&self.stream_id, &self.topic_id] {
            identifier.as_u32().hash(state);
            identifier.as_str().hash(state);
        }
        self.partition_id.hash(state);
    }
}

/// Where a partition is served and which history it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRoute {
    /// Changes when the partition is deleted and created again.
    pub incarnation: u64,
    /// Configuration epoch of the partition's voter set.
    pub configuration_epoch: u64,
    pub(crate) metadata_op: u64,
    pub(crate) view: u32,
    partitions_count: u32,
    /// The replica that leads this partition in the reported view.
    pub primary_replica: u8,
}

impl From<PartitionRoute> for PartitionEpochRouteResponse {
    fn from(route: PartitionRoute) -> Self {
        Self {
            incarnation: route.incarnation,
            configuration_epoch: route.configuration_epoch,
            metadata_op: route.metadata_op,
            view: route.view,
            partitions_count: route.partitions_count,
            primary_replica: route.primary_replica,
        }
    }
}

impl From<PartitionRouteResponse> for PartitionRoute {
    fn from(response: PartitionRouteResponse) -> Self {
        Self::from(PartitionEpochRouteResponse::from(response))
    }
}

impl From<PartitionEpochRouteResponse> for PartitionRoute {
    fn from(response: PartitionEpochRouteResponse) -> Self {
        Self {
            incarnation: response.incarnation,
            configuration_epoch: response.configuration_epoch,
            metadata_op: response.metadata_op,
            view: response.view,
            partitions_count: response.partitions_count,
            primary_replica: response.primary_replica,
        }
    }
}

/// Which node to ask for a route that the cache does not hold fresh.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupHint {
    /// The replica that refused as not primary. It has seen the newer view.
    pub(crate) ask_first: Option<u8>,
    /// The replica that did not answer, or that answered by fencing the
    /// request as another history, see `RouteCache::fenced`. It goes last.
    pub(crate) ask_last: Option<u8>,
}

#[derive(Debug)]
struct Entry {
    route: PartitionRoute,
    fence: u64,
    stale: bool,
    refusal: Option<RouteRefusal>,
    hint: LookupHint,
    lookup: u64,
}

impl Entry {
    fn cached(&self) -> CachedRoute {
        CachedRoute {
            route: self.route.into(),
            fence: self.fence,
            refusal: self.refusal,
        }
    }

    const fn is_usable(&self, fence: u64, watermark: u64) -> bool {
        !self.stale && self.fence == fence && self.route.metadata_op >= watermark
    }
}

#[derive(Debug, Default)]
pub struct RouteCache {
    entries: HashMap<u32, HashMap<PartitionKey, Entry>>,
    refused: BTreeSet<RefusalKey>,
    by_lookup: BTreeMap<u64, PartitionKey>,
    next_lookup: u64,
}

impl RouteCache {
    /// The route to use without asking, fenced by session and metadata watermark.
    pub(crate) fn fresh(
        &self,
        key: &PartitionKey,
        fence: u64,
        watermark: u64,
    ) -> Option<PartitionRoute> {
        self.entry(key)
            .filter(|entry| entry.is_usable(fence, watermark))
            .map(|entry| entry.route)
    }

    pub(crate) fn hint(&self, key: &PartitionKey, fence: u64) -> LookupHint {
        self.entry(key)
            .filter(|entry| entry.fence == fence)
            .map_or_default(|entry| entry.hint)
    }

    pub(crate) fn confirmation(
        &self,
        key: &PartitionKey,
        fence: u64,
        source: Option<u8>,
    ) -> Option<u64> {
        let entry = self.entry(key)?;
        (entry.fence == fence && source == Some(entry.route.primary_replica))
            .then_some(entry.refusal?.token)
    }

    /// Takes the answer of a node. Returns the route to use, or `None` when
    /// the answer is older than what a refusal or prior lookup already proved.
    pub(crate) fn merge(
        &mut self,
        key: &PartitionKey,
        fence: u64,
        response: PartitionRoute,
        confirmation: Option<u64>,
    ) -> Option<PartitionRoute> {
        let kind = if key.stream_id.as_u32().is_some() && key.topic_id.as_u32().is_some() {
            RouteKey::Numeric
        } else {
            RouteKey::Named
        };
        let merged = CachedRoute {
            route: response.into(),
            fence,
            refusal: None,
        }
        .merge(
            self.entry(key).map(Entry::cached),
            kind,
            confirmation,
            key.partition_id,
            &self.refused,
            |lookup| self.entry(self.by_lookup.get(&lookup)?).map(Entry::cached),
        )?;
        let answer = PartitionRoute::from(merged.route);
        let refused = merged.refusal;
        if self.by_lookup.len() >= MAX_CACHED_ROUTES && self.entry(key).is_none() {
            self.evict_oldest();
        }
        let lookup = self.next_lookup;
        self.next_lookup = self.next_lookup.saturating_add(1);
        let _: Option<PartitionKey> = self.by_lookup.insert(lookup, key.clone());
        let replaced = self.entries.entry(key.partition_id).or_default().insert(
            key.clone(),
            Entry {
                route: answer,
                fence,
                stale: refused.is_some(),
                refusal: refused,
                hint: LookupHint {
                    ask_first: refused.map(|_| answer.primary_replica),
                    ask_last: None,
                },
                lookup,
            },
        );
        if let Some(old) = replaced {
            let _: Option<PartitionKey> = self.by_lookup.remove(&old.lookup);
            self.remove_refusal(key.partition_id, &old);
        }
        if refused.is_some() {
            let _: bool = self
                .refused
                .insert(((fence, answer.incarnation, key.partition_id), lookup));
        }
        refused.is_none().then_some(answer)
    }

    /// `replica` refused as not primary, so the primary moved in a later
    /// view or epoch than the one the cache holds.
    pub(crate) fn not_primary(
        &mut self,
        key: &PartitionKey,
        fence: u64,
        attempted: PartitionRoute,
    ) {
        self.mark_siblings_stale(
            fence,
            attempted.incarnation,
            key.partition_id,
            Some(attempted),
        );
    }

    /// `replica` did not answer. Another node may know a new primary, or the
    /// same one may come back.
    pub(crate) fn failed(&mut self, key: &PartitionKey, fence: u64, replica: u8) {
        let Some(entry) = self
            .entries
            .get_mut(&key.partition_id)
            .and_then(|entries| entries.get_mut(key))
        else {
            return;
        };
        if entry.fence != fence {
            return;
        }
        entry.stale = true;
        entry.hint = LookupHint {
            ask_first: None,
            ask_last: Some(replica),
        };
    }

    /// The partition may have moved; force a fresh lookup without discarding
    /// the `(epoch, view)` floor.
    pub(crate) fn invalidate(&mut self, key: &PartitionKey, fence: u64) {
        self.mark_stale(key, fence, LookupHint::default());
    }

    /// `replica` fenced a request: the partition it holds is another history
    /// than the request named. As [`Self::invalidate`], and `replica` goes
    /// last, since a node whose metadata lags the create of a recreated
    /// topic fences the new history until it catches up.
    pub(crate) fn fenced(&mut self, key: &PartitionKey, fence: u64, replica: u8) {
        let hint = LookupHint {
            ask_first: None,
            ask_last: Some(replica),
        };
        self.mark_stale(key, fence, hint);
    }

    fn mark_stale(&mut self, key: &PartitionKey, fence: u64, hint: LookupHint) {
        let Some(entry) = self
            .entries
            .get_mut(&key.partition_id)
            .and_then(|entries| entries.get_mut(key))
        else {
            return;
        };
        if entry.fence != fence {
            return;
        }
        let incarnation = entry.route.incarnation;
        entry.stale = true;
        entry.hint = hint;
        self.mark_siblings_stale(fence, incarnation, key.partition_id, None);
    }

    fn entry(&self, key: &PartitionKey) -> Option<&Entry> {
        self.entries.get(&key.partition_id)?.get(key)
    }

    fn mark_siblings_stale(
        &mut self,
        fence: u64,
        incarnation: u64,
        partition_id: u32,
        attempted: Option<PartitionRoute>,
    ) {
        let refusal = self.next_lookup;
        self.next_lookup = self.next_lookup.saturating_add(1);
        let Some(siblings) = self.entries.get_mut(&partition_id) else {
            return;
        };
        for other in siblings.values_mut() {
            if other.fence != fence || other.route.incarnation != incarnation {
                continue;
            }
            if let Some(route) = attempted {
                let order = (route.configuration_epoch, route.view);
                let cached = (other.route.configuration_epoch, other.route.view);
                if cached > order
                    || (cached == order && other.route.primary_replica != route.primary_replica)
                {
                    continue;
                }
                other.route.configuration_epoch = route.configuration_epoch;
                other.route.view = route.view;
                other.route.primary_replica = route.primary_replica;
                other.refusal = Some(RouteRefusal {
                    token: refusal,
                    metadata_op: route.metadata_op,
                });
                let _: bool = self
                    .refused
                    .insert(((fence, incarnation, partition_id), other.lookup));
                other.hint = LookupHint {
                    ask_first: Some(route.primary_replica),
                    ask_last: None,
                };
            }
            other.stale = true;
        }
    }

    fn remove_refusal(&mut self, partition_id: u32, entry: &Entry) {
        if entry.refusal.is_some() {
            let _: bool = self.refused.remove(&(
                (entry.fence, entry.route.incarnation, partition_id),
                entry.lookup,
            ));
        }
    }

    fn evict_oldest(&mut self) {
        if let Some((_, oldest_key)) = self.by_lookup.pop_first()
            && let Some(siblings) = self.entries.get_mut(&oldest_key.partition_id)
        {
            let removed = siblings.remove(&oldest_key);
            if siblings.is_empty() {
                let _: Option<HashMap<PartitionKey, Entry>> =
                    self.entries.remove(&oldest_key.partition_id);
            }
            if let Some(entry) = removed {
                self.remove_refusal(oldest_key.partition_id, &entry);
            }
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "setup seeds the route cache before testing subsequent lookups"
)]
mod tests {
    use super::*;

    fn key(partition_id: u32) -> PartitionKey {
        PartitionKey {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::named("events").unwrap(),
            partition_id,
        }
    }

    fn numeric_key(partition_id: u32) -> PartitionKey {
        PartitionKey {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(2),
            partition_id,
        }
    }

    const fn route(
        incarnation: u64,
        configuration_epoch: u64,
        view: u32,
        primary_replica: u8,
    ) -> PartitionRoute {
        PartitionRoute {
            incarnation,
            configuration_epoch,
            metadata_op: 9,
            view,
            partitions_count: 3,
            primary_replica,
        }
    }

    #[test]
    fn given_a_merged_route_when_asked_should_be_fresh_for_its_partition_only() {
        let mut cache = RouteCache::default();
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 0, 2, 1), None),
            Some(route(5, 0, 2, 1))
        );
        assert_eq!(cache.fresh(&key(0), 1, 9), Some(route(5, 0, 2, 1)));
        assert_eq!(cache.fresh(&key(0), 1, 10), None);
        assert_eq!(cache.fresh(&key(0), 2, 0), None);
        assert_eq!(cache.fresh(&key(1), 1, 0), None);
    }

    #[test]
    fn given_a_not_primary_refusal_when_the_old_view_answers_should_reject_it() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 0, 2, 1), None);
        cache.not_primary(&key(0), 1, route(5, 0, 2, 1));
        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert_eq!(cache.hint(&key(0), 1).ask_first, Some(1));
        assert_eq!(cache.merge(&key(0), 1, route(5, 0, 2, 1), None), None);
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 0, 3, 2), None),
            Some(route(5, 0, 3, 2))
        );
        assert_eq!(cache.fresh(&key(0), 1, 0), Some(route(5, 0, 3, 2)));
        assert_eq!(cache.hint(&key(0), 1), LookupHint::default());
    }

    #[test]
    fn given_a_moved_primary_when_it_refuses_before_staging_finishes_should_require_fresh_confirmation()
     {
        let mut cache = RouteCache::default();
        let key = key(0);
        let moved = route(1, 1, 2, 3);
        cache.merge(&key, 1, moved, None);
        let before = cache.confirmation(&key, 1, Some(3));
        cache.not_primary(&key, 1, moved);
        assert_eq!(cache.merge(&key, 1, moved, before), None);
        assert_eq!(cache.confirmation(&key, 1, Some(0)), None);
        assert_eq!(cache.confirmation(&key, 2, Some(3)), None);
        let interrupted = cache.confirmation(&key, 1, Some(3));
        cache.not_primary(&key, 1, moved);
        assert_eq!(cache.merge(&key, 1, moved, interrupted), None);
        let direct = cache.confirmation(&key, 1, Some(3));
        for stale in [
            route(1, 0, 99, 3),
            route(1, 1, 1, 3),
            route(1, 1, 2, 0),
            PartitionRoute {
                metadata_op: 8,
                ..moved
            },
        ] {
            assert_eq!(cache.merge(&key, 1, stale, direct), None);
        }
        assert_eq!(cache.merge(&key, 1, moved, direct), Some(moved));
        assert_eq!(cache.fresh(&key, 1, 9), Some(moved));
    }

    #[test]
    fn given_a_newer_epoch_with_a_lower_view_when_merged_should_accept_and_reject_old_high_view() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 0, 12, 0), None);
        cache.not_primary(&key(0), 1, route(5, 0, 12, 0));
        // New epoch starts at view 0 < old view 12.
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 1, 0, 3), None),
            Some(route(5, 1, 0, 3))
        );
        // Delayed answer from the sealed source in epoch 0 with a higher view must not regress it.
        assert_eq!(cache.merge(&key(0), 1, route(5, 0, 99, 0), None), None);
        assert_eq!(cache.fresh(&key(0), 1, 0), Some(route(5, 1, 0, 3)));
    }

    #[test]
    fn given_an_equal_epoch_and_view_with_conflicting_primary_when_merged_should_reject_it() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 2, 4, 1), None);
        assert_eq!(cache.merge(&key(0), 1, route(5, 2, 4, 2), None), None);
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 2, 4, 1), None),
            Some(route(5, 2, 4, 1))
        );
    }

    #[test]
    fn given_a_refusal_by_another_replica_when_the_same_view_answers_should_take_it() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 0, 2, 1), None);
        cache.not_primary(&key(0), 1, route(5, 0, 2, 0));
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 0, 2, 1), None),
            Some(route(5, 0, 2, 1))
        );
    }

    #[test]
    fn given_a_failed_primary_when_asked_should_be_stale_and_ask_it_last() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 0, 2, 1), None);
        cache.failed(&key(0), 1, 1);
        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert_eq!(cache.hint(&key(0), 1).ask_last, Some(1));
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 0, 2, 1), None),
            Some(route(5, 0, 2, 1))
        );
    }

    #[test]
    fn given_a_fenced_replica_when_asked_should_be_stale_ask_it_last_and_keep_the_floor() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 1, 4, 2), None);
        cache.merge(&numeric_key(0), 1, route(5, 1, 4, 2), None);
        cache.fenced(&key(0), 2, 2);
        assert_eq!(
            cache.fresh(&key(0), 1, 0),
            Some(route(5, 1, 4, 2)),
            "a request of another session changes nothing"
        );

        cache.fenced(&key(0), 1, 2);

        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert_eq!(cache.fresh(&numeric_key(0), 1, 0), None);
        assert_eq!(
            cache.hint(&key(0), 1),
            LookupHint {
                ask_first: None,
                ask_last: Some(2),
            }
        );
        assert_eq!(cache.merge(&key(0), 1, route(5, 1, 3, 1), None), None);
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 1, 5, 0), None),
            Some(route(5, 1, 5, 0))
        );
        assert_eq!(cache.hint(&key(0), 1), LookupHint::default());
    }

    #[test]
    fn given_an_older_answer_when_merged_should_keep_the_newer_route() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 0, 4, 2), None);
        assert_eq!(cache.merge(&key(0), 1, route(5, 0, 3, 1), None), None);
        assert_eq!(cache.merge(&key(0), 1, route(4, 9, 9, 1), None), None);
        assert_eq!(cache.fresh(&key(0), 1, 0), Some(route(5, 0, 4, 2)));
    }

    #[test]
    fn given_invalidate_when_stale_answer_arrives_should_preserve_floor() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 1, 4, 2), None);
        cache.invalidate(&key(0), 1);
        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert_eq!(cache.merge(&key(0), 1, route(5, 0, 99, 0), None), None);
        assert_eq!(cache.merge(&key(0), 1, route(5, 1, 3, 1), None), None);
        assert_eq!(
            cache.merge(&key(0), 1, route(5, 1, 4, 2), None),
            Some(route(5, 1, 4, 2))
        );
    }

    #[test]
    fn given_a_newer_view_with_older_metadata_when_merged_should_keep_the_current_partition_count()
    {
        let mut cache = RouteCache::default();
        let original = route(5, 1, 2, 0);
        cache.merge(&key(0), 1, original, None);
        let answer = PartitionRoute {
            metadata_op: 8,
            partitions_count: 1,
            ..route(5, 1, 3, 1)
        };
        let merged = cache.merge(&key(0), 1, answer, None).unwrap();
        assert_eq!(merged, route(5, 1, 3, 1));
        assert_eq!(cache.fresh(&key(0), 1, original.metadata_op), Some(merged));
    }

    #[test]
    fn given_a_new_session_when_a_sealed_source_answers_should_keep_the_higher_epoch() {
        let mut cache = RouteCache::default();
        let moved = route(5, 2, 1, 1);
        cache.merge(&key(0), 1, moved, None);
        cache.not_primary(&key(0), 1, moved);
        assert!(cache.merge(&key(0), 2, route(5, 1, 9, 0), None).is_none());
        assert_eq!(cache.merge(&key(0), 2, moved, None), Some(moved));
    }

    #[test]
    fn given_a_replaced_session_when_old_requests_fail_should_keep_the_new_route_and_hints() {
        let mut cache = RouteCache::default();
        let current = route(5, 1, 2, 1);
        cache.merge(&key(0), 2, current, None);
        cache.not_primary(&key(0), 1, current);
        cache.failed(&key(0), 1, 1);
        cache.invalidate(&key(0), 1);
        assert_eq!(cache.fresh(&key(0), 2, 0), Some(current));
        assert_eq!(cache.hint(&key(0), 2), LookupHint::default());
    }

    #[test]
    fn given_a_recreated_partition_when_merged_should_drop_the_epoch_floor_if_metadata_advanced() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 3, 7, 1), None);
        cache.not_primary(&key(0), 1, route(5, 3, 7, 1));
        let stale_meta = PartitionRoute {
            metadata_op: 8,
            ..route(6, 0, 0, 0)
        };
        assert_eq!(cache.merge(&key(0), 1, stale_meta, None), None);
        assert_eq!(
            cache.merge(&key(0), 1, route(6, 0, 0, 0), None),
            Some(route(6, 0, 0, 0))
        );
    }

    #[test]
    fn given_an_older_topic_when_it_takes_a_name_should_require_newer_metadata() {
        let mut cache = RouteCache::default();
        let original = route(5, 1, 2, 1);
        let renamed = PartitionRoute {
            metadata_op: 10,
            ..route(4, 0, 0, 0)
        };
        for alias in [key(0), numeric_key(0)] {
            cache.merge(&alias, 1, original, None);
            assert_eq!(cache.merge(&alias, 1, route(4, 0, 0, 0), None), None);
        }
        assert_eq!(cache.merge(&key(0), 1, renamed, None), Some(renamed));
        assert_eq!(cache.merge(&numeric_key(0), 1, renamed, None), None);
        assert_eq!(cache.merge(&key(0), 1, original, None), None);
    }

    #[test]
    fn given_name_and_numeric_aliases_when_not_primary_should_stale_both() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(5, 1, 2, 1), None);
        cache.merge(&numeric_key(0), 1, route(5, 1, 2, 1), None);
        cache.not_primary(&key(0), 1, route(5, 1, 2, 1));
        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert_eq!(cache.fresh(&numeric_key(0), 1, 0), None);
    }

    #[test]
    fn given_an_older_alias_when_refused_should_require_the_primary_to_confirm() {
        let mut cache = RouteCache::default();
        let moved = route(5, 2, 2, 3);
        cache.merge(&key(0), 1, route(5, 1, 8, 1), None);
        cache.merge(&numeric_key(0), 1, moved, None);
        cache.not_primary(&numeric_key(0), 1, moved);
        assert_eq!(cache.merge(&key(0), 1, moved, None), None);
        let direct = cache.confirmation(&key(0), 1, Some(3));
        assert_eq!(cache.merge(&key(0), 1, moved, direct), Some(moved));
        for old in [route(4, 3, 7, 3), route(5, 1, 9, 3), route(5, 2, 1, 3)] {
            cache.not_primary(&key(0), 1, old);
            assert_eq!(cache.fresh(&key(0), 1, 0), Some(moved));
        }
    }

    #[test]
    fn given_refused_aliases_when_evicted_or_replaced_should_clear_the_refusal_index() {
        let mut cache = RouteCache::default();
        let moved = route(5, 2, 2, 3);
        cache.merge(&numeric_key(0), 1, moved, None);
        cache.not_primary(&numeric_key(0), 1, moved);
        assert_eq!(cache.merge(&key(0), 1, moved, None), None);
        assert_eq!(cache.refused.len(), 2);
        cache.evict_oldest();
        assert_eq!(cache.refused.len(), 1);
        assert_eq!(cache.merge(&key(0), 2, moved, None), Some(moved));
        assert!(cache.refused.is_empty());
    }

    #[test]
    fn given_a_new_name_after_refusal_when_a_backup_answers_should_wait_for_confirmation() {
        let mut cache = RouteCache::default();
        let moved = route(5, 2, 2, 3);
        cache.merge(&numeric_key(0), 1, moved, None);
        cache.not_primary(&numeric_key(0), 1, moved);
        assert_eq!(cache.merge(&key(0), 1, moved, None), None);
        let direct = cache.confirmation(&key(0), 1, Some(3));
        assert_eq!(cache.merge(&key(0), 1, moved, direct), Some(moved));
        let current = PartitionRoute {
            metadata_op: 10,
            ..moved
        };
        cache.not_primary(&numeric_key(0), 1, current);
        let renamed = PartitionRoute {
            metadata_op: 10,
            ..route(4, 0, 0, 0)
        };
        assert_eq!(cache.merge(&key(0), 1, renamed, None), Some(renamed));
    }

    #[test]
    fn given_aliases_when_evicting_one_should_preserve_the_other_and_bound_the_cache() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), 1, route(1, 0, 1, 0), None);
        cache.merge(&numeric_key(0), 1, route(1, 0, 1, 0), None);
        for id in 1..u32::try_from(MAX_CACHED_ROUTES).unwrap() {
            cache.merge(&key(id), 1, route(1, 0, 1, 0), None);
        }
        assert_eq!(cache.by_lookup.len(), MAX_CACHED_ROUTES);
        assert!(cache.fresh(&key(0), 1, 0).is_none());
        assert!(cache.fresh(&numeric_key(0), 1, 0).is_some());
        cache.invalidate(&numeric_key(0), 1);
        assert!(cache.fresh(&key(1), 1, 0).is_some());
    }

    #[test]
    fn given_a_full_cache_when_another_route_is_merged_should_evict_oldest() {
        let mut cache = RouteCache::default();
        for partition_id in 0..=u32::try_from(MAX_CACHED_ROUTES).unwrap() {
            cache.merge(&key(partition_id), 1, route(1, 0, 1, 0), None);
        }
        assert_eq!(cache.entries.len(), MAX_CACHED_ROUTES);
        assert_eq!(cache.fresh(&key(0), 1, 0), None);
        assert!(
            cache
                .fresh(&key(u32::try_from(MAX_CACHED_ROUTES).unwrap()), 1, 0)
                .is_some()
        );
    }
}
