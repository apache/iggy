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
use iggy_binary_protocol::responses::messages::partition_route::PartitionRouteResponse;
use std::collections::HashMap;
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
    view: u32,
    /// The replica that leads this partition in the reported view.
    pub primary_replica: u8,
}

impl From<PartitionRouteResponse> for PartitionRoute {
    fn from(response: PartitionRouteResponse) -> Self {
        Self {
            incarnation: response.incarnation,
            view: response.view,
            primary_replica: response.primary_replica,
        }
    }
}

/// Which node to ask for a route that the cache does not hold fresh.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupHint {
    /// The replica that refused as not primary. It has seen the newer view.
    pub(crate) ask_first: Option<u8>,
    /// The replica that did not answer. It goes last.
    pub(crate) ask_last: Option<u8>,
}

#[derive(Debug, Default)]
struct Entry {
    route: Option<PartitionRoute>,
    stale: bool,
    /// Answers from a view below this one name the primary that already
    /// refused.
    floor: u32,
    hint: LookupHint,
}

#[derive(Debug, Default)]
pub struct RouteCache {
    entries: HashMap<PartitionKey, Entry>,
}

impl RouteCache {
    /// The route to use without asking.
    pub(crate) fn fresh(&self, key: &PartitionKey) -> Option<PartitionRoute> {
        self.entries
            .get(key)
            .filter(|entry| !entry.stale)
            .and_then(|entry| entry.route)
    }

    pub(crate) fn hint(&self, key: &PartitionKey) -> LookupHint {
        self.entries.get(key).map_or_default(|entry| entry.hint)
    }

    /// Takes the answer of a node. Returns the route to use, or `None` when
    /// the answer is older than what a refusal already ruled out.
    pub(crate) fn merge(
        &mut self,
        key: &PartitionKey,
        answer: PartitionRoute,
    ) -> Option<PartitionRoute> {
        if !self.entries.contains_key(key) {
            if self.entries.len() >= MAX_CACHED_ROUTES
                && let Some(evicted) = self.entries.keys().next().cloned()
            {
                let _: Option<Entry> = self.entries.remove(&evicted);
            }
            let _: Option<Entry> = self.entries.insert(key.clone(), Entry::default());
        }
        let entry = self.entries.get_mut(key)?;
        let recreated = entry
            .route
            .is_some_and(|route| answer.incarnation > route.incarnation);
        if !recreated && answer.view < entry.floor {
            return None;
        }
        if entry.route.is_some_and(|route| {
            (answer.incarnation, answer.view) < (route.incarnation, route.view)
        }) {
            return None;
        }
        *entry = Entry {
            route: Some(answer),
            stale: false,
            floor: if recreated { 0 } else { entry.floor },
            hint: LookupHint::default(),
        };
        Some(answer)
    }

    /// `replica` refused as not primary, so the primary moved in a later
    /// view than the one the cache holds.
    pub(crate) fn not_primary(&mut self, key: &PartitionKey, replica: u8) {
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        if let Some(route) = entry.route
            && route.primary_replica == replica
        {
            entry.floor = entry.floor.max(route.view.saturating_add(1));
        }
        entry.stale = true;
        entry.hint = LookupHint {
            ask_first: Some(replica),
            ask_last: None,
        };
    }

    /// `replica` did not answer. Another node may know a new primary, or the
    /// same one may come back.
    pub(crate) fn failed(&mut self, key: &PartitionKey, replica: u8) {
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        entry.stale = true;
        entry.hint = LookupHint {
            ask_first: None,
            ask_last: Some(replica),
        };
    }

    /// The partition has another history than the cached one.
    pub(crate) fn invalidate(&mut self, key: &PartitionKey) {
        let _: Option<Entry> = self.entries.remove(key);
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

    const fn route(incarnation: u64, view: u32, primary_replica: u8) -> PartitionRoute {
        PartitionRoute {
            incarnation,
            view,
            primary_replica,
        }
    }

    #[test]
    fn given_a_merged_route_when_asked_should_be_fresh_for_its_partition_only() {
        let mut cache = RouteCache::default();
        assert_eq!(cache.merge(&key(0), route(5, 2, 1)), Some(route(5, 2, 1)));
        assert_eq!(cache.fresh(&key(0)), Some(route(5, 2, 1)));
        assert_eq!(cache.fresh(&key(1)), None);
    }

    #[test]
    fn given_a_not_primary_refusal_when_the_old_view_answers_should_reject_it() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), route(5, 2, 1));
        cache.not_primary(&key(0), 1);
        assert_eq!(cache.fresh(&key(0)), None);
        assert_eq!(cache.hint(&key(0)).ask_first, Some(1));
        assert_eq!(cache.merge(&key(0), route(5, 2, 1)), None);
        assert_eq!(cache.merge(&key(0), route(5, 3, 2)), Some(route(5, 3, 2)));
        assert_eq!(cache.fresh(&key(0)), Some(route(5, 3, 2)));
        assert_eq!(cache.hint(&key(0)), LookupHint::default());
    }

    #[test]
    fn given_a_refusal_by_another_replica_when_the_same_view_answers_should_take_it() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), route(5, 2, 1));
        cache.not_primary(&key(0), 0);
        assert_eq!(cache.merge(&key(0), route(5, 2, 1)), Some(route(5, 2, 1)));
    }

    #[test]
    fn given_a_failed_primary_when_asked_should_be_stale_and_ask_it_last() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), route(5, 2, 1));
        cache.failed(&key(0), 1);
        assert_eq!(cache.fresh(&key(0)), None);
        assert_eq!(cache.hint(&key(0)).ask_last, Some(1));
        assert_eq!(cache.merge(&key(0), route(5, 2, 1)), Some(route(5, 2, 1)));
    }

    #[test]
    fn given_an_older_answer_when_merged_should_keep_the_newer_route() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), route(5, 4, 2));
        assert_eq!(cache.merge(&key(0), route(5, 3, 1)), None);
        assert_eq!(cache.merge(&key(0), route(4, 9, 1)), None);
        assert_eq!(cache.fresh(&key(0)), Some(route(5, 4, 2)));
    }

    #[test]
    fn given_a_recreated_partition_when_merged_should_drop_the_view_floor() {
        let mut cache = RouteCache::default();
        cache.merge(&key(0), route(5, 7, 1));
        cache.not_primary(&key(0), 1);
        assert_eq!(cache.merge(&key(0), route(6, 0, 0)), Some(route(6, 0, 0)));
        cache.invalidate(&key(0));
        assert_eq!(cache.fresh(&key(0)), None);
    }

    #[test]
    fn given_a_full_cache_when_another_route_is_merged_should_stay_bounded() {
        let mut cache = RouteCache::default();
        for partition_id in 0..=u32::try_from(MAX_CACHED_ROUTES).unwrap() {
            cache.merge(&key(partition_id), route(1, 1, 0));
        }
        assert_eq!(cache.entries.len(), MAX_CACHED_ROUTES);
    }
}
