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

//! Planning and object-store upload helpers for geo consumer positions rounds.

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use futures::future::join_all;
use iggy_object_store::{
    GeoLog, GeoPosition, PositionHolder, PositionsKey, PositionsObject, TierScopeToken,
};
use partitions::geo_positions::GeoPositions;
use partitions::{LogPositions, PositionsPut, StoredPositions, TopicObjects};
use server_common::sharding::IggyNamespace;

use super::{
    FinishedPositionsStore, LogRound, PartitionPositions, RoundSummary, followed_needs_refresh,
};
use crate::geo_link_positions::{LinkLog, LinkLogSnapshot};
use crate::{LifecycleFrame, ShardFrame, TaggedSender};

/// The objects that a round encodes and submits before it lets the other
/// tasks of its shard run, such as the fresh uploads that producers wait for.
pub(super) const PUTS_PER_YIELD: usize = 16;

pub(super) type PlannedLogPut = (PositionsKey, (LogPositions, LogPositions), BTreeSet<u32>);

/// One object of a round to put, with the etag it replaces, the partitions
/// that this node leads or refreshes in the round, and the hosted set on full
/// rounds.
pub(super) struct PlannedPut {
    pub(super) object: PositionsObject,
    pub(super) over: Option<String>,
    pub(super) led: BTreeSet<u32>,
    pub(super) hosted: Option<BTreeSet<u32>>,
}

pub(super) fn partition_positions_snapshot(
    log: &GeoLog,
    partition_id: u32,
    namespace: IggyNamespace,
    positions: &GeoPositions,
) -> PartitionPositions {
    PartitionPositions {
        log: log.clone(),
        partition_id,
        namespace,
        positions: positions
            .entries()
            .iter()
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect(),
        forgotten: positions.forgotten_positions(),
    }
}

pub(super) fn merge_pending_followed(
    pending_followed: &mut BTreeMap<GeoLog, BTreeMap<u32, PartitionPositions>>,
    summary: &mut RoundSummary,
    held: &BTreeSet<GeoLog>,
    hosted_logs: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
) {
    for (log, round_followed) in &summary.followed {
        let pending = pending_followed.entry(log.clone()).or_default();
        for (partition_id, partition) in &round_followed.partitions {
            let _: Option<PartitionPositions> = pending.insert(*partition_id, partition.clone());
        }
    }
    pending_followed.retain(|log, partitions| {
        if !held.contains(log) {
            return false;
        }
        if let Some(hosted_map) = hosted_logs {
            let kept = hosted_map.get(log);
            partitions.retain(|pid, _| kept.is_some_and(|set| set.contains(pid)));
        }
        !partitions.is_empty()
    });
    for (log, pending) in pending_followed.iter() {
        let entry = summary.followed.entry(log.clone()).or_default();
        for (partition_id, partition) in pending {
            let _: &mut PartitionPositions = entry
                .partitions
                .entry(*partition_id)
                .or_insert_with(|| partition.clone());
        }
    }
}

/// What a round stores: the object of each log in which a partition this
/// node leads holds other positions than the node stored last, in which a
/// partition this node previously stored and now follows saw a higher reset or
/// a dropped entry, or in which a partition this node no longer hosts must be
/// dropped. Also returns the delete of the node's object of each log in `seen`
/// the cluster no longer holds (or that this node no longer hosts any
/// partition of).
pub(super) fn store_plan(
    stored: &BTreeMap<PositionsKey, StoredPositions>,
    seen: &BTreeSet<GeoLog>,
    summary: &RoundSummary,
    replica: u8,
    held: &BTreeSet<GeoLog>,
    hosted: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
) -> (Vec<PlannedLogPut>, Vec<PositionsKey>) {
    let mut puts = Vec::new();
    let mut deletes = Vec::new();
    let empty = LogRound::default();
    let empty_holders = BTreeMap::new();
    let mut candidate_logs: BTreeSet<&GeoLog> =
        summary.logs.keys().chain(summary.followed.keys()).collect();
    if hosted.is_some() {
        candidate_logs.extend(
            stored
                .keys()
                .filter(|key| key.replica == replica && held.contains(&key.log))
                .map(|key| &key.log),
        );
    }
    for log in candidate_logs {
        let key = PositionsKey {
            log: log.clone(),
            replica,
        };
        let last = stored.get(&key);
        let found = summary.logs.get(log).unwrap_or(&empty);
        let followed = summary.followed.get(log).unwrap_or(&empty);
        let hosted_set = hosted.and_then(|map| map.get(log));
        let drops_unhosted = hosted.is_some()
            && last.is_some_and(|last| {
                last.partitions
                    .keys()
                    .chain(last.forgotten.keys())
                    .any(|pid| hosted_set.is_none_or(|set| !set.contains(pid)))
            });
        let followed_updates: Vec<(u32, &PartitionPositions)> = last.map_or_default(|last| {
            followed
                .partitions
                .iter()
                .filter(|(partition_id, partition)| {
                    !found.partitions.contains_key(partition_id)
                        && hosted_set.is_none_or(|set| set.contains(partition_id))
                        && last.partitions.get(partition_id).is_some_and(|prior| {
                            let prior_forgotten =
                                last.forgotten.get(partition_id).unwrap_or(&empty_holders);
                            followed_needs_refresh(
                                prior,
                                prior_forgotten,
                                &partition.positions,
                                &partition.forgotten,
                            )
                        })
                })
                .map(|(partition_id, partition)| (*partition_id, partition))
                .collect()
        });
        if holds(last, found) && followed_updates.is_empty() && !drops_unhosted {
            continue;
        }
        let mut positions = last.map_or_else(LogPositions::new, |last| last.partitions.clone());
        let mut forgotten = last.map_or_else(LogPositions::new, |last| last.forgotten.clone());
        if hosted.is_some() {
            positions.retain(|pid, _| hosted_set.is_some_and(|set| set.contains(pid)));
            forgotten.retain(|pid, _| hosted_set.is_some_and(|set| set.contains(pid)));
        }
        for (partition_id, partition) in &found.partitions {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(*partition_id, partition.positions.clone());
            if partition.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.remove(partition_id);
            } else {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.insert(*partition_id, partition.forgotten.clone());
            }
        }
        let mut owned: BTreeSet<u32> = found.partitions.keys().copied().collect();
        for (partition_id, updated) in followed_updates {
            let _: bool = owned.insert(partition_id);
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(partition_id, updated.positions.clone());
            if updated.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.remove(&partition_id);
            } else {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.insert(partition_id, updated.forgotten.clone());
            }
        }
        if drops_unhosted && positions.is_empty() && forgotten.is_empty() {
            deletes.push(key);
        } else {
            puts.push((key, (positions, forgotten), owned));
        }
    }
    deletes.extend(
        seen.iter()
            .filter(|log| !held.contains(*log))
            .map(|log| PositionsKey {
                log: log.clone(),
                replica,
            }),
    );
    (puts, deletes)
}

/// What a round found of the logs of `geo_link` topics, by log: `held`
/// names the `cluster_uid` that writes each.
pub(super) fn link_round_snapshot(
    found: Vec<PartitionPositions>,
    held: &BTreeSet<LinkLog>,
) -> BTreeMap<LinkLog, LinkLogSnapshot> {
    let uids: BTreeMap<&GeoLog, &LinkLog> = held.iter().map(|link| (&link.log, link)).collect();
    let mut round: BTreeMap<LinkLog, LinkLogSnapshot> = held
        .iter()
        .map(|link| (link.clone(), LinkLogSnapshot::default()))
        .collect();
    for partition in found {
        let Some(link) = uids.get(&partition.log) else {
            continue;
        };
        if let Some(snapshot) = round.get_mut(*link) {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> = snapshot
                .positions
                .insert(partition.partition_id, partition.positions);
            if !partition.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> = snapshot
                    .forgotten
                    .insert(partition.partition_id, partition.forgotten);
            }
        }
    }
    round
}

/// Whether `stored`, what the node's object of a log holds, holds what
/// `found` found of the partitions the node leads.
pub(super) fn holds(stored: Option<&StoredPositions>, found: &LogRound) -> bool {
    found.partitions.iter().all(|(partition_id, partition)| {
        let active_matches = stored.and_then(|stored| stored.partitions.get(partition_id))
            == Some(&partition.positions);
        let forgotten_matches = stored
            .and_then(|stored| stored.forgotten.get(partition_id))
            .map_or(partition.forgotten.is_empty(), |stored_forgotten| {
                stored_forgotten == &partition.forgotten
            });
        active_matches && forgotten_matches
    })
}

/// The objects of `puts` as published at `published_at`, each with the etag
/// of the one that the node stored last and the partitions it leads or
/// refreshes in this round.
pub(super) fn objects_over(
    stored: &BTreeMap<PositionsKey, StoredPositions>,
    puts: Vec<PlannedLogPut>,
    hosted: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
    published_at: u64,
) -> Vec<PlannedPut> {
    puts.into_iter()
        .map(|(key, (partitions, forgotten), led)| {
            let over = stored.get(&key).and_then(|last| last.etag.clone());
            let hosted_partitions =
                hosted.map(|map| map.get(&key.log).cloned().unwrap_or_default());
            let object = PositionsObject {
                key,
                published_at,
                partitions,
                forgotten,
            };
            PlannedPut {
                object,
                over,
                led,
                hosted: hosted_partitions,
            }
        })
        .collect()
}

/// Store the objects of a round whose positions changed and delete those of
/// logs this cluster no longer holds, then hand the outcome to the round
/// shard.
pub(super) async fn store_positions(
    objects: Rc<dyn TopicObjects>,
    sender: TaggedSender,
    round: u64,
    puts: Vec<PlannedPut>,
    deletes: Vec<PositionsKey>,
    token: TierScopeToken,
) {
    let mut finished = FinishedPositionsStore {
        round,
        stored: Vec::new(),
        failed: Vec::new(),
        deleted: Vec::new(),
    };
    let mut keys = Vec::with_capacity(puts.len());
    let mut puts_in_flight = Vec::with_capacity(puts.len());
    for (
        index,
        PlannedPut {
            object,
            over,
            led,
            hosted,
        },
    ) in puts.into_iter().enumerate()
    {
        // The puts submitted so far go on meanwhile.
        if index > 0 && index.is_multiple_of(PUTS_PER_YIELD) {
            yield_now().await;
        }
        if token.is_cancelled() {
            return;
        }
        let key = object.key.clone();
        match PositionsPut::new(object, over) {
            Ok(put) => {
                let put = put.with_led(led);
                let put = match hosted {
                    Some(hosted) => put.with_hosted(hosted),
                    None => put,
                };
                puts_in_flight.push(objects.put_positions(put, token.clone()));
                keys.push(key);
            }
            Err(error) => {
                tracing::warn!(
                    origin = key.log.origin,
                    stream_id = key.log.stream_id,
                    topic_id = key.log.topic_id,
                    %error,
                    "cannot encode the consumer group positions of a log"
                );
                finished.failed.push(key);
            }
        }
    }
    // At once, not one after another: a commit waits for the object of its
    // log, whichever other logs the round stores.
    let outcomes = join_all(puts_in_flight).await;
    if token.is_cancelled() {
        return;
    }
    for (key, outcome) in keys.into_iter().zip(outcomes) {
        match outcome {
            Ok(Ok(stored)) => finished.stored.push((key, stored)),
            _ => finished.failed.push(key),
        }
    }
    for key in deletes {
        if token.is_cancelled() {
            return;
        }
        if matches!(
            objects.delete_positions(key.clone(), token.clone()).await,
            Ok(Ok(()))
        ) {
            finished.deleted.push(key);
        }
    }
    if token.is_cancelled() {
        return;
    }
    // The round shard replaces a round that waited `ROUND_TIMEOUT` for its
    // store.
    let _: Option<()> = sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoPositionsStored(
            Box::new(finished),
        )))
        .ok();
}

/// Let the other tasks of the shard run before the caller goes on.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
