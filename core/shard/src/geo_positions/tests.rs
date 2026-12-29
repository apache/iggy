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

use iggy_object_store::PositionValue;

use super::*;

fn log(topic_id: u64) -> GeoLog {
    GeoLog {
        origin: "dc-a".to_owned(),
        stream_id: 1,
        topic_id,
        created_revision: 9,
    }
}

fn billing_at(offset: u64) -> BTreeMap<PositionHolder, GeoPosition> {
    BTreeMap::from([(
        PositionHolder::Group("billing".to_owned()),
        GeoPosition {
            reset: 0,
            value: PositionValue::Offset(offset),
        },
    )])
}

/// A log of which the node leads the partitions of `led`, each with the
/// group at an offset.
fn found_led(topic_id: u64, led: &[(u32, u64)]) -> (GeoLog, LogRound) {
    let partitions = led
        .iter()
        .map(|(partition_id, offset)| {
            (
                *partition_id,
                PartitionPositions {
                    log: log(topic_id),
                    partition_id: *partition_id,
                    namespace: IggyNamespace::new(
                        1,
                        usize::try_from(topic_id).expect("a topic id"),
                        usize::try_from(*partition_id).expect("a partition id"),
                    ),
                    positions: billing_at(*offset),
                    forgotten: BTreeMap::new(),
                },
            )
        })
        .collect();
    (log(topic_id), LogRound { partitions })
}

fn found(topic_id: u64, offset: u64) -> (GeoLog, LogRound) {
    found_led(topic_id, &[(0, offset)])
}

fn key(topic_id: u64) -> PositionsKey {
    PositionsKey {
        log: log(topic_id),
        replica: 0,
    }
}

fn plan(
    stored: &BTreeMap<PositionsKey, StoredPositions>,
    summary: &RoundSummary,
    held: &BTreeSet<GeoLog>,
) -> (Vec<(PositionsKey, LogPositions)>, Vec<PositionsKey>) {
    let seen = stored.keys().map(|key| key.log.clone()).collect();
    let (puts, deletes) = store_plan(stored, &seen, summary, 0, held, None);
    (
        puts.into_iter()
            .map(|(key, (partitions, _), _)| (key, partitions))
            .collect(),
        deletes,
    )
}

fn stored_of(summary: &RoundSummary) -> BTreeMap<PositionsKey, StoredPositions> {
    let (puts, _) = plan(&BTreeMap::new(), summary, &BTreeSet::new());
    puts.into_iter()
        .map(|(key, partitions)| {
            let stored = StoredPositions {
                etag: None,
                partitions,
                forgotten: LogPositions::new(),
            };
            (key, stored)
        })
        .collect()
}

#[test]
fn given_unchanged_positions_when_planning_a_round_should_store_nothing() {
    let summary = RoundSummary {
        logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        ..RoundSummary::default()
    };
    let stored = stored_of(&summary);
    let held = BTreeSet::from([log(1), log(2)]);

    let (puts, deletes) = plan(&stored, &summary, &held);

    assert_eq!(puts, []);
    assert_eq!(deletes, []);
}

#[test]
fn given_one_changed_log_when_planning_a_round_should_store_only_that_one() {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        ..RoundSummary::default()
    });
    let summary = RoundSummary {
        logs: BTreeMap::from([found(1, 10), found(2, 21)]),
        ..RoundSummary::default()
    };
    let held = BTreeSet::from([log(1), log(2)]);

    let (puts, deletes) = plan(&stored, &summary, &held);

    assert_eq!(
        puts.iter()
            .map(|(key, _)| key.log.topic_id)
            .collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(deletes, []);
}

#[test]
fn given_a_log_this_cluster_no_longer_holds_when_planning_a_round_should_delete_its_object() {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        ..RoundSummary::default()
    });
    let summary = RoundSummary {
        logs: BTreeMap::from([found(1, 10)]),
        ..RoundSummary::default()
    };

    let (puts, deletes) = plan(&stored, &summary, &BTreeSet::from([log(1)]));

    assert_eq!(puts, []);
    assert_eq!(deletes, [key(2)]);
    let (_, kept) = plan(&stored, &summary, &BTreeSet::from([log(1), log(2)]));
    assert_eq!(kept, [], "a log that still exists keeps its object");
}

#[test]
fn given_a_log_the_node_held_without_storing_when_the_cluster_drops_it_should_delete_the_nodes_object()
 {
    let seen = BTreeSet::from([log(1), log(2)]);
    let summary = RoundSummary {
        logs: BTreeMap::from([found_led(1, &[])]),
        ..RoundSummary::default()
    };

    let (puts, deletes) = store_plan(
        &BTreeMap::new(),
        &seen,
        &summary,
        0,
        &BTreeSet::from([log(1)]),
        None,
    );

    assert_eq!(
        puts,
        [],
        "a node that leads nothing of a log stores nothing"
    );
    assert_eq!(
        deletes,
        [key(2)],
        "an object of an earlier run goes with its log"
    );
}

#[test]
fn given_partitions_the_node_only_follows_when_planning_a_round_should_store_nothing() {
    let summary = RoundSummary {
        logs: BTreeMap::from([found_led(1, &[])]),
        ..RoundSummary::default()
    };
    let held = BTreeSet::from([log(1)]);

    let (fresh, _) = plan(&BTreeMap::new(), &summary, &held);
    let earlier = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        ..RoundSummary::default()
    });
    let (left, _) = plan(&earlier, &summary, &held);

    assert_eq!(fresh, [], "no object for a log the node never led");
    assert_eq!(left, [], "the object of a former leader stays as it was");
}

#[test]
fn given_a_partition_the_node_stopped_leading_when_another_one_changes_should_keep_it_in_the_object()
 {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        ..RoundSummary::default()
    });
    let summary = RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(1, 21)])]),
        ..RoundSummary::default()
    };

    let (puts, _) = plan(&stored, &summary, &BTreeSet::from([log(1)]));

    assert_eq!(
        puts,
        [(
            key(1),
            BTreeMap::from([(0, billing_at(10)), (1, billing_at(21))])
        )]
    );
}

#[test]
fn given_a_partition_the_node_starts_leading_with_unchanged_positions_when_planning_a_round_should_store_it()
 {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(1, 20)])]),
        ..RoundSummary::default()
    });
    let summary = RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        ..RoundSummary::default()
    };
    let held = BTreeSet::from([log(1)]);

    let (puts, _) = plan(&stored, &summary, &held);
    let (first, _) = plan(&BTreeMap::new(), &summary, &held);

    assert_eq!(
        puts,
        [(
            key(1),
            BTreeMap::from([(0, billing_at(10)), (1, billing_at(20))])
        )]
    );
    assert_eq!(first.len(), 1, "a node's first round stores what it leads");
}

#[test]
fn given_a_followed_partition_when_only_offset_advances_should_not_rewrite_object_but_should_on_reset_or_drop()
 {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10)])]),
        ..RoundSummary::default()
    });
    let held = BTreeSet::from([log(1)]);
    let hosted = BTreeMap::from([(log(1), BTreeSet::from([0]))]);

    // Forward advance at the same reset must not rewrite the former leader's object.
    let forward = RoundSummary {
        followed: BTreeMap::from([found_led(1, &[(0, 25)])]),
        ..RoundSummary::default()
    };
    let (puts, deletes) = store_plan(&stored, &held, &forward, 0, &held, Some(&hosted));
    assert_eq!(puts, []);
    assert_eq!(deletes, []);

    // Higher reset must refresh the followed partition.
    let reset_map = BTreeMap::from([(
        PositionHolder::Group("billing".to_owned()),
        GeoPosition {
            reset: 1,
            value: PositionValue::Deleted,
        },
    )]);
    let reset_summary = RoundSummary {
        followed: BTreeMap::from([(
            log(1),
            LogRound {
                partitions: BTreeMap::from([(
                    0,
                    PartitionPositions {
                        log: log(1),
                        partition_id: 0,
                        namespace: IggyNamespace::new(1, 1, 0),
                        positions: reset_map.clone(),
                        forgotten: BTreeMap::new(),
                    },
                )]),
            },
        )]),
        ..RoundSummary::default()
    };
    let (reset_puts, _) = store_plan(&stored, &held, &reset_summary, 0, &held, Some(&hosted));
    assert_eq!(reset_puts.len(), 1);
    assert_eq!(reset_puts[0].1.0[&0], reset_map);

    // Dropping the entry (forgotten) must also refresh.
    let dropped_summary = RoundSummary {
        followed: BTreeMap::from([(
            log(1),
            LogRound {
                partitions: BTreeMap::from([(
                    0,
                    PartitionPositions {
                        log: log(1),
                        partition_id: 0,
                        namespace: IggyNamespace::new(1, 1, 0),
                        positions: BTreeMap::new(),
                        forgotten: reset_map.clone(),
                    },
                )]),
            },
        )]),
        ..RoundSummary::default()
    };
    let (dropped_puts, _) = store_plan(&stored, &held, &dropped_summary, 0, &held, Some(&hosted));
    assert_eq!(dropped_puts.len(), 1);
    assert!(dropped_puts[0].1.0[&0].is_empty());
    assert_eq!(dropped_puts[0].1.1[&0], reset_map);
}

#[test]
fn given_a_partition_the_node_no_longer_hosts_when_planning_a_full_round_should_drop_or_delete_it()
{
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        ..RoundSummary::default()
    });
    let held = BTreeSet::from([log(1)]);

    // Node still hosts partition 1, no longer hosts partition 0.
    let partial_hosted = BTreeMap::from([(log(1), BTreeSet::from([1]))]);
    let (partial_puts, partial_deletes) = store_plan(
        &stored,
        &held,
        &RoundSummary::default(),
        0,
        &held,
        Some(&partial_hosted),
    );
    assert_eq!(partial_deletes, []);
    assert_eq!(partial_puts.len(), 1);
    assert_eq!(partial_puts[0].1.0, BTreeMap::from([(1, billing_at(20))]));

    // Node no longer hosts any partition of the log: delete its object.
    let empty_hosted = BTreeMap::from([(log(1), BTreeSet::new())]);
    let (empty_puts, empty_deletes) = store_plan(
        &stored,
        &held,
        &RoundSummary::default(),
        0,
        &held,
        Some(&empty_hosted),
    );
    assert_eq!(empty_puts, []);
    assert_eq!(empty_deletes, [key(1)]);
}

#[test]
fn given_a_skipped_followed_partition_when_building_put_should_exclude_it_from_led_set() {
    let stored = stored_of(&RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        ..RoundSummary::default()
    });
    let held = BTreeSet::from([log(1)]);
    let hosted = BTreeMap::from([(log(1), BTreeSet::from([0, 1]))]);
    // Partition 0 is led and changed; partition 1 is followed with only a
    // forward offset advance (skipped by store_plan).
    let summary = RoundSummary {
        logs: BTreeMap::from([found_led(1, &[(0, 15)])]),
        followed: BTreeMap::from([found_led(1, &[(1, 25)])]),
    };

    let (puts, _) = store_plan(&stored, &held, &summary, 0, &held, Some(&hosted));
    let planned = objects_over(&stored, puts, Some(&hosted), 100);

    assert_eq!(planned.len(), 1);
    assert_eq!(
        planned[0].led,
        BTreeSet::from([0]),
        "skipped follower partition must stay outside `led` so retry merge preserves newer offsets"
    );
}

#[test]
fn given_a_higher_forgotten_reset_from_the_same_peer_when_computing_effective_positions_should_supersede_active()
 {
    let holder = PositionHolder::Group("billing".to_owned());
    let stale_active = GeoPosition {
        reset: 0,
        value: PositionValue::Offset(10),
    };
    let higher_forgotten = GeoPosition {
        reset: 1,
        value: PositionValue::Deleted,
    };
    let peer = BTreeMap::from([(holder.clone(), stale_active)]);
    let forgotten = BTreeMap::from([(holder.clone(), higher_forgotten)]);

    let effective = effective_peer_positions(&peer, &forgotten, None);

    assert_eq!(effective.get(&holder), Some(&higher_forgotten));
}

#[test]
fn given_a_recreated_partition_when_the_old_guard_drops_should_keep_the_new_reservation() {
    let namespace = IggyNamespace::new(1, 2, 3);
    let kind = ConsumerKind::Consumer.index();
    let holder = PositionHolder::Consumer(7);
    let reservations = Arc::new(Mutex::new(SlotReservationMap::new()));
    let old = GeoSlotReservation {
        reservations: Arc::clone(&reservations),
        key: (namespace, 11, kind),
        holder: holder.clone(),
    };
    let new_key = (namespace, 12, kind);
    let _: Option<_> = reservations
        .lock()
        .unwrap()
        .insert(new_key, BTreeMap::from([(holder.clone(), 1)]));
    drop(old);
    assert_eq!(reservations.lock().unwrap()[&new_key][&holder], 1);
}
