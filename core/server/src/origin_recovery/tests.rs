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

#![expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code reuses names and discards results it does not assert on"
)]

use super::*;
use crate::dispatch::test_support::assert_shadow_topic_at_frame_limit;
use futures::executor::block_on;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_object_store::{MemoryStore, RecordingStore, StoreCall};
use metadata::stm::StateHandler;
use partitions::RecoveryPlan;

const RETIRED: u128 = 0x0a0a;

#[test]
fn given_each_node_state_when_deciding_to_recover_should_recover_only_what_the_operator_named() {
    // (row, claimer, retired cluster named, cluster the store names,
    // caught-up primary, recovers)
    for (row, claimer, retired, found, primary, recovers) in [
        (
            "no recovery asked for",
            true,
            None,
            Some(RETIRED),
            true,
            false,
        ),
        (
            "the store names another cluster",
            true,
            Some(RETIRED),
            Some(7),
            true,
            false,
        ),
        (
            "bytes no cluster wrote",
            true,
            Some(RETIRED),
            None,
            true,
            false,
        ),
        (
            "replica 1",
            false,
            Some(RETIRED),
            Some(RETIRED),
            true,
            false,
        ),
        (
            "replica 0 as backup",
            true,
            Some(RETIRED),
            Some(RETIRED),
            false,
            false,
        ),
        (
            "replica 0 primary, asked for this cluster",
            true,
            Some(RETIRED),
            Some(RETIRED),
            true,
            true,
        ),
    ] {
        assert_eq!(
            may_recover(claimer, retired, found, primary),
            recovers,
            "{row}"
        );
    }
}

fn object(stream_id: u64, stream_name: &str, described_at: u64) -> RetiredTopic {
    RetiredTopic {
        key: TopicKey {
            stream_id,
            topic_id: 1,
            created_revision: described_at,
        },
        stream_name: stream_name.to_owned(),
        topic_name: "payments".to_owned(),
        partition_count: 2,
        origin: "dc-a".to_owned(),
        geo_mode: TopicGeoMode::Geo,
        compression: TopicCompression::Gzip,
        message_expiry: 60_000_000,
        max_topic_size: u64::MAX,
        deleted_at: None,
        described_at,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    }
}

/// The object of topic 1 of stream `stream_id`, which `cluster_uid`
/// describes.
fn described(stream_id: u64, cluster_uid: u128) -> TopicObject {
    TopicObject {
        key: TopicKey {
            stream_id,
            topic_id: 1,
            created_revision: 9,
        },
        origin: "dc-a".to_owned(),
        cluster_uid,
        stream_name: format!("stream-{stream_id}"),
        topic_name: "payments".to_owned(),
        partition_count: 2,
        compression: TopicCompression::None,
        max_message_size: 1024,
        message_expiry: u64::MAX,
        max_topic_size: 4096,
        geo_mode: TopicGeoMode::Geo,
        created_at: 1,
        published_at: 2,
        state: TopicState::Live,
        tombstone_grace: 0,
        read_cache_size: Some(4 * 1024 * 1024),
        read_ahead: None,
    }
}

#[test]
fn given_topic_objects_of_two_clusters_when_reading_the_retired_topics_should_describe_the_retired_ones_deleted_too()
 {
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    for object in [
        described(1, RETIRED),
        described(2, RETIRED).into_tombstone(77),
        described(3, 7),
    ] {
        block_on(object.put(&store, &layout)).unwrap();
    }

    let topics = block_on(read_retired_topics(&store, &layout, RETIRED)).unwrap();

    let found: Vec<_> = topics
        .iter()
        .map(|topic| (topic.key.stream_id, topic.deleted_at, topic.max_topic_size))
        .collect();
    assert_eq!(found, [(1, None, 4096), (2, Some(77), 4096)]);
    assert_eq!(topics[0], RetiredTopic::from(described(1, RETIRED)));
}

#[test]
fn given_a_topic_object_that_does_not_decode_when_reading_the_retired_topics_should_refuse_naming_it_and_its_format_marker()
 {
    let layout = KeyLayout::new("iggy").unwrap();
    let broken = described(2, 7);
    let encoded = broken.encode().unwrap();
    let mut older = encoded.clone();
    older[..8].copy_from_slice(b"IGGYTOP2");
    let mut damaged = encoded;
    *damaged.last_mut().unwrap() ^= 1;
    for (row, bytes, marker) in [
        ("an older format", older, "IGGYTOP2"),
        ("damaged bytes", damaged, "IGGYTOP3"),
        ("no topic object", b"garbage".to_vec(), "garbage"),
    ] {
        let store = MemoryStore::new();
        block_on(described(1, RETIRED).put(&store, &layout)).unwrap();
        let expected = TopicObject::decode(&bytes).unwrap_err();
        block_on(store.put(
            &layout.topic_key(&broken.key),
            PutBody::from_bytes(bytes),
            &PutOptions::default(),
        ))
        .unwrap();

        let Err(OriginRecoveryError::UndecodableTopic {
            key,
            marker: found,
            error,
        }) = block_on(read_retired_topics(&store, &layout, RETIRED))
        else {
            panic!("{row}: the read described the topics without the broken one");
        };

        assert_eq!(
            (key, found.as_str(), error),
            (broken.key, marker, expected),
            "{row}"
        );
    }
}

#[test]
fn given_topics_of_a_renamed_stream_when_restoring_should_name_it_after_the_newest_object() {
    let streams = streams_of(&[
        object(3, "orders", 10),
        object(3, "orders-renamed", 20),
        object(5, "payments", 5),
    ]);

    assert_eq!(
        streams,
        BTreeMap::from([(3, "orders-renamed".to_owned()), (5, "payments".to_owned())])
    );
}

fn cutover(stream_id: u64, topic_id: u64, revision: u64, partition_id: u64) -> RecoveredCutover {
    RecoveredCutover {
        prefix: ObjectPrefix {
            stream_id,
            topic_id,
            partition_id,
            created_revision: revision,
        },
        published_end: 0,
        proven_end: 0,
        cutover: 0,
    }
}

fn record(partitions: Vec<RecoveredCutover>) -> RecoveryRecord {
    RecoveryRecord {
        retired_cluster_uid: RETIRED,
        successor_cluster_uid: 0x0b0b,
        recovered_at: 1,
        adopted_unproven: false,
        partitions,
    }
}

/// A retry pins each topic to the partition count the won record names, so
/// a topic the lost cluster tombstoned or resized since does not shrink.
#[test]
fn given_a_won_record_when_counting_a_topics_partitions_should_match_its_prefixes() {
    let record = record(vec![
        cutover(1, 2, 7, 0),
        cutover(1, 2, 7, 1),
        cutover(1, 3, 7, 0),
    ]);
    let key = |stream_id, topic_id, created_revision| TopicKey {
        stream_id,
        topic_id,
        created_revision,
    };

    let counts = pinned_partition_counts(&record);

    assert_eq!(counts.get(&key(1, 2, 7)), Some(&2));
    assert_eq!(counts.get(&key(1, 3, 7)), Some(&1));
    // A different revision under the same ids is another incarnation.
    assert_eq!(counts.get(&key(1, 2, 8)), None);
    assert_eq!(counts.get(&key(9, 9, 7)), None);
    assert_eq!(counts.len(), 2);
}

/// The retired cluster's sweep deleted the object of a topic that the won
/// record pins between two attempts. The retry refuses to go on without
/// it, so the recovery never finishes without a topic it committed to.
#[test]
fn given_a_won_record_that_pins_a_topic_without_an_object_when_reading_the_topics_should_refuse() {
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    block_on(described(1, RETIRED).put(&store, &layout)).unwrap();
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: false,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let both = record(vec![
        cutover(1, 1, 9, 0),
        cutover(1, 1, 9, 1),
        cutover(2, 1, 9, 0),
    ]);
    let present = record(vec![cutover(1, 1, 9, 0)]);

    let refused = block_on(recovery.live_topics(&store, &layout, Some(&both)));
    let pinned = block_on(recovery.live_topics(&store, &layout, Some(&present))).unwrap();

    assert!(
        matches!(
            refused,
            Err(OriginRecoveryError::PinnedTopicGone(TopicKey {
                stream_id: 2,
                topic_id: 1,
                created_revision: 9,
            }))
        ),
        "{refused:?}"
    );
    assert_eq!(
        pinned
            .iter()
            .map(|topic| (topic.key.stream_id, topic.partition_count))
            .collect::<Vec<_>>(),
        [(1, 1)]
    );
}

/// A retry that re-plans more partitions down to nothing than one request
/// can name deletes their stored plans a batch at a time, not with one
/// request for each partition.
#[test]
fn given_more_empty_plans_than_one_request_names_when_storing_the_plans_should_delete_them_in_batches()
 {
    let layout = KeyLayout::new("iggy").unwrap();
    let store = RecordingStore::new(MemoryStore::new());
    let calls = store.calls();
    let empty = |partition_id| PartitionRecovery {
        plan: RecoveryPlan {
            retired_cluster_uid: RETIRED,
            prefix: ObjectPrefix {
                stream_id: 1,
                topic_id: 2,
                partition_id,
                created_revision: 7,
            },
            manifest: None,
            proven_end: 0,
            batches: Vec::new(),
            positions: BTreeMap::new(),
        },
        dropped: Vec::new(),
        conflict_at: None,
        taken_back: 0,
        left: Vec::new(),
        positions_moved_back: 0,
    };
    let partitions = u64::try_from(MAX_KEYS_PER_REQUEST).unwrap() + 1;
    let recoveries: Vec<_> = (0..partitions).map(empty).collect();

    let links = PeerLinks::default();
    let mut renewal = FenceRenewal::empty();
    block_on(store_plans(
        &store,
        &layout,
        0x0b0b,
        &recoveries,
        (&links, &mut renewal),
    ))
    .unwrap();

    let batches: Vec<_> = calls
        .all()
        .into_iter()
        .filter_map(|call| {
            if let StoreCall::Delete { keys } = call {
                Some(keys.len())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(calls.all().len(), 2, "only deletes reach the store");
    assert_eq!(batches, [MAX_KEYS_PER_REQUEST, 1]);
}

#[test]
fn given_a_won_record_when_collecting_its_stream_ids_should_list_each_once() {
    let record = record(vec![
        cutover(1, 2, 7, 0),
        cutover(1, 2, 7, 1),
        cutover(4, 1, 9, 0),
    ]);

    assert_eq!(restored_stream_ids(Some(&record)), BTreeSet::from([1, 4]));
    assert_eq!(restored_stream_ids(None), BTreeSet::new());
}

#[test]
fn given_a_topic_object_when_restoring_should_create_a_geo_topic_with_its_options() {
    let create = restored_topic(3, &object(3, "orders", 10)).unwrap();

    assert_eq!(create.request.partitions_count, 2);
    assert_eq!(create.request.name.as_str(), "payments");
    let options = TopicCreateOptions::parse_committed(&create.request.options);
    assert_eq!(options.topic_type, Some(TopicType::Geo));
    assert_eq!(options.geo_mode, Some(GeoMode::Geo));
    assert_eq!(
        options.compression_algorithm,
        Some(CompressionAlgorithm::Gzip)
    );
    assert_eq!(
        options.message_expiry,
        Some(IggyExpiry::ExpireDuration(IggyDuration::from(60_000_000)))
    );
    assert_eq!(options.max_topic_size, Some(MaxTopicSize::Unlimited));
    assert_eq!(options.read_cache, TopicReadCache::default());
}

/// The topic object records no durability, so the restored create names
/// the default, and the mode caps it at `persisted` as for any geo topic.
#[test]
fn given_a_geo_tiered_topic_object_when_restoring_should_keep_its_mode_and_be_persisted() {
    let mut tiered = object(3, "orders", 10);
    tiered.geo_mode = TopicGeoMode::GeoTiered;

    let create = restored_topic(3, &tiered).unwrap();

    let options = TopicCreateOptions::parse_committed(&create.request.options);
    assert_eq!(options.geo_mode, Some(GeoMode::GeoTiered));
    assert_eq!(
        options.fixed_durability(),
        Some(iggy_common::Durability::Persisted)
    );
}

/// Nothing in the store counts what a partition committed past its last
/// rewrite in the `geo_tiered` mode, so the report flags the tail of
/// every `geo_tiered` partition and of a `geo` one whose last manifest
/// says it may hold such batches. The partitions: a `geo` topic that
/// never ran `geo_tiered`, a `geo_tiered` one, one switched back to
/// `geo` after its rewrite published every whole batch, one switched
/// back before, a `geo` one that stored no manifest, and `geo_tiered`
/// ones whose manifest without the mark, or none at all, was stored
/// before they took a whole send. The last two are under-reported: one
/// switched to `geo_tiered` and back while the put of its marked
/// manifest failed, and one that did the same during an outage of the
/// whole bucket, so its topic object never named `geo_tiered`. Both
/// leave the store as a `geo` topic that never ran `geo_tiered` does.
#[test]
fn given_partitions_of_both_modes_when_reporting_should_flag_geo_tiered_ones_and_the_tail_their_manifest_marks()
 {
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: false,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let cases = [
        (3, TopicGeoMode::Geo, Some(false)),
        (4, TopicGeoMode::GeoTiered, Some(true)),
        (5, TopicGeoMode::Geo, Some(false)),
        (6, TopicGeoMode::Geo, Some(true)),
        (7, TopicGeoMode::Geo, None),
        (8, TopicGeoMode::GeoTiered, Some(false)),
        (9, TopicGeoMode::GeoTiered, None),
        (10, TopicGeoMode::Geo, Some(false)),
        (11, TopicGeoMode::Geo, Some(false)),
    ];
    let topics: Vec<RetiredTopic> = cases
        .iter()
        .map(|&(stream_id, geo_mode, _)| RetiredTopic {
            geo_mode,
            ..object(stream_id, "orders", 10)
        })
        .collect();
    let scan = FreshScan::default();
    let plans: Vec<PartitionRecovery> = topics
        .iter()
        .zip(&cases)
        .map(|(topic, &(_, _, marked))| {
            let prefix = topic.key.partition_prefix(0);
            let manifest = marked.map(|marked| PartitionManifest {
                prefix,
                published_at: 1,
                writer: iggy_object_store::ManifestWriter::default(),
                floor: None,
                trim_point: None,
                segments_keyed_by_both_offsets: true,
                may_hold_unpublished_whole_batches: marked,
                segments: Vec::new(),
            });
            plan_partition(RETIRED, prefix, manifest.into(), &scan, false)
                .expect("an empty partition plans")
        })
        .collect();

    let report = recovery.report(0x0b0b, IggyTimestamp::now(), &scan, &topics, &plans, &[]);

    let flags: Vec<_> = report
        .partitions
        .iter()
        .map(|partition| {
            (
                partition.stream_id,
                partition.geo_mode.as_str(),
                partition.unuploaded_tail_lost,
            )
        })
        .collect();
    assert_eq!(
        flags,
        [
            (3, "geo", false),
            (4, "geo_tiered", true),
            (5, "geo", false),
            (6, "geo", true),
            (7, "geo", false),
            (8, "geo_tiered", true),
            (9, "geo_tiered", true),
            (10, "geo", false),
            (11, "geo", false),
        ]
    );
}

#[compio::test]
async fn given_a_one_kib_frame_when_restoring_should_fit_one_partition() {
    const TOPIC_NAME_LEN: usize = 102;
    let topic = RetiredTopic {
        topic_name: "t".repeat(TOPIC_NAME_LEN),
        partition_count: 1,
        ..object(3, "orders", 10)
    };
    let stream = ShadowTopicRequest::RestoreStream {
        source: restored_source(&topic.origin, RETIRED, topic.key.stream_id),
        name: WireName::new(&topic.stream_name).unwrap(),
    };
    let restore = next_restoration(
        &StreamsInner::new(),
        RETIRED,
        &topic.origin,
        std::slice::from_ref(&topic),
    )
    .unwrap()
    .unwrap();
    Box::pin(assert_shadow_topic_at_frame_limit(stream, restore)).await;
}

#[test]
fn given_a_topic_of_more_partitions_than_one_create_takes_when_restoring_should_add_the_rest_in_batches()
 {
    let topic = RetiredTopic {
        partition_count: MAX_PARTITIONS_PER_REQUEST * 2 + 5,
        ..object(3, "orders", 10)
    };

    let create = restored_topic(3, &topic).unwrap();
    let mut held = create.request.partitions_count;
    assert_eq!(held, MAX_PARTITIONS_PER_REQUEST);
    let mut batches = Vec::new();
    while let Some((added, partition_count)) = next_restore_batch(held, topic.partition_count) {
        batches.push((added, partition_count));
        held = partition_count;
    }

    assert_eq!(held, topic.partition_count);
    assert_eq!(
        batches,
        [
            (MAX_PARTITIONS_PER_REQUEST, MAX_PARTITIONS_PER_REQUEST * 2),
            (5, topic.partition_count),
        ]
    );
    assert_eq!(
        next_restore_batch(MAX_PARTITIONS_PER_REQUEST * 2, topic.partition_count),
        Some((5, topic.partition_count)),
        "an attempt after a restart goes on from what committed"
    );
    assert_eq!(
        next_restore_batch(3, 2),
        None,
        "a topic that holds them all"
    );
}

#[test]
fn given_topics_of_consecutive_revisions_when_restoring_should_create_each_before_adding_the_rest()
{
    const RETIRED: u128 = 0x0a0a;
    let mut inner = StreamsInner::new();
    let stream = ShadowTopicRequest::RestoreStream {
        source: restored_source("dc-a", RETIRED, 3),
        name: WireName::new("orders").unwrap(),
    };
    assert_eq!(stream.apply(&mut inner, IggyTimestamp::from(1)).code, 0);
    let first = RetiredTopic {
        partition_count: MAX_PARTITIONS_PER_REQUEST + 5,
        ..object(3, "orders", 10)
    };
    let second = RetiredTopic {
        key: TopicKey {
            topic_id: 2,
            created_revision: 11,
            ..first.key
        },
        topic_name: "refunds".to_owned(),
        ..object(3, "orders", 11)
    };
    let topics = [first, second];

    let mut steps = Vec::new();
    let mut next_group = 100;
    while let Some(mut request) = next_restoration(&inner, RETIRED, "dc-a", &topics).unwrap() {
        let assign = |count: u32, next_group: &mut u64| {
            (0..count)
                .map(|partition_id| {
                    *next_group += 1;
                    CreatedPartitionAssignment {
                        partition_id,
                        consensus_group_id: *next_group,
                        initial_view: 0,
                        members: Vec::new(),
                    }
                })
                .collect()
        };
        match &mut request {
            ShadowTopicRequest::RestoreTopic { target, create } => {
                steps.push(("topic", target.topic_id));
                create.partitions = assign(create.request.partitions_count, &mut next_group);
            }
            ShadowTopicRequest::RestorePartitions { target, create, .. } => {
                steps.push(("partitions", target.topic_id));
                create.partitions = assign(create.request.partitions_count, &mut next_group);
            }
            other @ (ShadowTopicRequest::CreateStream { .. }
            | ShadowTopicRequest::RenameStream { .. }
            | ShadowTopicRequest::RemoveStream { .. }
            | ShadowTopicRequest::AdoptTopic { .. }
            | ShadowTopicRequest::DetachTopic { .. }
            | ShadowTopicRequest::RemoveTopic { .. }
            | ShadowTopicRequest::RestoreStream { .. }
            | ShadowTopicRequest::SetReadCache { .. }
            | ShadowTopicRequest::FollowSuccessor { .. }
            | ShadowTopicRequest::SetGeoMode { .. }
            | ShadowTopicRequest::StartTiering { .. }
            | ShadowTopicRequest::ProveTopics { .. }
            | ShadowTopicRequest::FinishRecovery { .. }
            | ShadowTopicRequest::AddPartitions { .. }
            | ShadowTopicRequest::LegacyUnchecked(_)) => {
                panic!("a restore of a topic: {other:?}")
            }
        }
        let reply = request.apply(&mut inner, IggyTimestamp::from(2));
        assert_eq!(reply.code, 0, "{request:?}");
    }

    assert_eq!(
        steps,
        [("topic", 1), ("topic", 2), ("partitions", 1)],
        "every topic is created before any adds the rest, and once"
    );
    let held = |topic_id| inner.items[3].topics[topic_id].partitions.len();
    assert_eq!(held(1), MAX_PARTITIONS_PER_REQUEST as usize + 5);
    assert_eq!(held(2), 2);
}

#[test]
fn given_a_topic_object_with_a_read_cache_when_restoring_should_keep_what_the_topic_set() {
    let object = RetiredTopic {
        read_cache_size: Some(16 * 1024 * 1024),
        read_ahead: Some(0),
        ..object(3, "orders", 10)
    };

    let create = restored_topic(3, &object).unwrap();

    assert_eq!(
        TopicCreateOptions::parse_committed(&create.request.options).read_cache,
        TopicReadCache {
            size: Some(IggyByteSize::from(16 * 1024 * 1024)),
            read_ahead: Some(IggyByteSize::from(0)),
        }
    );
}

#[test]
fn given_a_plan_error_when_checking_needs_operator_should_require_operator_intervention() {
    let prefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 0,
        created_revision: 3,
    };
    let other = ObjectPrefix {
        partition_id: 1,
        ..prefix
    };
    for error in [
        OriginRecoveryError::Plan {
            prefix,
            error: RecoveryPlanError::ManifestOfAnotherPartition {
                expected: prefix,
                found: other,
            },
        },
        OriginRecoveryError::Plan {
            prefix,
            error: RecoveryPlanError::NotLongTermSegments(prefix),
        },
    ] {
        assert!(error.needs_operator(), "{error:?}");
    }
}

/// A recovery that stops on what the store holds, or on link settings that
/// the configuration lacks, stops the same way at every later attempt, while
/// one whose linked peers moved on plans again at the next check.
#[test]
fn given_each_recovery_error_of_a_pinned_or_linked_topic_when_checking_needs_operator_should_tell_the_lasting_ones()
 {
    let topic = TopicKey {
        stream_id: 1,
        topic_id: 2,
        created_revision: 3,
    };
    let prefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 0,
        created_revision: 3,
    };
    for (error, needs_operator) in [
        (
            OriginRecoveryError::UnlinkedPullers {
                records: "dc-q".to_owned(),
            },
            true,
        ),
        (OriginRecoveryError::PinnedTopicGone(topic), true),
        (
            OriginRecoveryError::PinnedObjectGone {
                prefix,
                key: "segment".to_owned(),
            },
            true,
        ),
        (
            OriginRecoveryError::LinkTailMoved {
                prefix,
                cutover: 9,
                peers: "dc-q".to_owned(),
            },
            false,
        ),
        (
            OriginRecoveryError::LinkFenceLapsed {
                took: Duration::from_secs(1),
            },
            false,
        ),
    ] {
        assert_eq!(error.needs_operator(), needs_operator, "{error:?}");
    }
}
