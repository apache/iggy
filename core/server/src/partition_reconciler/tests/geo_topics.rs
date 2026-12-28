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

//! The objects of geo topics that the metadata primary keeps in its store,
//! driven through the passes of the partition reconciler.

use super::*;
use crate::geo_topics::SWEEP_INTERVAL;
use iggy_binary_protocol::requests::streams::UpdateStreamResolvedRequest;
use iggy_common::{
    CompressionAlgorithm, GeoMode, GeoTopicDurations, IggyByteSize, MaxTopicSize,
    TopicCreateOptions, TopicType, link_group_name,
};
use iggy_object_store::{
    ObjectStore, TierScope, TopicCompression, TopicGeoMode, TopicKey, TopicObject, TopicRead,
    TopicState, list_pullers,
};
use partitions::{ExecutorTopicObjects, TopicObjects};

type MemoryTopicObjects = ExecutorTopicObjects<InlineTierExecutor<MemoryStore>>;

const OWN_CLUSTER_UID: u128 = 0x5eed_0000_0000_0000_0000_0000_0000_0001;
const GRACE: Duration = Duration::from_hours(1);
const MESSAGE_EXPIRY: Duration = Duration::from_hours(6);
const MAX_TOPIC_SIZE: u64 = 10 * 1024 * 1024 * 1024;

fn geo_config(tmp: &TempDir) -> ServerConfig {
    let mut config = test_config(tmp);
    config.geo.origin = "dc-a".to_owned();
    config.geo.tombstone_grace = IggyDuration::new(GRACE);
    config
}

/// Drive a `CreateTopicWithAssignments` of a geo topic through the state
/// machine, past the admission that refuses one from a client.
fn seed_geo_topic(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    name: &str,
    assignments: Vec<CreatedPartitionAssignment>,
) {
    seed_geo_topic_with(
        mux,
        op,
        (stream_id, name),
        assignments,
        GeoTopicDurations::default(),
    );
}

/// [`seed_geo_topic`] of a topic that sets `durations` for itself.
fn seed_geo_topic_with(
    mux: &TestMux,
    op: u64,
    (stream_id, name): (u32, &str),
    assignments: Vec<CreatedPartitionAssignment>,
    durations: GeoTopicDurations,
) {
    let options = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::Geo),
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new(
            MESSAGE_EXPIRY,
        ))),
        max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(MAX_TOPIC_SIZE))),
        geo_durations: durations,
        ..TopicCreateOptions::default()
    };
    let req = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: u32::try_from(assignments.len()).unwrap(),
            name: WireName::new(name).expect("test topic name fits WireName"),
            options: options.to_wire().expect("geo topic options encode"),
        },
        derived_options: WireOptions::empty(),
        partitions: assignments,
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        op,
        Operation::CreateTopicWithAssignments,
        &req,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
}

/// Make the change log name `cluster_uid`, as the first committed operation
/// of a cluster does.
pub(super) fn seed_cluster_uid(shard: &TestShard, cluster_uid: u128) {
    let header = PrepareHeader {
        op: 1,
        checksum: cluster_uid,
        ..PrepareHeader::default()
    };
    shard
        .plane
        .metadata()
        .change_log()
        .append(&header, Vec::new())
        .expect("the change log of the metadata shard takes the first operation");
}

/// Give `shard` the jobs on topic objects over a memory store, and return
/// them for the test to reach the store.
fn install_memory_topic_objects(shard: &TestShard) -> Rc<MemoryTopicObjects> {
    let objects = Rc::new(ExecutorTopicObjects::new(
        InlineTierExecutor::new(MemoryStore::new()),
        object_layout(),
    ));
    shard.set_topic_objects(Some(Rc::clone(&objects) as Rc<dyn TopicObjects>));
    objects
}

/// The incarnation of the topic of `ns`, which names its object.
fn topic_key(shard: &TestShard, ns: IggyNamespace) -> TopicKey {
    let prefix = committed_prefix(shard, ns);
    TopicKey {
        stream_id: prefix.stream_id,
        topic_id: prefix.topic_id,
        created_revision: prefix.created_revision,
    }
}

fn read_topic(objects: &MemoryTopicObjects, key: TopicKey) -> TopicRead {
    futures::executor::block_on(TopicObject::read(
        objects.executor().store(),
        &object_layout(),
        &key,
    ))
    .expect("a memory store answers")
}

fn stored_object(objects: &MemoryTopicObjects, key: TopicKey) -> TopicObject {
    match read_topic(objects, key) {
        TopicRead::Found(object) => object,
        read @ (TopicRead::Missing | TopicRead::Invalid(_)) => {
            panic!("no topic object under {key:?}: {read:?}")
        }
    }
}

/// Run the pass of the geo topics as of `now` and let its task finish.
async fn geo_topics_pass(ctx: &ReconcilerCtx, now: IggyTimestamp) {
    ctx.geo.geo_topics.pass(&ctx.shard, now, now.as_micros());
    for _ in 0..256 {
        if !ctx.geo.geo_topics.running() {
            return;
        }
        super::super::yield_now().await;
    }
    panic!("the task of the geo topics pass did not finish");
}

fn after(start: IggyTimestamp, wait: Duration) -> IggyTimestamp {
    IggyTimestamp::from(start.as_micros() + u64::try_from(wait.as_micros()).unwrap())
}

/// A metadata primary with one geo topic of two partitions and one normal
/// topic of one, in the stream `orders`.
fn geo_primary(config: &ServerConfig) -> (Rc<TestShard>, Rc<MemoryTopicObjects>, TopicKey) {
    geo_primary_with(config, GeoTopicDurations::default())
}

/// [`geo_primary`] whose geo topic sets `durations` for itself.
fn geo_primary_with(
    config: &ServerConfig,
    durations: GeoTopicDurations,
) -> (Rc<TestShard>, Rc<MemoryTopicObjects>, TopicKey) {
    let mux = TestMux::default();
    seed_stream(&mux, 1, "orders");
    seed_geo_topic_with(
        &mux,
        2,
        (0, "payments"),
        vec![assignment(0, 1), assignment(1, 2)],
        durations,
    );
    seed_topic(&mux, 3, 0, "normal", vec![assignment(0, 3)]);
    let shard = build_metadata_primary_shard(config, mux);
    seed_cluster_uid(&shard, OWN_CLUSTER_UID);
    let objects = install_memory_topic_objects(&shard);
    let key = topic_key(&shard, IggyNamespace::new(0, 0, 0));
    (shard, objects, key)
}

#[compio::test]
async fn given_a_committed_geo_topic_when_the_metadata_primary_reconciles_should_store_what_a_peer_needs()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let now = IggyTimestamp::now();

    geo_topics_pass(&ctx, now).await;

    let object = stored_object(&objects, key);
    let created_at = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| inner.items[0].topics[0].created_at.as_micros());
    assert_eq!(
        object,
        TopicObject {
            key,
            origin: "dc-a".to_owned(),
            cluster_uid: OWN_CLUSTER_UID,
            stream_name: "orders".to_owned(),
            topic_name: "payments".to_owned(),
            partition_count: 2,
            compression: TopicCompression::Gzip,
            max_message_size: u64::try_from(shard.bus_max_message_size()).unwrap(),
            message_expiry: u64::try_from(MESSAGE_EXPIRY.as_micros()).unwrap(),
            max_topic_size: MAX_TOPIC_SIZE,
            geo_mode: TopicGeoMode::Geo,
            created_at,
            published_at: now.as_micros(),
            state: TopicState::Live,
            tombstone_grace: 0,
            read_cache_size: None,
            read_ahead: None,
        }
    );
    // The normal topic has no object.
    assert_eq!(
        objects.executor().store().keys(),
        [object_layout().topic_key(&key)]
    );
}

#[compio::test]
async fn given_a_node_that_cannot_publish_when_reconciling_should_store_nothing() {
    let tmp = TempDir::new().unwrap();
    // A node without an origin publishes no geo topic.
    let (shard, objects, _) = geo_primary(&test_config(&tmp));
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(test_config(&tmp)));
    geo_topics_pass(&ctx, IggyTimestamp::now()).await;
    assert!(objects.executor().store().is_empty());

    // Nor does a node that is not the metadata primary.
    let config = geo_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "orders");
    seed_geo_topic(&mux, 2, 0, "payments", vec![assignment(0, 1)]);
    let backup = build_test_shard(0, &config, mux);
    seed_cluster_uid(&backup, OWN_CLUSTER_UID);
    let objects = install_memory_topic_objects(&backup);
    let ctx = make_ctx(backup, Rc::new(config));
    geo_topics_pass(&ctx, IggyTimestamp::now()).await;
    assert!(objects.executor().store().is_empty());
}

#[compio::test]
async fn given_a_deleted_geo_topic_when_the_sweep_runs_should_keep_its_tombstone_and_objects_for_the_grace()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    // The deletes of removed incarnations run beside the sweep, and must
    // leave the geo topic to it.
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let store = objects.executor().store();
    let normal = committed_prefix(&shard, IggyNamespace::new(0, 1, 0));
    let mut kept = store_objects(store, normal).await;
    for partition_id in 0..2 {
        store_objects(store, key.partition_prefix(partition_id)).await;
    }
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let data_keys = store.keys();
    assert_eq!(data_keys.len(), 10, "{data_keys:?}");

    seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
    reconcile_pass(&ctx).await;
    assert_eq!(ctx.incarnation_deletes.queued(), 0);
    assert_eq!(stored_keys(&deleter), Vec::<String>::new());

    // The next sweep turns the object into a tombstone.
    let swept = after(start, SWEEP_INTERVAL);
    geo_topics_pass(&ctx, swept).await;
    let tombstone = stored_object(&objects, key);
    assert_eq!(
        tombstone.state,
        TopicState::Tombstone {
            deleted_at: swept.as_micros()
        }
    );
    assert_eq!(tombstone.partition_count, 2);
    assert_eq!(store.keys(), data_keys);

    // Within the grace, the tombstone and the topic's objects stay.
    let within = GRACE.checked_sub(2 * SWEEP_INTERVAL).unwrap();
    geo_topics_pass(&ctx, after(swept, within)).await;
    assert_eq!(stored_object(&objects, key), tombstone);
    assert_eq!(store.keys(), data_keys);

    // Once the grace ends, the topic's objects go, and the tombstone last.
    geo_topics_pass(&ctx, after(swept, GRACE)).await;
    assert_eq!(read_topic(&objects, key), TopicRead::Missing);
    kept.sort();
    assert_eq!(store.keys(), kept);
}

/// The topic is no longer in metadata when its tombstone is written, so its
/// own grace lives in its object.
#[compio::test]
async fn given_a_deleted_geo_topic_with_its_own_grace_when_the_sweep_runs_should_delete_it_once_that_grace_ends()
 {
    const OWN_GRACE: Duration = Duration::from_mins(10);
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary_with(
        &config,
        GeoTopicDurations {
            tombstone_grace: Some(IggyDuration::new(OWN_GRACE)),
            ..GeoTopicDurations::default()
        },
    );
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let own_grace = u64::try_from(OWN_GRACE.as_micros()).unwrap();
    assert_eq!(stored_object(&objects, key).tombstone_grace, own_grace);

    seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
    reconcile_pass(&ctx).await;
    let swept = after(start, SWEEP_INTERVAL);
    geo_topics_pass(&ctx, swept).await;
    let tombstone = stored_object(&objects, key);
    assert!(!tombstone.is_live());
    assert_eq!(tombstone.tombstone_grace, own_grace);

    geo_topics_pass(
        &ctx,
        after(swept, OWN_GRACE.checked_sub(SWEEP_INTERVAL).unwrap()),
    )
    .await;
    assert_eq!(stored_object(&objects, key), tombstone);
    // Long before the node's grace of an hour.
    geo_topics_pass(&ctx, after(swept, OWN_GRACE)).await;
    assert_eq!(read_topic(&objects, key), TopicRead::Missing);
}

#[compio::test]
async fn given_an_object_that_the_store_lost_or_a_deposed_primary_tombstoned_when_the_sweep_runs_should_store_it_again()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(shard, Rc::new(config));
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let live = stored_object(&objects, key);
    let store = objects.executor().store();

    live.clone()
        .into_tombstone(start.as_micros())
        .put(store, &object_layout())
        .await
        .unwrap();
    // A pass between sweeps trusts what it stored.
    geo_topics_pass(&ctx, after(start, Duration::from_secs(2))).await;
    assert!(!stored_object(&objects, key).is_live());
    geo_topics_pass(&ctx, after(start, SWEEP_INTERVAL)).await;
    assert!(stored_object(&objects, key).is_live());

    let deleted = store
        .delete(&[object_layout().topic_key(&key)])
        .await
        .unwrap();
    assert!(deleted.failed.is_empty());
    geo_topics_pass(&ctx, after(start, 2 * SWEEP_INTERVAL)).await;
    assert_eq!(
        stored_object(&objects, key),
        TopicObject {
            published_at: after(start, 2 * SWEEP_INTERVAL).as_micros(),
            ..live
        }
    );
}

#[compio::test]
async fn given_a_renamed_stream_when_the_metadata_primary_reconciles_should_store_the_new_name() {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;

    let rename = UpdateStreamResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        name: Some(WireName::new("orders-eu").unwrap()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(4, Operation::UpdateStreamResolved, &rename))
        .expect("UpdateStreamResolved apply succeeds");
    geo_topics_pass(&ctx, after(start, Duration::from_secs(2))).await;

    assert_eq!(stored_object(&objects, key).stream_name, "orders-eu");
}

/// Commit an update of the geo topic's read cache settings that sets each
/// key of `entries` to its bytes.
fn update_read_cache(shard: &TestShard, op: u64, entries: &[(OptionKey, u64)]) {
    let options: ResourceOptions = entries
        .iter()
        .map(|(key, bytes)| {
            (
                HeaderKey::from(*key),
                OptionValue::explicit(HeaderValue::from(*bytes)),
            )
        })
        .collect();
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };
    let reply = shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(op, Operation::UpdateTopicResolved, &update))
        .expect("UpdateTopicResolved apply succeeds");
    assert_eq!(reply.code, 0);
}

/// The shadow topics in other datacenters take a geo topic's read cache
/// settings from its object, so an update of either one stores the object
/// again.
#[compio::test]
async fn given_an_update_of_the_read_cache_of_a_geo_topic_when_the_metadata_primary_reconciles_should_store_its_object_again()
 {
    const MIB: u64 = 1024 * 1024;
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let first = stored_object(&objects, key);
    assert_eq!((first.read_cache_size, first.read_ahead), (None, None));

    update_read_cache(&shard, 4, &[(OptionKey::ReadCacheSize, 16 * MIB)]);
    let sized = after(start, Duration::from_secs(2));
    geo_topics_pass(&ctx, sized).await;
    assert_eq!(
        stored_object(&objects, key),
        TopicObject {
            published_at: sized.as_micros(),
            read_cache_size: Some(16 * MIB),
            ..first.clone()
        }
    );

    update_read_cache(&shard, 5, &[(OptionKey::ReadAhead, 0)]);
    let ahead = after(start, Duration::from_secs(4));
    geo_topics_pass(&ctx, ahead).await;
    let stored = stored_object(&objects, key);
    assert_eq!(
        stored,
        TopicObject {
            published_at: ahead.as_micros(),
            read_cache_size: Some(16 * MIB),
            read_ahead: Some(0),
            ..first
        }
    );

    geo_topics_pass(&ctx, after(start, Duration::from_secs(6))).await;
    assert_eq!(
        stored_object(&objects, key),
        stored,
        "a pass without a change stores nothing"
    );
}

/// A peer grows its shadow topic from the topic's object, so the object
/// takes the new count once the partitions commit, under the same key that
/// every partition of the topic reads back before it takes messages.
#[compio::test]
async fn given_partitions_added_to_a_geo_topic_when_the_metadata_primary_reconciles_should_store_its_object_with_the_new_count()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let first = stored_object(&objects, key);
    assert_eq!(first.partition_count, 2);

    let reply = shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(
            4,
            Operation::CreatePartitionsWithAssignments,
            &CreatePartitionsWithAssignmentsRequest {
                request: CreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 2,
                },
                partitions: vec![assignment(0, 4), assignment(1, 5)],
            },
        ))
        .expect("CreatePartitions apply succeeds");
    assert_eq!(reply.code, 0);
    let grown = after(start, Duration::from_secs(2));
    geo_topics_pass(&ctx, grown).await;

    assert_eq!(
        stored_object(&objects, key),
        TopicObject {
            partition_count: 4,
            published_at: grown.as_micros(),
            ..first
        }
    );
    for partition_id in 2..4 {
        assert_eq!(
            topic_key(&shard, IggyNamespace::new(0, 0, partition_id)),
            key,
            "partition {partition_id} reads back the topic's object"
        );
    }
}

/// Drive the create of a `geo_link` topic that tiers, of one partition,
/// through the state machine.
fn seed_geo_link_topic(mux: &TestMux, op: u64, stream_id: u32, name: &str) {
    let options = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        tiered_storage: Some(true),
        ..TopicCreateOptions::default()
    };
    let req = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: 1,
            name: WireName::new(name).expect("test topic name fits WireName"),
            options: options.to_wire().expect("geo_link topic options encode"),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![assignment(0, 1)],
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        op,
        Operation::CreateTopicWithAssignments,
        &req,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
}

fn recorded_pullers(objects: &MemoryTopicObjects, key: TopicKey) -> Vec<String> {
    futures::executor::block_on(list_pullers(
        objects.executor().store(),
        &object_layout(),
        &key,
    ))
    .expect("a memory store answers")
}

/// A peer pulls a `geo_link` topic on its own link settings, so only its
/// link group on the topic tells the origin of it, and a recovery of the
/// origin reads the record to ask that peer. A primary records a peer once,
/// so the sweep stores again a record that the store lost.
#[compio::test]
async fn given_link_groups_of_peers_on_a_geo_link_topic_when_the_metadata_primary_reconciles_should_keep_a_record_of_each_peer_until_the_topic_is_deleted()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "orders");
    seed_geo_link_topic(&mux, 2, 0, "payments");
    seed_create_consumer_group(&mux, 3, 0, 0, &link_group_name("dc-c"));
    // Neither this cluster's own origin, a name no origin can have, nor a
    // group of another kind names a peer.
    seed_create_consumer_group(&mux, 4, 0, 0, &link_group_name("dc-a"));
    seed_create_consumer_group(&mux, 5, 0, 0, &link_group_name("Not_An_Origin"));
    seed_create_consumer_group(&mux, 6, 0, 0, "analytics");
    let shard = build_metadata_primary_shard(&config, mux);
    seed_cluster_uid(&shard, OWN_CLUSTER_UID);
    let objects = install_memory_topic_objects(&shard);
    let key = topic_key(&shard, IggyNamespace::new(0, 0, 0));
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();

    geo_topics_pass(&ctx, start).await;

    assert_eq!(recorded_pullers(&objects, key), vec!["dc-c".to_owned()]);

    seed_create_consumer_group(
        &shard.plane.metadata().mux_stm,
        7,
        0,
        0,
        &link_group_name("dc-b"),
    );
    geo_topics_pass(&ctx, after(start, Duration::from_secs(2))).await;

    assert_eq!(
        recorded_pullers(&objects, key),
        vec!["dc-b".to_owned(), "dc-c".to_owned()]
    );

    let lost = object_layout().puller_key(&key, "dc-c");
    let deleted = objects
        .executor()
        .store()
        .delete(std::slice::from_ref(&lost))
        .await
        .expect("a memory store answers");
    assert!(deleted.failed.is_empty());
    geo_topics_pass(&ctx, after(start, 2 * SWEEP_INTERVAL)).await;

    assert_eq!(
        recorded_pullers(&objects, key),
        vec!["dc-b".to_owned(), "dc-c".to_owned()],
        "the sweep stores the lost record again"
    );

    let scope = TierScope::new();
    let left = objects
        .delete_topic(key, 1, scope.token())
        .await
        .expect("the scope lives")
        .expect("a memory store answers");

    assert_eq!(left, 0);
    assert!(
        objects.executor().store().keys().is_empty(),
        "the delete of the topic leaves no record of a puller"
    );
}

/// A metadata primary can lead for months while topics come and go, so it
/// remembers only what it stored of topics and groups that metadata holds.
#[compio::test]
async fn given_a_geo_link_topic_with_a_puller_when_the_topic_is_deleted_should_forget_its_object_and_its_puller()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "orders");
    seed_geo_link_topic(&mux, 2, 0, "payments");
    seed_create_consumer_group(&mux, 3, 0, 0, &link_group_name("dc-c"));
    let shard = build_metadata_primary_shard(&config, mux);
    seed_cluster_uid(&shard, OWN_CLUSTER_UID);
    let objects = install_memory_topic_objects(&shard);
    let key = topic_key(&shard, IggyNamespace::new(0, 0, 0));
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();

    geo_topics_pass(&ctx, start).await;

    assert_eq!(recorded_pullers(&objects, key), vec!["dc-c".to_owned()]);
    assert_eq!(ctx.geo.geo_topics.remembered(), (1, 1));

    seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
    geo_topics_pass(&ctx, after(start, Duration::from_secs(2))).await;

    assert_eq!(ctx.geo.geo_topics.remembered(), (0, 0));
}

#[compio::test]
async fn given_a_deposed_metadata_primary_when_its_sweep_runs_after_a_mode_and_cache_update_should_not_revert_the_object()
 {
    const MIB: u64 = 1024 * 1024;
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (stale, objects, key) = geo_primary(&config);
    let stale_ctx = make_ctx(Rc::clone(&stale), Rc::new(config.clone()));

    let current_mux = TestMux::default();
    seed_stream(&current_mux, 1, "orders");
    seed_geo_topic(
        &current_mux,
        2,
        0,
        "payments",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_topic(&current_mux, 3, 0, "normal", vec![assignment(0, 3)]);
    let current = build_metadata_primary_shard(&config, current_mux);
    seed_cluster_uid(&current, OWN_CLUSTER_UID);
    current.set_topic_objects(Some(Rc::clone(&objects) as Rc<dyn TopicObjects>));
    let current_ctx = make_ctx(Rc::clone(&current), Rc::new(config));

    let start = IggyTimestamp::now();
    geo_topics_pass(&stale_ctx, start).await;
    assert_eq!(stored_object(&objects, key).geo_mode, TopicGeoMode::Geo);
    assert_eq!(stored_object(&objects, key).read_cache_size, None);

    let options: ResourceOptions = [
        (
            HeaderKey::from(OptionKey::GeoMode),
            OptionValue::explicit(HeaderValue::try_from("geo_tiered").unwrap()),
        ),
        (
            HeaderKey::from(OptionKey::ReadCacheSize),
            OptionValue::explicit(HeaderValue::from(16 * MIB)),
        ),
    ]
    .into_iter()
    .collect();
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        derived_options: WireOptions::empty(),
    };
    let reply = current
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(4, Operation::UpdateTopicResolved, &update))
        .expect("UpdateTopicResolved apply succeeds");
    assert_eq!(reply.code, 0);

    geo_topics_pass(&current_ctx, after(start, Duration::from_secs(2))).await;
    let updated = stored_object(&objects, key);
    assert_eq!(updated.geo_mode, TopicGeoMode::GeoTiered);
    assert_eq!(updated.read_cache_size, Some(16 * MIB));

    // The deposed primary still holds pre-update metadata and runs its sweep.
    geo_topics_pass(&stale_ctx, after(start, SWEEP_INTERVAL)).await;
    let after_stale_sweep = stored_object(&objects, key);
    assert_eq!(
        after_stale_sweep.geo_mode,
        TopicGeoMode::GeoTiered,
        "a deposed primary sweep must not revert geo_mode"
    );
    assert_eq!(
        after_stale_sweep.read_cache_size,
        Some(16 * MIB),
        "a deposed primary sweep must not revert read_cache_size"
    );
}

#[compio::test]
async fn given_a_restored_topic_when_deleted_before_republication_should_use_the_successor_revision()
 {
    let tmp = TempDir::new().unwrap();
    let config = geo_config(&tmp);
    let (shard, objects, key) = geo_primary(&config);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let start = IggyTimestamp::now();
    geo_topics_pass(&ctx, start).await;
    let mut previous = stored_object(&objects, key);
    previous.cluster_uid = OWN_CLUSTER_UID - 1;
    previous
        .put_with_revision(objects.executor().store(), &object_layout(), 99)
        .await
        .unwrap();
    seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
    geo_topics_pass(&ctx, after(start, SWEEP_INTERVAL)).await;
    let retired = stored_object(&objects, key);
    assert!(!retired.is_live());
    assert_eq!(retired.cluster_uid, OWN_CLUSTER_UID);
    assert_eq!(
        TopicObject::read_metadata_revision(objects.executor().store(), &object_layout(), &key)
            .await
            .unwrap(),
        Some(4)
    );
}
