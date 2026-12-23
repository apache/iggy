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

//! Simulator regression tests for geo topic object publishing, shadow topic
//! lifecycle, monotonic pacing, lagging shadow reads, and origin retirement.

use std::path::Path;
use std::time::Duration;

use consensus::{Consensus, MetadataHandle, PartitionsHandle, Sequencer};
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{
    Command, Operation, PrepareHeader, PrepareOkHeader, WireEncode, WireIdentifier, WireName,
};
use iggy_common::{
    Durability, GeoMode, GeoTopicDurations, IggyByteSize, IggyDuration, IggyError, IggyExpiry,
    TopicCreateOptions, TopicReadCache, TopicType, TopicUpdateOptions,
};
use iggy_object_store::{StoreCall, TopicGeoMode, TopicObject};
use metadata::impls::metadata::StreamsFrontend;
use server_common::sharding::IggyNamespace;

use super::{
    ANSWER_STEPS, CLIENT_ID, FOLLOW_STEPS, ORIGIN, PEER, REPLICAS, SEND_STEPS, STREAM, TOPIC,
    await_shadow_serving, create_geo_topic, geo_world, holds_once_in_order, payload, send,
};
use crate::bucket::{BucketFaults, ClusterId};
use crate::client::SimClient;
use crate::geo_world::{GeoWorld, GeoWorldOptions};
use crate::packet::{Packet, ProcessId};

fn metadata_primary(world: &GeoWorld, cluster: usize) -> Option<u8> {
    let sim = world.sim(cluster);
    (0..sim.replica_count).find(|&replica| {
        !sim.is_crashed(replica)
            && sim.replicas[usize::from(replica)].shards[0]
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(|consensus| consensus.is_primary() && consensus.is_normal())
    })
}

fn set_link_pair(world: &mut GeoWorld, cluster: usize, a: u8, b: u8, enabled: bool) {
    world.sim_mut(cluster).network.set_link_filter(
        ProcessId::Replica(a),
        ProcessId::Replica(b),
        enabled,
    );
    world.sim_mut(cluster).network.set_link_filter(
        ProcessId::Replica(b),
        ProcessId::Replica(a),
        enabled,
    );
}

fn elect_backup_metadata_primary(world: &mut GeoWorld, cluster: usize, backups: &[u8]) -> u8 {
    for _ in 0..6_000 {
        world.step();
        if let Some(leader) = backups.iter().copied().find(|&replica| {
            world.sim(cluster).replicas[usize::from(replica)].shards[0]
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(|consensus| {
                    consensus.is_primary() && consensus.is_normal() && consensus.view() >= 1
                })
        }) {
            return leader;
        }
    }
    panic!("backups elect a new metadata primary on cluster {cluster}");
}

fn create_custom_geo_topic(
    world: &mut GeoWorld,
    cluster: usize,
    client: &SimClient,
    stream: &str,
    topic: &str,
    partitions: u32,
    options: &TopicCreateOptions,
) -> Vec<IggyNamespace> {
    let stream_missing = world.sim(cluster).replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .resolve_stream_id(&WireIdentifier::named(stream).expect("valid stream"))
                .is_none()
        });
    if stream_missing {
        world.complete(cluster, client, &client.create_stream(stream));
    }
    let ready = (0..3_000).any(|_| {
        world.step();
        world.sim(cluster).replicas[0].shards[0]
            .plane
            .metadata()
            .tiered_storage_cluster_ready()
    });
    assert!(ready, "cluster {cluster} becomes tiered-storage ready");
    let wire = CreateTopicRequest {
        stream_id: WireIdentifier::named(stream).expect("valid stream"),
        partitions_count: partitions,
        name: WireName::new(topic).expect("valid topic"),
        options: options.to_wire().expect("valid topic create options"),
    };
    let request = client.build_request(Operation::CreateTopic, &wire.to_bytes());
    world.complete(cluster, client, &request);
    world.sim(cluster).discover_partition_contexts(client);
    (0..partitions)
        .map(|partition| {
            world
                .namespace_of(cluster, stream, topic, partition)
                .expect("custom geo topic committed")
        })
        .collect()
}

fn topic_objects_in_bucket(world: &GeoWorld, cluster: usize) -> Vec<TopicObject> {
    let bucket = world.bucket(cluster);
    let layout = world.sim(cluster).geo().expect("geo wired").layout();
    bucket
        .keys()
        .iter()
        .filter(|key| layout.parse_topic_key(key).is_some())
        .filter_map(|key| bucket.object(key))
        .filter_map(|bytes| TopicObject::decode(&bytes).ok())
        .collect()
}

fn shadow_is_attached(world: &GeoWorld, peer: usize, namespace: IggyNamespace) -> bool {
    let sim = world.sim(peer);
    let Some(replica) = (0..sim.replica_count).find(|&replica| !sim.is_crashed(replica)) else {
        return false;
    };
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| topic.shadow)
                .is_some_and(|shadow| !shadow.is_detached())
        })
}

fn is_segment_object_key(key: &str) -> bool {
    Path::new(key)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("log") || ext.eq_ignore_ascii_case("index"))
}

fn drop_non_create_metadata_prepares(packet: &Packet) -> bool {
    if packet.message.header().command == Command::Prepare
        && let Ok(prepare) = packet.message.try_as_typed::<PrepareHeader>()
    {
        let header = prepare.header();
        return header.group == METADATA_GROUP
            && header.operation != Operation::CreateTopicWithAssignments;
    }
    false
}

fn drop_metadata_prepare_ok(packet: &Packet) -> bool {
    if packet.message.header().command == Command::PrepareOk
        && let Ok(ok) = packet.message.try_as_typed::<PrepareOkHeader>()
    {
        return ok.header().group == METADATA_GROUP;
    }
    false
}

fn submit_and_await_ok(
    world: &mut GeoWorld,
    cluster: usize,
    target: u8,
    client: &SimClient,
    request: &server_common::Message<iggy_binary_protocol::RoutedRequestHeader>,
) {
    let request_id = request.header().request;
    for _ in 0..10 {
        world.sim_mut(cluster).submit_request(
            client.client_id(),
            target,
            request.clone().into_generic(),
        );
        for _ in 0..ANSWER_STEPS {
            if world.step()[cluster].iter().any(|reply| {
                reply.header().request == request_id
                    && metadata::stm::result::result_code(reply.body()) == Some(0)
            }) {
                return;
            }
        }
    }
    panic!("metadata request {request_id} did not commit on replica {target}");
}

/// A new metadata primary whose view-start suffix is not yet applied must not
/// sweep and tombstone a live geo topic, nor detach the peer's shadow.
#[test]
fn given_a_new_metadata_primary_without_applied_view_start_when_sweeping_should_not_tombstone_or_detach_live_shadow()
 {
    const PAYMENTS: &str = "payments";
    let mut options = GeoWorldOptions::new(0x6745_5001, 2, REPLICAS, &[CLIENT_ID]);
    options.tombstone_grace = Duration::from_hours(1);
    let mut world = GeoWorld::new(&options);
    let client = SimClient::new(CLIENT_ID);
    for cluster in 0..world.cluster_count() {
        world.shell_login(cluster, &client);
    }

    let orders = create_geo_topic(&mut world, &client);
    send(&mut world, ORIGIN, &client, orders, &payload(0));
    assert!(
        await_shadow_serving(&mut world, &[payload(0)], FOLLOW_STEPS).is_some(),
        "peer adopts and serves the control topic"
    );

    let p0 = metadata_primary(&world, ORIGIN).expect("origin has metadata primary");
    let backups: Vec<u8> = (0..REPLICAS).filter(|&replica| replica != p0).collect();
    for &backup in &backups {
        let filter = world
            .sim_mut(ORIGIN)
            .network
            .link_filter_mut(ProcessId::Replica(p0), ProcessId::Replica(backup));
        let _: bool = filter.remove(Command::Commit);
        *world
            .sim_mut(ORIGIN)
            .network
            .link_drop_packet_fn(ProcessId::Replica(p0), ProcessId::Replica(backup)) =
            Some(drop_non_create_metadata_prepares);
    }

    let create_payments = client.create_geo_topic(STREAM, PAYMENTS, 1);
    submit_and_await_ok(&mut world, ORIGIN, p0, &client, &create_payments);

    for &backup in &backups {
        set_link_pair(&mut world, ORIGIN, p0, backup, false);
    }
    set_link_pair(&mut world, ORIGIN, backups[0], backups[1], false);

    let adopted = (0..FOLLOW_STEPS).any(|_| {
        world.step();
        world.shadow_of(PEER, ORIGIN, STREAM, PAYMENTS, 0).is_some()
    });
    assert!(adopted, "peer adopts payments before P0 steps down");
    let payments_shadow = world
        .shadow_of(PEER, ORIGIN, STREAM, PAYMENTS, 0)
        .expect("payments shadow exists");

    set_link_pair(&mut world, ORIGIN, backups[0], backups[1], true);
    let new_primary = elect_backup_metadata_primary(&mut world, ORIGIN, &backups);
    let other_backup = backups
        .into_iter()
        .find(|&replica| replica != new_primary)
        .expect("other backup");
    world.sim_mut(ORIGIN).replica_crash(other_backup);

    for _ in 0..4_500 {
        world.step();
        for object in topic_objects_in_bucket(&world, ORIGIN) {
            if object.topic_name == PAYMENTS {
                assert!(
                    object.is_live(),
                    "origin bucket must never tombstone live topic payments"
                );
            }
        }
    }
    assert!(
        shadow_is_attached(&world, PEER, payments_shadow),
        "payments shadow must remain attached"
    );

    world.heal();
    world.sim(ORIGIN).discover_partition_contexts(&client);
    let payments_origin = world
        .namespace_of(ORIGIN, STREAM, PAYMENTS, 0)
        .expect("payments on origin");
    let second_orders = payload(1);
    let first_payments = payload(2);
    send(&mut world, ORIGIN, &client, orders, &second_orders);
    send(
        &mut world,
        ORIGIN,
        &client,
        payments_origin,
        &first_payments,
    );

    assert!(
        await_shadow_serving(&mut world, &[payload(0), second_orders], FOLLOW_STEPS).is_some(),
        "peer serves new sends of orders"
    );
    let served_payments = (0..FOLLOW_STEPS / 100).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        world.primary(PEER, payments_shadow).is_some_and(|replica| {
            world
                .poll(PEER, replica, payments_shadow, 0, SEND_STEPS)
                .is_ok_and(|bytes| {
                    holds_once_in_order(&bytes, std::slice::from_ref(&first_payments))
                })
        })
    });
    assert!(served_payments, "peer serves new sends of payments");
}

/// A backward wall-clock step on the peer must not stall peer manifest
/// listings or delay serving newly published batches.
#[test]
fn given_a_backward_wall_clock_step_on_peer_when_origin_publishes_should_follow_within_a_minute() {
    for (seed, skew_micros) in [(0x6745_5002, 0_i64), (0x6745_5003, -120_000_000_i64)] {
        let (mut world, client) = geo_world(seed, 2, BucketFaults::default());
        let namespace = create_geo_topic(&mut world, &client);
        let first = payload(0);
        let second = payload(1);
        send(&mut world, ORIGIN, &client, namespace, &first);
        let shadow = await_shadow_serving(&mut world, std::slice::from_ref(&first), FOLLOW_STEPS)
            .expect("peer serves first batch");

        if skew_micros != 0 {
            world.sim(PEER).set_clock_skew_micros(skew_micros);
        }
        send(&mut world, ORIGIN, &client, namespace, &second);

        let deadline = world.sim(PEER).realtime_micros() + 60_000_000;
        let served = (0..60).any(|_| {
            for _ in 0..100 {
                world.step();
            }
            world.primary(PEER, shadow).is_some_and(|replica| {
                world
                    .poll(PEER, replica, shadow, 0, SEND_STEPS)
                    .is_ok_and(|bytes| {
                        holds_once_in_order(&bytes, &[first.clone(), second.clone()])
                    })
            })
        });
        assert!(
            served && world.sim(PEER).realtime_micros() <= deadline,
            "skew {skew_micros}: peer must follow and serve second batch within 60 s"
        );
    }
}

/// A detached shadow whose origin topic has a shorter per-topic
/// `tombstone_grace` than the peer must be removed after absence confirmation
/// rather than lingering for the peer's full grace and returning
/// `TieredReadFailed` on uncached partitions.
#[test]
fn given_a_geo_topic_with_shorter_grace_than_peer_when_deleted_should_retire_detached_shadow_after_absence_confirm()
 {
    const SHORT_TOPIC: &str = "short-grace";
    let mut options = GeoWorldOptions::new(0x6745_5004, 2, REPLICAS, &[CLIENT_ID]);
    options.tombstone_grace = Duration::from_hours(1);
    let mut world = GeoWorld::new(&options);
    let client = SimClient::new(CLIENT_ID);
    for cluster in 0..world.cluster_count() {
        world.shell_login(cluster, &client);
    }

    let topic_options = TopicCreateOptions {
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        topic_type: Some(TopicType::Geo),
        geo_durations: GeoTopicDurations {
            tombstone_grace: Some(IggyDuration::new(Duration::from_secs(90))),
            ..GeoTopicDurations::default()
        },
        ..TopicCreateOptions::default()
    };
    let partitions = create_custom_geo_topic(
        &mut world,
        ORIGIN,
        &client,
        STREAM,
        SHORT_TOPIC,
        2,
        &topic_options,
    );
    let p0_payload = payload(10);
    let p1_payload = payload(11);
    send(&mut world, ORIGIN, &client, partitions[0], &p0_payload);
    send(&mut world, ORIGIN, &client, partitions[1], &p1_payload);

    let ready = (0..FOLLOW_STEPS / 100).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        let object_has_grace = topic_objects_in_bucket(&world, ORIGIN)
            .into_iter()
            .any(|object| object.topic_name == SHORT_TOPIC && object.tombstone_grace == 90_000_000);
        let Some(s0) = world.shadow_of(PEER, ORIGIN, STREAM, SHORT_TOPIC, 0) else {
            return false;
        };
        let Some(s1) = world.shadow_of(PEER, ORIGIN, STREAM, SHORT_TOPIC, 1) else {
            return false;
        };
        let p0_served = world.primary(PEER, s0).is_some_and(|replica| {
            world
                .poll(PEER, replica, s0, 0, SEND_STEPS)
                .is_ok_and(|bytes| holds_once_in_order(&bytes, std::slice::from_ref(&p0_payload)))
        });
        let p1_manifest_committed = world.primary(PEER, s1).is_some_and(|replica| {
            world.sim(PEER).replicas[usize::from(replica)]
                .partition_shard(s1)
                .plane
                .partitions()
                .peek_by_ns(&s1)
                .and_then(|partition| partition.committed_peer_manifest())
                .is_some_and(|manifest| !manifest.segments.is_empty())
        });
        object_has_grace && p0_served && p1_manifest_committed
    });
    assert!(
        ready,
        "origin published grace and peer follows both partitions"
    );

    world.complete(ORIGIN, &client, &client.delete_topic(STREAM, SHORT_TOPIC));
    let deleted_at = world.sim(PEER).realtime_micros();

    let removed = (0..500).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        world
            .shadow_of(PEER, ORIGIN, STREAM, SHORT_TOPIC, 1)
            .is_none()
    });
    assert!(
        removed,
        "detached shadow must be removed after origin purges objects and absence confirms"
    );
    let elapsed = world.sim(PEER).realtime_micros().saturating_sub(deleted_at);
    assert!(
        elapsed < u64::try_from(Duration::from_mins(20).as_micros()).unwrap(),
        "detached shadow retired in {elapsed} us, well before peer 1 h grace"
    );
}

/// When a shadow lags past the origin's long-term delete delay and polls a
/// deleted segment right after the bucket link heals, the peer must return
/// `TransientNotAccepted` (never `TieredReadFailed`) and refresh its manifest
/// immediately without waiting out backoff.
#[test]
fn given_a_shadow_lagging_past_origin_delete_delay_when_polled_should_not_return_tiered_read_failed()
 {
    const EXPIRING: &str = "expiring";
    let (mut world, client) = geo_world(0x6745_5005, 2, BucketFaults::default());
    let topic_options = TopicCreateOptions {
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        topic_type: Some(TopicType::Geo),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new(
            Duration::from_mins(1),
        ))),
        ..TopicCreateOptions::default()
    };
    let namespace = create_custom_geo_topic(
        &mut world,
        ORIGIN,
        &client,
        STREAM,
        EXPIRING,
        1,
        &topic_options,
    )[0];

    let first = payload(0);
    send(&mut world, ORIGIN, &client, namespace, &first);
    let shadow = (0..FOLLOW_STEPS / 100)
        .find_map(|_| {
            for _ in 0..100 {
                world.step();
            }
            let shadow = world.shadow_of(PEER, ORIGIN, STREAM, EXPIRING, 0)?;
            let replica = world.primary(PEER, shadow)?;
            let committed = world.sim(PEER).replicas[usize::from(replica)]
                .partition_shard(shadow)
                .plane
                .partitions()
                .peek_by_ns(&shadow)
                .and_then(|partition| partition.committed_peer_manifest())
                .is_some_and(|manifest| !manifest.segments.is_empty());
            committed.then_some(shadow)
        })
        .expect("shadow commits manifest with initial segment");

    let initial_segment_keys: Vec<String> = world
        .bucket(ORIGIN)
        .keys()
        .into_iter()
        .filter(|key| is_segment_object_key(key))
        .collect();
    assert_ne!(initial_segment_keys, Vec::<String>::new());

    world.bucket(ORIGIN).set_cut(ClusterId(1), true);
    let fresh_payload = payload(1);
    send(&mut world, ORIGIN, &client, namespace, &fresh_payload);
    // Rewrite the second send into its own long-term segment, then advance the
    // origin's wall clock past message_expiry (1 min) to trim and republish
    // the manifest, and past LONG_TERM_DELETE_DELAY (1 h) to delete the old
    // segment objects without triggering consensus view changes or spinning
    // 400k idle steps.
    let skews_micros = [
        0_i64,
        120_000_000,
        120_000_000,
        3_800_000_000,
        3_800_000_000,
        3_800_000_000,
    ];
    let mut deleted = false;
    for skew in skews_micros {
        world
            .sim(ORIGIN)
            .executor
            .timer()
            .set_realtime_skew_micros(skew);
        world.run_segment_cleaner(ORIGIN);
        for _ in 0..300 {
            world.step();
        }
        let current_keys = world.bucket(ORIGIN).keys();
        if initial_segment_keys
            .iter()
            .all(|key| !current_keys.contains(key))
        {
            deleted = true;
            break;
        }
    }
    assert!(deleted, "origin deleted expired segment objects");

    assert_refresh_before_backoff(&mut world, namespace, shadow);
    let recovered = (0..10).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        let Some(replica) = world.primary(PEER, shadow) else {
            return false;
        };
        match world.poll(PEER, replica, shadow, 0, SEND_STEPS) {
            Ok(bytes) => holds_once_in_order(&bytes, std::slice::from_ref(&fresh_payload)),
            Err(IggyError::TransientNotAccepted) => false,
            Err(other) => panic!("unexpected poll error during catch-up: {other:?}"),
        }
    });
    assert!(
        recovered,
        "lagging shadow refreshes and serves from trim point"
    );
}

fn assert_refresh_before_backoff(
    world: &mut GeoWorld,
    namespace: IggyNamespace,
    shadow: IggyNamespace,
) {
    let prefix = world
        .sim(ORIGIN)
        .geo()
        .unwrap()
        .layout()
        .stream_manifests_prefix(namespace.stream_id() as u64);
    let listings = |geo: &GeoWorld| {
        geo.bucket(ORIGIN).accesses().iter().filter(|access| {
            access.cluster == ClusterId(1) && matches!(&access.call, StoreCall::List { prefix: listed } if listed == &prefix)
        }).count()
    };
    let before = listings(world);
    for _ in 0..70 {
        for _ in 0..100 {
            world.step();
        }
        if listings(world) > before {
            break;
        }
    }
    let failed = listings(world);
    assert!(
        failed > before,
        "the peer attempted a listing during the outage"
    );
    for _ in 0..100 {
        world.step();
    }
    world.bucket(ORIGIN).set_cut(ClusterId(1), false);
    let replica = world
        .primary(PEER, shadow)
        .expect("shadow partition has a primary");
    let deadline = world.sim(PEER).realtime_micros() + 5_000_000;
    assert_eq!(
        world.poll(PEER, replica, shadow, 0, SEND_STEPS),
        Err(IggyError::TransientNotAccepted)
    );
    for _ in 0..400 {
        world.step();
    }
    assert!(
        world.sim(PEER).realtime_micros() < deadline && listings(world) > failed,
        "the first miss must trigger a new manifest listing before backoff expires"
    );
}

/// A paused metadata primary whose lease outlives a mode and read-cache update
/// must not revert the topic object on resume.
#[test]
fn given_a_paused_metadata_primary_when_resumed_after_mode_and_cache_update_should_not_revert_topic_object()
 {
    const MIB: u64 = 1024 * 1024;
    let (mut world, client) = geo_world(0x6745_5006, 1, BucketFaults::default());
    let _namespace = create_geo_topic(&mut world, &client);

    let published = (0..FOLLOW_STEPS / 100).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        topic_objects_in_bucket(&world, ORIGIN)
            .into_iter()
            .any(|object| object.topic_name == TOPIC && object.geo_mode == TopicGeoMode::Geo)
    });
    assert!(published, "initial geo topic object stored");

    let old_primary = metadata_primary(&world, ORIGIN).expect("metadata primary exists");
    let backups: Vec<u8> = (0..REPLICAS)
        .filter(|&replica| replica != old_primary)
        .collect();
    for &backup in &backups {
        set_link_pair(&mut world, ORIGIN, old_primary, backup, false);
    }
    world
        .sim_mut(ORIGIN)
        .executor
        .set_replica_paused(old_primary, true);

    let new_primary = elect_backup_metadata_primary(&mut world, ORIGIN, &backups);
    world.shell_login_via(ORIGIN, &client, new_primary);

    let update = TopicUpdateOptions {
        geo_mode: Some(GeoMode::GeoTiered),
        read_cache: TopicReadCache {
            size: Some(IggyByteSize::from(16 * MIB)),
            read_ahead: None,
        },
        ..TopicUpdateOptions::default()
    };
    let request = client.update_topic(STREAM, TOPIC, &update);
    submit_and_await_ok(&mut world, ORIGIN, new_primary, &client, &request);

    let switched = (0..FOLLOW_STEPS / 100).any(|_| {
        for _ in 0..100 {
            world.step();
        }
        topic_objects_in_bucket(&world, ORIGIN)
            .into_iter()
            .any(|object| {
                object.topic_name == TOPIC
                    && object.geo_mode == TopicGeoMode::GeoTiered
                    && object.read_cache_size == Some(16 * MIB)
            })
    });
    assert!(switched, "bucket holds updated geo_tiered topic object");

    world
        .sim_mut(ORIGIN)
        .executor
        .set_replica_paused(old_primary, false);
    for _ in 0..7_000 {
        world.step();
        for object in topic_objects_in_bucket(&world, ORIGIN) {
            if object.topic_name == TOPIC {
                assert_eq!(
                    object.geo_mode,
                    TopicGeoMode::GeoTiered,
                    "stale primary sweep must never revert geo_mode"
                );
                assert_eq!(
                    object.read_cache_size,
                    Some(16 * MIB),
                    "stale primary sweep must never revert read_cache_size"
                );
            }
        }
    }
}

/// An `AdoptTopic` planned and prepared behind an in-flight `RetireGeoOrigin`
/// must not create a shadow topic once both commit.
#[test]
fn given_a_retired_origin_with_in_flight_adoption_when_both_commit_should_not_create_shadow_topic()
{
    const SECOND: &str = "payments";
    let (mut world, client) = geo_world(0x6745_5007, 2, BucketFaults::default());
    let first = create_geo_topic(&mut world, &client);
    send(&mut world, ORIGIN, &client, first, &payload(0));
    assert!(
        await_shadow_serving(&mut world, &[payload(0)], FOLLOW_STEPS).is_some(),
        "peer adopts initial topic"
    );

    let peer_primary = metadata_primary(&world, PEER).expect("peer has metadata primary");
    let peer_backups: Vec<u8> = (0..REPLICAS)
        .filter(|&replica| replica != peer_primary)
        .collect();
    for &backup in &peer_backups {
        *world
            .sim_mut(PEER)
            .network
            .link_drop_packet_fn(ProcessId::Replica(backup), ProcessId::Replica(peer_primary)) =
            Some(drop_metadata_prepare_ok);
    }

    let retire = client.retire_geo_origin("dc-a");
    world
        .sim_mut(PEER)
        .submit_request(client.client_id(), peer_primary, retire.into_generic());
    let retirement_prepared = (0..1_000).any(|_| {
        world.step();
        let consensus = world.sim(PEER).replicas[usize::from(peer_primary)].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()
            .expect("metadata consensus");
        consensus.sequencer().current_sequence() > consensus.commit_max()
    });
    assert!(
        retirement_prepared,
        "peer metadata primary holds RetireGeoOrigin uncommitted in its pipeline"
    );
    let retire_op = world.sim(PEER).replicas[usize::from(peer_primary)].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("metadata consensus")
        .sequencer()
        .current_sequence();

    let _second = create_custom_geo_topic(
        &mut world,
        ORIGIN,
        &client,
        STREAM,
        SECOND,
        1,
        &TopicCreateOptions {
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            topic_type: Some(TopicType::Geo),
            ..TopicCreateOptions::default()
        },
    );

    let prepared_after_retire = (0..4_000).any(|_| {
        world.step();
        let consensus = world.sim(PEER).replicas[usize::from(peer_primary)].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()
            .expect("metadata consensus");
        consensus.sequencer().current_sequence() > retire_op
    });
    assert!(
        prepared_after_retire,
        "shadow pass prepared AdoptTopic behind in-flight RetireGeoOrigin"
    );

    for &backup in &peer_backups {
        *world
            .sim_mut(PEER)
            .network
            .link_drop_packet_fn(ProcessId::Replica(backup), ProcessId::Replica(peer_primary)) =
            None;
    }

    let retired = (0..3_000).any(|_| {
        world.step();
        world.sim(PEER).replicas[usize::from(peer_primary)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .retired_origins()
            .contains_key("dc-a")
    });
    assert!(retired, "RetireGeoOrigin commits on peer");

    for _ in 0..1_000 {
        world.step();
    }
    assert_eq!(
        world.shadow_of(PEER, ORIGIN, STREAM, SECOND, 0),
        None,
        "shadow topic prepared behind RetireGeoOrigin must not be created"
    );
}
