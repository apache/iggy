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

//! The copy that a shard keeps of its peer's segments, read by the primary
//! of the shadow partition while a copy pass runs.

use super::segment_uploads::{namespace, pumped, until};
use super::*;
use crate::ListedPeerManifest;
use crate::peer_copies::{
    ComposeFallback, CopyFallback, ExecutorPeerCopyStore, FinishedPeerCopy, PeerCopyTarget,
    REMOVAL_MARKER_BODY,
};
use crate::peers::{PeerIdentity, PeerStatus, PeerStore, PeerStores, SharedPeerStatus};
use crate::tier_service::test_store::TestStore;
use crate::tier_service::{TierService, TierServiceConfig};
use bytes::Bytes;
use iggy_object_store::{
    KeyLayout, ManifestSegment, ManifestWriter, MemoryStore, ObjectPrefix, ObjectStore,
    PartitionManifest, PutBody, PutOptions, ReadOnlyStore, RecordingStore, SEGMENT_HASH_LEN,
    SegmentKey, SegmentObject, StoreIdentity, TierJobClass, TierScope,
};

const ORIGIN: &str = "dc-a";
const PEER_CLUSTER: u128 = 0x0a0a;

/// The peer's partition incarnation that the shadow partition follows.
const PEER_PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 7,
    topic_id: 3,
    partition_id: 0,
    created_revision: 41,
};

fn peer_root() -> KeyLayout {
    KeyLayout::new(ORIGIN).unwrap()
}

fn own_root() -> KeyLayout {
    KeyLayout::new("dc-b").unwrap()
}

fn copy_root() -> KeyLayout {
    own_root().peer_copy_root(ORIGIN).unwrap()
}

fn object_key(layout: &KeyLayout, start_offset: u64, object: SegmentObject) -> String {
    layout.segment_key(&SegmentKey {
        prefix: PEER_PREFIX,
        start_offset,
        object,
    })
}

fn log_bytes(start_offset: u64) -> Bytes {
    Bytes::from(format!("log {start_offset} ").repeat(64))
}

/// The manifest of segments of ten offsets each.
fn manifest(segments: u64) -> PartitionManifest {
    let segments: Vec<ManifestSegment> = (0..segments)
        .map(|index| {
            let log = log_bytes(index * 10);
            ManifestSegment {
                start_offset: index * 10,
                end_offset: index * 10 + 9,
                start_timestamp: 1,
                end_timestamp: 2,
                max_timestamp: 2,
                size: log.len() as u64,
                crc32c: crc32c::crc32c(&log),
                hash: [0; SEGMENT_HASH_LEN],
            }
        })
        .collect();
    PartitionManifest {
        prefix: PEER_PREFIX,
        published_at: 1,
        writer: ManifestWriter::default(),
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point: None,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments,
    }
}

async fn put(store: &MemoryStore, key: &str, bytes: impl Into<Bytes>) {
    store
        .put(
            key,
            PutBody::from_bytes(bytes.into()),
            &PutOptions::default(),
        )
        .await
        .unwrap();
}

async fn put_segments(store: &MemoryStore, layout: &KeyLayout, listed: &PartitionManifest) {
    for segment in &listed.segments {
        let start = segment.start_offset;
        let index = vec![7_u8; 32];
        put(
            store,
            &object_key(layout, start, SegmentObject::Index),
            index,
        )
        .await;
        put(
            store,
            &object_key(layout, start, SegmentObject::Log),
            log_bytes(start),
        )
        .await;
    }
}

/// A shard whose partition [`namespace`] follows the peer and keeps a copy
/// in `own`. The peer lists two segments, and the read of the `.log` of the
/// second never answers.
async fn copier<S: ObjectStore + 'static>(own: S) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    {
        let partition = owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap();
        partition.register_builtin_state_machines().unwrap();
        partition.follow_peer_log(ORIGIN, PEER_PREFIX).unwrap();
    }
    let store = TestStore::default();
    StoreIdentity {
        cluster_uid: PEER_CLUSTER,
    }
    .claim(&store.inner, &peer_root())
    .await
    .unwrap();
    let published = manifest(2);
    put_segments(&store.inner, &peer_root(), &published).await;
    put(
        &store.inner,
        &peer_root().manifest_key(&PEER_PREFIX),
        published.encode(),
    )
    .await;
    *store.hung_key.borrow_mut() = Some(object_key(&peer_root(), 10, SegmentObject::Log));
    let status = SharedPeerStatus::default();
    status.set(PeerStatus {
        identity: PeerIdentity::Verified {
            cluster_uid: PEER_CLUSTER,
        },
        ..PeerStatus::default()
    });
    let config = TierServiceConfig::default();
    owner.set_peer_stores(PeerStores::new(vec![
        PeerStore::new(
            ORIGIN.to_owned(),
            peer_root(),
            ReadOnlyStore::new(store),
            Rc::clone(&bus),
            &config,
            status,
        )
        .with_keep_copy(true),
    ]));
    owner.set_peer_copy_store(Rc::new(ExecutorPeerCopyStore::new(
        TierService::new(own, bus, &config),
        own_root(),
    )));
    owner.set_peer_copy_writes(true);
    owner
}

/// Commit the peer's manifest while the pump runs, and return what shard 0
/// hands out then for the copy of the partition.
async fn follow_the_peer(owner: &IoTestShard) -> Vec<PeerCopyTarget> {
    let created_revision = owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    owner.send_peer_manifests_listed(
        0,
        ORIGIN.to_owned(),
        IggyTimestamp::now(),
        vec![ListedPeerManifest {
            namespace: namespace(),
            created_revision,
            key: peer_root().manifest_key(&PEER_PREFIX),
            etag: "e1".to_owned(),
        }],
    );
    until(owner, |owner| {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition.committed_peer_manifest().is_some()
    })
    .await;
    vec![PeerCopyTarget {
        namespace: namespace(),
        created_revision,
        origin: ORIGIN.to_owned(),
    }]
}

/// Whether polls read the first segment and not the second from the copy,
/// while the copy of the second waits for the peer.
async fn serves_the_first_segment_while_the_second_copies(owner: &IoTestShard) {
    pumped(owner, async {
        let targets = follow_the_peer(owner).await;
        owner.send_peer_copy_pass(0, IggyTimestamp::now(), targets);
        until(owner, |owner| {
            let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
            partition.peer_copy().is_some_and(|copy| copy.holds(0, 9))
        })
        .await;
    })
    .await;
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    assert!(!partition.peer_copy().unwrap().holds(10, 19));
}

#[compio::test]
async fn given_two_segments_when_the_copy_of_one_hangs_should_serve_the_other_from_the_copy() {
    let owner = copier(MemoryStore::new()).await;

    serves_the_first_segment_while_the_second_copies(&owner).await;
}

#[compio::test]
async fn given_a_copy_that_an_earlier_primary_stored_when_a_new_segment_hangs_should_serve_the_copy()
 {
    let own = MemoryStore::new();
    let held = manifest(1);
    put_segments(&own, &copy_root(), &held).await;
    put(
        &own,
        &copy_root().manifest_version_key(&PEER_PREFIX, 4),
        held.encode(),
    )
    .await;
    let owner = copier(own).await;

    serves_the_first_segment_while_the_second_copies(&owner).await;
}

/// The copy of the second segment holds a read slot of the peer, whose read
/// never answers.
#[compio::test]
async fn given_a_pass_in_flight_when_its_partition_leads_no_more_or_is_no_target_should_cancel_it()
{
    for leads in [false, true] {
        let owner = copier(MemoryStore::new()).await;
        serves_the_first_segment_while_the_second_copies(&owner).await;
        let peers = owner.peer_stores();
        let reads = peers.get(ORIGIN).unwrap().service().unwrap();
        assert_eq!(reads.load(TierJobClass::PeerCopy).running, 1);
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        let targets = if leads {
            Vec::new()
        } else {
            partition.consensus().begin_state_transfer_await();
            assert!(!partition.state_machines_current());
            vec![PeerCopyTarget {
                namespace: namespace(),
                created_revision: partition.created_revision(),
                origin: ORIGIN.to_owned(),
            }]
        };

        owner.on_peer_copy_pass(IggyTimestamp::now(), targets);

        until(&owner, |_| reads.load(TierJobClass::PeerCopy).running == 0).await;
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        assert!(partition.peer_copy().is_none(), "leads: {leads}");
    }
}

#[compio::test]
async fn given_a_node_that_stops_when_a_copy_is_due_should_start_no_pass() {
    for stops in [true, false] {
        let own = RecordingStore::new(MemoryStore::new());
        let calls = own.calls();
        let owner = copier(own).await;
        let targets = pumped(&owner, follow_the_peer(&owner)).await;
        assert!(
            owner.shutting_down.replace(stops),
            "the pump ended, as at a stop"
        );

        owner.on_peer_copy_pass(IggyTimestamp::now(), targets);
        for _ in 0..10 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }

        assert_eq!(calls.all().is_empty(), stops);
    }
}

/// The end of the next pass, taken from the inbox of a shard whose pump
/// does not run.
async fn next_end(owner: &IoTestShard) -> FinishedPeerCopy {
    let end = async {
        loop {
            match owner.inbox.try_recv() {
                Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerCopyFinished(end))) => return *end,
                Ok(_) => {}
                Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
            }
        }
    };
    compio::time::timeout(Duration::from_secs(10), end)
        .await
        .expect("the pass ends")
}

#[compio::test]
async fn given_a_pass_that_found_the_removal_marker_when_the_node_loses_its_writes_before_its_end_comes_should_stop_reading_the_copy()
 {
    let owner = copier(MemoryStore::new()).await;
    serves_the_first_segment_while_the_second_copies(&owner).await;
    let reads_copy = || {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition.peer_copy().is_some()
    };
    let target = PeerCopyTarget {
        namespace: namespace(),
        created_revision: owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .created_revision(),
        origin: ORIGIN.to_owned(),
    };
    let marker = copy_root().removal_marker_key(&PEER_PREFIX);
    owner
        .peer_copy_store()
        .unwrap()
        .create(
            &marker,
            PutBody::from_bytes(REMOVAL_MARKER_BODY),
            &TierScope::new().token(),
        )
        .await
        .unwrap();
    owner.set_peer_copy_writes(false);
    assert!(!next_end(&owner).await.outcome.removing);
    owner.set_peer_copy_writes(true);
    assert!(owner.shutting_down.replace(false), "the pump ended");
    owner.on_peer_copy_pass(IggyTimestamp::now(), vec![target.clone()]);
    let end = next_end(&owner).await;
    assert!(end.outcome.removing);
    assert!(reads_copy(), "the shard did not take the end yet");

    owner.set_peer_copy_writes(false);
    owner.on_peer_copy_finished(end);

    assert!(!reads_copy());
    owner.on_peer_copy_pass(IggyTimestamp::now(), vec![target]);
    assert!(!reads_copy(), "the next hand-out brought the copy back");
}

/// The metrics of `owner` as a scrape reads them.
fn scrape(owner: &IoTestShard) -> String {
    let mut registry = Registry::default();
    owner.metrics.register(&mut registry);
    let mut scrape = String::new();
    prometheus_client::encoding::text::encode(&mut scrape, &registry).unwrap();
    scrape
}

#[compio::test]
async fn given_a_pass_that_copied_a_segment_when_the_node_loses_its_writes_should_count_the_segment()
 {
    let owner = copier(MemoryStore::new()).await;
    serves_the_first_segment_while_the_second_copies(&owner).await;

    owner.set_peer_copy_writes(false);
    owner.on_peer_copy_finished(next_end(&owner).await);

    let scrape = scrape(&owner);
    assert!(
        scrape.contains("geo_peer_copied_segments_total{origin=\"dc-a\"} 1\n"),
        "{scrape}"
    );
    assert!(
        !scrape.contains("geo_peer_copy_failures_total{"),
        "{scrape}"
    );
}

#[compio::test]
async fn given_a_pass_that_joined_segments_when_the_node_loses_its_writes_should_count_the_joins_and_the_fallbacks()
 {
    let owner = copier(MemoryStore::new()).await;
    serves_the_first_segment_while_the_second_copies(&owner).await;

    owner.set_peer_copy_writes(false);
    let mut end = next_end(&owner).await;
    end.outcome.composed_segments = 2;
    end.outcome.composed_bytes = 300;
    end.outcome.compose_fallbacks = vec![ComposeFallback::Sources];
    owner.on_peer_copy_finished(end);

    let scrape = scrape(&owner);
    for counted in [
        "geo_peer_composed_segments_total{origin=\"dc-a\"} 2\n",
        "geo_peer_composed_bytes_total{origin=\"dc-a\"} 300\n",
        "geo_peer_compose_fallbacks_total{origin=\"dc-a\",reason=\"sources\"} 1\n",
    ] {
        assert!(scrape.contains(counted), "{counted}{scrape}");
    }
}

#[compio::test]
async fn given_a_pass_that_copied_a_segment_when_its_partition_moves_away_should_count_the_segment()
{
    let owner = copier(MemoryStore::new()).await;
    serves_the_first_segment_while_the_second_copies(&owner).await;

    owner.on_peer_copy_pass(IggyTimestamp::now(), Vec::new());
    owner.on_peer_copy_finished(next_end(&owner).await);

    let scrape = scrape(&owner);
    assert!(
        scrape.contains("geo_peer_copied_segments_total{origin=\"dc-a\"} 1\n"),
        "{scrape}"
    );
}

/// The copy holds every segment, so the pass only reads its manifest and
/// ends, both before the shard takes a frame.
#[compio::test]
async fn given_a_version_and_the_end_of_its_pass_in_the_inbox_when_taking_them_should_read_the_copy_once()
 {
    for end_is_taken in [true, false] {
        let own = MemoryStore::new();
        let held = manifest(2);
        put_segments(&own, &copy_root(), &held).await;
        let version = copy_root().manifest_version_key(&PEER_PREFIX, 4);
        put(&own, &version, held.encode()).await;
        let owner = copier(own).await;
        let targets = pumped(&owner, follow_the_peer(&owner)).await;
        assert!(owner.shutting_down.replace(false), "the pump ended");
        let hand_out = || {
            ShardFrame::lifecycle(LifecycleFrame::PeerCopyPass {
                now: IggyTimestamp::now(),
                targets: Vec::new(),
            })
        };
        if !end_is_taken {
            while owner.senders[0].try_send(hand_out()).is_ok() {}
            assert!(owner.inbox.try_recv().is_ok(), "room for the version alone");
        }

        owner.on_peer_copy_pass(IggyTimestamp::now(), targets);

        let (stored, end) = if end_is_taken {
            let mut stored = None;
            let end = loop {
                match owner.inbox.try_recv() {
                    Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerCopyStored(frame))) => {
                        stored = Some(frame);
                    }
                    Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerCopyFinished(end))) => break *end,
                    Ok(_) => {}
                    Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
                }
            };
            (stored, end)
        } else {
            until(&owner, |owner| {
                !owner.peer_copies.undelivered.borrow().is_empty()
            })
            .await;
            let end = owner.peer_copies.undelivered.borrow_mut().pop().unwrap();
            let stored = std::iter::from_fn(|| owner.inbox.try_recv().ok()).find_map(|frame| {
                if let ShardFrame::Lifecycle(LifecycleFrame::PeerCopyStored(stored)) = frame {
                    Some(stored)
                } else {
                    None
                }
            });
            (stored, end)
        };
        let holds_both = || {
            let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
            partition
                .peer_copy()
                .is_some_and(|copy| copy.holds(0, 9) && copy.holds(10, 19))
        };

        owner.on_peer_copy_stored(&stored.expect("the pass told of the version"));

        assert_eq!(holds_both(), !end_is_taken);
        owner.on_peer_copy_finished(end);
        assert!(holds_both());
    }
}

/// The shard takes the frame of the version, or only the result because the
/// inbox refused that frame, after the writes stopped.
#[compio::test]
async fn given_a_version_in_the_inbox_when_the_node_loses_its_writes_should_read_the_copy_from_the_next_frame()
 {
    for takes_version in [true, false] {
        let own = MemoryStore::new();
        let held = manifest(2);
        put_segments(&own, &copy_root(), &held).await;
        let version = copy_root().manifest_version_key(&PEER_PREFIX, 4);
        put(&own, &version, held.encode()).await;
        let owner = copier(own).await;
        let targets = pumped(&owner, follow_the_peer(&owner)).await;
        assert!(owner.shutting_down.replace(false), "the pump ended");
        owner.on_peer_copy_pass(IggyTimestamp::now(), targets);
        let mut version = None;
        let end = loop {
            match owner.inbox.try_recv() {
                Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerCopyStored(stored))) => {
                    version = Some(stored);
                }
                Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerCopyFinished(end))) => break *end,
                Ok(_) => {}
                Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
            }
        };

        owner.set_peer_copy_writes(false);
        if takes_version {
            owner.on_peer_copy_stored(&version.expect("the pass told of the version"));
        } else {
            owner.on_peer_copy_finished(end);
        }

        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        let holds_both = partition
            .peer_copy()
            .is_some_and(|copy| copy.holds(0, 9) && copy.holds(10, 19));
        assert!(holds_both, "takes version: {takes_version}");
    }
}

#[compio::test]
async fn given_a_pass_that_met_refusals_for_two_reasons_when_it_ends_should_count_each() {
    let owner = copier(MemoryStore::new()).await;
    serves_the_first_segment_while_the_second_copies(&owner).await;
    owner.on_peer_copy_pass(IggyTimestamp::now(), Vec::new());
    let mut end = next_end(&owner).await;
    let refused = [(CopyFallback::Denied, 2), (CopyFallback::NoChecksum, 1)];
    end.outcome.refused = refused.into_iter().collect();

    owner.on_peer_copy_finished(end);

    let scrape = scrape(&owner);
    for (reason, refusals) in refused {
        let counted = format!("reason=\"{}\"}} {refusals}", reason.label());
        assert!(
            scrape.lines().any(|line| {
                line.starts_with("geo_peer_server_side_copy_refusals_total{")
                    && line.ends_with(&counted)
            }),
            "{scrape}"
        );
    }
}
