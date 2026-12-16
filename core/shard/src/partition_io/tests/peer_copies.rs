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
use crate::peer_copies::{ExecutorPeerCopyStore, PeerCopyTarget};
use crate::peers::{PeerIdentity, PeerStatus, PeerStore, PeerStores, SharedPeerStatus};
use crate::tier_service::test_store::TestStore;
use crate::tier_service::{TierService, TierServiceConfig};
use bytes::Bytes;
use iggy_object_store::{
    KeyLayout, LongTermKey, ManifestSegment, ManifestWriter, MemoryStore, ObjectPrefix,
    ObjectStore, PartitionManifest, PutBody, PutOptions, ReadOnlyStore, RecordingStore,
    SEGMENT_HASH_LEN, SegmentKey, SegmentObject, StoreIdentity, TierJobClass,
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
    copier_of(own, manifest(2)).await
}

/// [`copier`] of a peer that lists what `published` does.
async fn copier_of<S: ObjectStore + 'static>(own: S, published: PartitionManifest) -> IoTestShard {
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

/// The copy holds both sources of the only segment that the peer lists, and
/// the peer is not read when the pass starts.
#[compio::test]
async fn given_a_merged_segment_that_is_not_copied_when_the_origin_retires_should_drop_its_sources_and_keep_them_in_an_outage()
 {
    for retired in [true, false] {
        let own = MemoryStore::new();
        let sources = PartitionManifest {
            segments_keyed_by_both_offsets: true,
            ..manifest(2)
        };
        for segment in &sources.segments {
            for object in SegmentObject::ALL {
                let key = copy_root().long_term_key(&LongTermKey {
                    prefix: PEER_PREFIX,
                    start_offset: segment.start_offset,
                    end_offset: segment.end_offset,
                    object,
                });
                put(&own, &key, log_bytes(segment.start_offset)).await;
            }
        }
        put(
            &own,
            &copy_root().manifest_version_key(&PEER_PREFIX, 1),
            sources.encode(),
        )
        .await;
        let merged = ManifestSegment {
            end_offset: 19,
            ..sources.segments[0]
        };
        let owner = copier_of(
            own,
            PartitionManifest {
                segments: vec![merged],
                ..sources
            },
        )
        .await;

        pumped(&owner, async {
            let targets = follow_the_peer(&owner).await;
            let peers = owner.peer_stores();
            peers.get(ORIGIN).unwrap().shared_status().set(PeerStatus {
                retired,
                ..PeerStatus::default()
            });
            owner.send_peer_copy_pass(0, IggyTimestamp::now(), targets);
            until(&owner, |owner| {
                let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
                partition
                    .peer_copy()
                    .is_some_and(|copy| !retired || !copy.holds(0, 9))
            })
            .await;
            for _ in 0..10 {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;

        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        let copy = partition.peer_copy().unwrap();
        for (start, end) in [(0, 9), (10, 19)] {
            assert_eq!(copy.holds(start, end), !retired, "retired: {retired}");
        }
    }
}
