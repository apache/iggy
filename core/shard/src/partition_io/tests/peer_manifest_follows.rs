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

//! The primary of a shadow partition, which reads the peer manifests that a
//! listing found changed and commits them.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use super::segment_uploads::{namespace, pumped, until};
use super::*;
use crate::peer_manifest_follows::{
    MANIFESTS_PER_PASS, PeerManifestSource, PeerManifestToRead, peer_manifest_passes,
};
use crate::peers::{
    IdentityBracket, PeerIdentity, PeerStatus, PeerStore, PeerStores, SharedPeerStatus, Succession,
};
use crate::tier_service::TierServiceConfig;
use crate::{ListedPeerManifest, PeerManifestCoverage};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::{GeoMode, IggyError};
use iggy_object_store::{
    KeyLayout, ManifestSegment, ManifestWriter, MemoryStore, ObjectPrefix, ObjectRange,
    ObjectStore, ObjectStoreError, PartitionManifest, PutBody, PutOptions, ReadOnlyStore,
    RecoveredCutover, RecoveryRecord, SEGMENT_HASH_LEN, StoreIdentity,
};
use metadata::stm::shadow::{RetiredOrigin, ShadowStream, ShadowTopic};
use partitions::{MissingSegment, RemoteObjects};

const FIRST: MissingSegment = MissingSegment {
    start_offset: 0,
    keyed_end_offset: None,
};

const ORIGIN: &str = "dc-a";
/// The cluster that the node reads the peer as.
const PEER_CLUSTER: u128 = 0x0a0a;
/// A cluster that claims the peer's root in its place.
const OTHER_CLUSTER: u128 = 0x0b0b;
/// A cluster that held the peer's root between the two.
const BETWEEN_CLUSTER: u128 = 0x0c0c;

/// The peer's partition incarnation that the shadow partition follows.
const PEER_PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 7,
    topic_id: 3,
    partition_id: 0,
    created_revision: 41,
};

fn peer_layout() -> KeyLayout {
    KeyLayout::new(ORIGIN).unwrap()
}

fn manifest(segments: u64) -> PartitionManifest {
    let segments: Vec<ManifestSegment> = (0..segments)
        .map(|index| ManifestSegment {
            start_offset: index * 10,
            end_offset: index * 10 + 9,
            start_timestamp: 1,
            end_timestamp: 2,
            max_timestamp: 2,
            size: 1000,
            crc32c: 0,
            hash: [0; SEGMENT_HASH_LEN],
        })
        .collect();
    PartitionManifest {
        prefix: PEER_PREFIX,
        published_at: 1,
        writer: iggy_object_store::ManifestWriter::default(),
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point: None,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments,
    }
}

/// A shard whose partition [`namespace`] follows the peer's partition, and
/// the peer's store, which [`PEER_CLUSTER`] claimed and the node reads.
fn follower() -> (IoTestShard, Rc<MemoryStore>) {
    let (owner, store, _) = follower_through(|store| store as Rc<dyn RemoteObjects>);
    (owner, store)
}

/// [`follower`] whose shard reads the peer's store through what `objects`
/// makes of it, with the peer's status.
fn follower_through(
    objects: impl FnOnce(Rc<MemoryStore>) -> Rc<dyn RemoteObjects>,
) -> (IoTestShard, Rc<MemoryStore>, SharedPeerStatus) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        let stream = inner
            .items
            .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
            .unwrap();
        stream.shadow = Some(ShadowStream {
            origin: ORIGIN.to_owned(),
            cluster_uid: PEER_CLUSTER,
            stream_id: PEER_PREFIX.stream_id,
        });
        stream.topics[0].shadow = Some(ShadowTopic {
            created_revision: PEER_PREFIX.created_revision,
            ..ShadowTopic::default()
        });
    });
    let partitions = owner.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
    partition.register_builtin_state_machines().unwrap();
    partition.follow_peer_log(ORIGIN, PEER_PREFIX).unwrap();
    let store = Rc::new(MemoryStore::new());
    assert!(
        StoreIdentity {
            cluster_uid: PEER_CLUSTER
        }
        .claim(&*store, &peer_layout())
        .now_or_never()
        .unwrap()
        .unwrap()
    );
    let status = SharedPeerStatus::default();
    status.set(PeerStatus {
        identity: PeerIdentity::Verified {
            cluster_uid: PEER_CLUSTER,
        },
        ..PeerStatus::default()
    });
    owner.set_peer_stores(PeerStores::new(vec![PeerStore::new(
        ORIGIN.to_owned(),
        peer_layout(),
        ReadOnlyStore::new(MemoryStore::new()),
        Rc::clone(&bus),
        &TierServiceConfig::default(),
        status.clone(),
    )]));
    owner.set_peer_manifest_objects(vec![(
        ORIGIN.to_owned(),
        PeerManifestSource {
            objects: objects(Rc::clone(&store)),
            layout: peer_layout(),
            status: status.clone(),
        },
    )]);
    (owner, store, status)
}

/// The peer's store, as a pass reads it: a read of the manifest first hands
/// the root to [`OTHER_CLUSTER`], or every read of the identity object gets
/// no answer.
struct Peer {
    store: Rc<MemoryStore>,
    fault: Fault,
}

#[derive(Clone, Copy)]
enum Fault {
    ClaimedDuringThePass,
    IdentityUnanswered,
}

impl RemoteObjects for Peer {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            let identity = key == peer_layout().identity_key();
            match self.fault {
                Fault::IdentityUnanswered if identity => {
                    return Err(ObjectStoreError::Transport("reset".to_owned()));
                }
                Fault::ClaimedDuringThePass if !identity => {
                    StoreIdentity {
                        cluster_uid: OTHER_CLUSTER,
                    }
                    .replace(&*self.store, &peer_layout())
                    .await?;
                }
                Fault::IdentityUnanswered | Fault::ClaimedDuringThePass => {}
            }
            ObjectStore::get_range(&*self.store, key, range).await
        }
        .boxed_local()
    }
}

/// The peer's store, whose read of the key `hung` never answers.
struct HungRead {
    store: Rc<MemoryStore>,
    hung: String,
}

impl RemoteObjects for HungRead {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        if key == self.hung {
            return std::future::pending().boxed_local();
        }
        ObjectStore::get_range(&*self.store, key, range).boxed_local()
    }
}

/// The reads of `objects`, with the key of each kept in `keys`.
struct KeysRead {
    objects: Rc<dyn RemoteObjects>,
    keys: Rc<RefCell<Vec<String>>>,
}

impl RemoteObjects for KeysRead {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        self.keys.borrow_mut().push(key.to_owned());
        self.objects.get_range(key, range)
    }
}

async fn publish(store: &MemoryStore, manifest: &PartitionManifest) {
    store
        .put(
            &peer_layout().manifest_key(&PEER_PREFIX),
            PutBody::from_bytes(manifest.encode()),
            &PutOptions::default(),
        )
        .await
        .unwrap();
}

fn listed(owner: &IoTestShard, etag: &str) -> Vec<ListedPeerManifest> {
    vec![ListedPeerManifest {
        namespace: namespace(),
        created_revision: owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .created_revision(),
        key: peer_layout().manifest_key(&PEER_PREFIX),
        etag: etag.to_owned(),
    }]
}

fn committed(owner: &IoTestShard) -> Option<PartitionManifest> {
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .committed_peer_manifest()
        .cloned()
}

/// Reads, gets and refused manifests so far.
fn counts(owner: &IoTestShard) -> (u64, u64, u64) {
    owner.metrics().peer_manifest_counts(ORIGIN)
}

#[compio::test]
async fn given_a_changed_manifest_when_listed_should_read_and_commit_it_once() {
    let (owner, store) = follower();
    let first = manifest(2);
    let second = manifest(3);
    publish(&store, &first).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).as_ref() == Some(&first)).await;
        assert_eq!(counts(&owner).1, 1);

        // The same etag again: the partition committed it, so nothing is read.
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        compio::time::sleep(TASK_POLL_INTERVAL * 20).await;
        assert_eq!(counts(&owner).1, 1);

        publish(&store, &second).await;
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| committed(owner).as_ref() == Some(&second)).await;
    })
    .await;

    assert_eq!(counts(&owner), (0, 2, 0));
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let applied = partition.peer_log().and_then(partitions::PeerLog::applied);
    assert_eq!(applied.and_then(|applied| applied.floor), Some(29));
}

#[compio::test]
async fn given_a_regressing_manifest_when_listed_should_refuse_it_once_and_keep_the_committed_one()
{
    let (owner, store) = follower();
    let applied = manifest(3);
    publish(&store, &applied).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).as_ref() == Some(&applied)).await;

        publish(&store, &manifest(1)).await;
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| counts(owner).2 == 1).await;

        // The refused etag is not read again until it changes.
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        compio::time::sleep(TASK_POLL_INTERVAL * 20).await;
    })
    .await;

    assert_eq!(counts(&owner), (0, 2, 1));
    assert_eq!(committed(&owner), Some(applied));
}

/// A manifest read that never answers holds back the manifests of its own
/// pass alone: every other pass reads its manifests between two identity
/// reads of its own, and ends with them.
#[compio::test]
async fn given_a_manifest_read_that_never_answers_when_reading_more_than_one_pass_should_end_every_other_pass()
 {
    let store = Rc::new(MemoryStore::new());
    StoreIdentity {
        cluster_uid: PEER_CLUSTER,
    }
    .claim(&*store, &peer_layout())
    .await
    .unwrap();
    publish(&store, &manifest(2)).await;
    let hung = "hung".to_owned();
    let mut listed = reads_of(MANIFESTS_PER_PASS + 1, 0);
    listed[0].listed.key.clone_from(&hung);
    let source = PeerManifestSource {
        objects: Rc::new(HungRead {
            store: Rc::clone(&store),
            hung,
        }),
        layout: peer_layout(),
        status: SharedPeerStatus::default(),
    };

    let mut passes = peer_manifest_passes(&source, ORIGIN, 0, listed);

    assert_eq!(passes.len(), 2);
    let last = passes
        .pop()
        .unwrap()
        .now_or_never()
        .expect("a pass without the slow read ends");
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].identity, IdentityBracket::Held(PEER_CLUSTER));
    assert_eq!(last[0].outcome.as_ref().ok(), Some(&manifest(2)));
    assert!(
        passes.pop().unwrap().now_or_never().is_none(),
        "the pass of the slow read waits for it"
    );
}

/// A pass whose first read of the identity object fails cannot commit what
/// it reads, so it reads no manifest and hands back the identity error.
#[compio::test]
async fn given_a_first_identity_read_that_fails_when_reading_a_pass_should_read_no_manifest_and_report_the_identity_error()
 {
    let store = Rc::new(MemoryStore::new());
    publish(&store, &manifest(2)).await;
    let keys = Rc::new(RefCell::new(Vec::new()));
    let source = PeerManifestSource {
        objects: Rc::new(KeysRead {
            objects: Rc::new(Peer {
                store,
                fault: Fault::IdentityUnanswered,
            }),
            keys: Rc::clone(&keys),
        }),
        layout: peer_layout(),
        status: SharedPeerStatus::default(),
    };

    let mut passes = peer_manifest_passes(&source, ORIGIN, 0, reads_of(2, 0));
    let finished = passes.pop().unwrap().await;

    assert!(passes.is_empty());
    assert_eq!(
        *keys.borrow(),
        [peer_layout().identity_key()],
        "the identity object alone"
    );
    assert_eq!(finished.len(), 2);
    for read in finished {
        assert_eq!(read.identity, IdentityBracket::Unread);
        let error = read.outcome.expect_err("no manifest without the identity");
        assert!(
            error.contains("identity object") && error.contains("reset"),
            "{error}"
        );
    }
}

/// A root that another cluster claimed while the pass read its manifest
/// names other bytes under the same keys, so the pass commits nothing and
/// asks shard 0 to check the peer at once.
#[compio::test]
async fn given_a_root_claimed_by_another_cluster_during_the_pass_when_listed_should_commit_nothing_and_ask_for_a_check()
 {
    let (owner, store, status) = follower_through(|store| {
        Rc::new(Peer {
            store,
            fault: Fault::ClaimedDuringThePass,
        })
    });
    publish(&store, &manifest(2)).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| {
            owner.metrics().peer_manifest_read_failures(ORIGIN) == 1
        })
        .await;
    })
    .await;

    assert_eq!(committed(&owner), None);
    assert!(status.take_check_request(), "shard 0 checks the peer now");
}

/// A read of the identity object that gets no answer tells nothing of the
/// root: the pass commits nothing, and no check is asked for.
#[compio::test]
async fn given_an_identity_read_without_an_answer_when_listed_should_commit_nothing_and_ask_for_no_check()
 {
    let (owner, store, status) = follower_through(|store| {
        Rc::new(Peer {
            store,
            fault: Fault::IdentityUnanswered,
        })
    });
    publish(&store, &manifest(2)).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| {
            owner.metrics().peer_manifest_read_failures(ORIGIN) == 1
        })
        .await;
    })
    .await;

    assert_eq!(committed(&owner), None);
    assert!(!status.take_check_request());
    assert_eq!(
        status.get().identity,
        PeerIdentity::Verified {
            cluster_uid: PEER_CLUSTER
        }
    );
}

#[compio::test]
async fn given_a_partition_that_follows_nothing_when_listed_should_read_nothing() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let store = Rc::new(MemoryStore::new());
    publish(&store, &manifest(1)).await;
    owner.set_peer_manifest_objects(vec![(
        ORIGIN.to_owned(),
        PeerManifestSource {
            objects: Rc::clone(&store) as Rc<dyn RemoteObjects>,
            layout: peer_layout(),
            status: SharedPeerStatus::default(),
        },
    )]);

    owner
        .on_peer_manifests_listed(
            ORIGIN,
            IggyTimestamp::now(),
            0,
            &PeerManifestCoverage::ALL,
            listed(&owner, "e1"),
        )
        .await;
    compio::time::sleep(TASK_POLL_INTERVAL * 10).await;

    assert_eq!(owner.inbox_len(), 0, "no read is on its way");
    assert_eq!(counts(&owner), (0, 0, 0));
    assert_eq!(committed(&owner), None);
}

/// A manifest of `ranges`, by first and last offset, that `writer` stored.
fn written(writer: u128, ranges: &[(u64, u64)]) -> PartitionManifest {
    let segments: Vec<ManifestSegment> = ranges
        .iter()
        .map(|&(start_offset, end_offset)| ManifestSegment {
            start_offset,
            end_offset,
            start_timestamp: start_offset,
            end_timestamp: end_offset,
            max_timestamp: end_offset,
            size: (end_offset - start_offset + 1) * 100,
            crc32c: 0,
            hash: [u8::try_from(end_offset % 251).unwrap(); SEGMENT_HASH_LEN],
        })
        .collect();
    PartitionManifest {
        writer: ManifestWriter {
            cluster_uid: writer,
            ..ManifestWriter::default()
        },
        floor: segments.last().map(|segment| segment.end_offset),
        segments,
        ..manifest(0)
    }
}

/// The record of the recovery in which [`OTHER_CLUSTER`] took over the
/// store of [`PEER_CLUSTER`]: it took the peer's segments up to offset 19
/// as they were, and its own messages start at the cutover 25.
fn takeover() -> RecoveryRecord {
    RecoveryRecord {
        retired_cluster_uid: PEER_CLUSTER,
        successor_cluster_uid: OTHER_CLUSTER,
        recovered_at: 1,
        adopted_unproven: true,
        partitions: vec![RecoveredCutover {
            prefix: PEER_PREFIX,
            published_end: 20,
            proven_end: 20,
            cutover: 25,
        }],
    }
}

/// The retired cluster still ran after its successor planned the
/// partition, stored a manifest past the cutover, and the shadow committed
/// it. Once the node reads the peer as the successor, with the record that
/// proves it, the successor's manifest rewinds the shadow to what the
/// successor took and then commits the successor's log.
#[compio::test]
async fn given_a_shadow_of_a_retired_writer_when_the_successor_manifest_is_listed_should_drop_the_retired_tail_and_follow_it()
 {
    let (owner, store, status) = follower_through(|store| store as Rc<dyn RemoteObjects>);
    let retired = written(PEER_CLUSTER, &[(0, 9), (10, 19), (20, 29)]);
    let successor = written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]);
    publish(&store, &retired).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;

        StoreIdentity {
            cluster_uid: OTHER_CLUSTER,
        }
        .replace(&*store, &peer_layout())
        .await
        .unwrap();
        publish(&store, &successor).await;
        status.set_succession(Some(Arc::new(Succession::new(OTHER_CLUSTER, [takeover()]))));
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: OTHER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| {
            committed(owner).as_ref() == Some(&successor)
        })
        .await;
    })
    .await;

    assert_eq!(counts(&owner).2, 0, "nothing is refused");
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let applied = partition.peer_log().and_then(partitions::PeerLog::applied);
    assert_eq!(applied.and_then(|applied| applied.floor), Some(34));
}

/// The retired cluster trimmed its first segment after its successor read
/// the store, so the shadow commits the successor's manifest without it.
/// The commit still counts as the successor's etag, so the next listing of
/// that etag reads nothing.
#[compio::test]
async fn given_a_shadow_of_a_retired_writer_that_trimmed_further_when_the_successor_manifest_is_listed_should_commit_it_trimmed_and_read_it_once()
 {
    let (owner, store, status) = follower_through(|store| store as Rc<dyn RemoteObjects>);
    let trimmed_at_9 = |manifest: PartitionManifest| PartitionManifest {
        trim_point: Some(9),
        ..manifest
    };
    let retired = trimmed_at_9(written(PEER_CLUSTER, &[(10, 19), (20, 29)]));
    let successor = written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]);
    let held = trimmed_at_9(written(OTHER_CLUSTER, &[(10, 19), (20, 24), (25, 34)]));
    publish(&store, &retired).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;

        StoreIdentity {
            cluster_uid: OTHER_CLUSTER,
        }
        .replace(&*store, &peer_layout())
        .await
        .unwrap();
        publish(&store, &successor).await;
        status.set_succession(Some(Arc::new(Succession::new(OTHER_CLUSTER, [takeover()]))));
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: OTHER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| committed(owner).as_ref() == Some(&held)).await;
        let reads = counts(&owner).1;

        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        compio::time::sleep(TASK_POLL_INTERVAL * 20).await;
        assert_eq!(
            counts(&owner).1,
            reads,
            "the committed etag is not read again"
        );
    })
    .await;

    assert_eq!(counts(&owner).2, 0, "nothing is refused");
    assert_eq!(committed(&owner), Some(held));
}

/// Without the record, the successor's manifest contradicts the retired
/// writer's log, and the shadow keeps serving the retired writer's
/// messages past the cutover.
#[compio::test]
async fn given_a_shadow_of_a_retired_writer_without_the_record_when_the_successor_manifest_is_listed_should_refuse_it()
 {
    let (owner, store, status) = follower_through(|store| store as Rc<dyn RemoteObjects>);
    let retired = written(PEER_CLUSTER, &[(0, 9), (10, 19), (20, 29)]);
    publish(&store, &retired).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;

        StoreIdentity {
            cluster_uid: OTHER_CLUSTER,
        }
        .replace(&*store, &peer_layout())
        .await
        .unwrap();
        publish(
            &store,
            &written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]),
        )
        .await;
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: OTHER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| counts(owner).2 == 1).await;
    })
    .await;

    assert_eq!(
        committed(&owner).map(|committed| committed.floor),
        Some(Some(29))
    );
}

/// The peer's store, whose reads of the record that retired
/// [`PEER_CLUSTER`] get no answer while `unanswered` says so.
struct RecordUnanswered {
    store: Rc<MemoryStore>,
    unanswered: Rc<Cell<bool>>,
}

impl RemoteObjects for RecordUnanswered {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        if self.unanswered.get() && key == peer_layout().recovery_key(PEER_CLUSTER) {
            return async { Err(ObjectStoreError::Transport("reset".to_owned())) }.boxed_local();
        }
        ObjectStore::get_range(&*self.store, key, range).boxed_local()
    }
}

/// The record of a recovery in which `successor` took over the store of
/// `retired`, which published the partition's segments up to
/// `published_end`.
fn recovery(retired: u128, successor: u128, published_end: u64) -> RecoveryRecord {
    RecoveryRecord {
        retired_cluster_uid: retired,
        successor_cluster_uid: successor,
        partitions: vec![RecoveredCutover {
            prefix: PEER_PREFIX,
            published_end,
            proven_end: published_end,
            cutover: published_end + 5,
        }],
        ..takeover()
    }
}

async fn store_record(store: &MemoryStore, record: &RecoveryRecord) {
    assert!(record.create(store, &peer_layout()).await.unwrap());
}

/// A peer store that [`OTHER_CLUSTER`] claimed after a recovery, holding
/// its manifest of the partition.
async fn successor_store() -> (Rc<MemoryStore>, PartitionManifest) {
    let store = Rc::new(MemoryStore::new());
    assert!(
        StoreIdentity {
            cluster_uid: OTHER_CLUSTER
        }
        .claim(&*store, &peer_layout())
        .await
        .unwrap()
    );
    let successor = written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]);
    publish(&store, &successor).await;
    (store, successor)
}

/// `count` reads of the peer's manifest by partitions whose committed
/// manifest `committed_writer` wrote, 0 for partitions that committed none.
fn reads_of(count: usize, committed_writer: u128) -> Vec<PeerManifestToRead> {
    (0..count)
        .map(|index| PeerManifestToRead {
            listed: ListedPeerManifest {
                namespace: IggyNamespace::new(0, 0, index),
                created_revision: 1,
                key: peer_layout().manifest_key(&PEER_PREFIX),
                etag: format!("e{index}"),
            },
            committed_writer,
        })
        .collect()
}

/// After a restart, or once committed metadata follows the successor, shard
/// 0 hands out no records. The shadow still holds the retired writer's
/// tail, so the read of the successor's manifest follows the records under
/// the root itself, and the shadow drops the tail and follows the
/// successor.
#[compio::test]
async fn given_a_shadow_of_a_retired_writer_and_no_shared_records_when_the_successor_manifest_is_listed_should_read_the_records_and_drop_the_retired_tail()
 {
    let (owner, store, status) = follower_through(|store| store as Rc<dyn RemoteObjects>);
    let retired = written(PEER_CLUSTER, &[(0, 9), (10, 19), (20, 29)]);
    let successor = written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]);
    publish(&store, &retired).await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;

        StoreIdentity {
            cluster_uid: OTHER_CLUSTER,
        }
        .replace(&*store, &peer_layout())
        .await
        .unwrap();
        store_record(&store, &takeover()).await;
        publish(&store, &successor).await;
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: OTHER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| {
            committed(owner).as_ref() == Some(&successor)
        })
        .await;
    })
    .await;

    assert!(status.succession().is_none(), "shard 0 handed out nothing");
    assert_eq!(counts(&owner).2, 0, "nothing is refused");
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let applied = partition.peer_log().and_then(partitions::PeerLog::applied);
    assert_eq!(applied.and_then(|applied| applied.floor), Some(34));
}

/// A pass follows the records from the writer of the committed manifest to
/// the writer of the one it read, across every recovery between the two,
/// and reads them once for every partition of the pass that needs them.
#[compio::test]
async fn given_a_committed_log_of_a_retired_writer_when_a_pass_reads_the_successor_manifest_should_hand_back_the_records_that_lead_to_it()
 {
    let (store, successor) = successor_store().await;
    store_record(&store, &recovery(PEER_CLUSTER, BETWEEN_CLUSTER, 20)).await;
    store_record(&store, &recovery(BETWEEN_CLUSTER, OTHER_CLUSTER, 12)).await;
    let keys = Rc::new(RefCell::new(Vec::new()));
    let source = PeerManifestSource {
        objects: Rc::new(KeysRead {
            objects: store,
            keys: Rc::clone(&keys),
        }),
        layout: peer_layout(),
        status: SharedPeerStatus::default(),
    };

    let mut passes = peer_manifest_passes(&source, ORIGIN, 0, reads_of(2, PEER_CLUSTER));
    let finished = passes.pop().unwrap().await;

    assert!(passes.is_empty());
    assert_eq!(finished.len(), 2);
    for read in &finished {
        assert_eq!(read.identity, IdentityBracket::Held(OTHER_CLUSTER));
        assert_eq!(read.outcome.as_ref().ok(), Some(&successor));
        let succession = read.succession.as_deref().expect("the records lead to it");
        assert_eq!(succession.successor(), OTHER_CLUSTER);
        assert_eq!(succession.keeps_below(PEER_CLUSTER, &PEER_PREFIX), Some(12));
    }
    let record_reads = keys
        .borrow()
        .iter()
        .filter(|key| {
            [PEER_CLUSTER, BETWEEN_CLUSTER]
                .iter()
                .any(|&retired| **key == peer_layout().recovery_key(retired))
        })
        .count();
    assert_eq!(record_reads, 2, "each record once for the pass");
}

/// The record reads of the passes of [`KeysRead`] `keys`: the reads of the
/// records that retired [`PEER_CLUSTER`] and [`BETWEEN_CLUSTER`].
fn record_reads(keys: &RefCell<Vec<String>>) -> usize {
    keys.borrow()
        .iter()
        .filter(|key| {
            [PEER_CLUSTER, BETWEEN_CLUSTER]
                .iter()
                .any(|&retired| **key == peer_layout().recovery_key(retired))
        })
        .count()
}

/// A listing of more manifests than one pass reads, all of them past the
/// same change of writers, reads each record once for the listing, not
/// once for each pass, also while the passes run at the same time.
#[compio::test]
async fn given_more_manifests_than_one_pass_reads_past_one_writer_change_when_listed_should_read_each_record_once()
 {
    let (store, _) = successor_store().await;
    store_record(&store, &recovery(PEER_CLUSTER, BETWEEN_CLUSTER, 20)).await;
    store_record(&store, &recovery(BETWEEN_CLUSTER, OTHER_CLUSTER, 12)).await;
    let keys = Rc::new(RefCell::new(Vec::new()));
    let source = PeerManifestSource {
        objects: Rc::new(KeysRead {
            objects: store,
            keys: Rc::clone(&keys),
        }),
        layout: peer_layout(),
        status: SharedPeerStatus::default(),
    };

    let passes = peer_manifest_passes(
        &source,
        ORIGIN,
        0,
        reads_of(MANIFESTS_PER_PASS * 2 + 1, PEER_CLUSTER),
    );
    let finished: Vec<_> = futures::future::join_all(passes)
        .await
        .into_iter()
        .flatten()
        .collect();

    assert_eq!(finished.len(), MANIFESTS_PER_PASS * 2 + 1);
    assert!(finished.iter().all(|read| {
        read.succession.as_deref().is_some_and(|succession| {
            succession.keeps_below(PEER_CLUSTER, &PEER_PREFIX) == Some(12)
        })
    }));
    assert_eq!(record_reads(&keys), 2, "each record once for the listing");
}

/// Shard 0 shares the records that lead to the successor, so a pass hands
/// them on with the manifest and reads none of its own.
#[compio::test]
async fn given_shared_records_that_lead_to_the_manifest_writer_when_a_pass_reads_it_should_read_no_record()
 {
    let (store, _) = successor_store().await;
    let records = [
        recovery(PEER_CLUSTER, BETWEEN_CLUSTER, 20),
        recovery(BETWEEN_CLUSTER, OTHER_CLUSTER, 12),
    ];
    for record in &records {
        store_record(&store, record).await;
    }
    let keys = Rc::new(RefCell::new(Vec::new()));
    let status = SharedPeerStatus::default();
    let shared = Arc::new(Succession::new(OTHER_CLUSTER, records));
    status.set_succession(Some(Arc::clone(&shared)));
    let source = PeerManifestSource {
        objects: Rc::new(KeysRead {
            objects: store,
            keys: Rc::clone(&keys),
        }),
        layout: peer_layout(),
        status,
    };

    let finished = peer_manifest_passes(&source, ORIGIN, 0, reads_of(2, PEER_CLUSTER))
        .pop()
        .unwrap()
        .await;

    assert_eq!(finished.len(), 2);
    for read in &finished {
        assert_eq!(read.succession.as_deref(), Some(&*shared));
    }
    assert_eq!(record_reads(&keys), 0, "the shared records answer");
}

/// Records that do not lead from the writer of the committed manifest to
/// the writer of the one read hand back no records, and the manifest goes
/// on as any other: none retired the writer, the chain stops at a cluster
/// that none retired, it comes back to the writer, or the bytes under the
/// writer's record key are not a record.
#[compio::test]
async fn given_records_that_do_not_lead_to_the_manifest_writer_when_a_pass_reads_it_should_hand_back_no_records()
 {
    for case in ["missing", "stops", "cycle", "invalid"] {
        let (store, successor) = successor_store().await;
        match case {
            "stops" => store_record(&store, &recovery(PEER_CLUSTER, BETWEEN_CLUSTER, 20)).await,
            "cycle" => {
                store_record(&store, &recovery(PEER_CLUSTER, BETWEEN_CLUSTER, 20)).await;
                store_record(&store, &recovery(BETWEEN_CLUSTER, PEER_CLUSTER, 12)).await;
            }
            "invalid" => {
                store
                    .put(
                        &peer_layout().recovery_key(PEER_CLUSTER),
                        PutBody::from_bytes(b"not a record".to_vec()),
                        &PutOptions::default(),
                    )
                    .await
                    .unwrap();
            }
            _ => {}
        }
        let source = PeerManifestSource {
            objects: store,
            layout: peer_layout(),
            status: SharedPeerStatus::default(),
        };

        let finished = peer_manifest_passes(&source, ORIGIN, 0, reads_of(1, PEER_CLUSTER))
            .pop()
            .unwrap()
            .await;

        assert_eq!(finished.len(), 1, "{case}");
        assert_eq!(finished[0].identity, IdentityBracket::Held(OTHER_CLUSTER));
        assert_eq!(
            finished[0].outcome.as_ref().ok(),
            Some(&successor),
            "{case}"
        );
        assert!(finished[0].succession.is_none(), "{case}");
    }
}

/// A manifest whose writer the identity read that opens the pass does not
/// name is refused on the pump, so the pass reads no record for it.
#[compio::test]
async fn given_a_manifest_of_a_writer_the_claim_does_not_name_when_a_pass_reads_it_should_read_no_record()
 {
    let (store, _) = successor_store().await;
    store_record(&store, &takeover()).await;
    publish(
        &store,
        &written(PEER_CLUSTER, &[(0, 9), (10, 19), (20, 29)]),
    )
    .await;
    let keys = Rc::new(RefCell::new(Vec::new()));
    let source = PeerManifestSource {
        objects: Rc::new(KeysRead {
            objects: store,
            keys: Rc::clone(&keys),
        }),
        layout: peer_layout(),
        status: SharedPeerStatus::default(),
    };

    let finished = peer_manifest_passes(&source, ORIGIN, 0, reads_of(1, OTHER_CLUSTER))
        .pop()
        .unwrap()
        .await;

    assert!(finished[0].succession.is_none());
    assert_eq!(
        *keys.borrow(),
        [
            peer_layout().identity_key(),
            peer_layout().manifest_key(&PEER_PREFIX),
            peer_layout().identity_key()
        ],
        "the identity object and the manifest alone"
    );
}

/// A read of a record that gets no answer fails the read of the manifest,
/// as a failed read of the manifest does: nothing is refused, and the next
/// listing reads it again and commits it once the record answers.
#[compio::test]
async fn given_a_record_read_without_an_answer_when_the_successor_manifest_is_listed_should_fail_the_read_and_read_it_again()
 {
    let unanswered = Rc::new(Cell::new(true));
    let (owner, store, status) = follower_through(|store| {
        Rc::new(RecordUnanswered {
            store,
            unanswered: Rc::clone(&unanswered),
        })
    });
    let successor = written(OTHER_CLUSTER, &[(0, 9), (10, 19), (20, 24), (25, 34)]);
    publish(
        &store,
        &written(PEER_CLUSTER, &[(0, 9), (10, 19), (20, 29)]),
    )
    .await;

    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;

        StoreIdentity {
            cluster_uid: OTHER_CLUSTER,
        }
        .replace(&*store, &peer_layout())
        .await
        .unwrap();
        store_record(&store, &takeover()).await;
        publish(&store, &successor).await;
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: OTHER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| {
            owner.metrics().peer_manifest_read_failures(ORIGIN) == 1
        })
        .await;
        assert_eq!(counts(&owner).2, 0, "a failed read is no refusal");
        assert_eq!(
            committed(&owner).map(|committed| committed.floor),
            Some(Some(29))
        );

        unanswered.set(false);
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| {
            committed(owner).as_ref() == Some(&successor)
        })
        .await;
    })
    .await;

    assert_eq!(counts(&owner).2, 0, "nothing is refused");
}

#[compio::test]
async fn given_a_missing_origin_object_when_polled_should_refresh_only_live_store_shadows() {
    let live = ShadowTopic {
        created_revision: PEER_PREFIX.created_revision,
        ..ShadowTopic::default()
    };
    let detached = ShadowTopic {
        deleted_at: Some(1),
        ..live
    };
    let linked = ShadowTopic {
        geo_mode: GeoMode::GeoLink,
        ..live
    };
    for (topic, retired, refresh) in [
        (Some(live), false, true),
        (Some(detached), false, false),
        (Some(linked), false, false),
        (Some(live), true, false),
        (None, false, false),
    ] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
            let stream = inner
                .items
                .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
                .unwrap();
            stream.shadow = topic.map(|_| ShadowStream {
                origin: ORIGIN.to_owned(),
                cluster_uid: PEER_CLUSTER,
                stream_id: PEER_PREFIX.stream_id,
            });
            stream.topics[0].shadow = topic;
            if retired {
                let _: Option<RetiredOrigin> = inner.retired_origins.insert(
                    ORIGIN.to_owned(),
                    RetiredOrigin {
                        cluster_uids: vec![PEER_CLUSTER],
                        retired_at: 1,
                    },
                );
            }
        });
        let status = SharedPeerStatus::default();
        owner.set_peer_stores(PeerStores::new(vec![PeerStore::new(
            ORIGIN.to_owned(),
            peer_layout(),
            ReadOnlyStore::new(MemoryStore::new()),
            bus,
            &TierServiceConfig::default(),
            status.clone(),
        )]));
        let read = |missing| {
            owner.remap_missing_shadow_object(namespace(), missing, IggyError::TieredReadFailed)
        };
        assert_eq!(read(None), IggyError::TieredReadFailed);
        assert!(status.take_manifest_refresh_streams().is_empty());
        let expected = if refresh {
            IggyError::TransientNotAccepted
        } else {
            IggyError::TieredReadFailed
        };
        assert_eq!(read(Some(FIRST)), expected);
        let requested = status.take_manifest_refresh_streams();
        if refresh {
            assert_eq!(requested, std::iter::once(PEER_PREFIX.stream_id).collect());
            // A retry while the refresh is still pending must not request a
            // second listing.
            assert_eq!(read(Some(FIRST)), IggyError::TransientNotAccepted);
            assert_eq!(
                status.take_manifest_refresh_streams(),
                std::collections::BTreeSet::new()
            );
        } else {
            assert_eq!(requested, std::collections::BTreeSet::new());
        }
    }
}

fn miss(owner: &IoTestShard, segment: MissingSegment) -> IggyError {
    owner.remap_missing_shadow_object(namespace(), Some(segment), IggyError::TieredReadFailed)
}

#[compio::test]
async fn given_a_permanent_refusal_when_a_segment_is_missing_should_exhaust_on_fresh_and_cached_etags()
 {
    let applied = manifest(2);
    let mut divergent = applied.clone();
    divergent.segments[0].size += 1;
    let mut other_incarnation = applied.clone();
    other_incarnation.prefix.created_revision += 1;
    let mut other_scheme = applied.clone();
    other_scheme.segments_keyed_by_both_offsets = true;
    for refused in [divergent, other_incarnation, other_scheme] {
        let (owner, store) = follower();
        publish(&store, &applied).await;
        pumped(&owner, async {
            let now = IggyTimestamp::now();
            owner.send_peer_manifests_listed(0, ORIGIN.to_owned(), now, listed(&owner, "e1"));
            until(&owner, |owner| committed(owner).is_some()).await;
            assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);

            publish(&store, &refused).await;
            owner.send_peer_manifests_listed(0, ORIGIN.to_owned(), now, listed(&owner, "e2"));
            until(&owner, |owner| counts(owner).2 == 1).await;
            assert_eq!(miss(&owner, FIRST), IggyError::TieredReadFailed);

            let second = MissingSegment {
                start_offset: 10,
                ..FIRST
            };
            assert_eq!(miss(&owner, second), IggyError::TransientNotAccepted);
            owner
                .on_peer_manifests_listed(
                    ORIGIN,
                    now,
                    0,
                    &PeerManifestCoverage::ALL,
                    listed(&owner, "e2"),
                )
                .await;
            assert_eq!(miss(&owner, second), IggyError::TransientNotAccepted);
            owner
                .on_peer_manifests_listed(
                    ORIGIN,
                    now,
                    owner.bus.monotonic_micros(),
                    &PeerManifestCoverage::ALL,
                    listed(&owner, "e2"),
                )
                .await;
            assert_eq!(miss(&owner, second), IggyError::TieredReadFailed);
            assert_eq!(counts(&owner), (0, 2, 1));
            assert_eq!(committed(&owner).as_ref(), Some(&applied));
        })
        .await;
    }
}

#[compio::test]
async fn given_a_regressing_manifest_when_segments_are_missing_should_exhaust_only_lost_offsets() {
    let (owner, store) = follower();
    publish(&store, &manifest(2)).await;
    pumped(&owner, async {
        let now = IggyTimestamp::now();
        owner.send_peer_manifests_listed(0, ORIGIN.to_owned(), now, listed(&owner, "e1"));
        until(&owner, |owner| committed(owner).is_some()).await;
        let second = MissingSegment {
            start_offset: 10,
            ..FIRST
        };
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        assert_eq!(miss(&owner, second), IggyError::TransientNotAccepted);
        publish(&store, &manifest(1)).await;
        owner.send_peer_manifests_listed(0, ORIGIN.to_owned(), now, listed(&owner, "e2"));
        until(&owner, |owner| counts(owner).2 == 1).await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        assert_eq!(miss(&owner, second), IggyError::TieredReadFailed);
    })
    .await;
}

#[compio::test]
async fn given_a_lagging_stream_when_a_full_pass_partly_fails_should_prune_only_unwanted_follows() {
    let (owner, _store) = follower();
    let start = IggyTimestamp::from(1_000_000_u64);
    owner
        .on_peer_manifests_listed(
            ORIGIN,
            start,
            1,
            &PeerManifestCoverage::ALL,
            listed(&owner, "e1"),
        )
        .await;

    let check_lag = |behind: u64, seconds: u64| {
        let scrape = owner.metrics().scrape();
        assert!(scrape.contains(&format!(
            "geo_shadow_partitions_behind{{origin=\"{ORIGIN}\"}} {behind}\n"
        )));
        assert!(scrape.contains(&format!(
            "geo_shadow_manifest_lag_seconds{{origin=\"{ORIGIN}\"}} {seconds}\n"
        )));
    };
    check_lag(1, 0);
    let early = PeerManifestCoverage::Early {
        listed: BTreeSet::from([8]),
    };
    let failed = |stream_id| PeerManifestCoverage::Full {
        failed: BTreeSet::from([stream_id]),
    };
    for (second, coverage, behind, lag) in [
        (2, early, 1, 1),
        (3, failed(PEER_PREFIX.stream_id), 1, 2),
        (4, failed(8), 0, 0),
    ] {
        let now = IggyTimestamp::from(second * 1_000_000);
        owner
            .on_peer_manifests_listed(ORIGIN, now, second, &coverage, Vec::new())
            .await;
        check_lag(behind, lag);
    }
}

#[compio::test]
async fn given_a_missing_origin_object_when_the_listing_omits_the_partition_should_retry() {
    let (owner, store, status) = follower_through(|store| store);
    publish(&store, &manifest(2)).await;
    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        assert_eq!(
            status.take_manifest_refresh_streams(),
            std::iter::once(PEER_PREFIX.stream_id).collect()
        );
        let now = IggyTimestamp::now();
        let listed_at = owner.bus.monotonic_micros();
        owner
            .on_peer_manifests_listed(
                ORIGIN,
                now,
                listed_at,
                &PeerManifestCoverage::Early {
                    listed: BTreeSet::from([8]),
                },
                Vec::new(),
            )
            .await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        owner
            .on_peer_manifests_listed(
                ORIGIN,
                now,
                listed_at,
                &PeerManifestCoverage::ALL,
                Vec::new(),
            )
            .await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        owner
            .on_peer_manifests_listed(
                ORIGIN,
                now,
                0,
                &PeerManifestCoverage::ALL,
                listed(&owner, "e1"),
            )
            .await;
        until(&owner, |owner| {
            owner.inbox_len() == 0 && counts(owner).1 == 2
        })
        .await;
        compio::time::sleep(TASK_POLL_INTERVAL * 10).await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        owner
            .on_peer_manifests_listed(
                ORIGIN,
                now,
                listed_at,
                &PeerManifestCoverage::ALL,
                listed(&owner, "e1"),
            )
            .await;
        assert_eq!(miss(&owner, FIRST), IggyError::TieredReadFailed);
        assert!(status.take_manifest_refresh_streams().is_empty());
    })
    .await;
}

#[compio::test]
async fn given_a_busy_origin_when_a_new_manifest_keeps_a_missing_segment_should_exhaust_only_that_segment()
 {
    let (owner, store, status) = follower_through(|store| store);
    publish(&store, &manifest(2)).await;
    pumped(&owner, async {
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e1"),
        );
        until(&owner, |owner| committed(owner).is_some()).await;
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        let mut next = manifest(3);
        next.published_at += 1;
        publish(&store, &next).await;
        owner.send_peer_manifests_listed(
            0,
            ORIGIN.to_owned(),
            IggyTimestamp::now(),
            listed(&owner, "e2"),
        );
        until(&owner, |owner| committed(owner).as_ref() == Some(&next)).await;
        assert_eq!(miss(&owner, FIRST), IggyError::TieredReadFailed);
        assert_eq!(status.take_manifest_refresh_streams().len(), 1);
        let second = MissingSegment {
            start_offset: 10,
            ..FIRST
        };
        assert_eq!(miss(&owner, second), IggyError::TransientNotAccepted);
        assert_eq!(status.take_manifest_refresh_streams().len(), 1);
        assert_eq!(miss(&owner, FIRST), IggyError::TieredReadFailed);
        let partitions = owner.plane.partitions();
        partitions.tombstone(namespace());
        owner.prune_missing_shadow_objects(u64::MAX);
        partitions.untombstone(&namespace());
        assert_eq!(miss(&owner, FIRST), IggyError::TransientNotAccepted);
        assert_eq!(status.take_manifest_refresh_streams().len(), 1);
    })
    .await;
}
