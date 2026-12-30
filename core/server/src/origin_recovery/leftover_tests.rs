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

//! The plan of a partition whose store holds a long-term segment that the
//! retired cluster's last manifest does not list.

use super::*;
use iggy_binary_protocol::placement;
use iggy_object_store::{DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange};
use iggy_object_store::{
    FreshBatch, FreshObjectHeader, FreshObjectId, FreshPartition, LongTermKey, ManifestSegment,
    ManifestWriter, MemoryStore, SEGMENT_HASH_LEN, SealedFreshObject, SegmentMetadata,
    SegmentObject,
};
use server_common::sharding::IggyNamespace;
use std::cell::Cell;
use std::ops::Range;
use std::time::Duration;

const RETIRED: u128 = 0x0a0a;
const SUCCESSOR: u128 = 0x0b0b;
const NOW: u64 = 1_700_000_000_000_000;
/// The last offset the manifest lists.
const FLOOR: u64 = 9;
/// The last offset of the segment that the manifest does not list.
const LEFT_THROUGH: u64 = 14;
const INDEX_ENTRY_LEN: usize = 24;

fn topic(geo_mode: TopicGeoMode) -> RetiredTopic {
    RetiredTopic {
        key: TopicKey {
            stream_id: 1,
            topic_id: 2,
            created_revision: 7,
        },
        stream_name: "orders".to_owned(),
        topic_name: "payments".to_owned(),
        partition_count: 1,
        origin: "dc-a".to_owned(),
        geo_mode,
        compression: TopicCompression::None,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        deleted_at: None,
        described_at: 1,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    }
}

fn layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

async fn put(store: &MemoryStore, key: &str, bytes: Vec<u8>, metadata: UserMetadata) {
    let options = PutOptions {
        metadata,
        ..PutOptions::default()
    };
    let _: PutOutcome = store
        .put(key, PutBody::from_bytes(bytes), &options)
        .await
        .unwrap();
}

/// The store of the retired cluster, which stored the segment above
/// [`FLOOR`] and died before a manifest listed it.
async fn retired_store(prefix: ObjectPrefix, whole_batches: bool) -> MemoryStore {
    let store = MemoryStore::new();
    let identity = StoreIdentity {
        cluster_uid: RETIRED,
    };
    assert!(identity.claim(&store, &layout()).await.unwrap());
    let manifest = PartitionManifest {
        prefix,
        published_at: NOW,
        writer: ManifestWriter::default(),
        floor: Some(FLOOR),
        trim_point: None,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: whole_batches,
        segments: vec![ManifestSegment {
            start_offset: 0,
            end_offset: FLOOR,
            start_timestamp: NOW,
            end_timestamp: NOW + FLOOR,
            max_timestamp: NOW + FLOOR,
            size: 4096,
            crc32c: 1,
            hash: [2; SEGMENT_HASH_LEN],
        }],
    };
    let manifest_key = layout().manifest_key(&prefix);
    put(
        &store,
        &manifest_key,
        manifest.encode(),
        UserMetadata::default(),
    )
    .await;
    let log = b"the batches of the segment".to_vec();
    let metadata = UserMetadata::from(&SegmentMetadata {
        start_offset: FLOOR + 1,
        end_offset: LEFT_THROUGH,
        start_timestamp: NOW + FLOOR + 1,
        end_timestamp: NOW + LEFT_THROUGH,
        max_timestamp: NOW + LEFT_THROUGH,
        size: log.len() as u64,
        hash: [3; SEGMENT_HASH_LEN],
        starts_after_gap: false,
    });
    let key = |object| {
        layout().long_term_key(&LongTermKey {
            prefix,
            start_offset: FLOOR + 1,
            end_offset: LEFT_THROUGH,
            object,
        })
    };
    put(&store, &key(SegmentObject::Log), log, metadata).await;
    put(
        &store,
        &key(SegmentObject::Index),
        vec![0; INDEX_ENTRY_LEN],
        UserMetadata::default(),
    )
    .await;
    store
}

/// Store a fresh object whose batches, of these message counts, claim the
/// offsets from `first` on. No proof names them.
async fn put_unproven_batches(
    store: &MemoryStore,
    prefix: ObjectPrefix,
    first: u64,
    counts: &[u32],
) {
    let id = |id: u64| usize::try_from(id).unwrap();
    let object_id = FreshObjectId::new(0, 1, NOW, 1).unwrap();
    let batches = counts
        .iter()
        .map(|&message_count| {
            let blob = vec![7; 16];
            FreshBatch {
                message_count,
                origin_timestamp: NOW,
                blob_checksum: placement::blob_checksum(&blob),
                producer: None,
                blob,
            }
        })
        .collect();
    let sealed = SealedFreshObject::seal(
        FreshObjectHeader {
            object_id,
            cluster_uid: RETIRED,
            sealed_at: NOW + 1_000,
        },
        &[FreshPartition {
            namespace: IggyNamespace::new(
                id(prefix.stream_id),
                id(prefix.topic_id),
                id(prefix.partition_id),
            )
            .inner(),
            created_revision: prefix.created_revision,
            view: 1,
            claimed_first_offset: first,
            proven_below: 0,
            batches,
            proofs: Vec::new(),
        }],
    )
    .unwrap();
    put(
        store,
        &layout().fresh_key(object_id.get()),
        sealed.bytes.to_vec(),
        UserMetadata::default(),
    )
    .await;
}

/// The plan and the report of the one partition of a topic in `geo_mode`.
async fn recover(
    store: &MemoryStore,
    geo_mode: TopicGeoMode,
) -> (PartitionRecovery, PartitionReport) {
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let topic = topic(geo_mode);
    let scan = scan_fresh_objects(store, &layout(), RETIRED).await.unwrap();
    let claimed_at = SystemTime::now() - Duration::from_mins(1);
    let planned = recovery
        .plan_placed(
            (store, &layout()),
            claimed_at,
            &scan,
            topic.key.partition_prefix(0),
        )
        .await
        .unwrap();
    let report = recovery.report(
        SUCCESSOR,
        IggyTimestamp::from(NOW),
        &scan,
        &[topic],
        std::slice::from_ref(&planned),
        &[],
    );
    (planned, report.partitions.into_iter().next().unwrap())
}

/// The batches of the segment would be adopted too, but under timestamps
/// they did not commit at. The next segment of the rebuilt cluster could then
/// take the key of the stored one with other bytes.
#[compio::test]
async fn given_a_geo_partition_with_a_segment_no_manifest_lists_when_recovering_should_publish_the_segment()
 {
    let prefix = topic(TopicGeoMode::Geo).key.partition_prefix(0);
    let store = retired_store(prefix, false).await;
    put_unproven_batches(&store, prefix, FLOOR + 1, &[2, 3, 1]).await;

    let (planned, report) = recover(&store, TopicGeoMode::Geo).await;

    assert_eq!(report.floor, Some(LEFT_THROUGH));
    assert_eq!(report.segments_taken_back, 1);
    assert_eq!(report.cutover_through, Some(LEFT_THROUGH + 1));
    let adopted: Vec<_> = planned
        .plan
        .batches
        .iter()
        .map(|batch| batch.header.base_offset)
        .collect();
    assert_eq!(adopted, [LEFT_THROUGH + 1]);
}

/// The messages of the segment are in no fresh object, so the segment is
/// all that the lost cluster left of them.
#[compio::test]
async fn given_a_geo_tiered_partition_with_a_segment_no_manifest_lists_when_recovering_should_publish_the_segment()
 {
    let prefix = topic(TopicGeoMode::GeoTiered).key.partition_prefix(0);
    let store = retired_store(prefix, true).await;

    let (planned, report) = recover(&store, TopicGeoMode::GeoTiered).await;

    assert_eq!(report.floor, Some(LEFT_THROUGH));
    assert_eq!(report.cutover_through, Some(LEFT_THROUGH));
    assert_eq!(planned.plan.batches, []);
    assert!(report.unuploaded_tail_lost);
}

#[compio::test]
async fn given_a_root_another_cluster_claimed_when_reading_the_claim_should_refuse() {
    let store = retired_store(topic(TopicGeoMode::Geo).key.partition_prefix(0), false).await;
    let recovery = |retired_cluster_uid| OriginRecovery {
        retired_cluster_uid,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };

    let claimed = recovery(RETIRED).claimed_at(&store, &layout()).await;
    let refused = recovery(SUCCESSOR).claimed_at(&store, &layout()).await;

    assert!(claimed.is_ok());
    assert!(matches!(refused, Err(OriginRecoveryError::ClaimChanged)));
}

/// The loser of the record race fails at the record and never replaces the
/// report under the key that names the retired cluster alone.
#[compio::test]
async fn given_two_recoveries_racing_the_record_when_one_loses_should_keep_the_winner_report() {
    let store = MemoryStore::new();
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let winner = SUCCESSOR;
    let loser = 0x0c0c;
    let report = |successor: u128| RecoveryReport {
        retired_cluster_uid: format!("{RETIRED:032x}"),
        successor_cluster_uid: format!("{successor:032x}"),
        recovered_at: NOW,
        adopt_unproven: true,
        accept_link_loss: false,
        skipped_objects: Vec::new(),
        partitions: Vec::new(),
        linked_partitions: Vec::new(),
    };
    let now = IggyTimestamp::from(NOW);

    recovery
        .fence_and_report(&store, &layout(), winner, now, (&[], &[]), &report(winner))
        .await
        .unwrap();
    let lost = recovery
        .fence_and_report(&store, &layout(), loser, now, (&[], &[]), &report(loser))
        .await;

    assert!(
        matches!(lost, Err(OriginRecoveryError::RecoveredByAnother(uid)) if uid == winner),
        "{lost:?}"
    );
    assert_eq!(
        stored_report_successor(&store).await,
        format!("{winner:032x}")
    );
}

/// The `successor_cluster_uid` field of the stored `report.json`.
async fn stored_report_successor(store: &MemoryStore) -> String {
    let key = layout().recovery_report_key(RETIRED);
    let size = store.head(&key).await.unwrap().size;
    let read = store.get_range(&key, 0..size).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&read.bytes).unwrap();
    value["successor_cluster_uid"].as_str().unwrap().to_owned()
}

/// Every object of `store`, by key, with its bytes.
async fn objects(store: &MemoryStore) -> Vec<(String, Vec<u8>)> {
    let mut objects = Vec::new();
    for key in store.keys() {
        let size = store.head(&key).await.unwrap().size;
        let read = store.get_range(&key, 0..size).await.unwrap();
        objects.push((key, read.bytes.to_vec()));
    }
    objects
}

/// An attempt won the record, then the retired cluster, which still runs,
/// stored batches that a plan made again would adopt. The retry keeps the
/// plans and the report that the record fences, changes no object, and
/// returns that report, so replica 0 logs it once the store changes hands.
#[compio::test]
async fn given_a_won_record_when_the_retired_cluster_writes_before_the_retry_should_keep_the_stored_plans_and_report()
 {
    let topic = topic(TopicGeoMode::Geo);
    let prefix = topic.key.partition_prefix(0);
    let store = retired_store(prefix, false).await;
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let topics = [topic];
    let first = recovery
        .plan_and_fence(
            (&store, &layout()),
            &PeerLinks::default(),
            SUCCESSOR,
            IggyTimestamp::from(NOW),
            None,
            &topics,
        )
        .await
        .unwrap();
    assert!(first.is_some(), "the first attempt reports what it took");
    put_unproven_batches(&store, prefix, LEFT_THROUGH + 1, &[2, 3, 1]).await;
    let stored = objects(&store).await;
    let won = recovery
        .won_record(&store, &layout(), SUCCESSOR)
        .await
        .unwrap();
    assert!(won.is_some(), "the first attempt won the record");

    let retry = recovery
        .plan_and_fence(
            (&store, &layout()),
            &PeerLinks::default(),
            SUCCESSOR,
            IggyTimestamp::from(NOW + 1),
            won.as_ref(),
            &topics,
        )
        .await
        .unwrap();

    assert_eq!(objects(&store).await, stored);
    let json = |report: &RecoveryReport| serde_json::to_value(report).unwrap();
    assert_eq!(
        retry.as_ref().map(json),
        first.as_ref().map(json),
        "the retry returns the report of the attempt that won the record"
    );
}

/// A store that refuses the first put under one key, as one whose write of
/// the published report fails right after the record.
struct RefusesOnePut {
    inner: MemoryStore,
    key: String,
    refused: Cell<bool>,
}

impl ObjectStore for RefusesOnePut {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        if key == self.key && !self.refused.replace(true) {
            return Err(ObjectStoreError::InvalidRequest("refused".to_owned()));
        }
        self.inner.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        self.inner.head(key).await
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        self.inner.delete(keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        self.inner.list(request).await
    }
}

/// The publish of the report fails after the record. The retry, which plans
/// nothing again, publishes the copy that the first attempt staged before
/// the record, so the store never changes hands without the report.
#[compio::test]
async fn given_a_report_publish_that_failed_after_the_record_when_retrying_should_publish_the_staged_report()
 {
    let topic = topic(TopicGeoMode::Geo);
    let prefix = topic.key.partition_prefix(0);
    let store = RefusesOnePut {
        inner: retired_store(prefix, false).await,
        key: layout().recovery_report_key(RETIRED),
        refused: Cell::new(false),
    };
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let topics = [topic];
    let failed = recovery
        .plan_and_fence(
            (&store, &layout()),
            &PeerLinks::default(),
            SUCCESSOR,
            IggyTimestamp::from(NOW),
            None,
            &topics,
        )
        .await;
    assert!(failed.is_err(), "the publish fails after the record");
    let won = recovery
        .won_record(&store, &layout(), SUCCESSOR)
        .await
        .unwrap();
    assert!(won.is_some(), "the failed attempt won the record");

    let retry = recovery
        .plan_and_fence(
            (&store, &layout()),
            &PeerLinks::default(),
            SUCCESSOR,
            IggyTimestamp::from(NOW + 1),
            won.as_ref(),
            &topics,
        )
        .await
        .unwrap();

    let report = retry.expect("the retry returns the staged report");
    assert_eq!(report.successor_cluster_uid, format!("{SUCCESSOR:032x}"));
    assert_eq!(report.recovered_at, NOW);
    assert_eq!(report.partitions.len(), 1);
    assert_eq!(
        stored_report_successor(&store.inner).await,
        format!("{SUCCESSOR:032x}")
    );
}

/// A won record pins a topic that the retired cluster tombstoned since, and
/// its sweep deleted one object of the stored plan before it stopped. The
/// retry refuses to restore the topic, so the store never changes hands
/// with a log that cannot read some of its entries.
#[compio::test]
async fn given_a_tombstoned_pinned_topic_with_an_object_of_its_plan_gone_when_reading_the_topics_should_refuse()
 {
    let topic = topic(TopicGeoMode::Geo);
    let prefix = topic.key.partition_prefix(0);
    let store = retired_store(prefix, false).await;
    let manifest_segment = |object| {
        layout().long_term_key(&LongTermKey {
            prefix,
            start_offset: 0,
            end_offset: FLOOR,
            object,
        })
    };
    put(
        &store,
        &manifest_segment(SegmentObject::Log),
        b"the batches of the listed segment".to_vec(),
        UserMetadata::default(),
    )
    .await;
    put(
        &store,
        &manifest_segment(SegmentObject::Index),
        vec![0; INDEX_ENTRY_LEN],
        UserMetadata::default(),
    )
    .await;
    let object = TopicObject {
        key: topic.key,
        origin: "dc-a".to_owned(),
        cluster_uid: RETIRED,
        stream_name: topic.stream_name.clone(),
        topic_name: topic.topic_name.clone(),
        partition_count: 1,
        compression: TopicCompression::None,
        max_message_size: 1024,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        geo_mode: TopicGeoMode::Geo,
        created_at: 1,
        published_at: 2,
        state: TopicState::Live,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    };
    object.clone().put(&store, &layout()).await.unwrap();
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let first = recovery
        .plan_and_fence(
            (&store, &layout()),
            &PeerLinks::default(),
            SUCCESSOR,
            IggyTimestamp::from(NOW),
            None,
            &[topic],
        )
        .await
        .unwrap();
    assert!(first.is_some(), "the first attempt reports what it took");
    let won = recovery
        .won_record(&store, &layout(), SUCCESSOR)
        .await
        .unwrap();
    object
        .into_tombstone(NOW + 5)
        .put(&store, &layout())
        .await
        .unwrap();
    let whole = recovery
        .live_topics(&store, &layout(), won.as_ref())
        .await
        .unwrap();
    let gone = manifest_segment(SegmentObject::Index);
    let deleted = store.delete(std::slice::from_ref(&gone)).await.unwrap();
    assert!(deleted.failed.is_empty());

    let refused = recovery.live_topics(&store, &layout(), won.as_ref()).await;

    assert_eq!(whole.len(), 1);
    assert!(whole[0].deleted_at.is_some());
    assert!(
        matches!(
            &refused,
            Err(OriginRecoveryError::PinnedObjectGone { prefix: found, key })
                if *found == prefix && *key == gone
        ),
        "{refused:?}"
    );
}

/// The attempt that won the record ran a build that stages no report, and
/// its report names no moved positions. The retry still returns that report.
#[compio::test]
async fn given_a_won_report_that_names_no_moved_positions_when_retrying_should_return_it() {
    let store = retired_store(topic(TopicGeoMode::Geo).key.partition_prefix(0), false).await;
    let (_, partition) = recover(&store, TopicGeoMode::Geo).await;
    let recovery = OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: true,
        accept_link_loss: false,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    };
    let mut published = serde_json::to_value(RecoveryReport {
        retired_cluster_uid: format!("{RETIRED:032x}"),
        successor_cluster_uid: format!("{SUCCESSOR:032x}"),
        recovered_at: NOW,
        adopt_unproven: true,
        accept_link_loss: false,
        skipped_objects: Vec::new(),
        partitions: vec![partition],
        linked_partitions: Vec::new(),
    })
    .unwrap();
    let _: Option<serde_json::Value> = published["partitions"][0]
        .as_object_mut()
        .unwrap()
        .remove("positions_moved_back");
    put(
        &store,
        &layout().recovery_report_key(RETIRED),
        serde_json::to_vec(&published).unwrap(),
        UserMetadata::default(),
    )
    .await;

    let report = recovery
        .publish_won_report(&store, &layout(), SUCCESSOR)
        .await
        .unwrap()
        .expect("the retry returns the report of the attempt that won");

    assert_eq!(report.partitions.len(), 1);
    assert_eq!(report.partitions[0].positions_moved_back, 0);
}
