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

//! How a node stores its object of consumer positions: only over the one
//! that it stored last, as a primary stores a manifest, see
//! [`crate::manifest_publish`].

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use iggy_object_store::{
    GeoPosition, KeyLayout, MAX_POSITIONS_OBJECT_LEN, ObjectStore, ObjectStoreError,
    PositionHolder, PositionsKey, PositionsObject, PositionsObjectError, PutBody, PutMode,
    PutOptions,
};
use tracing::warn;

/// The most puts one [`PositionsPut::store`] sends.
const PUT_ATTEMPTS: usize = 3;

/// The positions of one log by partition id, then by holder.
pub type LogPositions = BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>;

/// What a node's object of a log holds, as the node stored it last.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredPositions {
    /// The etag of the object, `None` when the store's answer named none.
    pub etag: Option<String>,
    /// The positions of the partitions that the node led, also in an earlier
    /// run.
    pub partitions: LogPositions,
    /// Recently forgotten ended holders by partition id, published so peers
    /// can confirm drops even after this node forgets first.
    pub forgotten: LogPositions,
}

/// A node's object of a log, to store over the one that the node stored
/// last.
#[derive(Debug)]
pub struct PositionsPut {
    object: PositionsObject,
    body: Bytes,
    over: Option<String>,
    /// The partitions that this node leads or refreshes in this round. Their
    /// positions in `object` replace whatever the bucket holds, while any
    /// other hosted partition takes what a read back finds after a refused put.
    led: BTreeSet<u32>,
    /// When set, only partitions in this set may be merged back from an
    /// earlier object on retry; partitions no longer hosted by this node are
    /// dropped.
    hosted: Option<BTreeSet<u32>>,
}

impl PositionsPut {
    /// `over` is the etag of the object that the put replaces, `None` when
    /// this process stored none. Every partition in `object` counts as led in
    /// this round unless [`Self::with_led`] narrows the set.
    ///
    /// # Errors
    /// See [`PositionsObject::encode`].
    pub fn new(
        object: PositionsObject,
        over: Option<String>,
    ) -> Result<Self, PositionsObjectError> {
        let led = object.partitions.keys().copied().collect();
        Ok(Self {
            body: object.encode()?.into(),
            object,
            over,
            led,
            hosted: None,
        })
    }

    /// Name the partitions that this node leads in this round.
    #[must_use]
    pub fn with_led(mut self, led: BTreeSet<u32>) -> Self {
        self.led = led;
        self
    }

    /// Restrict retry merges to partitions this node still hosts, dropping
    /// partitions the node no longer hosts even if an earlier object held them.
    #[must_use]
    pub fn with_hosted(mut self, hosted: BTreeSet<u32>) -> Self {
        self.hosted = Some(hosted);
        self
    }

    /// The bytes of the encoded object.
    #[must_use]
    pub const fn body_len(&self) -> usize {
        self.body.len()
    }

    /// Store the object in the root of `layout`, only over the one that it
    /// was made to replace. So a put whose answer the node no longer waits
    /// for cannot replace a later one when it lands.
    ///
    /// A put that fails its condition reads the object that is there, takes
    /// over the partitions that this one does not name, and puts again. An
    /// earlier run of the node stored those, or a put whose answer was lost.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] when every put failed its
    /// condition, [`ObjectStoreError::Malformed`] when a later build wrote
    /// the object or the two together do not encode, and any other error of
    /// a read or a put.
    pub async fn store<S: ObjectStore>(
        self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<StoredPositions, ObjectStoreError> {
        let Self {
            mut object,
            mut body,
            mut over,
            led,
            hosted,
        } = self;
        let key = layout.positions_key(&object.key);
        for attempt in 0..PUT_ATTEMPTS {
            let options = PutOptions {
                mode: over.take().map_or(PutMode::IfAbsent, PutMode::IfMatch),
                crc32c: Some(crc32c::crc32c(&body)),
                ..PutOptions::default()
            };
            match store
                .put(&key, PutBody::from_bytes(body.clone()), &options)
                .await
            {
                Ok(stored) => {
                    return Ok(StoredPositions {
                        etag: stored.etag,
                        partitions: object.partitions,
                        forgotten: object.forgotten,
                    });
                }
                Err(ObjectStoreError::PreconditionFailed { .. }) => {
                    if attempt + 1 == PUT_ATTEMPTS {
                        return Err(ObjectStoreError::PreconditionFailed { key });
                    }
                }
                Err(error) => return Err(error),
            }
            let Some((etag, earlier_partitions, earlier_forgotten)) =
                read_earlier(store, &key, &object.key).await?
            else {
                continue;
            };
            over = Some(etag);
            let keep = |partition_id: u32| {
                !led.contains(&partition_id)
                    && hosted
                        .as_ref()
                        .is_none_or(|hosted| hosted.contains(&partition_id))
            };
            for (partition_id, positions) in earlier_partitions {
                if keep(partition_id) {
                    let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                        object.partitions.insert(partition_id, positions);
                }
            }
            for (partition_id, forgotten) in earlier_forgotten {
                if keep(partition_id) {
                    let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                        object.forgotten.insert(partition_id, forgotten);
                }
            }
            body = object
                .encode()
                .map_err(|error| ObjectStoreError::Malformed(error.to_string()))?
                .into();
        }
        Err(ObjectStoreError::PreconditionFailed { key })
    }
}

/// The etag and the positions of the object under `path`, no positions for
/// bytes that do not decode, and `None` when no object is there.
async fn read_earlier<S: ObjectStore>(
    store: &S,
    path: &str,
    key: &PositionsKey,
) -> Result<Option<(String, LogPositions, LogPositions)>, ObjectStoreError> {
    let max_len = MAX_POSITIONS_OBJECT_LEN as u64;
    let mut read = None;
    for _ in 0..2 {
        match store.get_range(path, 0..max_len + 1).await {
            Ok(range) => {
                read = Some(range);
                break;
            }
            Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
            // An empty object has no readable range, and only a head gives its
            // etag. If a concurrent put wrote bytes between the GET and the
            // HEAD, read the object again instead of pairing the new etag with
            // an empty map.
            Err(ObjectStoreError::InvalidRange { start: 0, .. }) => {
                let head = match store.head(path).await {
                    Ok(head) => head,
                    Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if head.size == 0 {
                    return Ok(Some((head.etag, LogPositions::new(), LogPositions::new())));
                }
            }
            Err(error) => return Err(error),
        }
    }
    let Some(read) = read else {
        return Err(ObjectStoreError::PreconditionFailed {
            key: path.to_owned(),
        });
    };
    if read.size > max_len {
        warn!(
            key = path,
            size = read.size,
            limit = MAX_POSITIONS_OBJECT_LEN,
            "replacing an oversized object of consumer positions"
        );
        return Ok(Some((read.etag, LogPositions::new(), LogPositions::new())));
    }
    match PositionsObject::decode_under(key, &read.bytes) {
        Ok(object) => Ok(Some((read.etag, object.partitions, object.forgotten))),
        // A later build wrote it, and this one must not drop what it holds.
        Err(error @ PositionsObjectError::UnsupportedVersion(_)) => {
            Err(ObjectStoreError::Malformed(error.to_string()))
        }
        Err(error) => {
            warn!(key = path, %error, "replacing a damaged object of consumer positions");
            Ok(Some((read.etag, LogPositions::new(), LogPositions::new())))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use futures::executor::block_on;
    use iggy_object_store::{
        DeleteOutcome, GeoLog, ListPage, ListRequest, MemoryStore, ObjectMeta, ObjectRange,
        PositionValue, PutOutcome, RecordingStore, StoreCall,
    };

    use super::*;

    #[test]
    fn given_an_object_of_an_earlier_run_when_storing_should_keep_the_partitions_it_does_not_name()
    {
        let bucket = Bucket::default();
        let _: StoredPositions = bucket
            .store(&[(0, 2), (2, 14)], None)
            .expect("the first run stores");

        let stored = bucket.store(&[(0, 7)], None).expect("the next run stores");

        assert_eq!(stored.partitions, positions(&[(0, 7), (2, 14)]));
        assert_eq!(bucket.positions(), positions(&[(0, 7), (2, 14)]));
    }

    #[test]
    fn given_the_etag_of_the_last_put_when_storing_should_not_read_the_object() {
        let bucket = Bucket::default();
        let last = bucket.store(&[(0, 2)], None).expect("the first put");
        let etag = last.etag.expect("the store names an etag");
        let before = bucket.store.calls().all().len();

        let _: StoredPositions = bucket
            .store(&[(0, 3)], Some(etag.clone()))
            .expect("the next put");

        assert_eq!(
            bucket.store.calls().all()[before..],
            [StoreCall::Put {
                key: bucket.path(),
                mode: PutMode::IfMatch(etag),
            }]
        );
    }

    #[test]
    fn given_a_later_put_when_an_earlier_one_lands_should_leave_the_object() {
        let bucket = Bucket::default();
        let base = bucket.store(&[(0, 9)], None).expect("the base").etag;
        let _: StoredPositions = bucket
            .store(&[(0, 29)], base.clone())
            .expect("the later put");

        let late = block_on(bucket.store.put(
            &bucket.path(),
            PutBody::from_bytes(object(&[(0, 19)]).encode().expect("the object encodes")),
            &PutOptions {
                mode: base.map_or(PutMode::IfAbsent, PutMode::IfMatch),
                ..PutOptions::default()
            },
        ));

        assert!(matches!(
            late,
            Err(ObjectStoreError::PreconditionFailed { .. })
        ));
        assert_eq!(bucket.positions(), positions(&[(0, 29)]));
    }

    #[test]
    fn given_an_object_deleted_since_the_last_put_when_storing_should_store_it_again() {
        let bucket = Bucket::default();
        let last = bucket.store(&[(0, 2)], None).expect("the first put");
        let deleted = block_on(bucket.store.delete(&[bucket.path()])).expect("the delete");
        assert!(deleted.failed.is_empty());

        let _: StoredPositions = bucket.store(&[(0, 3)], last.etag).expect("the next put");

        assert_eq!(bucket.positions(), positions(&[(0, 3)]));
    }

    #[test]
    fn given_a_damaged_or_empty_object_when_storing_should_replace_it() {
        let mut damaged = object(&[(0, 9)]).encode().expect("the object encodes");
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        for unreadable in [Vec::new(), damaged] {
            let bucket = Bucket::default();
            bucket.place(unreadable);

            let _: StoredPositions = bucket.store(&[(0, 3)], None).expect("the put");

            assert_eq!(bucket.positions(), positions(&[(0, 3)]));
        }
    }

    #[test]
    fn given_an_object_of_a_later_build_when_storing_should_leave_it() {
        let bucket = Bucket::default();
        let mut later = object(&[(0, 9)]).encode().expect("the object encodes");
        later[..8].copy_from_slice(b"IGGYPOS9");
        bucket.place(later.clone());

        let refused = bucket.store(&[(0, 3)], None);

        assert!(matches!(refused, Err(ObjectStoreError::Malformed(_))));
        let held = block_on(bucket.store.get_range(&bucket.path(), 0..u64::MAX));
        assert_eq!(held.expect("the object").bytes, later);
    }

    #[test]
    fn given_a_lost_answer_and_a_partition_no_longer_led_when_storing_should_keep_the_buckets_positions()
     {
        let bucket = Bucket::default();
        let initial = bucket
            .store(&[(0, 2), (2, 4)], None)
            .expect("the initial put");
        // Round 1 landed at the bucket with partition 2 at 14, but its answer
        // was lost, so the node still remembers `initial`.
        let _: StoredPositions = bucket
            .store(&[(0, 2), (2, 14)], initial.etag.clone())
            .expect("the put whose answer was lost");

        // The node no longer leads partition 2 and puts partition 0 at 7 over
        // the stale etag and stale cached copy of partition 2.
        let put = PositionsPut::new(object(&[(0, 7), (2, 4)]), initial.etag)
            .expect("the object encodes")
            .with_led(BTreeSet::from([0]));
        let stored = block_on(put.store(&bucket.store, &bucket.layout)).expect("the next put");

        assert_eq!(stored.partitions, positions(&[(0, 7), (2, 14)]));
        assert_eq!(bucket.positions(), positions(&[(0, 7), (2, 14)]));
    }

    #[test]
    fn given_a_put_between_get_and_head_when_storing_should_reread_and_keep_other_partitions() {
        struct RacingEmptyRead {
            inner: MemoryStore,
            inject_empty_range: Cell<bool>,
        }

        impl ObjectStore for RacingEmptyRead {
            async fn put(
                &self,
                key: &str,
                body: PutBody,
                options: &PutOptions,
            ) -> Result<PutOutcome, ObjectStoreError> {
                self.inner.put(key, body, options).await
            }

            async fn get_range(
                &self,
                key: &str,
                range: std::ops::Range<u64>,
            ) -> Result<ObjectRange, ObjectStoreError> {
                if self.inject_empty_range.replace(false) {
                    return Err(ObjectStoreError::InvalidRange {
                        key: key.to_owned(),
                        start: 0,
                        end: 0,
                    });
                }
                self.inner.get_range(key, range).await
            }

            async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
                self.inner.head(key).await
            }

            async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
                self.inner.list(request).await
            }

            async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
                self.inner.delete(keys).await
            }
        }

        let layout = KeyLayout::new("iggy").expect("a valid root");
        let store = RacingEmptyRead {
            inner: MemoryStore::default(),
            inject_empty_range: Cell::new(true),
        };
        let initial = PositionsPut::new(object(&[(0, 2), (2, 14)]), None).expect("encodes");
        let _: StoredPositions = block_on(initial.store(&store.inner, &layout)).expect("initial");

        // Second run has no etag, hits PreconditionFailed, first GET simulates
        // InvalidRange(0, 0), HEAD sees the nonzero object written in between,
        // and the reread preserves partition 2.
        let next = PositionsPut::new(object(&[(0, 7)]), None).expect("encodes");
        let stored = block_on(next.store(&store, &layout)).expect("stores");

        assert_eq!(stored.partitions, positions(&[(0, 7), (2, 14)]));
    }

    /// The bucket of one node, which stores the positions of one log.
    struct Bucket {
        store: RecordingStore<MemoryStore>,
        layout: KeyLayout,
    }

    impl Default for Bucket {
        fn default() -> Self {
            Self {
                store: RecordingStore::new(MemoryStore::default()),
                layout: KeyLayout::new("iggy").expect("a valid root"),
            }
        }
    }

    impl Bucket {
        fn path(&self) -> String {
            self.layout.positions_key(&key())
        }

        fn store(
            &self,
            offsets: &[(u32, u64)],
            over: Option<String>,
        ) -> Result<StoredPositions, ObjectStoreError> {
            let put = PositionsPut::new(object(offsets), over).expect("the object encodes");
            block_on(put.store(&self.store, &self.layout))
        }

        fn place(&self, bytes: Vec<u8>) {
            let path = self.path();
            let options = PutOptions::default();
            let placed = self.store.put(&path, PutBody::from_bytes(bytes), &options);
            let _: PutOutcome = block_on(placed).expect("the object is there");
        }

        fn positions(&self) -> LogPositions {
            let read = block_on(self.store.get_range(&self.path(), 0..u64::MAX));
            PositionsObject::decode_under(&key(), &read.expect("the object").bytes)
                .expect("the object decodes")
                .partitions
        }
    }

    fn key() -> PositionsKey {
        PositionsKey {
            log: GeoLog {
                origin: "dc-a".to_owned(),
                stream_id: 1,
                topic_id: 2,
                created_revision: 9,
            },
            replica: 0,
        }
    }

    fn object(offsets: &[(u32, u64)]) -> PositionsObject {
        PositionsObject {
            key: key(),
            published_at: 0,
            partitions: positions(offsets),
            forgotten: BTreeMap::new(),
        }
    }

    /// A consumer group at an offset on each partition.
    fn positions(offsets: &[(u32, u64)]) -> LogPositions {
        offsets
            .iter()
            .map(|(partition_id, offset)| {
                let position = GeoPosition {
                    reset: 0,
                    value: PositionValue::Offset(*offset),
                };
                let holder = PositionHolder::Group("billing".to_owned());
                (*partition_id, BTreeMap::from([(holder, position)]))
            })
            .collect()
    }
}
