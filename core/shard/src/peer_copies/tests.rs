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

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::executor::block_on;
use futures::future::LocalBoxFuture;
use iggy_object_store::{
    CopiedObject, CopySource, InlineTierExecutor, KeyLayout, LongTermKey, ManifestSegment,
    MemoryStore, ObjectPrefix, ObjectStore, ObjectStoreError, PartitionManifest, PutBody,
    PutOptions, SEGMENT_HASH_LEN, SegmentObject, TierExecutor, TierJobHandle, TierJobRequest,
    TierScope, TierScopeToken,
};
use partitions::{ReadCache, RemoteObjects, RemoteSegments, StoreSlot};

use super::*;

const PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 7,
    topic_id: 3,
    partition_id: 1,
    created_revision: 41,
};

const HOUR: u64 = 3_600_000_000;

fn peer_root() -> KeyLayout {
    KeyLayout::new("dc-a").unwrap()
}

fn own_root() -> KeyLayout {
    KeyLayout::new("dc-b").unwrap()
}

fn copy_root() -> KeyLayout {
    own_root().peer_copy_root("dc-a").unwrap()
}

/// The bytes of the `.log` of the segment from `start` to `end`.
fn log_bytes(start: u64, end: u64) -> Bytes {
    Bytes::from(format!("log {start}-{end} ").repeat(64))
}

fn index_bytes(start: u64) -> Bytes {
    Bytes::from(vec![u8::try_from(start % 251).unwrap(); 32])
}

fn segment(start: u64, end: u64) -> ManifestSegment {
    let log = log_bytes(start, end);
    ManifestSegment {
        start_offset: start,
        end_offset: end,
        start_timestamp: start,
        end_timestamp: end,
        max_timestamp: end,
        size: log.len() as u64,
        crc32c: crc32c::crc32c(&log),
        hash: [0; SEGMENT_HASH_LEN],
    }
}

fn manifest(trim_point: Option<u64>, segments: &[(u64, u64)]) -> PartitionManifest {
    let segments: Vec<_> = segments
        .iter()
        .map(|(start, end)| segment(*start, *end))
        .collect();
    PartitionManifest {
        prefix: PREFIX,
        published_at: 5,
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point,
        segments_keyed_by_both_offsets: true,
        segments,
    }
}

fn key(layout: &KeyLayout, start: u64, end: u64, object: SegmentObject) -> String {
    layout.long_term_key(&LongTermKey {
        prefix: PREFIX,
        start_offset: start,
        end_offset: end,
        object,
    })
}

/// The peer's store with the objects of `segments`.
fn peer_with(segments: &[(u64, u64)]) -> Rc<MemoryStore> {
    let store = MemoryStore::new();
    for (start, end) in segments {
        for (object, bytes) in [
            (SegmentObject::Log, log_bytes(*start, *end)),
            (SegmentObject::Index, index_bytes(*start)),
        ] {
            block_on(store.put(
                &key(&peer_root(), *start, *end, object),
                PutBody::from_bytes(bytes),
                &PutOptions::default(),
            ))
            .unwrap();
        }
    }
    Rc::new(store)
}

/// This cluster's store, which records its puts, copies and deletes and
/// refuses the puts of keys that end with `refuse`. It copies inside itself
/// from `copies_from` when that is set, fails such a copy with `copy_error`
/// when that is set, and reports the CRC32C that `copy_crc32c` says.
#[derive(Default)]
struct Bucket {
    store: Rc<MemoryStore>,
    refuse: RefCell<Option<&'static str>>,
    puts: RefCell<Vec<String>>,
    deletes: RefCell<Vec<String>>,
    copies_from: RefCell<Option<Rc<MemoryStore>>>,
    copy_error: Cell<Option<fn() -> ObjectStoreError>>,
    copy_crc32c: Cell<Reported>,
    copies: RefCell<Vec<String>>,
}

impl Bucket {
    fn manifest(&self) -> Option<PartitionManifest> {
        block_on(self.get(
            &copy_root().manifest_key(&PREFIX),
            &TierScope::new().token(),
        ))
        .unwrap()
        .map(|bytes| PartitionManifest::decode(&bytes).unwrap())
    }

    fn holds(&self, start: u64, end: u64, object: SegmentObject) -> Option<Bytes> {
        let key = key(&copy_root(), start, end, object);
        block_on(ObjectStore::get_range(&*self.store, &key, 0..u64::MAX))
            .ok()
            .map(|range| range.bytes)
    }
}

impl PeerCopyStore for Bucket {
    fn layout(&self) -> &KeyLayout {
        unreachable!("a pass takes its roots from its input")
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>> {
        async move {
            match ObjectStore::get_range(&*self.store, key, 0..u64::MAX).await {
                Ok(range) => Ok(Some(range.bytes)),
                Err(ObjectStoreError::NotFound { .. }) => Ok(None),
                Err(error) => Err(error),
            }
        }
        .boxed_local()
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        crc32c: Option<u32>,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            if self
                .refuse
                .borrow()
                .is_some_and(|refused| key.ends_with(refused))
            {
                return Err(ObjectStoreError::Unavailable("refused".to_owned()));
            }
            let options = PutOptions {
                crc32c,
                ..PutOptions::default()
            };
            ObjectStore::put(&*self.store, key, body, &options).await?;
            self.puts.borrow_mut().push(key.to_owned());
            Ok(())
        }
        .boxed_local()
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Vec<String>, ObjectStoreError>> {
        async move {
            Ok(self
                .store
                .keys()
                .into_iter()
                .filter(|key| key.starts_with(prefix))
                .collect())
        }
        .boxed_local()
    }

    fn delete<'a>(
        &'a self,
        keys: &'a [String],
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            let outcome = ObjectStore::delete(&*self.store, keys).await?;
            assert!(outcome.is_complete());
            self.deletes.borrow_mut().extend_from_slice(keys);
            Ok(())
        }
        .boxed_local()
    }

    fn reads(
        &self,
        layout: KeyLayout,
        _cache: Option<&Rc<ReadCache>>,
        _slot: StoreSlot,
    ) -> RemoteSegments {
        RemoteSegments::new(Rc::clone(&self.store) as Rc<dyn RemoteObjects>, layout)
    }

    fn copy<'a>(
        &'a self,
        source: &'a CopySource,
        from: &'a str,
        to: &'a str,
        _size: u64,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<CopiedObject, ObjectStoreError>> {
        async move {
            assert_eq!(*source, peer_source());
            self.copies.borrow_mut().push(to.to_owned());
            if let Some(error) = self.copy_error.get() {
                return Err(error());
            }
            let Some(peer) = self.copies_from.borrow().clone() else {
                return Err(iggy_object_store::copies_unsupported());
            };
            let bytes = ObjectStore::get_range(&*peer, from, 0..u64::MAX)
                .await?
                .bytes;
            let crc32c = crc32c::crc32c(&bytes);
            ObjectStore::put(
                &*self.store,
                to,
                PutBody::from_bytes(bytes),
                &PutOptions::default(),
            )
            .await?;
            Ok(CopiedObject {
                crc32c: match self.copy_crc32c.get() {
                    Reported::Actual => Some(crc32c),
                    Reported::Value(value) => Some(value),
                    Reported::Nothing => None,
                },
            })
        }
        .boxed_local()
    }
}

/// The CRC32C that [`Bucket`] reports for a copy inside it.
#[derive(Debug, Clone, Copy, Default)]
enum Reported {
    /// The CRC32C of the bytes it copied.
    #[default]
    Actual,
    Value(u32),
    Nothing,
}

fn peer_source() -> CopySource {
    CopySource::S3 {
        endpoint: "https://s3.eu-central-1.amazonaws.com".to_owned(),
        bucket: "dc-a".to_owned(),
    }
}

struct Pass {
    wanted: PartitionManifest,
    held: Option<PartitionManifest>,
    pending: Vec<PendingDelete>,
    now: u64,
    grace: Duration,
    server_side: ServerSideCopy,
}

impl Pass {
    /// A pass whose store copies nothing inside itself, as a directory.
    fn of(wanted: PartitionManifest) -> Self {
        Self {
            wanted,
            held: None,
            pending: Vec::new(),
            now: 10 * HOUR,
            grace: Duration::from_hours(1),
            server_side: ServerSideCopy::Skip(CopyFallback::Unsupported),
        }
    }

    /// A pass that tries copies inside the store first.
    fn server_side(wanted: PartitionManifest) -> Self {
        Self {
            server_side: ServerSideCopy::Try(peer_source()),
            ..Self::of(wanted)
        }
    }

    /// The next pass of the same primary after `outcome`, at `now`,
    /// towards `wanted`.
    fn after(outcome: &CopyPassOutcome, wanted: PartitionManifest, now: u64) -> Self {
        Self {
            wanted,
            held: outcome.held.clone(),
            pending: outcome.pending.clone(),
            now,
            grace: Duration::from_hours(1),
            server_side: ServerSideCopy::Skip(CopyFallback::Unsupported),
        }
    }

    fn run(self, own: &Bucket, peer: Option<&Rc<MemoryStore>>) -> CopyPassOutcome {
        let pass = CopyPass {
            peer_root: peer_root(),
            copy_root: copy_root(),
            wanted: self.wanted,
            held: self.held,
            pending: self.pending,
            now: self.now,
            grace: self.grace,
            segments_per_pass: SEGMENTS_PER_PASS,
            server_side: self.server_side,
        };
        let peer = peer.map(|peer| Rc::clone(peer) as Rc<dyn RemoteObjects>);
        block_on(pass.run(own, peer, &TierScope::new().token()))
    }
}

#[test]
fn given_published_segments_when_copying_should_store_each_before_the_manifest_lists_it() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let outcome = Pass::of(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 2);
    assert_eq!(own.manifest().as_ref(), Some(&wanted));
    assert_eq!(outcome.held.as_ref(), Some(&wanted));
    assert_eq!(own.holds(0, 9, SegmentObject::Log), Some(log_bytes(0, 9)));
    assert_eq!(
        own.holds(10, 19, SegmentObject::Index),
        Some(index_bytes(10))
    );
    let manifest_key = copy_root().manifest_key(&PREFIX);
    assert_eq!(
        *own.puts.borrow(),
        [
            key(&copy_root(), 0, 9, SegmentObject::Index),
            key(&copy_root(), 0, 9, SegmentObject::Log),
            manifest_key.clone(),
            key(&copy_root(), 10, 19, SegmentObject::Index),
            key(&copy_root(), 10, 19, SegmentObject::Log),
            manifest_key,
        ]
    );
}

#[test]
fn given_a_copy_that_holds_every_segment_when_passing_again_should_put_nothing() {
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9)]);
    let first = Pass::of(wanted.clone()).run(&own, Some(&peer));
    own.puts.borrow_mut().clear();

    let again = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));
    // A new primary reads the copy manifest and copies nothing either.
    let new_primary = Pass::of(wanted).run(&own, Some(&peer));

    assert_eq!(again.copied_segments, 0);
    assert_eq!(new_primary.copied_segments, 0);
    assert!(new_primary.pending.is_empty(), "{:?}", new_primary.pending);
    assert!(own.puts.borrow().is_empty(), "{:?}", own.puts.borrow());
}

#[test]
fn given_a_crash_between_the_objects_and_the_manifest_when_a_new_primary_passes_should_copy_again_and_list_only_what_it_stored()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    *own.refuse.borrow_mut() = Some("manifest.bin");

    let crashed = Pass::of(wanted.clone()).run(&own, Some(&peer));

    assert!(crashed.error.is_some());
    assert_eq!(own.manifest(), None, "no manifest lists what it stored");
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    *own.refuse.borrow_mut() = None;
    let recovered = Pass::of(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(recovered.error, None);
    assert_eq!(own.manifest(), Some(wanted));
    assert!(
        recovered.pending.is_empty(),
        "the objects it found unlisted are listed now: {:?}",
        recovered.pending
    );
}

#[test]
fn given_a_put_of_an_object_that_fails_when_copying_should_list_nothing_of_its_segment() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    *own.refuse.borrow_mut() = Some("00000000000000000019.log");

    let outcome = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));

    assert!(outcome.error.is_some());
    assert_eq!(own.manifest(), Some(manifest(None, &[(0, 9)])));
}

#[test]
fn given_a_peer_object_that_differs_from_its_manifest_when_copying_should_store_none_of_it() {
    let peer = peer_with(&[(0, 9)]);
    block_on(peer.put(
        &key(&peer_root(), 0, 9, SegmentObject::Log),
        PutBody::from_bytes(log_bytes(1, 9)),
        &PutOptions::default(),
    ))
    .unwrap();
    let own = Bucket::default();

    let outcome = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));

    assert!(outcome.error.is_some());
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
    assert_eq!(own.manifest(), None);
}

#[test]
fn given_a_peer_trim_when_passing_should_drop_the_segment_first_and_delete_it_after_the_grace() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let trimmed = manifest(Some(9), &[(10, 19)]);

    let dropped = Pass::after(&first, trimmed.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(own.manifest(), Some(trimmed.clone()));
    assert_eq!(
        dropped.deleted, 0,
        "polls planned before the trim may read it"
    );
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    let later = Pass::after(&dropped, trimmed, 11 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(later.deleted, 2);
    assert_eq!(later.pending, []);
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
    assert_eq!(own.holds(0, 9, SegmentObject::Index), None);
    assert!(own.holds(10, 19, SegmentObject::Log).is_some());
}

#[test]
fn given_a_retired_peer_when_its_retention_expires_segments_should_delete_their_copies_without_reading_the_peer()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let expired = manifest(Some(9), &[(10, 19)]);

    let dropped = Pass::after(&first, expired.clone(), 10 * HOUR + 1).run(&own, None);
    let deleted = Pass::after(&dropped, expired.clone(), 12 * HOUR).run(&own, None);

    assert_eq!(own.manifest(), Some(expired));
    assert_eq!(deleted.deleted, 2);
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
}

#[test]
fn given_a_retired_peer_when_passing_should_copy_nothing_new() {
    let own = Bucket::default();

    let outcome = Pass::of(manifest(None, &[(0, 9)])).run(&own, None);

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 0);
    assert_eq!(own.manifest(), None);
}

#[test]
fn given_a_manifest_another_primary_stored_late_when_deleting_should_store_its_own_first() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let trimmed = manifest(Some(9), &[(10, 19)]);
    let dropped = Pass::after(&first, trimmed.clone(), 10 * HOUR + 1).run(&own, Some(&peer));
    // The pass of an earlier primary ends late and lists the dropped
    // segment again.
    block_on(own.put(
        &copy_root().manifest_key(&PREFIX),
        PutBody::from_bytes(manifest(None, &[(0, 9), (10, 19)]).encode()),
        None,
        &TierScope::new().token(),
    ))
    .unwrap();

    let deleted = Pass::after(&dropped, trimmed.clone(), 12 * HOUR).run(&own, Some(&peer));

    assert_eq!(deleted.deleted, 2);
    assert_eq!(
        own.manifest(),
        Some(trimmed),
        "no manifest lists a deleted object"
    );
}

#[test]
fn given_a_merge_that_replaces_copied_segments_when_passing_should_copy_the_merged_one_and_drop_the_sources()
 {
    let peer = peer_with(&[(0, 9), (10, 19), (0, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let merged = manifest(None, &[(0, 19)]);

    let outcome = Pass::after(&first, merged.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.copied_segments, 1);
    assert_eq!(own.manifest(), Some(merged));
    assert_eq!(outcome.pending.len(), 4, "both sources wait out the grace");
}

/// One executor over one memory store for every job.
#[derive(Clone)]
struct Shared(Rc<InlineTierExecutor<MemoryStore>>);

impl TierExecutor for Shared {
    type Store = MemoryStore;

    fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        self.0.submit(request, job)
    }
}

#[test]
fn given_the_tier_service_store_when_copying_should_read_back_the_copy_manifest_it_stored() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = ExecutorPeerCopyStore::new(
        Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new()))),
        own_root(),
    );
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    let pass = CopyPass {
        peer_root: peer_root(),
        copy_root: copy_root(),
        wanted,
        held: None,
        pending: Vec::new(),
        now: 10 * HOUR,
        grace: Duration::ZERO,
        segments_per_pass: 1,
        server_side: ServerSideCopy::Try(peer_source()),
    };
    let scope = TierScope::new();
    let token = scope.token();

    let outcome = block_on(pass.run(&own, Some(peer as Rc<dyn RemoteObjects>), &token));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 1, "one segment a pass");
    assert_eq!(
        outcome.refused,
        Some(CopyFallback::Unsupported),
        "a memory store copies nothing inside itself"
    );
    assert_eq!(outcome.streamed_objects, 2);
    let stored = block_on(own.get(&copy_root().manifest_key(&PREFIX), &token))
        .unwrap()
        .unwrap();
    assert_eq!(
        PartitionManifest::decode(&stored).unwrap(),
        manifest(None, &[(0, 9)])
    );
    let listed = block_on(own.list(&copy_root().incarnation_prefix(&PREFIX), &token)).unwrap();
    assert_eq!(listed.len(), 2);
    block_on(own.delete(&listed, &token)).unwrap();
    assert_eq!(
        block_on(own.list(&copy_root().incarnation_prefix(&PREFIX), &token)).unwrap(),
        Vec::<String>::new()
    );
}

fn target() -> PeerCopyTarget {
    PeerCopyTarget {
        namespace: server_common::sharding::IggyNamespace::new(1, 1, 0),
        created_revision: 9,
        origin: "dc-a".to_owned(),
        message_expiry: iggy_common::IggyExpiry::NeverExpire,
        max_bytes: None,
    }
}

#[test]
fn given_a_segment_whose_copy_keeps_failing_when_observed_past_the_bound_should_expose_it_once() {
    let bound = u64::try_from(COPY_STALL_BOUND.as_micros()).unwrap();
    let mut copy = CopiedPartition::of(&target());
    copy.held = Some(manifest(None, &[(0, 9)]));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    assert_eq!(copy.observe(&wanted, HOUR), []);
    assert_eq!(copy.observe(&wanted, HOUR + bound - 1), []);
    assert_eq!(copy.observe(&wanted, HOUR + bound), [(10, 19)]);
    assert_eq!(copy.observe(&wanted, HOUR + 2 * bound), [], "counted once");
    assert_eq!(copy.exposed, BTreeSet::from([(10, 19)]));

    copy.held = Some(wanted.clone());
    assert_eq!(copy.observe(&wanted, HOUR + 3 * bound), []);
    assert!(
        copy.exposed.is_empty(),
        "the copy serves it once it holds it"
    );
    assert!(copy.waiting.is_empty());
}

#[test]
fn given_a_manifest_read_and_a_newer_one_committed_when_choosing_the_source_should_follow_the_newer()
 {
    let mut copy = CopiedPartition::of(&target());
    let older = manifest(None, &[(0, 9)]);
    let newer = manifest(None, &[(0, 9), (10, 19)]);

    copy.read = Some(newer.clone());
    assert_eq!(
        copy.source(Some(&older)),
        Some(&newer),
        "read, not committed yet"
    );
    copy.read = Some(older);
    assert_eq!(copy.source(Some(&newer)), Some(&newer));
    copy.read = None;
    assert_eq!(copy.source(None), None);
}

fn server_side_bucket(peer: &Rc<MemoryStore>) -> Bucket {
    let own = Bucket::default();
    *own.copies_from.borrow_mut() = Some(Rc::clone(peer));
    own
}

#[test]
fn given_a_store_that_copies_inside_itself_when_copying_should_stream_nothing_through_the_node() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let outcome = Pass::server_side(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 2);
    assert_eq!(outcome.server_side_objects, 4);
    assert_eq!(outcome.streamed_objects, 0);
    assert_eq!((outcome.refused, outcome.fallback), (None, None));
    let manifest_key = copy_root().manifest_key(&PREFIX);
    assert_eq!(
        *own.puts.borrow(),
        [manifest_key.clone(), manifest_key],
        "only the manifests pass through the node"
    );
    assert_eq!(
        *own.copies.borrow(),
        [
            key(&copy_root(), 0, 9, SegmentObject::Index),
            key(&copy_root(), 0, 9, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Index),
            key(&copy_root(), 10, 19, SegmentObject::Log),
        ],
        "each object is stored before the manifest that lists it"
    );
    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(
        own.holds(10, 19, SegmentObject::Log),
        Some(log_bytes(10, 19))
    );
}

/// The pass asks once and streams the rest, and the shard remembers the
/// refusal for the passes after it.
#[test]
fn given_a_store_that_refuses_a_copy_inside_it_when_copying_should_stream_every_object_and_report_it()
 {
    let cases: [(fn() -> ObjectStoreError, CopyFallback); 3] = [
        (
            || ObjectStoreError::Auth("403 AccessDenied".to_owned()),
            CopyFallback::Denied,
        ),
        (
            || ObjectStoreError::Unsupported("501 NotImplemented".to_owned()),
            CopyFallback::Unsupported,
        ),
        (
            || ObjectStoreError::InvalidRequest("400 InvalidArgument".to_owned()),
            CopyFallback::Refused,
        ),
    ];
    for (refusal, fallback) in cases {
        let peer = peer_with(&[(0, 9), (10, 19)]);
        let own = server_side_bucket(&peer);
        own.copy_error.set(Some(refusal));
        let wanted = manifest(None, &[(0, 9), (10, 19)]);

        let outcome = Pass::server_side(wanted.clone()).run(&own, Some(&peer));

        assert_eq!(outcome.error, None);
        assert_eq!(outcome.refused, Some(fallback));
        assert_eq!(outcome.fallback, Some(fallback));
        assert_eq!(own.copies.borrow().len(), 1, "asked once");
        assert_eq!(outcome.streamed_objects, 4);
        assert_eq!(outcome.server_side_objects, 0);
        assert_eq!(own.manifest(), Some(wanted));
        assert_eq!(own.holds(0, 9, SegmentObject::Log), Some(log_bytes(0, 9)));
    }
}

#[test]
fn given_a_copy_inside_the_store_that_fails_for_now_when_copying_should_stop_the_pass_without_streaming()
 {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    own.copy_error
        .set(Some(|| ObjectStoreError::Unavailable("503".to_owned())));

    let failed = Pass::server_side(manifest(None, &[(0, 9)])).run(&own, Some(&peer));

    assert!(failed.error.is_some());
    assert_eq!(failed.refused, None, "a retry may succeed");
    assert_eq!(failed.streamed_objects, 0);
    assert!(own.puts.borrow().is_empty());
    assert_eq!(own.manifest(), None);
}

#[test]
fn given_a_copy_inside_the_store_of_another_crc32c_when_copying_should_delete_it_and_list_nothing_until_a_retry_matches()
 {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    let wanted = manifest(None, &[(0, 9)]);
    own.copy_crc32c
        .set(Reported::Value(wanted.segments[0].crc32c ^ 1));
    let log = key(&copy_root(), 0, 9, SegmentObject::Log);

    let failed = Pass::server_side(wanted.clone()).run(&own, Some(&peer));

    assert!(
        failed.error.as_deref().unwrap().contains("CRC32C"),
        "{failed:?}"
    );
    assert_eq!(failed.refused, None, "a retry may copy it right");
    assert_eq!(own.deletes.borrow().as_slice(), std::slice::from_ref(&log));
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
    assert_eq!(own.manifest(), None);
    assert!(failed.pending.iter().any(|pending| pending.key == log));

    own.copy_crc32c.set(Reported::Actual);
    let retried = Pass::after(&failed, wanted.clone(), 10 * HOUR + 1);
    let retried = Pass {
        server_side: ServerSideCopy::Try(peer_source()),
        ..retried
    }
    .run(&own, Some(&peer));

    assert_eq!(retried.error, None);
    assert_eq!(own.manifest(), Some(wanted));
    assert!(retried.pending.is_empty(), "{:?}", retried.pending);
}

#[test]
fn given_a_copy_inside_the_store_without_a_crc32c_when_copying_should_stream_the_log_to_check_it() {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    own.copy_crc32c.set(Reported::Nothing);
    let wanted = manifest(None, &[(0, 9)]);

    let outcome = Pass::server_side(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.refused, Some(CopyFallback::NoChecksum));
    assert_eq!(
        (outcome.server_side_objects, outcome.streamed_objects),
        (1, 1),
        "the index needs no CRC32C, the log is streamed and checked"
    );
    assert_eq!(
        *own.puts.borrow(),
        [
            key(&copy_root(), 0, 9, SegmentObject::Log),
            copy_root().manifest_key(&PREFIX)
        ]
    );
    assert_eq!(own.manifest(), Some(wanted));
}

#[test]
fn given_a_store_that_copies_nothing_inside_itself_when_copying_should_stream_without_asking() {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);

    let outcome = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert!(own.copies.borrow().is_empty());
    assert_eq!(outcome.refused, None);
    assert_eq!(outcome.fallback, Some(CopyFallback::Unsupported));
    assert_eq!(outcome.streamed_objects, 2);
}

#[test]
fn given_a_refusal_when_choosing_how_the_next_passes_copy_should_stream_until_the_retry() {
    let copies = PeerCopies::default();
    let retry = u64::try_from(SERVER_SIDE_COPY_RETRY.as_micros()).unwrap();
    let source = peer_source();

    assert_eq!(
        copies.server_side("dc-a", None, HOUR),
        ServerSideCopy::Skip(CopyFallback::Unsupported)
    );
    assert_eq!(
        copies.server_side("dc-a", Some(&source), HOUR),
        ServerSideCopy::Try(source.clone())
    );
    assert!(copies.refused("dc-a", CopyFallback::Denied, HOUR));
    assert!(
        !copies.refused("dc-a", CopyFallback::Denied, HOUR + 1),
        "a pass that ran beside it met the same refusal"
    );

    assert_eq!(
        copies.server_side("dc-a", Some(&source), HOUR + 2),
        ServerSideCopy::Skip(CopyFallback::Denied)
    );
    assert_eq!(
        copies.server_side("dc-c", Some(&source), HOUR + 2),
        ServerSideCopy::Try(source.clone()),
        "per peer"
    );
    assert_eq!(
        copies.server_side("dc-a", Some(&source), HOUR + 1 + retry),
        ServerSideCopy::Try(source.clone())
    );
    assert!(copies.refused("dc-a", CopyFallback::Denied, HOUR + 1 + retry));
}
