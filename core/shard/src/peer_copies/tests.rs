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

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::executor::block_on;
use futures::future::LocalBoxFuture;
use iggy_object_store::{
    InlineTierExecutor, KeyLayout, LongTermKey, ManifestSegment, MemoryStore, ObjectPrefix,
    ObjectStore, ObjectStoreError, PartitionManifest, PutBody, PutMode, PutOptions,
    SEGMENT_HASH_LEN, SegmentObject, TierExecutor, TierJobHandle, TierJobRequest, TierScope,
    TierScopeToken,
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

/// The keys of segment objects in `keys`, without the versions of the copy
/// manifest.
fn objects<'a>(keys: impl IntoIterator<Item = &'a String>) -> Vec<&'a str> {
    keys.into_iter()
        .filter(|key| copy_root().parse_manifest_version_key(key).is_none())
        .map(String::as_str)
        .collect()
}

/// This cluster's store, which records its puts and deletes and refuses the
/// puts of keys that end with `refuse`.
#[derive(Default)]
struct Bucket {
    store: Rc<MemoryStore>,
    refuse: RefCell<Option<&'static str>>,
    puts: RefCell<Vec<String>>,
    deletes: RefCell<Vec<String>>,
}

impl Bucket {
    /// The current version of the copy manifest and its number.
    fn current(&self) -> Option<(u64, PartitionManifest)> {
        let (version, key) = self
            .store
            .keys()
            .into_iter()
            .filter_map(|key| {
                copy_root()
                    .parse_manifest_version_key(&key)
                    .map(|(_, version)| (version, key))
            })
            .max()?;
        let bytes = block_on(self.get(&key, &TierScope::new().token()))
            .unwrap()
            .unwrap();
        Some((version, PartitionManifest::decode(&bytes).unwrap()))
    }

    fn manifest(&self) -> Option<PartitionManifest> {
        self.current().map(|(_, manifest)| manifest)
    }

    /// Store `manifest` as `version` of the copy manifest, as another
    /// primary would.
    fn store_version(
        &self,
        version: u64,
        manifest: &PartitionManifest,
    ) -> Result<(), ObjectStoreError> {
        block_on(self.create(
            &copy_root().manifest_version_key(&PREFIX, version),
            PutBody::from_bytes(manifest.encode()),
            &TierScope::new().token(),
        ))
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

    fn create<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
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
                mode: PutMode::IfAbsent,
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
}

struct Pass {
    wanted: PartitionManifest,
    /// The committed peer manifest, the wanted one unless a test says
    /// otherwise.
    committed: Option<PartitionManifest>,
    held: Option<HeldCopy>,
    pending: Vec<PendingDelete>,
    failing: BTreeMap<(u64, u64), u64>,
    now: u64,
    grace: Duration,
    budget: usize,
}

impl Pass {
    fn of(wanted: PartitionManifest) -> Self {
        Self {
            committed: Some(wanted.clone()),
            wanted,
            held: None,
            pending: Vec::new(),
            failing: BTreeMap::new(),
            now: 10 * HOUR,
            grace: Duration::from_hours(1),
            budget: SEGMENTS_PER_PASS,
        }
    }

    /// The next pass of the same primary after `outcome`, at `now`,
    /// towards `wanted`.
    fn after(outcome: &CopyPassOutcome, wanted: PartitionManifest, now: u64) -> Self {
        Self {
            committed: Some(wanted.clone()),
            wanted,
            held: outcome.held.clone(),
            pending: outcome.pending.clone(),
            failing: outcome.failed.iter().map(|segment| (*segment, 0)).collect(),
            now,
            grace: Duration::from_hours(1),
            budget: SEGMENTS_PER_PASS,
        }
    }

    fn run(self, own: &Bucket, peer: Option<&Rc<MemoryStore>>) -> CopyPassOutcome {
        let pass = CopyPass {
            peer_root: peer_root(),
            copy_root: copy_root(),
            wanted: self.wanted,
            committed: self.committed,
            held: self.held,
            pending: self.pending,
            failing: self.failing,
            now: self.now,
            grace: self.grace,
            segments_per_pass: self.budget,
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
    assert_eq!(
        outcome.held.as_ref().map(|held| &held.manifest),
        Some(&wanted)
    );
    assert_eq!(own.holds(0, 9, SegmentObject::Log), Some(log_bytes(0, 9)));
    assert_eq!(
        own.holds(10, 19, SegmentObject::Index),
        Some(index_bytes(10))
    );
    let version = |version| copy_root().manifest_version_key(&PREFIX, version);
    assert_eq!(
        *own.puts.borrow(),
        [
            version(1),
            key(&copy_root(), 0, 9, SegmentObject::Index),
            key(&copy_root(), 0, 9, SegmentObject::Log),
            version(2),
            key(&copy_root(), 10, 19, SegmentObject::Index),
            key(&copy_root(), 10, 19, SegmentObject::Log),
            version(3),
        ],
        "a version that lists nothing comes before the first object"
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
    assert_eq!(
        objects(new_primary.pending.iter().map(|pending| &pending.key)),
        Vec::<&str>::new()
    );
    assert!(own.puts.borrow().is_empty(), "{:?}", own.puts.borrow());
}

#[test]
fn given_a_crash_between_the_objects_and_the_manifest_when_a_new_primary_passes_should_copy_again_and_list_only_what_it_stored()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");

    let crashed = Pass::of(wanted.clone()).run(&own, Some(&peer));

    assert!(crashed.error.is_some());
    assert_eq!(
        own.manifest(),
        Some(manifest(None, &[])),
        "no manifest lists what it stored"
    );
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    *own.refuse.borrow_mut() = None;
    let recovered = Pass::of(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(recovered.error, None);
    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(
        objects(recovered.pending.iter().map(|pending| &pending.key)),
        Vec::<&str>::new(),
        "the objects it found unlisted are listed now"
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
    assert_eq!(own.manifest(), Some(manifest(None, &[])));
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

    assert_eq!(
        objects(own.deletes.borrow().iter()),
        [
            key(&copy_root(), 0, 9, SegmentObject::Log),
            key(&copy_root(), 0, 9, SegmentObject::Index),
        ]
    );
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
    assert_eq!(deleted.error, None);
    assert_eq!(objects(own.deletes.borrow().iter()).len(), 2);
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
fn given_a_version_another_primary_stored_when_deleting_should_delete_nothing_and_read_it_again() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let trimmed = manifest(Some(9), &[(10, 19)]);
    let dropped = Pass::after(&first, trimmed.clone(), 10 * HOUR + 1).run(&own, Some(&peer));
    let (version, _) = own.current().unwrap();
    // Another primary lists the dropped segment again in the next version.
    own.store_version(version + 1, &manifest(None, &[(0, 9), (10, 19)]))
        .unwrap();

    let refused = Pass::after(&dropped, trimmed.clone(), 12 * HOUR).run(&own, Some(&peer));

    assert!(refused.error.is_some());
    assert_eq!(refused.deleted, 0);
    assert_eq!(refused.held, None, "the next pass reads the copy manifest");
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    let reread = Pass::after(&refused, trimmed.clone(), 12 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(reread.error, None);
    assert_eq!(own.manifest(), Some(trimmed));
}

#[test]
fn given_a_former_primary_that_stores_late_when_a_new_primary_reads_the_copy_should_list_every_copied_segment()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let former = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
    let longer = manifest(None, &[(0, 9), (10, 19)]);
    let new_primary = Pass::of(longer.clone()).run(&own, Some(&peer));
    assert_eq!(new_primary.copied_segments, 1);

    // The former primary's pass, which still holds the shorter copy, ends
    // late with a trim of what it holds.
    let late = Pass::after(&former, manifest(Some(9), &[]), 10 * HOUR + 1).run(&own, Some(&peer));
    let restarted = Pass::of(longer.clone()).run(&own, None);

    assert!(late.error.is_some(), "its version is taken");
    assert_eq!(late.held, None);
    assert_eq!(own.manifest(), Some(longer.clone()));
    assert_eq!(
        restarted.held.map(|held| held.manifest),
        Some(longer),
        "the copy serves both segments while the peer is down"
    );
    assert_eq!(
        objects(restarted.pending.iter().map(|pending| &pending.key)),
        Vec::<&str>::new(),
        "no copied object waits to be deleted"
    );
}

#[test]
fn given_a_segment_whose_index_is_missing_when_copying_should_copy_the_later_ones() {
    let peer = peer_with(&[(0, 9), (10, 19), (20, 29)]);
    let deleted = block_on(ObjectStore::delete(
        &*peer,
        &[key(&peer_root(), 0, 9, SegmentObject::Index)],
    ))
    .unwrap();
    assert!(deleted.is_complete());
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19), (20, 29)]);
    let mut first = Pass::of(wanted.clone());
    first.budget = 1;

    let first = first.run(&own, Some(&peer));
    let mut second = Pass::after(&first, wanted.clone(), 10 * HOUR + 1);
    second.budget = 1;
    let second = second.run(&own, Some(&peer));
    let third = Pass::after(&second, wanted, 10 * HOUR + 2).run(&own, Some(&peer));

    assert_eq!(first.failed, [(0, 9)]);
    assert_eq!(first.copied_segments, 0);
    assert_eq!(second.copied_segments, 1, "the failed segment waits");
    assert_eq!(second.failed, []);
    assert_eq!(third.copied_segments, 1);
    assert_eq!(third.failed, [(0, 9)], "it is tried after the others");
    assert!(third.error.is_some());
    assert_eq!(own.manifest(), Some(manifest(None, &[(10, 19), (20, 29)])));
}

#[test]
fn given_a_log_put_that_fails_when_copying_should_queue_both_objects_of_the_segment_once() {
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket::default();
    *own.refuse.borrow_mut() = Some("00000000000000000009.log");
    let wanted = manifest(None, &[(0, 9)]);

    let first = Pass::of(wanted.clone()).run(&own, Some(&peer));
    let again = Pass::after(&first, wanted, 10 * HOUR + 1).run(&own, Some(&peer));

    let queued: Vec<&str> = again
        .pending
        .iter()
        .map(|pending| pending.key.as_str())
        .collect();
    assert_eq!(
        queued,
        [
            key(&copy_root(), 0, 9, SegmentObject::Log).as_str(),
            key(&copy_root(), 0, 9, SegmentObject::Index).as_str(),
        ]
    );
    assert!(
        again
            .pending
            .iter()
            .all(|pending| pending.since == 10 * HOUR),
        "a retry keeps the first wait"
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
    assert_eq!(
        objects(outcome.pending.iter().map(|pending| &pending.key)).len(),
        4,
        "both sources wait out the grace"
    );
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
        committed: Some(wanted.clone()),
        wanted,
        held: None,
        pending: Vec::new(),
        failing: BTreeMap::new(),
        now: 10 * HOUR,
        grace: Duration::ZERO,
        segments_per_pass: 1,
    };
    let scope = TierScope::new();
    let token = scope.token();

    let outcome = block_on(pass.run(&own, Some(peer as Rc<dyn RemoteObjects>), &token));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 1, "one segment a pass");
    let stored = block_on(own.get(&copy_root().manifest_version_key(&PREFIX, 2), &token))
        .unwrap()
        .unwrap();
    assert_eq!(
        PartitionManifest::decode(&stored).unwrap(),
        manifest(None, &[(0, 9)])
    );
    assert!(
        matches!(
            block_on(own.create(
                &copy_root().manifest_version_key(&PREFIX, 2),
                PutBody::from_bytes(manifest(None, &[]).encode()),
                &token,
            )),
            Err(ObjectStoreError::PreconditionFailed { .. })
        ),
        "a version is stored once"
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
    }
}

#[test]
fn given_a_pass_in_flight_when_the_store_identity_check_revokes_writes_should_cancel_it_and_read_the_copy_again()
 {
    let copies = PeerCopies::default();
    copies.set_writes(true);
    let scope = TierScope::new();
    let token = scope.token();
    let mut copy = CopiedPartition::of(&target());
    copy.held = Some(HeldCopy {
        version: 2,
        manifest: manifest(None, &[(0, 9)]),
    });
    copy.installed = Some(manifest(None, &[(0, 9)]));
    copy.running = Some((1, scope));
    copies
        .partitions
        .borrow_mut()
        .insert(target().namespace, copy);

    copies.set_writes(false);

    assert!(token.is_cancelled(), "no job of the pass starts after it");
    let partitions = copies.partitions.borrow();
    let copy = &partitions[&target().namespace];
    assert!(copy.running.is_none());
    assert_eq!(copy.held, None, "the next pass reads the copy manifest");
    assert_eq!(
        copy.installed,
        Some(manifest(None, &[(0, 9)])),
        "polls keep reading what the copy holds"
    );
}

#[test]
fn given_revoked_writes_when_the_peer_publishes_a_new_segment_should_expose_it_at_once() {
    let mut copy = CopiedPartition::of(&target());
    copy.installed = Some(manifest(None, &[(0, 9)]));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    assert_eq!(copy.observe(&wanted, HOUR, Duration::ZERO), [(10, 19)]);
    assert_eq!(copy.exposed, BTreeSet::from([(10, 19)]));
}

#[test]
fn given_a_segment_whose_copy_keeps_failing_when_observed_past_the_bound_should_expose_it_once() {
    let bound = u64::try_from(COPY_STALL_BOUND.as_micros()).unwrap();
    let mut copy = CopiedPartition::of(&target());
    copy.installed = Some(manifest(None, &[(0, 9)]));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    assert_eq!(copy.observe(&wanted, HOUR, COPY_STALL_BOUND), []);
    assert_eq!(
        copy.observe(&wanted, HOUR + bound - 1, COPY_STALL_BOUND),
        []
    );
    assert_eq!(
        copy.observe(&wanted, HOUR + bound, COPY_STALL_BOUND),
        [(10, 19)]
    );
    assert_eq!(
        copy.observe(&wanted, HOUR + 2 * bound, COPY_STALL_BOUND),
        [],
        "counted once"
    );
    assert_eq!(copy.exposed, BTreeSet::from([(10, 19)]));

    copy.installed = Some(wanted.clone());
    assert_eq!(
        copy.observe(&wanted, HOUR + 3 * bound, COPY_STALL_BOUND),
        []
    );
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

#[test]
fn given_a_trim_read_but_not_committed_when_passing_should_keep_listing_the_segment() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let listed = manifest(None, &[(0, 9), (10, 19)]);
    let first = Pass::of(listed.clone()).run(&own, Some(&peer));
    let trimmed = manifest(Some(9), &[(10, 19)]);

    let mut proposed = Pass::after(&first, trimmed.clone(), 12 * HOUR);
    proposed.committed = Some(listed.clone());
    let proposed = proposed.run(&own, Some(&peer));

    assert_eq!(proposed.error, None);
    assert_eq!(
        own.manifest(),
        Some(listed),
        "the shadow still serves the segment"
    );
    assert_eq!(
        objects(proposed.pending.iter().map(|pending| &pending.key)),
        Vec::<&str>::new()
    );

    let committed = Pass::after(&proposed, trimmed.clone(), 12 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(committed.error, None);
    assert_eq!(own.manifest(), Some(trimmed));
    assert_eq!(
        objects(committed.pending.iter().map(|pending| &pending.key)).len(),
        2
    );
}

#[test]
fn given_a_merge_read_but_not_committed_when_passing_should_wait_for_the_commit_to_copy_it() {
    let peer = peer_with(&[(0, 9), (10, 19), (0, 19)]);
    let own = Bucket::default();
    let sources = manifest(None, &[(0, 9), (10, 19)]);
    let first = Pass::of(sources.clone()).run(&own, Some(&peer));
    let merged = manifest(None, &[(0, 19)]);

    let mut proposed = Pass::after(&first, merged.clone(), 10 * HOUR + 1);
    proposed.committed = Some(sources.clone());
    let proposed = proposed.run(&own, Some(&peer));

    assert_eq!(proposed.copied_segments, 0);
    assert_eq!(own.manifest(), Some(sources));

    let committed = Pass::after(&proposed, merged.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

    assert_eq!(committed.copied_segments, 1);
    assert_eq!(own.manifest(), Some(merged));
}

#[test]
fn given_objects_of_a_segment_still_wanted_when_they_wait_past_the_grace_should_never_delete_them()
{
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket::default();
    *own.refuse.borrow_mut() = Some("00000000000000000009.log");
    let wanted = manifest(None, &[(0, 9)]);
    let former = Pass::of(wanted.clone()).run(&own, Some(&peer));
    assert_eq!(
        objects(former.pending.iter().map(|pending| &pending.key)).len(),
        2
    );

    // Another primary may store and list these keys at any time, so the
    // former one never deletes them while the segment is wanted.
    let late = Pass::after(&former, wanted.clone(), 20 * HOUR).run(&own, Some(&peer));

    assert_eq!(objects(own.deletes.borrow().iter()), Vec::<&str>::new());
    assert_eq!(
        objects(late.pending.iter().map(|pending| &pending.key)).len(),
        2
    );

    *own.refuse.borrow_mut() = None;
    let new_primary = Pass::of(wanted.clone()).run(&own, Some(&peer));
    let former_again = Pass::after(&late, wanted.clone(), 30 * HOUR);
    let former_again = Pass {
        held: new_primary.held,
        ..former_again
    }
    .run(&own, Some(&peer));

    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(objects(own.deletes.borrow().iter()), Vec::<&str>::new());
    assert_eq!(former_again.pending, [], "listed keys leave the queue");
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());
}

#[test]
fn given_unlisted_objects_past_the_committed_floor_when_a_new_primary_loads_should_keep_them() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let committed = manifest(None, &[(0, 9)]);
    let read = manifest(None, &[(0, 9), (10, 19)]);
    let mut ahead = Pass::of(read);
    ahead.committed = Some(committed.clone());
    ahead.run(&own, Some(&peer));
    // The version that lists the segment copied ahead of the commit is lost.
    let (version, _) = own.current().unwrap();
    let deleted = block_on(ObjectStore::delete(
        &*own.store,
        &[copy_root().manifest_version_key(&PREFIX, version)],
    ))
    .unwrap();
    assert!(deleted.is_complete());

    let mut new_primary = Pass::of(committed);
    new_primary.now = 20 * HOUR;
    let loaded = new_primary.run(&own, Some(&peer));
    let mut later = Pass::after(&loaded, manifest(None, &[(0, 9)]), 30 * HOUR);
    later
        .pending
        .iter_mut()
        .for_each(|pending| pending.since = 0);
    later.run(&own, Some(&peer));

    assert!(
        own.holds(10, 19, SegmentObject::Log).is_some(),
        "a later peer manifest lists it, and a primary that copies it may list these keys"
    );
}

#[test]
fn given_more_failing_segments_than_a_pass_tries_when_passing_should_retry_the_one_that_failed_longest_ago()
 {
    let ranges: Vec<(u64, u64)> = (0..9).map(|at| (at * 10, at * 10 + 9)).collect();
    let peer = peer_with(&ranges);
    let own = Bucket::default();
    let wanted = manifest(None, &ranges);
    let mut pass = Pass::of(wanted);
    pass.budget = 8;
    pass.failing = ranges.iter().map(|range| (*range, 5)).collect();
    pass.failing.insert((80, 89), 1);
    for (start, end) in &ranges[..8] {
        let deleted = block_on(ObjectStore::delete(
            &*peer,
            &[key(&peer_root(), *start, *end, SegmentObject::Index)],
        ))
        .unwrap();
        assert!(deleted.is_complete());
    }

    let outcome = pass.run(&own, Some(&peer));

    assert_eq!(outcome.copied_segments, 1);
    assert_eq!(own.manifest(), Some(manifest(None, &[(80, 89)])));
    assert_eq!(outcome.failed.len(), 7);
}

#[test]
fn given_a_manifest_write_that_fails_after_both_uploads_when_the_peer_trims_the_segment_should_delete_both_objects()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000003.bin");
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let failed = Pass::of(wanted).run(&own, Some(&peer));

    assert!(failed.error.is_some());
    assert_eq!(
        objects(failed.pending.iter().map(|pending| &pending.key)),
        [
            key(&copy_root(), 10, 19, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Index),
        ]
    );

    *own.refuse.borrow_mut() = None;
    let trimmed = manifest(Some(19), &[]);
    Pass::after(&failed, trimmed, 12 * HOUR).run(&own, Some(&peer));

    assert_eq!(own.holds(10, 19, SegmentObject::Log), None);
    assert_eq!(own.holds(10, 19, SegmentObject::Index), None);
}
