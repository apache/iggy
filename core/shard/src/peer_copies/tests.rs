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
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

mod endings;
mod halts;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::executor::block_on;
use futures::future::{self, LocalBoxFuture};
use futures::task::{self, ArcWake};
use iggy_object_store::{
    ComposeSource, CopiedObject, CopySource, InlineTierExecutor, KeyLayout, LongTermKey,
    ManifestSegment, MemoryStore, ObjectPrefix, ObjectRange, ObjectStore, ObjectStoreError,
    PartitionManifest, PutBody, PutMode, PutOptions, SEGMENT_HASH_LEN, SegmentObject, TierExecutor,
    TierJobHandle, TierJobRequest, TierScope, TierScopeToken,
};
use message_bus::IggyMessageBus;
use partitions::{ReadCache, ReadRuntime, RemoteObjects, RemoteSegments, StoreSlot};

use super::pass::{FromPeer, ProbeAnswer};
use super::*;
use crate::tier_service::{
    ClassLimits, ClassLoad, PEER_COPY_CONTROLS, TierService, TierServiceConfig,
};

mod compose;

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
        writer: iggy_object_store::ManifestWriter::default(),
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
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

/// This cluster's store, which records its puts, copies and deletes and
/// refuses the puts and deletes of keys that end with `refuse`. It copies inside itself
/// from `copies_from` when that is set, fails such a copy with `copy_error`
/// when that is set, and the copy to `denied_copy` as a store that refuses
/// the read of the peer's bucket, and reports the CRC32C that `copy_crc32c`
/// says. With `copy_yields` set, each such copy lets other tasks run before
/// it answers, and the copy or join to `slow_copy` lets them run several
/// times, and with `copies_queue` set each copy waits a while before it
/// starts. The copy, join and put to `queued` wait for their slot for good,
/// and the copy to `endless` starts and never ends. With `refused_midway` set,
/// another copy is refused between two requests of the first one. Each read
/// fails while `unreadable` is set, and gets no answer while `hung` is. A
/// listing of the segments of the copy reads them and answers only once
/// `slow_listing` is sent. It joins objects inside itself only with `joins`
/// set, and fails each join with `join_error` when that is set.
#[derive(Default)]
struct Bucket {
    store: Rc<MemoryStore>,
    refuse: RefCell<Option<&'static str>>,
    puts: RefCell<Vec<String>>,
    deletes: RefCell<Vec<String>>,
    copies_from: RefCell<Option<Rc<MemoryStore>>>,
    copy_error: Cell<Option<fn() -> ObjectStoreError>>,
    denied_copy: RefCell<Option<String>>,
    /// The copy to this key reports the CRC32C of other bytes.
    miscopied: RefCell<Option<String>>,
    copy_crc32c: Cell<Reported>,
    copy_yields: Cell<bool>,
    copies_queue: Cell<bool>,
    refused_midway: RefCell<Option<Rc<CopyProbe>>>,
    slow_copy: RefCell<Option<String>>,
    endless: RefCell<Option<String>>,
    queued: RefCell<Option<String>>,
    /// The bodies of the puts that wait for their slot, which a queue keeps
    /// when nobody waits for the put any more.
    queued_bodies: RefCell<Vec<PutBody>>,
    /// The scopes of the jobs that wait for their slot.
    queued_scopes: RefCell<Vec<TierScopeToken>>,
    /// The version whose key ends with this is stored, and the answer never
    /// comes.
    unanswered: Option<&'static str>,
    unreadable: Cell<bool>,
    hung: Cell<bool>,
    slow_listing: RefCell<Option<oneshot::Receiver<()>>>,
    /// The next put waits for this before it stores.
    slow_put: RefCell<Option<oneshot::Receiver<()>>>,
    copies: RefCell<Vec<String>>,
    copies_in_flight: Cell<usize>,
    most_copies_in_flight: Cell<usize>,
    joins: Cell<bool>,
    join_error: Cell<Option<fn() -> ObjectStoreError>>,
    /// The keys that each join asked for, the sources and then the target.
    composes: RefCell<Vec<Vec<String>>>,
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
            if self.hung.get() {
                return future::pending().await;
            }
            if self.unreadable.get() {
                return Err(ObjectStoreError::Transport("no answer".to_owned()));
            }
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
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            if self.queues(key, token) {
                self.queued_bodies.borrow_mut().push(body);
                return future::pending().await;
            }
            admits()?;
            let slow_put = self.slow_put.take();
            if let Some(answer) = slow_put {
                answer.await.unwrap();
            }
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

    fn create_then<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        on_stored: Box<dyn FnOnce()>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            if self.queues(key, token) {
                return future::pending().await;
            }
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
            on_stored();
            if self
                .unanswered
                .is_some_and(|unanswered| key.ends_with(unanswered))
            {
                return future::pending().await;
            }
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
            let listed = self
                .store
                .keys()
                .into_iter()
                .filter(|key| key.starts_with(prefix))
                .collect();
            if prefix == copy_root().incarnation_prefix(&PREFIX) {
                let slow_listing = self.slow_listing.take();
                if let Some(answer) = slow_listing {
                    answer.await.unwrap();
                }
            }
            Ok(listed)
        }
        .boxed_local()
    }

    fn delete<'a>(
        &'a self,
        keys: &'a [String],
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            if keys.iter().any(|key| self.queues(key, token)) {
                return future::pending().await;
            }
            let refuse = *self.refuse.borrow();
            if refuse.is_some_and(|refused| keys.iter().any(|key| key.ends_with(refused))) {
                return Err(ObjectStoreError::Unavailable("refused".to_owned()));
            }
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
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<CopiedObject, ObjectStoreError>> {
        async move {
            let in_flight = self.copies_in_flight.get() + 1;
            self.copies_in_flight.set(in_flight);
            self.most_copies_in_flight
                .set(self.most_copies_in_flight.get().max(in_flight));
            let copied = self.copy_inside(source, from, to, admits, token).await;
            self.copies_in_flight.set(self.copies_in_flight.get() - 1);
            copied
        }
        .boxed_local()
    }

    fn compose<'a>(
        &'a self,
        sources: Vec<ComposeSource>,
        to: &'a str,
        len: u64,
        crc32c: u32,
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            if self.queues(to, token) {
                return future::pending().await;
            }
            admits()?;
            if self.slow_copy.borrow().as_deref() == Some(to) {
                for _ in 0..4 {
                    yield_once().await;
                }
            }
            let mut keys: Vec<String> = sources.iter().map(|source| source.key.clone()).collect();
            keys.push(to.to_owned());
            self.composes.borrow_mut().push(keys);
            if let Some(error) = self.join_error.get() {
                return Err(error());
            }
            if !self.joins.get() {
                return Err(iggy_object_store::compose_unsupported());
            }
            let mut joined = Vec::new();
            for source in sources {
                let range = ObjectStore::get_range(&*self.store, &source.key, 0..u64::MAX).await?;
                joined.extend_from_slice(&range.bytes);
            }
            if joined.len() as u64 != len || crc32c::crc32c(&joined) != crc32c {
                return Err(ObjectStoreError::ChecksumMismatch { key: to.to_owned() });
            }
            ObjectStore::put(
                &*self.store,
                to,
                PutBody::from_bytes(joined),
                &PutOptions::default(),
            )
            .await
            .map(drop)
        }
        .boxed_local()
    }
}

impl Bucket {
    /// Whether the job of `token` that writes `key` waits for its slot for
    /// good.
    fn queues(&self, key: &str, token: &TierScopeToken) -> bool {
        let queues = self.queued.borrow().as_deref() == Some(key);
        if queues {
            self.queued_scopes.borrow_mut().push(token.clone());
        }
        queues
    }

    async fn copy_inside(
        &self,
        source: &CopySource,
        from: &str,
        to: &str,
        admits: &PeerAdmits,
        token: &TierScopeToken,
    ) -> Result<CopiedObject, ObjectStoreError> {
        if self.queues(to, token) {
            return future::pending().await;
        }
        let yields = if self.slow_copy.borrow().as_deref() == Some(to) {
            4
        } else {
            usize::from(self.copy_yields.get())
        };
        assert_eq!(*source, peer_source());
        if self.copies_queue.get() {
            yield_once().await;
        }
        admits()?;
        if self.endless.borrow().as_deref() == Some(to) {
            return future::pending().await;
        }
        if let Some(probe) = self.refused_midway.take() {
            assert!(probe.refuse(CopyFallback::Denied, 10 * HOUR, SERVER_SIDE_COPY_RETRY));
            admits()?;
        }
        for _ in 0..yields {
            yield_once().await;
        }
        self.copies.borrow_mut().push(to.to_owned());
        if let Some(error) = self.copy_error.get() {
            return Err(error());
        }
        if self.denied_copy.borrow().as_deref() == Some(to) {
            return Err(ObjectStoreError::Auth("403 AccessDenied".to_owned()));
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
        if self.miscopied.borrow().as_deref() == Some(to) {
            return Ok(CopiedObject {
                crc32c: Some(!crc32c),
            });
        }
        Ok(CopiedObject {
            crc32c: match self.copy_crc32c.get() {
                Reported::Actual => Some(crc32c),
                Reported::Value(value) => Some(value),
                Reported::Nothing => None,
            },
        })
    }
}

/// Pending once, so a task joined with others lets them run.
async fn yield_once() {
    let mut yielded = false;
    future::poll_fn(|context| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Poll `run`, which must not end meanwhile, until `reached` holds.
async fn poll_until(
    run: &mut LocalBoxFuture<'_, CopyPassOutcome>,
    mut reached: impl FnMut() -> bool,
) {
    let polls = async {
        while !reached() {
            assert!(run.as_mut().now_or_never().is_none(), "the pass ended");
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    compio::time::timeout(Duration::from_secs(10), polls)
        .await
        .expect("the pass got stuck");
}

/// A clock that only a test moves, whose timers end at the first poll after
/// it passed them.
struct TestClock {
    start: Instant,
    passed: Cell<Duration>,
}

impl Default for TestClock {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            passed: Cell::default(),
        }
    }
}

impl TestClock {
    fn pass(&self, time: Duration) {
        self.passed.set(self.passed.get() + time);
    }
}

impl ReadRuntime for TestClock {
    fn now(&self) -> Instant {
        self.start + self.passed.get()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        let until = self.passed.get() + duration;
        future::poll_fn(move |_| {
            if self.passed.get() >= until {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .boxed_local()
    }

    fn spawn(&self, _future: LocalBoxFuture<'static, ()>) {
        unreachable!("a pass spawns nothing")
    }
}

/// A waker that records whether it was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl ArcWake for Woken {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.store(true, Ordering::SeqCst);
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

fn admitted() -> PeerAdmits {
    Rc::new(|| Ok(()))
}

/// Copies inside the store with `probe`, while `admits` lets them.
fn server_side_with(probe: &Rc<CopyProbe>, admits: PeerAdmits) -> ServerSideCopy {
    ServerSideCopy::Try(ServerSide {
        source: peer_source(),
        probe: Rc::clone(probe),
        admits,
    })
}

fn try_server_side() -> ServerSideCopy {
    server_side_with(&Rc::default(), admitted())
}

fn size_of<'a>(
    objects: &'a dyn RemoteObjects,
    key: &'a str,
) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
    async move { objects.head(key).await.map(|meta| meta.size) }.boxed_local()
}

/// The peer's objects read directly, with no read slot to hold.
struct Unheld(Rc<dyn RemoteObjects>);

impl PeerReads for Unheld {
    fn size<'a>(
        &'a self,
        key: &'a str,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
        size_of(&*self.0, key)
    }

    fn hold<'a>(
        &'a self,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>> {
        future::ready(Ok(Rc::clone(&self.0))).boxed_local()
    }
}

fn unheld(peer: Rc<MemoryStore>) -> Rc<dyn PeerReads> {
    Rc::new(Unheld(peer))
}

struct Pass {
    wanted: PartitionManifest,
    /// The committed peer manifest, the wanted one unless a test says
    /// otherwise.
    committed: Option<PartitionManifest>,
    held: Option<HeldCopy>,
    pending: Vec<PendingDelete>,
    failing: BTreeMap<(u64, u64), u64>,
    removal_checked_at: Option<u64>,
    now: u64,
    grace: Duration,
    server_side: ServerSideCopy,
    budget: usize,
}

impl Pass {
    /// A pass whose store copies nothing inside itself, as a directory.
    fn of(wanted: PartitionManifest) -> Self {
        Self {
            committed: Some(wanted.clone()),
            wanted,
            held: None,
            pending: Vec::new(),
            failing: BTreeMap::new(),
            removal_checked_at: None,
            now: 10 * HOUR,
            grace: Duration::from_hours(1),
            server_side: ServerSideCopy::Skip(CopyFallback::Unsupported),
            budget: SEGMENTS_PER_PASS,
        }
    }

    /// A pass that tries copies inside the store first.
    fn server_side(wanted: PartitionManifest) -> Self {
        Self {
            server_side: try_server_side(),
            ..Self::of(wanted)
        }
    }

    /// A later pass of the same primary after `outcome`, at `now`, towards
    /// `wanted`. The passes between them found no removal marker.
    fn after(outcome: &CopyPassOutcome, wanted: PartitionManifest, now: u64) -> Self {
        let last_pass = now - u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
        Self {
            committed: Some(wanted.clone()),
            wanted,
            held: outcome.held.clone(),
            pending: outcome.pending.clone(),
            failing: outcome.failed.iter().map(|segment| (*segment, 0)).collect(),
            removal_checked_at: outcome.removal_checked_at.map(|at| at.max(last_pass)),
            now,
            grace: Duration::from_hours(1),
            server_side: ServerSideCopy::Skip(CopyFallback::Unsupported),
            budget: SEGMENTS_PER_PASS,
        }
    }

    fn run(self, own: &Bucket, peer: Option<&Rc<MemoryStore>>) -> CopyPassOutcome {
        let peer = peer.map(|peer| unheld(Rc::clone(peer)));
        block_on(self.copy_pass().run(own, peer, &PassScopes::default()))
    }

    fn copy_pass(self) -> CopyPass {
        CopyPass {
            peer_root: peer_root(),
            copy_root: copy_root(),
            wanted: self.wanted,
            committed: self.committed,
            held: self.held,
            pending: self.pending,
            failing: self.failing,
            removal_checked_at: self.removal_checked_at,
            progress: Rc::default(),
            now: self.now,
            runtime: Rc::new(TestClock::default()),
            grace: self.grace,
            segments_per_pass: self.budget,
            server_side: self.server_side,
        }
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
            key(&copy_root(), 10, 19, SegmentObject::Index),
            key(&copy_root(), 10, 19, SegmentObject::Log),
            version(2),
        ],
        "a version that lists nothing comes before the first object, and one version lists the \
         copies that ended together"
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
fn given_a_copy_manifest_that_lists_deleted_objects_when_a_primary_reads_it_should_unlist_and_copy_them_again()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    let first = Pass::of(wanted.clone()).run(&own, Some(&peer));
    assert_eq!(first.error, None);
    let (listed_version, _) = own.current().unwrap();
    // A sweep of the copy that stopped halfway deleted these.
    block_on(own.delete(
        &[key(&copy_root(), 0, 9, SegmentObject::Log)],
        &TierScope::new().token(),
    ))
    .unwrap();

    let rejoined = Pass::of(wanted.clone()).run(&own, None);

    assert_eq!(rejoined.error, None);
    let (version, unlisted) = own.current().unwrap();
    assert_eq!(version, listed_version + 1);
    assert_eq!(unlisted, manifest(None, &[(10, 19)]));
    assert_eq!(
        rejoined.held.as_ref().map(|held| &held.manifest),
        Some(&unlisted),
        "the copy serves only what it holds"
    );

    let copied = Pass::after(&rejoined, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(copied.error, None);
    assert_eq!(copied.copied_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(
        own.holds(0, 9, SegmentObject::Log),
        Some(log_bytes(0, 9)),
        "the vanished segment is copied again"
    );
}

#[test]
fn given_an_unlist_that_fails_when_a_primary_reads_a_copy_with_deleted_objects_should_hold_nothing_and_read_it_again()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    let first = Pass::of(wanted.clone()).run(&own, Some(&peer));
    assert_eq!(first.error, None);
    let (listed_version, _) = own.current().unwrap();
    block_on(own.delete(
        &[key(&copy_root(), 0, 9, SegmentObject::Log)],
        &TierScope::new().token(),
    ))
    .unwrap();
    *own.refuse.borrow_mut() = Some(&*format!("manifest-{:020}.bin", listed_version + 1).leak());

    let failed = Pass::of(wanted.clone()).run(&own, None);

    assert!(failed.error.is_some());
    assert_eq!(
        failed.held, None,
        "a held manifest would list the segment whose objects are gone"
    );

    *own.refuse.borrow_mut() = None;
    let retried = Pass::after(&failed, wanted, 10 * HOUR + 1).run(&own, None);

    assert_eq!(retried.error, None);
    assert_eq!(own.manifest(), Some(manifest(None, &[(10, 19)])));
    assert_eq!(
        retried.held.map(|held| held.manifest),
        Some(manifest(None, &[(10, 19)]))
    );
}

/// Store the removal marker of the copy, as the sweep of removed copies
/// does before it deletes anything.
fn mark_removal(own: &Bucket) {
    block_on(own.create(
        &copy_root().removal_marker_key(&PREFIX),
        PutBody::from_bytes(Bytes::from_static(REMOVAL_MARKER_BODY)),
        &TierScope::new().token(),
    ))
    .unwrap();
}

#[test]
fn given_a_removal_marker_when_a_primary_reads_the_copy_should_write_nothing_and_hold_nothing() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9)]);
    let first = Pass::of(wanted).run(&own, Some(&peer));
    assert_eq!(first.error, None);
    // The sweep stored the marker and then a version that lists nothing.
    mark_removal(&own);
    let (version, _) = own.current().unwrap();
    own.store_version(version + 1, &manifest(None, &[]))
        .unwrap();
    own.puts.borrow_mut().clear();

    // The topic was selected again: a primary reads the copy and would copy
    // from the version the sweep stored, under the keys it deletes.
    let reselected = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));

    assert!(reselected.removing);
    assert_eq!(reselected.held, None);
    assert_eq!(reselected.copied_segments, 0);
    assert!(own.puts.borrow().is_empty(), "{:?}", own.puts.borrow());
}

#[test]
fn given_a_held_copy_when_the_removal_check_is_due_should_find_the_marker_and_stop_holding_it() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let first = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
    assert_eq!(first.removal_checked_at, Some(10 * HOUR));
    mark_removal(&own);
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    let interval = u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
    own.puts.borrow_mut().clear();

    let not_due = Pass::after(&first, manifest(None, &[(0, 9)]), 10 * HOUR + interval - 1)
        .run(&own, Some(&peer));

    assert!(
        !not_due.removing,
        "a quiet pass reads no marker before it is due"
    );
    assert_eq!(not_due.removal_checked_at, Some(10 * HOUR));

    let due = Pass::after(&not_due, wanted, 10 * HOUR + interval).run(&own, Some(&peer));

    assert!(due.removing);
    assert_eq!(due.held, None);
    assert_eq!(due.removal_checked_at, None);
    assert_eq!(due.copied_segments, 0);
    assert!(own.puts.borrow().is_empty(), "{:?}", own.puts.borrow());
}

#[test]
fn given_a_removal_marker_that_went_when_a_primary_passes_again_should_copy_from_what_is_left() {
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket::default();
    mark_removal(&own);
    let wanted = manifest(None, &[(0, 9)]);
    let held_off = Pass::of(wanted.clone()).run(&own, Some(&peer));
    assert!(held_off.removing);
    block_on(own.delete(
        &[copy_root().removal_marker_key(&PREFIX)],
        &TierScope::new().token(),
    ))
    .unwrap();

    let resumed = Pass::after(&held_off, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert!(!resumed.removing);
    assert_eq!(resumed.error, None);
    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(resumed.removal_checked_at, Some(10 * HOUR + 1));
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

/// Another primary listed (0, 9) and dropped it again since this one queued
/// its keys.
#[test]
fn given_keys_queued_before_another_primary_dropped_them_when_reading_its_version_should_start_their_grace_again()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    let trimmed = manifest(Some(9), &[(10, 19)]);
    let other = Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let dropped = Pass::after(&other, trimmed.clone(), 12 * HOUR - 1).run(&own, Some(&peer));
    let mut pending = dropped.pending;
    for pending in &mut pending {
        pending.since = 10 * HOUR;
    }

    let reread = Pass {
        pending,
        now: 12 * HOUR,
        ..Pass::of(trimmed.clone())
    }
    .run(&own, Some(&peer));

    assert_eq!(reread.error, None);
    assert_eq!(
        reread.deleted, 0,
        "polls of the other primary may read them"
    );
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    let later = Pass::after(&reread, trimmed, 13 * HOUR).run(&own, Some(&peer));

    assert_eq!(later.error, None);
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
    assert_eq!(own.holds(0, 9, SegmentObject::Index), None);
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
        removal_checked_at: None,
        progress: Rc::default(),
        now: 10 * HOUR,
        runtime: Rc::new(TestClock::default()),
        grace: Duration::ZERO,
        segments_per_pass: 1,
        server_side: try_server_side(),
    };
    let scope = TierScope::new();
    let token = scope.token();

    let outcome = block_on(pass.run(&own, Some(unheld(peer)), &PassScopes::default()));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 1, "one segment a pass");
    assert_eq!(
        outcome.refused,
        BTreeMap::from([(CopyFallback::Unsupported, 1)]),
        "a memory store copies nothing inside itself"
    );
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Unsupported, 2)])
    );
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

/// A tier service with one slot for copies, which a job of another partition
/// holds until [`Self::release`].
struct HeldCopySlot {
    service: TierService<MemoryStore, Rc<IggyMessageBus>>,
    open: oneshot::Sender<()>,
    copy: TierJobHandle<()>,
    _scope: TierScope,
}

impl HeldCopySlot {
    fn over(store: MemoryStore) -> Self {
        let config = TierServiceConfig {
            peer_copy: ClassLimits {
                jobs: 1,
                bytes: None,
            },
            ..TierServiceConfig::default()
        };
        let service = TierService::new(store, Rc::new(IggyMessageBus::new(0)), &config);
        let scope = TierScope::new();
        let (open, gate) = oneshot::channel::<()>();
        let copy = service.submit(
            TierJobRequest::new(TierJobClass::PeerCopy, scope.token()),
            move |_store| async move {
                let _: Option<()> = gate.await.ok();
            },
        );
        Self {
            service,
            open,
            copy,
            _scope: scope,
        }
    }

    async fn release(self) {
        self.open.send(()).unwrap();
        self.copy.await.unwrap();
    }
}

#[compio::test]
async fn given_the_only_copy_slot_held_by_another_partition_when_a_removal_check_is_due_should_read_the_marker_at_once()
 {
    let slot = HeldCopySlot::over(MemoryStore::new());
    let own = ExecutorPeerCopyStore::new(slot.service.clone(), own_root());
    let now = 10 * HOUR;
    let interval = u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
    let wanted = manifest(None, &[(0, 9)]);
    let pass = Pass {
        held: Some(HeldCopy {
            version: 1,
            manifest: manifest(None, &[]),
        }),
        removal_checked_at: Some(now - interval),
        now,
        ..Pass::of(wanted)
    }
    .copy_pass();
    let scopes = PassScopes::default();

    let outcome = compio::time::timeout(Duration::from_secs(10), pass.run(&own, None, &scopes))
        .await
        .expect("the removal check waited for the copy of another partition");

    assert_eq!(outcome.error, None);
    assert!(!outcome.removing);
    assert_eq!(outcome.removal_checked_at, Some(now));
    slot.release().await;
}

#[compio::test]
async fn given_the_only_copy_slot_held_by_another_partition_when_a_new_primary_passes_should_find_its_copy_at_once()
 {
    let wanted = manifest(None, &[(0, 9)]);
    let store = MemoryStore::new();
    for (key, bytes) in [
        (
            key(&copy_root(), 0, 9, SegmentObject::Index),
            index_bytes(0),
        ),
        (key(&copy_root(), 0, 9, SegmentObject::Log), log_bytes(0, 9)),
        (
            copy_root().manifest_version_key(&PREFIX, 3),
            Bytes::from(wanted.encode()),
        ),
    ] {
        store
            .put(&key, PutBody::from_bytes(bytes), &PutOptions::default())
            .await
            .unwrap();
    }
    let slot = HeldCopySlot::over(store);
    let own = ExecutorPeerCopyStore::new(slot.service.clone(), own_root());
    let pass = Pass::of(wanted.clone()).copy_pass();
    let scopes = PassScopes::default();

    let outcome = compio::time::timeout(Duration::from_secs(10), pass.run(&own, None, &scopes))
        .await
        .expect("the reads of the copy waited for the copy of another partition");

    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.held,
        Some(HeldCopy {
            version: 3,
            manifest: wanted
        })
    );
    slot.release().await;
}

#[compio::test]
async fn given_manifest_writes_of_other_partitions_that_hang_when_reading_a_marker_should_not_wait()
{
    let service = TierService::new(
        MemoryStore::new(),
        Rc::new(IggyMessageBus::new(0)),
        &TierServiceConfig::default(),
    );
    let others = TierScope::new();
    for _ in 0..PEER_COPY_CONTROLS.jobs {
        service
            .submit(
                TierJobRequest::new(TierJobClass::PeerCopyVersion, others.token()),
                |_store| future::pending::<()>(),
            )
            .detach();
    }
    let own = ExecutorPeerCopyStore::new(service, own_root());
    let scope = TierScope::new();
    let token = scope.token();

    let read = compio::time::timeout(Duration::from_secs(10), own.get("marker", &token)).await;

    assert!(matches!(read, Ok(Ok(None))), "{read:?}");
}

#[compio::test]
async fn given_listings_of_other_partitions_that_hang_when_reading_a_marker_should_not_wait() {
    let service = TierService::new(
        MemoryStore::new(),
        Rc::new(IggyMessageBus::new(0)),
        &TierServiceConfig::default(),
    );
    let others = TierScope::new();
    for _ in 0..PEER_COPY_CONTROLS.jobs {
        service
            .submit(
                TierJobRequest::new(TierJobClass::PeerCopyListing, others.token()),
                |_store| future::pending::<()>(),
            )
            .detach();
    }
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let scope = TierScope::new();
    let token = scope.token();
    let mut listing = own.list("copy/", &token);
    assert!(listing.as_mut().now_or_never().is_none());
    assert_eq!(service.load(TierJobClass::PeerCopyListing).queued, 1);

    let read = compio::time::timeout(Duration::from_secs(10), own.get("marker", &token)).await;

    assert!(matches!(read, Ok(Ok(None))), "{read:?}");
}

#[compio::test]
async fn given_the_only_copy_slot_held_by_another_partition_when_storing_a_version_should_store_it_at_once()
 {
    let slot = HeldCopySlot::over(MemoryStore::new());
    let own = ExecutorPeerCopyStore::new(slot.service.clone(), own_root());
    let scope = TierScope::new();
    let token = scope.token();
    let version = PutBody::from_bytes(manifest(None, &[(0, 9)]).encode());

    let stored =
        compio::time::timeout(Duration::from_secs(10), own.create("key", version, &token)).await;

    assert!(matches!(stored, Ok(Ok(()))), "{stored:?}");
    slot.release().await;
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
    let scopes = Rc::<PassScopes>::default();
    let token = scopes.token();
    let mut copy = CopiedPartition::of(&target());
    copy.held = Some(HeldCopy {
        version: 2,
        manifest: manifest(None, &[(0, 9)]),
    });
    copy.installed = Some(manifest(None, &[(0, 9)]));
    copy.removal_checked_at = Some(10 * HOUR);
    copy.running = Some(RunningPass {
        id: 1,
        scopes,
        progress: Rc::default(),
        first: false,
    });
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
    assert_eq!(
        copy.removal_checked_at,
        Some(10 * HOUR),
        "until the last read of the removal marker lapses"
    );
}

/// The pass found no removal marker, and then its own copies wait past the
/// bound of the check before it: the partition keeps reading its copy until
/// the bound of the pass's own check.
#[test]
fn given_a_removal_check_that_passed_when_the_partitions_own_copies_wait_past_the_bound_should_keep_reading_the_copy()
 {
    let interval = u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
    let bound = u64::try_from(REMOVAL_CHECK_BOUND.as_micros()).unwrap();
    let now = 10 * HOUR;
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    let listed = manifest(None, &[(0, 9)]);
    let held = HeldCopy {
        version: 2,
        manifest: listed.clone(),
    };
    let progress = Rc::new(PassProgress::default());
    let mut copy = CopiedPartition::of(&target());
    copy.held = Some(held.clone());
    copy.installed = Some(listed.clone());
    copy.removal_checked_at = Some(now - interval);
    copy.running = Some(RunningPass {
        id: 1,
        scopes: Rc::default(),
        progress: Rc::clone(&progress),
        first: false,
    });
    let mut pass = Pass {
        held: Some(held),
        removal_checked_at: copy.removal_checked_at,
        now,
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .copy_pass();
    pass.progress = Rc::clone(&progress);
    let scopes = PassScopes::default();
    let mut run = Box::pin(pass.run(&own, Some(unheld(Rc::clone(&peer))), &scopes));

    assert!(
        run.as_mut().now_or_never().is_none(),
        "the copy of the new segment is in flight"
    );
    assert!(!copy.forget_lapsed(now - interval + bound));
    assert_eq!(copy.installed, Some(listed));
    assert!(
        copy.forget_lapsed(now + bound),
        "the check of the pass lapses"
    );
    let outcome = block_on(run);
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.removal_checked_at, Some(now));
    assert_eq!(outcome.copied_segments, 1);
}

/// A pass over a copy that holds the first segment, whose copy of the second
/// one waits for a slot for good.
struct WaitingPass {
    own: Rc<Bucket>,
    clock: Rc<TestClock>,
    progress: Rc<PassProgress>,
    run: LocalBoxFuture<'static, CopyPassOutcome>,
    scopes: Rc<PassScopes>,
}

impl WaitingPass {
    const STARTS_AT: u64 = 10 * HOUR;

    fn start() -> Self {
        let peer = peer_with(&[(0, 9), (10, 19)]);
        let own = Rc::new(server_side_bucket(&peer));
        *own.queued.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Index));
        let clock = Rc::new(TestClock::default());
        let progress = Rc::new(PassProgress::default());
        let mut pass = Pass {
            held: Some(HeldCopy {
                version: 2,
                manifest: manifest(None, &[(0, 9)]),
            }),
            removal_checked_at: Some(Self::STARTS_AT),
            now: Self::STARTS_AT,
            server_side: server_side_with(&answered_probe(&peer), admitted()),
            ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
        }
        .copy_pass();
        pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
        pass.progress = Rc::clone(&progress);
        let scopes = Rc::<PassScopes>::default();
        let mut run = {
            let (own, scopes) = (Rc::clone(&own), Rc::clone(&scopes));
            async move { pass.run(&*own, Some(unheld(peer)), &scopes).await }.boxed_local()
        };
        assert!(
            run.as_mut().now_or_never().is_none(),
            "the copy waits for its slot"
        );
        Self {
            own,
            clock,
            progress,
            run,
            scopes,
        }
    }

    /// The outcome of the pass, once `time` passed, if that ends it.
    fn after(&mut self, time: Duration) -> Option<CopyPassOutcome> {
        self.clock.pass(time);
        self.run.as_mut().now_or_never()
    }
}

#[test]
fn given_copies_that_wait_past_the_check_interval_when_no_marker_is_stored_should_keep_checking() {
    let mut pass = WaitingPass::start();
    let interval = u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();

    for check in 1..=10 {
        assert!(pass.after(REMOVAL_CHECK_INTERVAL).is_none());
        assert_eq!(
            pass.progress.checked(),
            Some(WaitingPass::STARTS_AT + check * interval)
        );
    }
}

#[test]
fn given_a_copy_that_waits_when_its_siblings_end_should_tell_the_shard_each_version_at_once() {
    let peer = peer_with(&[(0, 9), (10, 19), (20, 29)]);
    let own = server_side_bucket(&peer);
    *own.queued.borrow_mut() = Some(key(&copy_root(), 20, 29, SegmentObject::Log));
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Log));
    let told = Rc::new(Cell::new(0));
    let progress = Rc::new(PassProgress::new({
        let told = Rc::clone(&told);
        move || {
            told.set(told.get() + 1);
            true
        }
    }));
    let mut pass = Pass {
        held: Some(HeldCopy {
            version: 1,
            manifest: manifest(None, &[]),
        }),
        removal_checked_at: Some(10 * HOUR),
        server_side: server_side_with(&answered_probe(&peer), admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19), (20, 29)]))
    }
    .copy_pass();
    pass.progress = Rc::clone(&progress);
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();

    assert!(run.as_mut().now_or_never().is_none());
    assert_eq!(*progress.stored(), Some(manifest(None, &[(0, 9)])));
    assert_eq!(told.get(), 1);
    progress.take_notice();
    for _ in 0..8 {
        assert!(run.as_mut().now_or_never().is_none());
    }
    assert_eq!(
        *progress.stored(),
        Some(manifest(None, &[(0, 9), (10, 19)]))
    );
    assert_eq!(told.get(), 2);
}

#[test]
fn given_a_copy_manifest_that_a_new_primary_reads_when_its_copies_wait_should_tell_the_shard_before_they_end()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let seeded = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
    assert_eq!(seeded.copied_segments, 1);
    *own.queued.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Index));
    let mut pass = Pass::of(manifest(None, &[(0, 9), (10, 19)])).copy_pass();
    let progress = Rc::clone(&pass.progress);
    pass.server_side = server_side_with(&answered_probe(&peer), admitted());
    let scopes = PassScopes::default();

    let run = pass.run(&own, Some(unheld(peer)), &scopes);

    assert!(run.now_or_never().is_none(), "the copy waits");
    assert_eq!(*progress.stored(), Some(manifest(None, &[(0, 9)])));
    assert!(progress.checked().is_some());
}

/// [`CopiedPartition::observe`] with what the copy lacks of both manifests.
fn observe(
    copy: &mut CopiedPartition,
    wanted: &PartitionManifest,
    committed: Option<&PartitionManifest>,
    now: u64,
    bound: Duration,
) -> Vec<(u64, u64)> {
    let lacking = copy.lacking(wanted, committed);
    copy.observe(lacking, now, bound)
}

/// Polls read every segment from the peer's store before the first pass, so
/// the copy that it reads takes none of them away.
#[test]
fn given_a_first_pass_in_flight_when_its_copy_lacks_segments_should_leave_them_to_the_peer() {
    let mut copy = CopiedPartition::of(&target());
    let wanted = manifest(None, &[(0, 9), (10, 19)]);
    copy.running = Some(RunningPass {
        id: 1,
        scopes: Rc::default(),
        progress: Rc::default(),
        first: true,
    });
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR, COPY_STALL_BOUND),
        []
    );
    copy.installed = Some(manifest(None, &[(0, 9)]));
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR, COPY_STALL_BOUND),
        []
    );

    assert_eq!(copy.read_from_peer(), [(10, 19)]);

    copy.running = None;
    assert_eq!(copy.read_from_peer(), []);
}

/// The primary read a merge of both segments that did not commit yet, so
/// polls still ask for the two, and no pass copies them any more.
#[test]
fn given_a_merge_read_but_not_committed_when_the_copy_lacks_its_sources_should_leave_them_to_the_peer()
 {
    let bound = u64::try_from(COPY_STALL_BOUND.as_micros()).unwrap();
    let sources = manifest(None, &[(0, 9), (10, 19)]);
    let merged = manifest(None, &[(0, 19)]);
    for first in [true, false] {
        let mut copy = CopiedPartition::of(&target());
        copy.installed = Some(manifest(None, &[]));
        copy.running = Some(RunningPass {
            id: 1,
            scopes: Rc::default(),
            progress: Rc::default(),
            first,
        });

        let exposed = observe(&mut copy, &merged, Some(&sources), HOUR, COPY_STALL_BOUND);
        assert_eq!(exposed, []);
        let served = copy.read_from_peer();
        let sources_lacked = [(0, 9), (0, 19), (10, 19)];
        assert_eq!(served, if first { &sources_lacked[..] } else { &[] });

        let later = HOUR + bound;
        let exposed = observe(&mut copy, &merged, Some(&sources), later, COPY_STALL_BOUND);
        assert_eq!(exposed, sources_lacked, "first pass: {first}");
        assert_eq!(
            observe(&mut copy, &merged, Some(&merged), later, COPY_STALL_BOUND),
            []
        );
        assert_eq!(copy.read_from_peer(), [(0, 19)], "after the commit");
    }
}

#[test]
fn given_a_removal_marker_stored_while_copies_wait_when_the_check_is_due_should_stop_the_pass() {
    let mut pass = WaitingPass::start();
    block_on(pass.own.store.put(
        &copy_root().removal_marker_key(&PREFIX),
        PutBody::from_bytes(REMOVAL_MARKER_BODY),
        &PutOptions::default(),
    ))
    .unwrap();

    let outcome = pass
        .after(REMOVAL_CHECK_INTERVAL)
        .expect("the marker stops the pass");

    assert!(outcome.removing);
    assert_eq!(outcome.held, None);
    assert_eq!(outcome.removal_checked_at, None);
    assert_eq!(outcome.pending, []);
}

/// A removal may start and end while no check gets an answer, so the pass
/// must not go on from the copy it read before, even if a later one does.
#[test]
fn given_checks_without_an_answer_for_the_bound_when_the_next_one_ends_should_read_the_copy_again()
{
    for answers_at_last in [true, false] {
        let mut pass = WaitingPass::start();
        pass.own.unreadable.set(true);
        let mut passed = REMOVAL_CHECK_INTERVAL;
        while passed < REMOVAL_CHECK_BOUND {
            assert!(pass.after(REMOVAL_CHECK_INTERVAL).is_none());
            passed += REMOVAL_CHECK_INTERVAL;
        }
        pass.own.unreadable.set(!answers_at_last);

        let outcome = pass
            .after(REMOVAL_CHECK_INTERVAL)
            .expect("the pass stops at the bound");

        assert!(!outcome.removing);
        assert!(outcome.error.is_some());
        assert_eq!(outcome.held, None, "the next pass reads the copy manifest");
        assert_eq!(
            outcome.removal_checked_at,
            Some(WaitingPass::STARTS_AT),
            "the partition stops reading the copy"
        );
    }
}

#[test]
fn given_revoked_writes_when_the_peer_publishes_a_new_segment_should_expose_it_at_once() {
    let mut copy = CopiedPartition::of(&target());
    copy.installed = Some(manifest(None, &[(0, 9)]));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR, Duration::ZERO),
        [(10, 19)]
    );
    assert_eq!(copy.exposed, BTreeSet::from([(10, 19)]));
}

#[test]
fn given_a_copy_whose_removal_marker_was_read_long_ago_should_not_be_read_any_more() {
    let mut copy = CopiedPartition::of(&target());
    let bound = u64::try_from(REMOVAL_CHECK_BOUND.as_micros()).unwrap();

    assert!(copy.removal_lapsed(10 * HOUR), "never read");
    copy.removal_checked_at = Some(10 * HOUR);
    assert!(!copy.removal_lapsed(10 * HOUR + bound - 1));
    assert!(copy.removal_lapsed(10 * HOUR + bound));
    assert!(
        REMOVAL_CHECK_BOUND + Duration::from_secs(5) < removal_fence(Duration::from_secs(5)),
        "the sweep deletes only after every reader stopped"
    );
}

#[test]
fn given_a_segment_whose_copy_keeps_failing_when_observed_past_the_bound_should_expose_it_once() {
    let bound = u64::try_from(COPY_STALL_BOUND.as_micros()).unwrap();
    let mut copy = CopiedPartition::of(&target());
    copy.installed = Some(manifest(None, &[(0, 9)]));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR, COPY_STALL_BOUND),
        []
    );
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR + bound - 1, COPY_STALL_BOUND),
        []
    );
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR + bound, COPY_STALL_BOUND),
        [(10, 19)]
    );
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR + 2 * bound, COPY_STALL_BOUND),
        [],
        "counted once"
    );
    assert_eq!(copy.exposed, BTreeSet::from([(10, 19)]));

    copy.installed = Some(wanted.clone());
    assert_eq!(
        observe(&mut copy, &wanted, None, HOUR + 3 * bound, COPY_STALL_BOUND),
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
    copy.forget_passed_read(Some(&older));
    assert_eq!(copy.read, Some(newer.clone()), "read, not committed yet");
    copy.forget_passed_read(None);
    assert_eq!(copy.read, Some(newer.clone()));
    copy.read = Some(older);
    copy.forget_passed_read(Some(&newer));
    assert_eq!(copy.read, None);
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
    assert_eq!(outcome.streamed, BTreeMap::new());
    assert_eq!(outcome.refused, BTreeMap::new());
    assert!(
        objects(own.puts.borrow().iter()).is_empty(),
        "only the manifests pass through the node: {:?}",
        own.puts.borrow()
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

/// A probe that knows the store copies inside itself, as after the first
/// copy of a peer on the shard.
fn answered_probe(peer: &Rc<MemoryStore>) -> Rc<CopyProbe> {
    let probe = Rc::default();
    let first = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9)]))
    }
    .run(&server_side_bucket(peer), Some(peer));
    assert_eq!(first.server_side_objects, 2);
    probe
}

#[test]
fn given_several_missing_segments_when_copying_inside_the_store_should_copy_them_at_once() {
    let peer = peer_with(&[(0, 9), (10, 19), (20, 29)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    let wanted = manifest(None, &[(0, 9), (10, 19), (20, 29)]);

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(wanted.clone())
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(own.most_copies_in_flight.get(), 3);
    assert_eq!(own.copies_in_flight.get(), 0);
    assert_eq!(outcome.copied_segments, 3);
    assert_eq!(outcome.server_side_objects, 6);
    assert_eq!(own.manifest(), Some(wanted));
}

/// Both logs are copied inside the store at once: the first is refused
/// for the credentials, and the second reports no CRC32C before that
/// refusal holds.
#[test]
fn given_copies_at_once_that_stream_for_different_reasons_when_counting_should_count_each_reason() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    own.copy_crc32c.set(Reported::Nothing);
    *own.denied_copy.borrow_mut() = Some(key(&copy_root(), 0, 9, SegmentObject::Log));
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(wanted.clone())
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Denied, 1), (CopyFallback::NoChecksum, 1)])
    );
    assert_eq!(own.manifest(), Some(wanted));
}

#[test]
fn given_a_version_that_fails_while_copies_are_in_flight_when_copying_should_queue_the_keys_of_every_copy()
 {
    let peer = peer_with(&[(0, 9), (10, 19), (20, 29)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 20, 29, SegmentObject::Log));
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19), (20, 29)]))
    }
    .run(&own, Some(&peer));

    assert!(outcome.error.is_some());
    assert!(
        own.copies
            .borrow()
            .contains(&key(&copy_root(), 20, 29, SegmentObject::Log)),
        "the copy in flight ended"
    );
    assert_eq!(outcome.copied_segments, 0);
    assert_eq!(outcome.failed, []);
    assert_eq!(own.manifest(), Some(manifest(None, &[])));
    let pending: BTreeSet<&str> = outcome
        .pending
        .iter()
        .map(|pending| pending.key.as_str())
        .collect();
    let copied: Vec<String> = [(0, 9), (10, 19), (20, 29)]
        .into_iter()
        .flat_map(|(start, end)| {
            SegmentObject::ALL.map(|object| key(&copy_root(), start, end, object))
        })
        .collect();
    assert_eq!(
        pending,
        copied.iter().map(String::as_str).collect::<BTreeSet<_>>()
    );
}

/// The `.index` of the last segment is still copying when the version fails,
/// and its `.log` must not follow: the node may report its store writes
/// settled once the copies in flight end.
#[test]
fn given_a_version_that_fails_while_copies_are_in_flight_when_copying_should_start_no_other_object()
{
    let peer = peer_with(&[(0, 9), (10, 19), (20, 29)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 20, 29, SegmentObject::Index));
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19), (20, 29)]))
    }
    .run(&own, Some(&peer));

    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("storing the copy manifest failed")),
        "{outcome:?}"
    );
    let copies = own.copies.borrow();
    assert!(copies.contains(&key(&copy_root(), 20, 29, SegmentObject::Index)));
    assert!(
        !copies.contains(&key(&copy_root(), 20, 29, SegmentObject::Log)),
        "{copies:?}"
    );
    assert_eq!(outcome.failed, [], "the stop cut the copy short");
    let pending: BTreeSet<&str> = outcome
        .pending
        .iter()
        .map(|pending| pending.key.as_str())
        .collect();
    for object in SegmentObject::ALL {
        assert!(pending.contains(key(&copy_root(), 20, 29, object).as_str()));
    }
}

/// The peer's objects, which count the read slots that copies hold.
struct HeldOnly {
    peer: Rc<MemoryStore>,
    holds: Cell<usize>,
}

impl PeerReads for HeldOnly {
    fn size<'a>(
        &'a self,
        key: &'a str,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
        size_of(&*self.peer, key)
    }

    fn hold<'a>(
        &'a self,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>> {
        self.holds.set(self.holds.get() + 1);
        future::ready(Ok(Rc::clone(&self.peer) as Rc<dyn RemoteObjects>)).boxed_local()
    }
}

#[test]
fn given_objects_that_stream_through_the_node_when_copying_should_read_each_on_a_held_slot() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let reads = Rc::new(HeldOnly {
        peer,
        holds: Cell::new(0),
    });
    let own = Bucket::default();
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let outcome = block_on(Pass::of(wanted.clone()).copy_pass().run(
        &own,
        Some(Rc::clone(&reads) as Rc<dyn PeerReads>),
        &PassScopes::default(),
    ));

    assert_eq!(outcome.error, None);
    assert_eq!(reads.holds.get(), 4, "one slot for each streamed object");
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Unsupported, 4)])
    );
    assert_eq!(own.manifest(), Some(wanted));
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
        assert_eq!(outcome.refused, BTreeMap::from([(fallback, 1)]));
        assert_eq!(own.copies.borrow().len(), 1, "asked once");
        assert_eq!(outcome.streamed, BTreeMap::from([(fallback, 4)]));
        assert_eq!(outcome.server_side_objects, 0);
        assert_eq!(own.manifest(), Some(wanted));
        assert_eq!(own.holds(0, 9, SegmentObject::Log), Some(log_bytes(0, 9)));
    }
}

#[test]
fn given_a_copy_inside_the_store_that_fails_for_now_when_copying_should_fail_the_segment_without_streaming()
 {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    own.copy_error
        .set(Some(|| ObjectStoreError::Unavailable("503".to_owned())));

    let failed = Pass::server_side(manifest(None, &[(0, 9)])).run(&own, Some(&peer));

    assert!(failed.error.is_some());
    assert_eq!(failed.refused, BTreeMap::new(), "a retry may succeed");
    assert_eq!(failed.streamed, BTreeMap::new());
    assert_eq!(failed.failed, [(0, 9)]);
    let pending: Vec<&str> = failed
        .pending
        .iter()
        .map(|pending| pending.key.as_str())
        .collect();
    assert_eq!(
        pending,
        SegmentObject::ALL.map(|object| key(&copy_root(), 0, 9, object)),
        "both keys wait to be deleted"
    );
    assert_eq!(objects(own.puts.borrow().iter()), Vec::<&str>::new());
    assert_eq!(own.manifest().map(|listed| listed.segments.len()), Some(0));
}

#[test]
fn given_a_copy_inside_the_store_of_another_crc32c_when_copying_should_queue_it_and_list_nothing_until_a_retry_matches()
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
    assert_eq!(failed.refused, BTreeMap::new(), "a retry may copy it right");
    assert_eq!(*own.deletes.borrow(), Vec::<String>::new());
    assert_eq!(own.manifest().map(|listed| listed.segments.len()), Some(0));
    assert!(failed.pending.iter().any(|pending| pending.key == log));

    own.copy_crc32c.set(Reported::Actual);
    let retried = Pass::after(&failed, wanted.clone(), 10 * HOUR + 1);
    let retried = Pass {
        server_side: try_server_side(),
        ..retried
    }
    .run(&own, Some(&peer));

    assert_eq!(retried.error, None);
    assert_eq!(own.manifest(), Some(wanted));
    let pending: Vec<String> = retried
        .pending
        .iter()
        .map(|pending| pending.key.clone())
        .collect();
    assert!(objects(pending.iter()).is_empty(), "{pending:?}");
}

#[test]
fn given_a_copy_inside_the_store_without_a_crc32c_when_copying_should_stream_the_log_to_check_it() {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    own.copy_crc32c.set(Reported::Nothing);
    let wanted = manifest(None, &[(0, 9)]);

    let outcome = Pass::server_side(wanted.clone()).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.refused,
        BTreeMap::from([(CopyFallback::NoChecksum, 1)])
    );
    assert_eq!(
        (outcome.server_side_objects, outcome.streamed),
        (1, BTreeMap::from([(CopyFallback::NoChecksum, 1)])),
        "the index needs no CRC32C, the log is streamed and checked"
    );
    assert_eq!(
        objects(own.puts.borrow().iter()),
        [key(&copy_root(), 0, 9, SegmentObject::Log)]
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
    assert_eq!(outcome.refused, BTreeMap::new());
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Unsupported, 2)])
    );
}

#[test]
fn given_a_refusal_when_choosing_how_the_next_passes_copy_should_stream_until_the_retry() {
    let copies = PeerCopies::default();
    let retry = u64::try_from(SERVER_SIDE_COPY_RETRY.as_micros()).unwrap();
    let source = peer_source();
    let choose =
        |origin: &str, now: u64| copies.server_side(origin, Some(&source), admitted(), now);

    assert!(matches!(
        copies.server_side("dc-a", None, admitted(), HOUR),
        ServerSideCopy::Skip(CopyFallback::Unsupported)
    ));
    let ServerSideCopy::Try(first) = choose("dc-a", HOUR) else {
        panic!("a peer with a source copies inside the store first");
    };
    assert!(
        first
            .probe
            .refuse(CopyFallback::Denied, HOUR, SERVER_SIDE_COPY_RETRY)
    );
    assert!(
        !first
            .probe
            .refuse(CopyFallback::Denied, HOUR + 1, SERVER_SIDE_COPY_RETRY),
        "a pass that ran beside it met the same refusal"
    );

    assert!(matches!(
        choose("dc-a", HOUR + 2),
        ServerSideCopy::Skip(CopyFallback::Denied)
    ));
    assert!(
        matches!(choose("dc-c", HOUR + 2), ServerSideCopy::Try(_)),
        "per peer"
    );
    let ServerSideCopy::Try(again) = choose("dc-a", HOUR + 1 + retry) else {
        panic!("the refusal ran out");
    };
    assert!(Rc::ptr_eq(&again.probe, &first.probe), "one probe per peer");
}

/// Passes of one peer start before any of them met a refusal. The first
/// refusal holds for the others at once, so the store gets one request.
#[test]
fn given_passes_that_started_before_a_refusal_when_one_meets_it_should_spare_the_others_the_request()
 {
    let peer = peer_with(&[(0, 9)]);
    let refusing = || {
        let own = server_side_bucket(&peer);
        own.copy_error.set(Some(|| {
            ObjectStoreError::Auth("403 AccessDenied".to_owned())
        }));
        own
    };
    // Two partitions, so the second finds nothing of the first's copy.
    let (first_own, second_own) = (refusing(), refusing());
    let probe = Rc::default();
    let pass = || Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9)]))
    };
    let (first, second) = (pass(), pass());

    let first = first.run(&first_own, Some(&peer));
    let second = second.run(&second_own, Some(&peer));

    assert_eq!(first.refused, BTreeMap::from([(CopyFallback::Denied, 1)]));
    assert_eq!(first_own.copies.borrow().len(), 1);
    assert_eq!(second.refused, BTreeMap::new(), "the refusal is not new");
    assert!(
        second_own.copies.borrow().is_empty(),
        "one request for both passes"
    );
    assert_eq!(second.streamed, BTreeMap::from([(CopyFallback::Denied, 2)]));
}

/// While one copy probes the store, the copies of other passes wait for
/// what it learns, and a probe that ends without an answer hands over.
#[test]
fn given_a_probe_in_flight_when_another_copy_asks_should_wait_for_its_answer() {
    let probe = CopyProbe::default();

    let ProbeAnswer::Copy(Some(claim)) = block_on(probe.ask(HOUR, FromPeer::Both)) else {
        panic!("the first copy probes");
    };
    let mut waiting = Box::pin(probe.ask(HOUR, FromPeer::Both));
    assert!(
        waiting.as_mut().now_or_never().is_none(),
        "waits for the probe"
    );
    drop(claim);
    assert!(
        matches!(
            waiting.as_mut().now_or_never(),
            Some(ProbeAnswer::Copy(Some(_)))
        ),
        "a probe without an answer hands over"
    );
    drop(waiting);

    let ProbeAnswer::Copy(Some(claim)) = block_on(probe.ask(HOUR, FromPeer::Both)) else {
        panic!("nobody probes now");
    };
    let mut waiting = Box::pin(probe.ask(HOUR, FromPeer::Both));
    assert!(waiting.as_mut().now_or_never().is_none());
    assert!(probe.refuse(CopyFallback::Refused, HOUR, SERVER_SIDE_COPY_RETRY));
    drop(claim);
    assert!(matches!(
        waiting.as_mut().now_or_never(),
        Some(ProbeAnswer::Stream(CopyFallback::Refused))
    ));
}

/// A probe that ends without an answer hands over to one waiting copy, not
/// all of them: only one can probe next. A copy woken to probe that goes
/// before it does hands over in turn.
#[test]
fn given_copies_waiting_on_a_probe_without_an_answer_when_it_ends_should_wake_only_the_next() {
    let probe = CopyProbe::default();
    let ProbeAnswer::Copy(Some(claim)) = block_on(probe.ask(HOUR, FromPeer::Both)) else {
        panic!("the first copy probes");
    };
    let mut cancelled = Box::pin(probe.ask(HOUR, FromPeer::Both));
    let mut next = Box::pin(probe.ask(HOUR, FromPeer::Both));
    let mut last = Box::pin(probe.ask(HOUR, FromPeer::Both));
    for waiting in [&mut cancelled, &mut next] {
        assert!(waiting.as_mut().now_or_never().is_none());
    }
    let last_woken = Arc::new(Woken::default());
    let waker = task::waker(Arc::clone(&last_woken));
    assert!(
        last.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    drop(claim);
    drop(cancelled);

    let Some(ProbeAnswer::Copy(Some(claim))) = next.as_mut().now_or_never() else {
        panic!("the wake of a cancelled copy goes to the next");
    };
    assert!(
        !last_woken.0.load(Ordering::SeqCst),
        "the others wait for the new probe, unwoken"
    );
    drop(claim);
    let Some(ProbeAnswer::Copy(Some(claim))) = last.as_mut().now_or_never() else {
        panic!("the probe goes on down the queue");
    };
    let mut waiting = [
        Box::pin(probe.ask(HOUR, FromPeer::Both)),
        Box::pin(probe.ask(HOUR, FromPeer::Both)),
    ];
    for waiting in &mut waiting {
        assert!(waiting.as_mut().now_or_never().is_none());
    }

    assert!(probe.refuse(CopyFallback::Refused, HOUR, SERVER_SIDE_COPY_RETRY));
    drop(claim);

    for waiting in &mut waiting {
        assert!(
            matches!(
                waiting.as_mut().now_or_never(),
                Some(ProbeAnswer::Stream(CopyFallback::Refused))
            ),
            "an answer wakes every copy"
        );
    }
}

/// The `.index` needs no CRC32C, so its copy shows nothing of whether the
/// store reports one. The passes of other partitions wait until the `.log`
/// of the probing pass shows it, rather than each meet the same refusal.
#[test]
fn given_a_probe_whose_index_copies_when_the_log_reports_no_crc32c_should_spare_the_waiting_passes()
{
    let peer = peer_with(&[(0, 9)]);
    let without_crc32c = || {
        let own = server_side_bucket(&peer);
        own.copy_crc32c.set(Reported::Nothing);
        own.copy_yields.set(true);
        own
    };
    let (first_own, second_own) = (without_crc32c(), without_crc32c());
    let probe = Rc::default();
    let pass = || {
        Pass {
            server_side: server_side_with(&probe, admitted()),
            ..Pass::of(manifest(None, &[(0, 9)]))
        }
        .copy_pass()
    };
    let peer_objects = || Some(unheld(Rc::clone(&peer)));
    let (first_scopes, second_scopes) = (PassScopes::default(), PassScopes::default());

    let (first, second) = block_on(future::join(
        pass().run(&first_own, peer_objects(), &first_scopes),
        pass().run(&second_own, peer_objects(), &second_scopes),
    ));

    assert_eq!(
        first.refused,
        BTreeMap::from([(CopyFallback::NoChecksum, 1)])
    );
    assert_eq!(first_own.copies.borrow().len(), 2, "the index and the log");
    assert!(
        second_own.copies.borrow().is_empty(),
        "waited for the log of the probe: {:?}",
        second_own.copies.borrow()
    );
    assert_eq!(
        second.streamed,
        BTreeMap::from([(CopyFallback::NoChecksum, 2)])
    );
    assert_eq!(second.error, None);
}

/// The peer retired, or failed its identity check, after the pass started.
/// No copy inside the store may read its bucket from then on, and the
/// pass must not take the refusal for one of the store.
#[test]
fn given_a_peer_the_node_stops_serving_during_a_pass_when_copying_inside_the_store_should_send_no_request()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let serves = Rc::new(Cell::new(true));
    let gate = Rc::clone(&serves);
    let admits: PeerAdmits = Rc::new(move || {
        let open = gate.get();
        // The peer retires once its first object is copied.
        gate.set(false);
        if open {
            Ok(())
        } else {
            Err(ObjectStoreError::Unavailable("peer retired".to_owned()))
        }
    });

    let outcome = Pass {
        server_side: server_side_with(&Rc::default(), admits),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .run(&own, Some(&peer));

    assert!(!serves.get());
    assert_eq!(
        *own.copies.borrow(),
        [key(&copy_root(), 0, 9, SegmentObject::Index)],
        "the log of the first segment and the second segment send nothing"
    );
    assert_eq!(
        outcome.refused,
        BTreeMap::new(),
        "not a refusal of the store"
    );
    assert_eq!(outcome.streamed, BTreeMap::new());
    assert_eq!(outcome.failed, [(0, 9), (10, 19)]);
    assert_eq!(own.manifest().map(|listed| listed.segments.len()), Some(0));
}

/// The executor's store asks the gate inside the job, so a queued copy
/// of a peer the node stopped serving never reaches the store.
#[test]
fn given_the_tier_service_store_and_a_closed_gate_when_copying_inside_it_should_fail_without_a_refusal()
 {
    let peer = peer_with(&[(0, 9)]);
    let own = ExecutorPeerCopyStore::new(
        Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new()))),
        own_root(),
    );
    let closed: PeerAdmits =
        Rc::new(|| Err(ObjectStoreError::Unavailable("peer retired".to_owned())));
    let pass = CopyPass {
        peer_root: peer_root(),
        copy_root: copy_root(),
        wanted: manifest(None, &[(0, 9)]),
        committed: Some(manifest(None, &[(0, 9)])),
        held: None,
        pending: Vec::new(),
        failing: BTreeMap::new(),
        removal_checked_at: None,
        progress: Rc::default(),
        now: 10 * HOUR,
        runtime: Rc::new(TestClock::default()),
        grace: Duration::ZERO,
        segments_per_pass: 1,
        server_side: server_side_with(&Rc::default(), closed),
    };

    let outcome = block_on(pass.run(&own, Some(unheld(peer)), &PassScopes::default()));

    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("peer retired")),
        "{outcome:?}"
    );
    assert_eq!(outcome.refused, BTreeMap::new());
    assert_eq!(outcome.streamed, BTreeMap::new());
    assert_eq!(outcome.failed, [(0, 9)]);
}

#[test]
fn given_a_streamed_put_that_fails_when_counting_the_fallbacks_should_count_only_stored_objects() {
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket::default();
    *own.refuse.borrow_mut() = Some(".log");

    let outcome = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));

    assert!(outcome.error.is_some());
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Unsupported, 1)]),
        "the index alone was stored"
    );

    *own.refuse.borrow_mut() = Some(".index");
    let none = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
    assert_eq!(none.streamed, BTreeMap::new());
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
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");
    let wanted = manifest(None, &[(0, 9), (10, 19)]);

    let failed = Pass::of(wanted).run(&own, Some(&peer));

    assert!(failed.error.is_some());
    assert_eq!(
        objects(failed.pending.iter().map(|pending| &pending.key)),
        [
            key(&copy_root(), 0, 9, SegmentObject::Log),
            key(&copy_root(), 0, 9, SegmentObject::Index),
            key(&copy_root(), 10, 19, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Index),
        ]
    );

    *own.refuse.borrow_mut() = None;
    let trimmed = manifest(Some(19), &[]);
    Pass::after(&failed, trimmed, 12 * HOUR).run(&own, Some(&peer));

    for (start, end) in [(0, 9), (10, 19)] {
        assert_eq!(own.holds(start, end, SegmentObject::Log), None);
        assert_eq!(own.holds(start, end, SegmentObject::Index), None);
    }
}
