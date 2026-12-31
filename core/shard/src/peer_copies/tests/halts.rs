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

//! Copies whose pass halts, or waits for a version, while they run.

use iggy_object_store::ReadOnlyStore;

use super::*;
use crate::peers::{PeerRead, PeerStatus, PeerStore, SharedPeerStatus};
use crate::tier_service::test_store::TestStore;

/// Poll `future` until it ends, at most as often as a pass whose waits all
/// end soon needs.
pub(super) fn poll_to_end<T>(mut future: LocalBoxFuture<'_, T>) -> Option<T> {
    (0..64).find_map(|_| future.as_mut().now_or_never())
}

/// The first segment is stored and its version fails while the copy of the
/// last one is in flight, which the store then refuses.
#[test]
fn given_a_copy_refused_after_a_version_failed_when_copying_should_stream_nothing() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copy_yields.set(true);
    let late = key(&copy_root(), 10, 19, SegmentObject::Index);
    *own.slow_copy.borrow_mut() = Some(late.clone());
    *own.denied_copy.borrow_mut() = Some(late.clone());
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .run(&own, Some(&peer));

    assert!(own.copies.borrow().contains(&late), "the refusal came");
    assert_eq!(objects(own.puts.borrow().iter()), Vec::<&str>::new());
    assert_eq!(outcome.streamed, BTreeMap::new());
    assert_eq!(outcome.failed, []);
}

/// The peer's objects, whose read slots come after the waits of other tasks.
struct LateSlot {
    peer: Rc<MemoryStore>,
    holds: Cell<usize>,
}

impl PeerReads for LateSlot {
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
        async move {
            for _ in 0..4 {
                yield_once().await;
            }
            Ok(Rc::clone(&self.peer) as Rc<dyn RemoteObjects>)
        }
        .boxed_local()
    }
}

/// The first segment is copied inside the store, and its version fails while
/// the second one waits for a read slot to stream.
#[test]
fn given_a_read_slot_granted_after_a_version_failed_when_copying_should_put_nothing() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    *own.denied_copy.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Index));
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");
    let reads = Rc::new(LateSlot {
        peer: Rc::clone(&peer),
        holds: Cell::new(0),
    });
    let pass = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .copy_pass();
    let scopes = PassScopes::default();

    let outcome = poll_to_end(
        pass.run(&own, Some(Rc::clone(&reads) as Rc<dyn PeerReads>), &scopes)
            .boxed_local(),
    )
    .expect("the pass ends");

    assert_eq!(reads.holds.get(), 1, "the second segment asked for a slot");
    assert_eq!(objects(own.puts.borrow().iter()), Vec::<&str>::new());
    assert_eq!(outcome.failed, []);
}

#[test]
fn given_jobs_that_queue_when_a_version_fails_should_end_the_pass_without_them() {
    for queued in [SegmentObject::Index, SegmentObject::Log] {
        for server_side in [true, false] {
            let peer = peer_with(&[(0, 9), (10, 19)]);
            let probe = answered_probe(&peer);
            let own = server_side_bucket(&peer);
            let queued = key(&copy_root(), 10, 19, queued);
            *own.queued.borrow_mut() = Some(queued.clone());
            *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");
            let pass = Pass {
                server_side: if server_side {
                    server_side_with(&probe, admitted())
                } else {
                    ServerSideCopy::Skip(CopyFallback::Unsupported)
                },
                ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
            }
            .copy_pass();
            let scopes = PassScopes::default();

            let outcome = poll_to_end(
                pass.run(&own, Some(unheld(Rc::clone(&peer))), &scopes)
                    .boxed_local(),
            )
            .expect("the pass waited for a job that still queues");

            assert_eq!(outcome.failed, []);
            assert!(
                outcome.pending.iter().any(|pending| pending.key == queued),
                "{outcome:?}"
            );
        }
    }
}

/// Read slots of the peer, one per object that streams, counted while held.
struct CountedSlots {
    peer: Rc<MemoryStore>,
    held: Rc<Cell<usize>>,
}

struct CountedReads {
    peer: Rc<MemoryStore>,
    held: Rc<Cell<usize>>,
}

impl Drop for CountedReads {
    fn drop(&mut self) {
        self.held.set(self.held.get() - 1);
    }
}

impl RemoteObjects for CountedReads {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        RemoteObjects::get_range(&*self.peer, key, range)
    }
}

impl PeerReads for CountedSlots {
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
        self.held.set(self.held.get() + 1);
        let reads = CountedReads {
            peer: Rc::clone(&self.peer),
            held: Rc::clone(&self.held),
        };
        future::ready(Ok(Rc::new(reads) as Rc<dyn RemoteObjects>)).boxed_local()
    }
}

#[test]
fn given_a_put_that_queues_when_its_pass_halts_should_give_back_the_read_slot_of_the_peer() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    *own.queued.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Index));
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");
    let held = Rc::new(Cell::new(0));
    let slots = Rc::new(CountedSlots {
        peer,
        held: Rc::clone(&held),
    });
    let pass = Pass::of(manifest(None, &[(0, 9), (10, 19)])).copy_pass();
    let scopes = PassScopes::default();

    let outcome = poll_to_end(pass.run(&own, Some(slots), &scopes).boxed_local())
        .expect("the pass waited for a put that still queues");

    assert!(outcome.error.is_some());
    assert_eq!(own.queued_bodies.borrow().len(), 1);
    assert_eq!(held.get(), 0, "the queued put keeps no read slot");
}

/// Another primary may have stored and listed the key since the version of
/// this one was refused.
#[test]
fn given_a_copy_of_another_crc32c_that_ends_after_a_version_failed_should_delete_nothing() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let late = key(&copy_root(), 10, 19, SegmentObject::Log);
    *own.slow_copy.borrow_mut() = Some(late.clone());
    *own.miscopied.borrow_mut() = Some(late.clone());
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");

    let outcome = Pass {
        server_side: server_side_with(&answered_probe(&peer), admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .run(&own, Some(&peer));

    assert!(own.copies.borrow().contains(&late), "the copy ended");
    assert_eq!(*own.deletes.borrow(), Vec::<String>::new());
    assert!(outcome.pending.iter().any(|pending| pending.key == late));
}

/// The second segment ends its `.index` while the version that lists the
/// first one waits.
#[test]
fn given_a_version_that_waits_when_a_copy_ends_its_index_should_copy_its_log_meanwhile() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let index = key(&copy_root(), 10, 19, SegmentObject::Index);
    let log = key(&copy_root(), 10, 19, SegmentObject::Log);
    *own.slow_copy.borrow_mut() = Some(index);
    *own.queued.borrow_mut() = Some(copy_root().manifest_version_key(&PREFIX, 2));
    let pass = Pass {
        server_side: server_side_with(&answered_probe(&peer), admitted()),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .copy_pass();
    let scopes = PassScopes::default();

    let outcome = poll_to_end(pass.run(&own, Some(unheld(peer)), &scopes).boxed_local());

    assert!(outcome.is_none(), "the version waits");
    assert_eq!(own.current().map(|(version, _)| version), Some(1));
    assert!(own.copies.borrow().contains(&log), "{:?}", own.copies);
}

/// The only upload slot frees after the pass halted.
#[compio::test]
async fn given_a_put_that_queued_when_its_gate_closes_before_it_starts_should_store_nothing() {
    let one = ClassLimits {
        jobs: 1,
        bytes: None,
    };
    let config = TierServiceConfig {
        upload: one,
        ..TierServiceConfig::default()
    };
    let service = TierService::new(MemoryStore::new(), Rc::new(IggyMessageBus::new(0)), &config);
    let scope = TierScope::new();
    let token = scope.token();
    let (open, gate) = oneshot::channel::<()>();
    let upload = service.submit(
        TierJobRequest::new(TierJobClass::Upload, token.clone()),
        move |_store| async move {
            let _: Option<()> = gate.await.ok();
        },
    );
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let halted = Rc::new(Cell::new(false));
    let admits: PeerAdmits = {
        let halted = Rc::clone(&halted);
        Rc::new(move || {
            if halted.get() {
                Err(ObjectStoreError::Unavailable("halted".to_owned()))
            } else {
                Ok(())
            }
        })
    };
    let put = own.put(
        "object",
        PutBody::from_bytes("bytes"),
        None,
        &admits,
        Box::new(|| ()),
        &token,
    );

    halted.set(true);
    open.send(()).unwrap();
    upload.await.unwrap();

    assert!(matches!(put.await, Err(ObjectStoreError::Unavailable(_))));
    assert_eq!(own.get("object", &token).await.unwrap(), None);
}

/// The peer's objects, the size of one of which waits for its slot.
struct QueuedSize {
    peer: Rc<MemoryStore>,
    queued: String,
    scope: RefCell<Option<TierScopeToken>>,
}

impl PeerReads for QueuedSize {
    fn size<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
        if key == self.queued {
            *self.scope.borrow_mut() = Some(token.clone());
            return future::pending().boxed_local();
        }
        size_of(&*self.peer, key)
    }

    fn hold<'a>(
        &'a self,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>> {
        unreachable!("the store copies inside itself")
    }
}

/// The version of the first segment fails while the size of the second one
/// queues and the copy of the third one runs, which the pass waits for.
#[test]
fn given_a_size_that_queues_when_its_pass_halts_should_cancel_it_while_a_copy_runs_on() {
    let listed = [(0, 9), (10, 19), (20, 29)];
    let peer = peer_with(&listed);
    let own = server_side_bucket(&peer);
    *own.endless.borrow_mut() = Some(key(&copy_root(), 20, 29, SegmentObject::Index));
    *own.refuse.borrow_mut() = Some("manifest-00000000000000000002.bin");
    let reads = Rc::new(QueuedSize {
        peer: Rc::clone(&peer),
        queued: key(&peer_root(), 10, 19, SegmentObject::Index),
        scope: RefCell::default(),
    });
    let pass = Pass {
        server_side: server_side_with(&answered_probe(&peer), admitted()),
        ..Pass::of(manifest(None, &listed))
    }
    .copy_pass();
    let scopes = PassScopes::default();
    let mut run = pass
        .run(&own, Some(Rc::clone(&reads) as Rc<dyn PeerReads>), &scopes)
        .boxed_local();

    let ended = (0..64).any(|_| run.as_mut().now_or_never().is_some());

    assert!(!ended, "the pass waits for the copy that runs");
    let queued = reads.scope.take().expect("the size queued");
    assert!(queued.is_cancelled(), "the queued read would still be sent");
}

/// The shard ends the pass, which is not polled again before the slot frees.
#[test]
fn given_a_size_that_queues_when_the_shard_ends_its_pass_should_cancel_it_at_once() {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    let reads = Rc::new(QueuedSize {
        peer: Rc::clone(&peer),
        queued: key(&peer_root(), 0, 9, SegmentObject::Index),
        scope: RefCell::default(),
    });
    let pass = Pass::server_side(manifest(None, &[(0, 9)])).copy_pass();
    let scopes = Rc::<PassScopes>::default();
    let running = RunningPass {
        id: 1,
        scopes: Rc::clone(&scopes),
        progress: Rc::clone(&pass.progress),
        first: true,
    };
    let mut run = pass
        .run(&own, Some(Rc::clone(&reads) as Rc<dyn PeerReads>), &scopes)
        .boxed_local();
    assert!(run.as_mut().now_or_never().is_none());
    let queued = reads.scope.take().expect("the size queued");
    assert!(!queued.is_cancelled());

    drop(running);

    assert!(queued.is_cancelled(), "the queued read would still be sent");
}

/// Another primary stored the version that lists the first segment, while
/// the upload of the second one waits for a range that the peer never
/// answers.
#[compio::test]
async fn given_an_upload_that_streams_when_its_pass_halts_should_stop_its_reads_and_free_both_slots()
 {
    let hung = key(&peer_root(), 10, 19, SegmentObject::Index);
    let provider = TestStore::default();
    for (start, end) in [(0, 9), (10, 19)] {
        for (object, bytes) in [
            (SegmentObject::Log, log_bytes(start, end)),
            (SegmentObject::Index, index_bytes(start)),
        ] {
            provider
                .inner
                .put(
                    &key(&peer_root(), start, end, object),
                    PutBody::from_bytes(bytes),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
        }
    }
    *provider.hung_key.borrow_mut() = Some(hung);
    let status = SharedPeerStatus::default();
    status.set(PeerStatus::default().after(PeerRead::Found(7)));
    let config = TierServiceConfig::default();
    let peer = PeerStore::new(
        "dc-a".to_owned(),
        peer_root(),
        ReadOnlyStore::new(provider),
        Rc::new(IggyMessageBus::new(0)),
        &config,
        status,
    );
    let source = peer.service().unwrap();
    let store = MemoryStore::new();
    store
        .put(
            &copy_root().manifest_version_key(&PREFIX, 2),
            PutBody::from_bytes(manifest(None, &[]).encode()),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    let service = TierService::new(store, Rc::new(IggyMessageBus::new(0)), &config);
    let others = TierScope::new();
    let version_slots: Vec<_> = (0..PEER_COPY_CONTROLS.jobs)
        .map(|_| {
            let (open, gate) = oneshot::channel::<()>();
            service
                .submit(
                    TierJobRequest::new(TierJobClass::PeerCopyVersion, others.token()),
                    move |_store| async move {
                        let _: Option<()> = gate.await.ok();
                    },
                )
                .detach();
            open
        })
        .collect();
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let pass = Pass {
        held: Some(HeldCopy {
            version: 1,
            manifest: manifest(None, &[]),
        }),
        removal_checked_at: Some(10 * HOUR),
        ..Pass::of(manifest(None, &[(0, 9), (10, 19)]))
    }
    .copy_pass();
    let scopes = PassScopes::default();
    let mut run = pass
        .run(&own, Some(peer.copy_objects()), &scopes)
        .boxed_local();
    poll_until(&mut run, || {
        service.load(TierJobClass::PeerCopyVersion).queued == 1
            && service.load(TierJobClass::Upload).running == 1
            && source.load(TierJobClass::PeerCopy).running == 1
    })
    .await;

    drop(version_slots);
    let outcome = compio::time::timeout(config.calls.request_timeout / 3, run)
        .await
        .expect("the upload went on after the halt");

    assert_eq!(outcome.held, None);
    assert_eq!(outcome.failed, []);
    let late = key(&copy_root(), 10, 19, SegmentObject::Index);
    assert!(!service.store().provider().keys().contains(&late));
    assert!(outcome.pending.iter().any(|pending| pending.key == late));
    compio::time::timeout(Duration::from_secs(10), async {
        while service.load(TierJobClass::Upload) != ClassLoad::default()
            || source.load(TierJobClass::PeerCopy) != ClassLoad::default()
        {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("both slots free");
}

/// The copies of three segments queue when the store refuses the first.
#[test]
fn given_copies_that_queue_when_another_is_refused_should_stream_without_asking_the_store() {
    let segments = [(0, 9), (10, 19), (20, 29)];
    let peer = peer_with(&segments);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copies_queue.set(true);
    own.copy_error.set(Some(|| {
        ObjectStoreError::Auth("403 AccessDenied".to_owned())
    }));

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &segments))
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(own.copies.borrow().len(), 1, "{:?}", own.copies.borrow());
    assert_eq!(outcome.refused, BTreeMap::from([(CopyFallback::Denied, 1)]));
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Denied, 6)])
    );
    assert_eq!(outcome.copied_segments, 3);
}

/// A rewrite of GCS takes several requests.
#[test]
fn given_a_copy_of_several_requests_when_another_is_refused_midway_should_go_on() {
    let peer = peer_with(&[(0, 9)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    *own.refused_midway.borrow_mut() = Some(Rc::clone(&probe));

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9)]))
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        *own.copies.borrow(),
        [key(&copy_root(), 0, 9, SegmentObject::Index)]
    );
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Denied, 1)])
    );
}
