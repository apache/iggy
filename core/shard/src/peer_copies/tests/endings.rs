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

//! What a pass leaves behind for each way it can end early.

use super::*;
use crate::tier_service::test_store::TestStore;

/// A removal may start and end while the store does not answer, and a
/// version stored after that brings the copy back.
#[test]
fn given_a_marker_read_without_an_answer_when_the_bound_passes_should_stop_the_pass_at_once() {
    let mut pass = WaitingPass::start();
    let last_moment = Duration::from_micros(1);
    pass.own.hung.set(true);

    assert!(pass.after(REMOVAL_CHECK_INTERVAL).is_none());
    let rest = REMOVAL_CHECK_BOUND.saturating_sub(REMOVAL_CHECK_INTERVAL + last_moment);
    assert!(pass.after(rest).is_none());
    let outcome = pass
        .after(last_moment)
        .expect("the pass waited for the read");

    assert!(!outcome.removing);
    assert!(outcome.error.is_some());
    assert_eq!(outcome.held, None, "the next pass reads the copy manifest");
    assert_eq!(
        outcome.removal_checked_at,
        Some(WaitingPass::STARTS_AT),
        "the partition stops reading the copy"
    );
}

/// The shard takes the end of a pass only with its next frame, which a full
/// inbox can hold back.
#[test]
fn given_a_job_that_queues_when_its_pass_stops_early_should_cancel_it_at_once() {
    for (ending, time) in [
        ("marker found", REMOVAL_CHECK_INTERVAL),
        ("no answer in time", REMOVAL_CHECK_BOUND),
        ("cancelled", Duration::ZERO),
    ] {
        let mut pass = WaitingPass::start();
        match ending {
            "marker found" => mark_removal(&pass.own),
            "no answer in time" => pass.own.hung.set(true),
            _ => pass.scopes.cancel(),
        }
        let queued = pass.own.queued_scopes.take();
        assert_eq!(queued.len(), 1, "{ending}");

        let outcome = pass.after(time);

        assert!(
            outcome.is_some_and(|outcome| outcome.held.is_none()),
            "{ending}"
        );
        assert!(queued[0].is_cancelled(), "{ending}");
    }
}

/// The first pass read the copy manifest and found no removal marker, and no
/// pass checked the marker before it.
#[test]
fn given_a_first_pass_in_flight_when_the_node_loses_its_writes_should_keep_reading_the_copy() {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = server_side_bucket(&peer);
    let seeded = Pass::server_side(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
    assert_eq!(seeded.copied_segments, 1);
    *own.queued.borrow_mut() = Some(key(&copy_root(), 10, 19, SegmentObject::Index));
    let mut pass = Pass::of(manifest(None, &[(0, 9), (10, 19)])).copy_pass();
    pass.server_side = server_side_with(&answered_probe(&peer), admitted());
    let progress = Rc::clone(&pass.progress);
    let started_at = pass.now;
    let scopes = Rc::<PassScopes>::default();
    assert!(
        pass.run(&own, Some(unheld(peer)), &scopes)
            .now_or_never()
            .is_none(),
        "a copy waits"
    );
    let copies = PeerCopies::default();
    copies.set_writes(true);
    let mut copy = CopiedPartition::of(&target());
    copy.running = Some(RunningPass {
        id: 1,
        scopes,
        progress,
        first: true,
    });
    copies
        .partitions
        .borrow_mut()
        .insert(target().namespace, copy);

    copies.set_writes(false);

    let mut partitions = copies.partitions.borrow_mut();
    let copy = partitions.get_mut(&target().namespace).unwrap();
    assert!(copy.running.is_none());
    assert_eq!(copy.held, None, "the next pass reads the copy manifest");
    assert_eq!(copy.removal_checked_at, Some(started_at));
    assert!(!copy.forget_lapsed(started_at + 1));
    assert_eq!(copy.installed, Some(manifest(None, &[(0, 9)])));
}

/// The only delete slot frees after the node lost its writes and before the
/// pass is polled again.
#[compio::test]
async fn given_a_delete_that_queues_when_the_node_loses_its_writes_should_never_start() {
    let version_key = |version| copy_root().manifest_version_key(&PREFIX, version);
    let listed = manifest(None, &[(0, 9)]);
    let store = MemoryStore::new();
    for version in [1, 2] {
        store
            .put(
                &version_key(version),
                PutBody::from_bytes(listed.encode()),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }
    let config = TierServiceConfig {
        delete: ClassLimits {
            jobs: 1,
            bytes: None,
        },
        ..TierServiceConfig::default()
    };
    let service = TierService::new(store, Rc::new(IggyMessageBus::new(0)), &config);
    let others = TierScope::new();
    let (open, gate) = oneshot::channel::<()>();
    let other_delete = service.submit(
        TierJobRequest::new(TierJobClass::Delete, others.token()),
        move |_store| async move {
            let _: Option<()> = gate.await.ok();
        },
    );
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let pass = Pass {
        held: Some(HeldCopy {
            version: 2,
            manifest: listed.clone(),
        }),
        pending: vec![PendingDelete {
            key: version_key(1),
            since: 0,
        }],
        removal_checked_at: Some(10 * HOUR),
        ..Pass::of(listed)
    }
    .copy_pass();
    let scopes = Rc::<PassScopes>::default();
    let mut copy = CopiedPartition::of(&target());
    copy.running = Some(RunningPass {
        id: 1,
        scopes: Rc::clone(&scopes),
        progress: Rc::clone(&pass.progress),
        first: false,
    });
    let copies = PeerCopies::default();
    copies.set_writes(true);
    copies
        .partitions
        .borrow_mut()
        .insert(target().namespace, copy);
    let mut run = pass.run(&own, None, &scopes).boxed_local();
    poll_until(&mut run, || service.load(TierJobClass::Delete).queued == 1).await;

    copies.set_writes(false);
    open.send(()).unwrap();
    other_delete.await.unwrap();
    compio::time::timeout(Duration::from_secs(10), async {
        while service.load(TierJobClass::Delete) != ClassLoad::default() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the delete slot frees");

    assert_eq!(
        service.store().provider().keys(),
        [version_key(1), version_key(2)]
    );
    let outcome = run.await;
    assert_eq!(outcome.deleted, 0);
    assert_eq!(outcome.held, None);
}

#[test]
fn given_versions_stored_before_the_shard_reads_one_when_telling_it_should_queue_one_frame() {
    let told = Rc::new(Cell::new(0));
    let takes = Rc::new(Cell::new(false));
    let progress = PassProgress::new({
        let (told, takes) = (Rc::clone(&told), Rc::clone(&takes));
        move || {
            told.set(told.get() + 1);
            takes.get()
        }
    });
    let store = |segments: &[(u64, u64)]| progress.note_stored(&manifest(None, segments));

    store(&[]);
    takes.set(true);
    store(&[(0, 9)]);
    assert_eq!(told.get(), 2, "the inbox refused the first frame");

    store(&[(0, 9), (10, 19)]);
    assert_eq!(told.get(), 2, "a frame waits");

    progress.take_notice();
    assert_eq!(
        *progress.stored(),
        Some(manifest(None, &[(0, 9), (10, 19)])),
        "the one frame reads the newest version"
    );
    store(&[(0, 9), (10, 19), (20, 29)]);
    assert_eq!(told.get(), 3, "the shard read before this version");
}

/// A first pass over a copy of two segments, whose listing of their objects
/// answers once `answer` is sent.
struct LoadingPass {
    own: Rc<Bucket>,
    clock: Rc<TestClock>,
    progress: Rc<PassProgress>,
    answer: oneshot::Sender<()>,
    run: LocalBoxFuture<'static, CopyPassOutcome>,
}

impl LoadingPass {
    fn start() -> Self {
        Self::start_on(&[], Vec::new())
    }

    /// [`Self::start`] with `leftovers` in the copy, which no manifest names,
    /// and `pending` queued by an earlier pass.
    fn start_on(leftovers: &[String], pending: Vec<PendingDelete>) -> Self {
        let listed = manifest(None, &[(0, 9), (10, 19)]);
        let peer = peer_with(&[(0, 9), (10, 19)]);
        let own = Rc::new(Bucket::default());
        let seeded = Pass::of(listed.clone()).run(&own, Some(&peer));
        assert_eq!(seeded.copied_segments, 2);
        for leftover in leftovers {
            let body = PutBody::from_bytes(log_bytes(20, 29));
            block_on(own.store.put(leftover, body, &PutOptions::default())).unwrap();
        }
        let (answer, slow_listing) = oneshot::channel();
        *own.slow_listing.borrow_mut() = Some(slow_listing);
        let clock = Rc::new(TestClock::default());
        let mut pass = Pass {
            pending,
            ..Pass::of(listed)
        }
        .copy_pass();
        pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
        let progress = Rc::clone(&pass.progress);
        let mut run = {
            let own = Rc::clone(&own);
            async move { pass.run(&*own, None, &PassScopes::default()).await }.boxed_local()
        };
        assert!(run.as_mut().now_or_never().is_none(), "the listing waits");
        Self {
            own,
            clock,
            progress,
            answer,
            run,
        }
    }

    /// Delete the copy and its removal marker, as a sweep does at its end.
    fn sweep(&self) {
        block_on(
            self.own
                .delete(&self.own.store.keys(), &TierScope::new().token()),
        )
        .unwrap();
    }
}

/// The sweep stores its marker after the first check of the pass, and
/// deletes the copy and the marker after the listing read its page.
#[test]
fn given_a_sweep_that_starts_and_ends_during_the_load_when_the_load_ends_should_serve_nothing() {
    for pass_is_polled in [true, false] {
        let mut pass = LoadingPass::start();
        mark_removal(&pass.own);
        if pass_is_polled {
            pass.clock.pass(REMOVAL_CHECK_INTERVAL);
            let outcome = pass.run.as_mut().now_or_never();
            assert!(outcome.is_some_and(|outcome| outcome.removing));
        } else {
            pass.sweep();
            pass.clock.pass(removal_fence(Duration::ZERO));
            pass.answer.send(()).unwrap();
            let outcome = block_on(pass.run);
            assert_eq!(outcome.held, None);
            assert!(outcome.error.is_some());
        }
        assert_eq!(*pass.progress.stored(), None, "polled: {pass_is_polled}");
    }
}

#[test]
fn given_a_load_past_the_bound_when_its_marker_checks_pass_should_serve_the_copy() {
    let mut pass = LoadingPass::start();
    for _ in 0..5 {
        pass.clock.pass(REMOVAL_CHECK_INTERVAL);
        assert!(pass.run.as_mut().now_or_never().is_none());
    }
    pass.answer.send(()).unwrap();

    let outcome = block_on(pass.run);

    assert_eq!(outcome.error, None);
    assert_eq!(
        *pass.progress.stored(),
        Some(manifest(None, &[(0, 9), (10, 19)]))
    );
}

/// The check that a pass over a held copy starts with gets no answer while a
/// removal could start and end.
#[test]
fn given_a_held_copy_when_its_first_check_answers_past_the_bound_should_hold_it_no_more() {
    let own = Bucket::default();
    own.hung.set(true);
    let checked_at = 10 * HOUR;
    let interval = u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
    let clock = Rc::new(TestClock::default());
    let mut pass = Pass {
        held: Some(HeldCopy {
            version: 2,
            manifest: manifest(None, &[(0, 9)]),
        }),
        removal_checked_at: Some(checked_at),
        now: checked_at + interval,
        ..Pass::of(manifest(None, &[(0, 9)]))
    }
    .copy_pass();
    pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, None, &scopes).boxed_local();
    assert!(run.as_mut().now_or_never().is_none());

    clock.pass(REMOVAL_CHECK_BOUND.saturating_sub(REMOVAL_CHECK_INTERVAL));
    let outcome = run.now_or_never().expect("the pass waited for the read");

    assert_eq!(outcome.held, None);
    assert_eq!(outcome.removal_checked_at, Some(checked_at));
}

/// The `.index` is stored, and the `.log` still copies as the pass ends.
#[test]
fn given_a_log_that_copies_when_its_pass_is_cancelled_should_count_the_index_and_the_refusal() {
    for denied in [false, true] {
        let peer = peer_with(&[(0, 9)]);
        let own = server_side_bucket(&peer);
        *own.queued.borrow_mut() = Some(key(&copy_root(), 0, 9, SegmentObject::Log));
        if denied {
            *own.denied_copy.borrow_mut() = Some(key(&copy_root(), 0, 9, SegmentObject::Index));
        }
        let pass = Pass {
            server_side: server_side_with(&answered_probe(&peer), admitted()),
            ..Pass::of(manifest(None, &[(0, 9)]))
        }
        .copy_pass();
        let scopes = PassScopes::default();
        let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
        assert!(run.as_mut().now_or_never().is_none());

        scopes.cancel();
        let outcome = run.now_or_never().expect("the pass ends");

        let index_len = index_bytes(0).len() as u64;
        assert_eq!(outcome.copied_segments, 0);
        assert_eq!(outcome.copied_bytes, index_len);
        let (inside, streamed, refused) = if denied {
            let streamed = BTreeMap::from([(CopyFallback::Denied, 1)]);
            ((0, 0), streamed.clone(), streamed)
        } else {
            ((1, index_len), BTreeMap::new(), BTreeMap::new())
        };
        assert_eq!(
            (outcome.server_side_objects, outcome.server_side_bytes),
            inside
        );
        assert_eq!(outcome.streamed, streamed);
        assert_eq!(outcome.refused, refused);
    }
}

/// The store refuses a copy that waited for its slot since the pass started.
#[test]
fn given_a_copy_refused_long_after_its_pass_started_should_hold_the_refusal_from_then() {
    let peer = peer_with(&[(0, 9)]);
    let probe = answered_probe(&peer);
    let own = server_side_bucket(&peer);
    own.copies_queue.set(true);
    own.copy_error.set(Some(|| {
        ObjectStoreError::Auth("403 AccessDenied".to_owned())
    }));
    let clock = Rc::new(TestClock::default());
    let mut pass = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::of(manifest(None, &[(0, 9)]))
    }
    .copy_pass();
    let started_at = pass.now;
    pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
    assert!(run.as_mut().now_or_never().is_none(), "the copy queues");

    clock.pass(REMOVAL_CHECK_INTERVAL);
    let outcome = run.now_or_never().expect("the pass ends");

    assert_eq!(outcome.refused, BTreeMap::from([(CopyFallback::Denied, 1)]));
    let retry_at = started_at
        + u64::try_from((REMOVAL_CHECK_INTERVAL + SERVER_SIDE_COPY_RETRY).as_micros()).unwrap();
    assert_eq!(probe.refusal(retry_at - 1), Some(CopyFallback::Denied));
    assert_eq!(probe.refusal(retry_at), None);
}

/// The load, which takes five minutes, ends with an object that no manifest
/// names. Another primary may have listed and dropped it meanwhile, also when
/// an earlier pass queued it.
#[test]
fn given_a_load_that_lasts_when_it_queues_an_object_should_wait_the_grace_from_the_end() {
    let leftover = key(&copy_root(), 20, 29, SegmentObject::Log);
    let queued_before = PendingDelete {
        key: leftover.clone(),
        since: 8 * HOUR,
    };
    for pending in [vec![], vec![queued_before]] {
        let mut pass = LoadingPass::start_on(std::slice::from_ref(&leftover), pending);
        for _ in 0..5 {
            pass.clock.pass(REMOVAL_CHECK_INTERVAL);
            assert!(pass.run.as_mut().now_or_never().is_none());
        }
        pass.answer.send(()).unwrap();

        let outcome = block_on(pass.run);

        let loaded_at = 10 * HOUR + 5 * u64::try_from(REMOVAL_CHECK_INTERVAL.as_micros()).unwrap();
        assert_eq!(outcome.deleted, 0);
        assert!(outcome.pending.iter().any(|it| it.key == leftover));
        let since: BTreeSet<u64> = outcome.pending.iter().map(|it| it.since).collect();
        assert_eq!(since, BTreeSet::from([loaded_at]));
    }
}

/// The keys to delete fill two requests. The store refuses the second, or the
/// pass is cancelled while it waits.
#[test]
fn given_deletes_that_stop_after_the_first_request_when_passing_should_count_the_ones_that_ended() {
    for cancelled in [false, true] {
        let own = Bucket::default();
        let peer = peer_with(&[(0, 9)]);
        let first = Pass::of(manifest(None, &[(0, 9)])).run(&own, Some(&peer));
        if cancelled {
            *own.queued.borrow_mut() = Some("last".to_owned());
        } else {
            *own.refuse.borrow_mut() = Some("last");
        }
        let mut pass = Pass::after(&first, manifest(None, &[(0, 9)]), 12 * HOUR);
        pass.pending = (0..MAX_KEYS_PER_REQUEST)
            .map(|key| key.to_string())
            .chain(["last".to_owned()])
            .map(|key| PendingDelete {
                key,
                since: 10 * HOUR,
            })
            .collect();
        let scopes = PassScopes::default();
        let mut run = pass.copy_pass().run(&own, None, &scopes).boxed_local();

        let ended = run.as_mut().now_or_never();
        assert_eq!(ended.is_none(), cancelled);
        let outcome = ended.unwrap_or_else(|| {
            scopes.cancel();
            run.now_or_never().expect("the pass ends")
        });

        assert!(outcome.error.is_some());
        assert_eq!(outcome.deleted, MAX_KEYS_PER_REQUEST);
        let pending: Vec<&str> = outcome.pending.iter().map(|it| it.key.as_str()).collect();
        assert_eq!(pending, ["last"], "cancelled: {cancelled}");
    }
}

/// The first copy of the segment failed here and a retry listed it, before a
/// conflict had the pass forget what it held.
#[test]
fn given_keys_queued_long_ago_that_the_loaded_manifest_lists_when_the_peer_trims_them_should_start_their_grace_again()
 {
    let peer = peer_with(&[(0, 9), (10, 19)]);
    let own = Bucket::default();
    Pass::of(manifest(None, &[(0, 9), (10, 19)])).run(&own, Some(&peer));
    let trimmed = manifest(Some(9), &[(10, 19)]);
    let pending = SegmentObject::ALL
        .map(|object| PendingDelete {
            key: key(&copy_root(), 0, 9, object),
            since: 10 * HOUR,
        })
        .to_vec();

    let outcome = Pass {
        pending,
        now: 12 * HOUR,
        ..Pass::of(trimmed.clone())
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(own.manifest(), Some(trimmed.clone()));
    assert_eq!(outcome.deleted, 0, "polls planned before may read them");
    assert!(own.holds(0, 9, SegmentObject::Log).is_some());

    let later = Pass::after(&outcome, trimmed, 13 * HOUR).run(&own, Some(&peer));

    assert_eq!(later.error, None);
    assert_eq!(own.holds(0, 9, SegmentObject::Log), None);
}

#[test]
fn given_a_version_stored_without_an_answer_when_its_pass_is_cancelled_should_count_and_serve_its_segment()
 {
    let peer = peer_with(&[(0, 9)]);
    let own = Bucket {
        unanswered: Some("manifest-00000000000000000002.bin"),
        ..Bucket::default()
    };
    let listed = manifest(None, &[(0, 9)]);
    let pass = Pass::of(listed.clone()).copy_pass();
    let progress = Rc::clone(&pass.progress);
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
    assert!(run.as_mut().now_or_never().is_none());

    scopes.cancel();
    let outcome = run.now_or_never().expect("the pass ends");

    assert_eq!(own.manifest(), Some(listed.clone()));
    assert_eq!(outcome.copied_segments, 1);
    assert_eq!(*progress.stored(), Some(listed));
}

/// Nobody polls the create after it was submitted, as when its pass ended.
#[compio::test]
async fn given_a_version_that_the_store_took_when_nobody_reads_the_answer_should_still_tell_of_it()
{
    let service = TierService::new(
        MemoryStore::new(),
        Rc::new(IggyMessageBus::new(0)),
        &TierServiceConfig::default(),
    );
    let own = ExecutorPeerCopyStore::new(service, own_root());
    let scope = TierScope::new();
    let token = scope.token();
    let told = Rc::new(Cell::new(0));
    let create = || {
        let told = Rc::clone(&told);
        let on_stored = Box::new(move || told.set(told.get() + 1));
        own.create_then("version", PutBody::from_bytes("v"), on_stored, &token)
    };

    let unread = create();
    let stored = async {
        while told.get() == 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    compio::time::timeout(Duration::from_secs(10), stored)
        .await
        .expect("the job tells of the version");
    drop(unread);

    let taken = create().await;
    assert!(
        matches!(taken, Err(ObjectStoreError::PreconditionFailed { .. })),
        "{taken:?}"
    );
    assert_eq!(told.get(), 1, "a version that is taken was not stored");
}

/// The stream of the `.index` outlasts the refusal of its copy, so the `.log`
/// asks the store again, which refuses it for another reason.
#[test]
fn given_a_second_refusal_after_the_first_lapsed_when_one_pass_meets_both_should_count_each() {
    let peer = peer_with(&[(0, 9)]);
    let own = server_side_bucket(&peer);
    own.copy_error.set(Some(|| {
        ObjectStoreError::Auth("403 AccessDenied".to_owned())
    }));
    let (answer, slow_put) = oneshot::channel();
    *own.slow_put.borrow_mut() = Some(slow_put);
    let clock = Rc::new(TestClock::default());
    let mut pass = Pass {
        server_side: server_side_with(&answered_probe(&peer), admitted()),
        ..Pass::of(manifest(None, &[(0, 9)]))
    }
    .copy_pass();
    pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
    assert!(run.as_mut().now_or_never().is_none(), "the put waits");
    for _ in 0..SERVER_SIDE_COPY_RETRY.as_secs() / REMOVAL_CHECK_INTERVAL.as_secs() {
        clock.pass(REMOVAL_CHECK_INTERVAL);
        assert!(run.as_mut().now_or_never().is_none());
    }

    own.copy_error
        .set(Some(iggy_object_store::copies_unsupported));
    answer.send(()).unwrap();
    let outcome = block_on(run);

    assert_eq!(outcome.error, None);
    let once_each = BTreeMap::from([(CopyFallback::Denied, 1), (CopyFallback::Unsupported, 1)]);
    assert_eq!(outcome.refused, once_each);
    assert_eq!(outcome.streamed, once_each);
}

/// The store stored the `.index`, or refused its copy, and the pass never
/// read the answer.
#[test]
fn given_an_object_without_an_answer_when_its_pass_is_cancelled_should_count_what_the_store_said() {
    let peer = peer_with(&[(0, 9)]);
    let index_len = index_bytes(0).len() as u64;
    let (unsupported, denied) = (CopyFallback::Unsupported, CopyFallback::Denied);
    for (copies_inside, refuses, counted) in [
        (false, false, (index_len, 0, vec![unsupported], vec![])),
        (true, false, (index_len, 1, vec![], vec![])),
        (true, true, (0, 0, vec![], vec![denied])),
    ] {
        let mut own = server_side_bucket(&peer);
        own.unanswered = Some(".index");
        if refuses {
            own.copy_error.set(Some(|| {
                ObjectStoreError::Auth("403 AccessDenied".to_owned())
            }));
        }
        let mut pass = Pass::of(manifest(None, &[(0, 9)]));
        let probe = answered_probe(&peer);
        if copies_inside {
            pass.server_side = server_side_with(&probe, admitted());
        }
        let pass = pass.copy_pass();
        let now = pass.now;
        let scopes = PassScopes::default();
        let mut run = pass
            .run(&own, Some(unheld(Rc::clone(&peer))), &scopes)
            .boxed_local();
        assert!(run.as_mut().now_or_never().is_none());

        scopes.cancel();
        let outcome = run.now_or_never().expect("the pass ends");

        let reasons = |counts: &BTreeMap<CopyFallback, usize>| counts.keys().copied().collect();
        assert_eq!(
            (
                outcome.copied_bytes,
                outcome.server_side_objects,
                reasons(&outcome.streamed),
                reasons(&outcome.refused),
            ),
            counted
        );
        assert_eq!(probe.refusal(now), refuses.then_some(denied));
    }
}

/// Nobody polls the requests after they were submitted.
#[compio::test]
async fn given_objects_that_the_store_took_when_nobody_reads_the_answers_should_still_tell_of_them()
{
    let service = TierService::new(
        TestStore::default(),
        Rc::new(IggyMessageBus::new(0)),
        &TierServiceConfig::default(),
    );
    let own = ExecutorPeerCopyStore::new(service, own_root());
    let scope = TierScope::new();
    let token = scope.token();
    let admits = admitted();
    let told = Rc::new(RefCell::new(Vec::new()));
    let source = peer_source();
    let tells = |request| {
        let told = Rc::clone(&told);
        move || told.borrow_mut().push(request)
    };
    let wait = |requests: usize| {
        let told = Rc::clone(&told);
        let wait = async move {
            while told.borrow().len() < requests {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        compio::time::timeout(Duration::from_secs(10), wait)
    };

    let put = own.put(
        "from",
        PutBody::from_bytes("bytes"),
        None,
        &admits,
        Box::new(tells("put")),
        &token,
    );
    wait(1).await.expect("the put tells");
    let copied = tells("copy");
    let on_answer: OnCopyAnswer = Box::new(move |answer| {
        assert!(answer.is_ok());
        copied();
    });
    let copy = own.copy(&source, "from", "to", 5, &admits, on_answer, &token);
    wait(2).await.expect("the copy tells");

    drop((put, copy));
    assert_eq!(*told.borrow(), ["put", "copy"]);
}
