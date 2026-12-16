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
