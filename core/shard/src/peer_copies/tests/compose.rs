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

//! The merged segments of the peer whose `.log` the copy joins from its own
//! copies of their sources.

use std::ops::Range;

use iggy_object_store::{
    DeleteOutcome, ListPage, ListRequest, ObjectMeta, PartsUpload, PutOutcome, StoredPart,
};

use super::halts::poll_to_end;
use super::*;
use crate::tier_service::{PartsPolicy, StoreCallPolicy, StoreWriter};

const MERGED_INDEX: &[u8] = &[0xee; 48];

/// A fault of the store, set before a pass.
type Fault = fn(&Bucket);

/// The peer's store with the objects of `segments`, and of the segment that
/// a merge made of `sources`, whose `.log` is theirs back to back.
fn peer_with_merge(
    segments: &[(u64, u64)],
    sources: &[(u64, u64)],
) -> (Rc<MemoryStore>, ManifestSegment) {
    let peer = peer_with(segments);
    let log: Vec<u8> = sources
        .iter()
        .flat_map(|(start, end)| log_bytes(*start, *end))
        .collect();
    let (start, end) = (sources[0].0, sources[sources.len() - 1].1);
    let merged = ManifestSegment {
        size: log.len() as u64,
        crc32c: crc32c::crc32c(&log),
        ..segment(start, end)
    };
    for (object, bytes) in [
        (SegmentObject::Log, Bytes::from(log)),
        (SegmentObject::Index, Bytes::from_static(MERGED_INDEX)),
    ] {
        block_on(peer.put(
            &key(&peer_root(), start, end, object),
            PutBody::from_bytes(bytes),
            &PutOptions::default(),
        ))
        .unwrap();
    }
    (peer, merged)
}

/// The peer manifest that lists `segments`.
fn listing(segments: Vec<ManifestSegment>) -> PartitionManifest {
    PartitionManifest {
        floor: segments.last().map(|segment| segment.end_offset),
        segments,
        ..manifest(None, &[])
    }
}

fn joining_bucket() -> Bucket {
    let own = Bucket::default();
    own.joins.set(true);
    own
}

/// The keys of the objects that a pass queued for deletion.
fn queued(outcome: &CopyPassOutcome) -> Vec<&str> {
    let mut keys = objects(outcome.pending.iter().map(|pending| &pending.key));
    keys.sort_unstable();
    keys
}

fn keys_of(segments: &[(u64, u64)]) -> Vec<String> {
    let mut keys: Vec<String> = segments
        .iter()
        .flat_map(|(start, end)| {
            SegmentObject::ALL.map(|object| key(&copy_root(), *start, *end, object))
        })
        .collect();
    keys.sort_unstable();
    keys
}

/// The copy of `segments` that a first pass made, with the puts it made
/// cleared.
fn copied(own: &Bucket, peer: &Rc<MemoryStore>, segments: &[(u64, u64)]) -> CopyPassOutcome {
    let first = Pass::of(manifest(None, segments)).run(own, Some(peer));
    assert_eq!(first.copied_segments, segments.len());
    own.puts.borrow_mut().clear();
    first
}

#[test]
fn given_a_merge_of_copied_segments_when_passing_should_join_its_log_in_the_store_and_copy_only_its_index()
 {
    let (peer, merged) = peer_with_merge(
        &[(0, 9), (10, 19), (20, 29), (30, 39)],
        &[(0, 9), (10, 19), (20, 29)],
    );
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19), (20, 29), (30, 39)]);
    let (version, _) = own.current().unwrap();
    let wanted = listing(vec![merged, segment(30, 39)]);

    let outcome = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 1);
    assert_eq!(
        (outcome.composed_segments, outcome.composed_bytes),
        (1, merged.size)
    );
    assert_eq!(
        outcome.copied_bytes,
        MERGED_INDEX.len() as u64,
        "only the .index crosses between the regions"
    );
    assert_eq!(outcome.compose_fallbacks, []);
    assert_eq!(
        *own.composes.borrow(),
        [[
            key(&copy_root(), 0, 9, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Log),
            key(&copy_root(), 20, 29, SegmentObject::Log),
            key(&copy_root(), 0, 29, SegmentObject::Log),
        ]]
    );
    let joined = own.holds(0, 29, SegmentObject::Log).unwrap();
    assert_eq!(crc32c::crc32c(&joined), merged.crc32c);
    assert_eq!(joined.len() as u64, merged.size);
    assert_eq!(
        own.holds(0, 29, SegmentObject::Index).as_deref(),
        Some(MERGED_INDEX)
    );
    assert_eq!(own.manifest(), Some(wanted));
    assert_eq!(
        *own.puts.borrow(),
        [
            key(&copy_root(), 0, 29, SegmentObject::Index),
            copy_root().manifest_version_key(&PREFIX, version + 1),
        ],
        "one version lists the merged segment in the place of its sources"
    );
    assert_eq!(
        queued(&outcome),
        keys_of(&[(0, 9), (10, 19), (20, 29)]),
        "the sources wait out the grace"
    );
}

#[test]
fn given_a_merge_that_the_shadow_has_not_committed_when_passing_should_keep_the_sources_until_it_does()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let sources = manifest(None, &[(0, 9), (10, 19)]);
    let wanted = listing(vec![merged]);

    let read = Pass {
        committed: Some(sources.clone()),
        ..Pass::after(&first, wanted.clone(), 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!(read.error, None);
    assert_eq!((read.copied_segments, read.composed_segments), (0, 0));
    assert!(own.composes.borrow().is_empty());
    assert_eq!(
        own.manifest(),
        Some(sources),
        "the shadow still serves them"
    );

    let committed = Pass::after(&read, wanted.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

    assert_eq!(committed.composed_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
}

/// Each fault of the store, set before the pass after the merge, and the
/// fallback it is counted as.
#[test]
fn given_a_join_that_the_store_cannot_make_when_passing_should_copy_the_merged_log_from_the_peer_and_count_why()
 {
    let cases: [(&str, Fault, ComposeFallback); 3] = [
        (
            "a store that joins nothing",
            |own| own.joins.set(false),
            ComposeFallback::Unsupported,
        ),
        (
            "a source copy that is gone",
            |own| {
                let gone = key(&copy_root(), 10, 19, SegmentObject::Log);
                let deleted = block_on(ObjectStore::delete(&*own.store, &[gone])).unwrap();
                assert!(deleted.is_complete());
            },
            ComposeFallback::Sources,
        ),
        (
            "a joined object of another CRC32C",
            |own| {
                own.join_error
                    .set(Some(|| ObjectStoreError::ChecksumMismatch {
                        key: "joined".to_owned(),
                    }));
            },
            ComposeFallback::Check,
        ),
    ];
    for (case, fault, fallback) in cases {
        let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
        let own = joining_bucket();
        let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
        let (version, _) = own.current().unwrap();
        fault(&own);
        let wanted = listing(vec![merged]);

        let outcome = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

        assert_eq!(outcome.error, None, "{case}");
        assert_eq!(outcome.compose_fallbacks, [fallback], "{case}");
        assert_eq!(outcome.composed_segments, 0, "{case}");
        assert_eq!(
            outcome.copied_bytes,
            merged.size + MERGED_INDEX.len() as u64,
            "{case}"
        );
        let log = own.holds(0, 19, SegmentObject::Log).unwrap();
        assert_eq!(crc32c::crc32c(&log), merged.crc32c, "{case}");
        assert_eq!(own.manifest(), Some(wanted), "{case}");
        assert_eq!(
            own.current().map(|(current, _)| current),
            Some(version + 1),
            "{case}: one version swaps the sources for the merged segment"
        );
    }
}

#[test]
fn given_sources_that_do_not_add_up_to_the_merged_segment_when_passing_should_copy_it_from_the_peer()
 {
    // The merged segment of the peer holds bytes of its own.
    let peer = peer_with(&[(0, 9), (10, 19), (0, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let wanted = manifest(None, &[(0, 19)]);

    let outcome = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert!(own.composes.borrow().is_empty(), "nothing is joined");
    assert_eq!(outcome.compose_fallbacks, [ComposeFallback::Check]);
    assert_eq!(own.holds(0, 19, SegmentObject::Log), Some(log_bytes(0, 19)));
    assert_eq!(own.manifest(), Some(wanted));
}

#[test]
fn given_a_copy_that_lacks_a_source_when_passing_should_copy_the_merged_segment_from_the_peer() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9)]);
    let wanted = listing(vec![merged]);

    let outcome = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert!(own.composes.borrow().is_empty(), "nothing is joined");
    assert_eq!(outcome.compose_fallbacks, [ComposeFallback::Sources]);
    assert_eq!(outcome.copied_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
}

#[test]
fn given_a_join_that_fails_for_now_when_passing_should_fail_the_segment_keep_its_sources_and_join_it_later()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    own.join_error
        .set(Some(|| ObjectStoreError::Throttled("slow down".to_owned())));
    let wanted = listing(vec![merged]);

    let failed = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert!(failed.error.is_some());
    assert_eq!(failed.failed, [(0, 19)]);
    assert_eq!(failed.compose_fallbacks, []);
    assert_eq!(
        failed.copied_bytes,
        MERGED_INDEX.len() as u64,
        "the .log does not cross between the regions"
    );
    assert_eq!(
        own.manifest(),
        Some(manifest(None, &[(0, 9), (10, 19)])),
        "the sources stay listed until the merged segment takes their place"
    );

    own.join_error.set(None);
    let retried = Pass::after(&failed, wanted.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

    assert_eq!(retried.error, None);
    assert_eq!(retried.composed_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
}

#[test]
fn given_a_peer_that_is_not_read_when_passing_after_a_merge_should_keep_the_sources_listed() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let wanted = listing(vec![merged]);

    let unread = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, None);

    assert_eq!(unread.error, None);
    assert_eq!(own.manifest(), Some(manifest(None, &[(0, 9), (10, 19)])));
    let read = Pass::after(&unread, wanted.clone(), 10 * HOUR + 2).run(&own, Some(&peer));
    assert_eq!(read.composed_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
}

/// The peer's objects, with the keys whose sizes were asked.
struct AskedSizes {
    peer: Rc<MemoryStore>,
    asked: RefCell<Vec<String>>,
}

impl PeerReads for AskedSizes {
    /// A tier service sends the request of a job that nobody polls.
    fn size<'a>(
        &'a self,
        key: &'a str,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<u64, ObjectStoreError>> {
        self.asked.borrow_mut().push(key.to_owned());
        size_of(&*self.peer, key)
    }

    fn hold<'a>(
        &'a self,
        _token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Rc<dyn RemoteObjects>, ObjectStoreError>> {
        future::ready(Ok(Rc::clone(&self.peer) as Rc<dyn RemoteObjects>)).boxed_local()
    }
}

/// The merged segment is still joining when the version of another copy
/// fails, and a join that the store then refuses may send nothing more.
#[test]
fn given_a_version_that_fails_while_a_join_is_in_flight_when_passing_should_start_no_other_object()
{
    for joins in [true, false] {
        halt_while_joining(joins);
    }
}

fn halt_while_joining(joins: bool) {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19), (30, 39)], &[(0, 9), (10, 19)]);
    let own = Bucket::default();
    own.joins.set(joins);
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let (version, _) = own.current().unwrap();
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 0, 19, SegmentObject::Log));
    *own.refuse.borrow_mut() = Some(format!("manifest-{:020}.bin", version + 1).leak());
    let wanted = listing(vec![merged, segment(30, 39)]);
    let sizes = Rc::new(AskedSizes {
        peer,
        asked: RefCell::default(),
    });
    let pass = Pass::after(&first, wanted, 10 * HOUR + 1).copy_pass();
    let reads = Rc::clone(&sizes) as Rc<dyn PeerReads>;

    let outcome = block_on(pass.run(&own, Some(reads), &PassScopes::default()));

    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("storing the copy manifest failed")),
        "{outcome:?}"
    );
    assert_eq!(own.composes.borrow().len(), 1, "the join was in flight");
    assert_eq!(
        *sizes.asked.borrow(),
        [(0, 19), (30, 39)].map(|(start, end)| key(&peer_root(), start, end, SegmentObject::Index)),
        "each is asked once, before the failure"
    );
    let log = key(&copy_root(), 0, 19, SegmentObject::Log);
    assert!(!own.puts.borrow().contains(&log));
    assert_eq!(outcome.compose_fallbacks, []);
    assert_eq!(outcome.failed, [], "the stop cut the copy short");
    let pending = queued(&outcome);
    for object in SegmentObject::ALL {
        assert!(pending.contains(&key(&copy_root(), 0, 19, object).as_str()));
    }
    assert_eq!(
        own.manifest(),
        Some(manifest(None, &[(0, 9), (10, 19)])),
        "the sources stay listed"
    );
}

/// The join waits for its slot for good, and the version of another copy
/// fails meanwhile.
#[test]
fn given_a_join_that_queues_when_a_version_fails_should_end_the_pass_without_it() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19), (30, 39)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let (version, _) = own.current().unwrap();
    let joined = key(&copy_root(), 0, 19, SegmentObject::Log);
    *own.queued.borrow_mut() = Some(joined.clone());
    *own.refuse.borrow_mut() = Some(format!("manifest-{:020}.bin", version + 1).leak());
    let wanted = listing(vec![merged, segment(30, 39)]);
    let pass = Pass::after(&first, wanted, 10 * HOUR + 1).copy_pass();
    let scopes = PassScopes::default();

    let outcome = poll_to_end(pass.run(&own, Some(unheld(peer)), &scopes).boxed_local())
        .expect("the pass waited for a join that still queues");

    assert!(outcome.error.is_some());
    assert!(own.composes.borrow().is_empty());
    assert_eq!(outcome.failed, [], "the stop cut the copy short");
    assert_eq!(*own.deletes.borrow(), Vec::<String>::new());
    assert!(
        outcome.pending.iter().any(|pending| pending.key == joined),
        "{outcome:?}"
    );
}

/// A memory store joins nothing, so a join that reached it would answer as
/// one that it does not take.
#[compio::test]
async fn given_a_join_that_waits_for_the_only_copy_slot_when_its_pass_halts_should_hold_up_no_version_and_join_nothing()
 {
    let slot = HeldCopySlot::over(MemoryStore::new());
    let own = ExecutorPeerCopyStore::new(slot.service.clone(), own_root());
    let scope = TierScope::new();
    let token = scope.token();
    let halted = Rc::new(Cell::new(false));
    let admits: PeerAdmits = {
        let halted = Rc::clone(&halted);
        Rc::new(move || {
            if halted.get() {
                Err(ObjectStoreError::Throttled("halted".to_owned()))
            } else {
                Ok(())
            }
        })
    };
    let mut join = own.compose(Vec::new(), "joined", 0, 0, &admits, &token);
    assert!(join.as_mut().now_or_never().is_none(), "no slot is free");

    let version = copy_root().manifest_version_key(&PREFIX, 1);
    own.create(&version, PutBody::from_bytes("version"), &token)
        .await
        .unwrap();
    assert!(own.get(&version, &token).await.unwrap().is_some());
    assert!(join.as_mut().now_or_never().is_none());

    halted.set(true);
    slot.release().await;

    assert!(matches!(join.await, Err(ObjectStoreError::Throttled(_))));
}

/// The peer trimmed (20, 29) and (40, 49), which no merged segment covers.
#[test]
fn given_retired_segments_next_to_a_merged_one_when_the_peer_is_not_read_should_keep_only_its_sources()
 {
    let segments = [(0, 9), (10, 19), (20, 29), (30, 39), (40, 49), (50, 59)];
    let (peer, merged) = peer_with_merge(&segments, &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &segments);
    let wanted = listing(vec![merged, segment(30, 39), segment(50, 59)]);

    let outcome = Pass::after(&first, wanted, 10 * HOUR + 1).run(&own, None);

    assert_eq!(outcome.error, None);
    assert_eq!(
        own.manifest(),
        Some(manifest(None, &[(0, 9), (10, 19), (30, 39), (50, 59)]))
    );
    assert_eq!(queued(&outcome), keys_of(&[(20, 29), (40, 49)]));
}

/// The second merged segment of the peer holds bytes of its own, so no
/// join makes it.
#[test]
fn given_more_merged_segments_than_a_pass_copies_when_passing_should_keep_the_sources_of_the_rest_and_count_why_later()
 {
    let segments = [(0, 9), (10, 19), (20, 29), (30, 39), (20, 39)];
    let (peer, merged) = peer_with_merge(&segments, &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &segments[..4]);
    let wanted = listing(vec![merged, segment(20, 39)]);

    let one = Pass {
        budget: 1,
        ..Pass::after(&first, wanted.clone(), 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!((one.composed_segments, one.copied_segments), (1, 1));
    assert_eq!(one.compose_fallbacks, [], "the other one was not tried");
    assert_eq!(
        own.manifest(),
        Some(listing(vec![merged, segment(20, 29), segment(30, 39)]))
    );

    let two = Pass {
        budget: 1,
        ..Pass::after(&one, wanted.clone(), 10 * HOUR + 2)
    }
    .run(&own, Some(&peer));

    assert_eq!(two.error, None);
    assert_eq!(two.compose_fallbacks, [ComposeFallback::Check]);
    assert_eq!(own.manifest(), Some(wanted));
}

/// The peer's bucket lacks one object of the merged segment, whose `.log`
/// the store does not join.
#[test]
fn given_a_merged_segment_that_the_peer_cannot_give_when_the_store_does_not_join_it_should_count_no_fallback_and_delete_nothing()
 {
    let faults: [Fault; 2] = [
        |own| own.joins.set(false),
        |own| {
            own.join_error
                .set(Some(|| ObjectStoreError::ChecksumMismatch {
                    key: "joined".to_owned(),
                }));
        },
    ];
    for fault in faults {
        for object in SegmentObject::ALL {
            let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
            let own = joining_bucket();
            let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
            fault(&own);
            let missing = key(&peer_root(), 0, 19, object);
            let deleted = block_on(ObjectStore::delete(&*peer, &[missing])).unwrap();
            assert!(deleted.is_complete());

            let outcome =
                Pass::after(&first, listing(vec![merged]), 10 * HOUR + 1).run(&own, Some(&peer));

            assert_eq!(outcome.failed, [(0, 19)]);
            assert_eq!(outcome.compose_fallbacks, [], "{object:?}");
            assert_eq!(
                *own.deletes.borrow(),
                Vec::<String>::new(),
                "another primary may have listed the key since"
            );
        }
    }
}

#[test]
fn given_an_index_that_the_peer_cannot_give_when_passing_again_should_join_no_log() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let wanted = listing(vec![merged]);
    let index = key(&peer_root(), 0, 19, SegmentObject::Index);
    let deleted = block_on(ObjectStore::delete(&*peer, std::slice::from_ref(&index))).unwrap();
    assert!(deleted.is_complete());

    let failed = Pass::after(&first, wanted.clone(), 10 * HOUR + 1).run(&own, Some(&peer));
    let again = Pass::after(&failed, wanted.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

    for outcome in [&failed, &again] {
        assert_eq!(outcome.failed, [(0, 19)]);
        assert_eq!(outcome.composed_segments, 0);
    }
    assert!(own.composes.borrow().is_empty());

    block_on(peer.put(
        &index,
        PutBody::from_bytes(MERGED_INDEX),
        &PutOptions::default(),
    ))
    .unwrap();
    let copied = Pass::after(&again, wanted.clone(), 10 * HOUR + 3).run(&own, Some(&peer));

    assert_eq!(copied.composed_segments, 1);
    assert_eq!(own.manifest(), Some(wanted));
}

/// Three merges of two segments each, whose copies a first pass made, the
/// peer's store and the peer manifest that lists the merged segments.
fn three_merges() -> (Rc<MemoryStore>, Bucket, CopyPassOutcome, PartitionManifest) {
    let segments = [(0, 9), (10, 19), (20, 29), (30, 39), (40, 49), (50, 59)];
    let peer = peer_with(&segments);
    let merged = segments
        .chunks(2)
        .map(|sources| {
            let (source_store, merged) = peer_with_merge(&[], sources);
            for object in SegmentObject::ALL {
                let key = key(&peer_root(), merged.start_offset, merged.end_offset, object);
                let bytes = block_on(ObjectStore::get_range(&*source_store, &key, 0..u64::MAX))
                    .unwrap()
                    .bytes;
                block_on(peer.put(&key, PutBody::from_bytes(bytes), &PutOptions::default()))
                    .unwrap();
            }
            merged
        })
        .collect();
    let own = joining_bucket();
    let first = copied(&own, &peer, &segments);
    (peer, own, first, listing(merged))
}

/// The `.log` of the second merged segment still waits for its slot as the
/// pass ends.
#[test]
fn given_a_join_that_queues_when_its_pass_is_cancelled_should_count_the_others() {
    for joins in [true, false] {
        let (peer, own, first, wanted) = three_merges();
        own.joins.set(joins);
        *own.queued.borrow_mut() = Some(key(&copy_root(), 20, 39, SegmentObject::Log));
        let others = wanted.segments[0].size + wanted.segments[2].size;
        let pass = Pass::after(&first, wanted, 10 * HOUR + 1).copy_pass();
        let scopes = PassScopes::default();
        let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
        assert!(run.as_mut().now_or_never().is_none());

        scopes.cancel();
        let outcome = run.now_or_never().expect("the pass ends");

        let expected = if joins {
            (2, others, vec![])
        } else {
            (0, 0, vec![ComposeFallback::Unsupported; 2])
        };
        assert_eq!(
            (
                outcome.composed_segments,
                outcome.composed_bytes,
                outcome.compose_fallbacks
            ),
            expected
        );
    }
}

/// The joins end while the version that lists the first one is still stored,
/// and the pass ends before it.
#[test]
fn given_a_version_that_waits_when_its_pass_is_cancelled_should_count_every_join() {
    for joins in [true, false] {
        let (peer, own, first, wanted) = three_merges();
        own.joins.set(joins);
        let (version, _) = own.current().unwrap();
        *own.queued.borrow_mut() = Some(copy_root().manifest_version_key(&PREFIX, version + 1));
        let pass = Pass::after(&first, wanted, 10 * HOUR + 1).copy_pass();
        let scopes = PassScopes::default();
        let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
        assert!(run.as_mut().now_or_never().is_none());

        scopes.cancel();
        let outcome = run.now_or_never().expect("the pass ends");

        assert_eq!(own.current().map(|(stored, _)| stored), Some(version));
        let (composed, fallbacks) = if joins {
            (3, vec![])
        } else {
            (0, vec![ComposeFallback::Unsupported; 3])
        };
        assert_eq!(outcome.composed_segments, composed);
        assert_eq!(outcome.compose_fallbacks, fallbacks);
    }
}

/// The copy lacks (20, 29), so every segment that the proposed merge takes
/// the place of is retired before that merge commits.
#[test]
fn given_a_larger_merge_that_is_not_committed_when_passing_should_keep_the_sources_until_it_is() {
    let segments = [(0, 9), (10, 19), (20, 29)];
    let held = &segments[..2];
    let (peer, larger) = peer_with_merge(&segments, &segments);
    let (_, smaller) = peer_with_merge(&[], held);
    let own = joining_bucket();
    let first = copied(&own, &peer, held);
    let wanted = listing(vec![larger]);
    let committed = listing(vec![smaller, segment(20, 29)]);

    let mut last = first;
    for now in 1..=2 {
        last = Pass {
            committed: Some(committed.clone()),
            ..Pass::after(&last, wanted.clone(), 10 * HOUR + now)
        }
        .run(&own, Some(&peer));

        assert_eq!(last.error, None);
        assert_eq!(last.copied_segments, 0);
        assert_eq!(queued(&last), Vec::<&str>::new());
        assert_eq!(own.manifest(), Some(manifest(None, held)));
    }

    let after = Pass::after(&last, wanted.clone(), 10 * HOUR + 3).run(&own, Some(&peer));

    assert_eq!(after.error, None);
    assert_eq!(after.copied_segments, 1);
    assert_eq!(queued(&after), keys_of(held));
    assert_eq!(own.manifest(), Some(wanted));
}

/// The shadow committed the merge, and read a manifest that trims the merged
/// segment before the copy held it.
#[test]
fn given_a_trim_of_a_merged_segment_that_is_not_committed_when_passing_should_keep_its_sources() {
    let segments = [(0, 9), (10, 19), (20, 29)];
    let sources = &segments[..2];
    for trim_commits in [true, false] {
        let (peer, merged) = peer_with_merge(&segments, sources);
        let own = joining_bucket();
        let first = copied(&own, &peer, &segments);
        let committed = listing(vec![merged, segment(20, 29)]);
        let trimmed = manifest(Some(19), &[(20, 29)]);

        let waits = Pass {
            committed: Some(committed.clone()),
            ..Pass::after(&first, trimmed.clone(), 10 * HOUR + 1)
        }
        .run(&own, Some(&peer));

        assert_eq!(waits.error, None);
        assert_eq!(queued(&waits), Vec::<&str>::new());
        assert_eq!(own.manifest(), Some(manifest(None, &segments)));

        let next = if trim_commits { trimmed } else { committed };
        let after = Pass::after(&waits, next.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

        assert_eq!(after.error, None);
        assert_eq!(after.composed_segments, usize::from(!trim_commits));
        assert_eq!(queued(&after), keys_of(sources));
        assert_eq!(
            own.manifest().map(|manifest| manifest.segments),
            Some(next.segments)
        );
    }
}

/// The node stops serving the peer once the `.index` is copied.
#[test]
fn given_a_peer_the_node_stops_serving_when_a_merged_segment_joins_should_join_and_list_it() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    *own.copies_from.borrow_mut() = Some(Rc::clone(&peer));
    let served = Cell::new(true);
    let serves_once: PeerAdmits = Rc::new(move || {
        if served.replace(false) {
            Ok(())
        } else {
            Err(ObjectStoreError::Unavailable("retired".to_owned()))
        }
    });
    let wanted = listing(vec![merged]);

    let outcome = Pass {
        server_side: server_side_with(&Rc::default(), serves_once),
        ..Pass::after(&first, wanted.clone(), 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        (outcome.composed_segments, outcome.server_side_objects),
        (1, 1)
    );
    assert_eq!(own.manifest(), Some(wanted));
}

/// A restarted node knows nothing of the store, and no `.log` is copied to
/// show it.
#[test]
fn given_merged_segments_alone_when_one_index_was_copied_in_the_store_should_copy_the_others_at_once()
 {
    let (peer, own, first, wanted) = three_merges();
    *own.copies_from.borrow_mut() = Some(Rc::clone(&peer));
    own.copy_yields.set(true);
    let probe = Rc::default();

    let outcome = Pass {
        server_side: server_side_with(&probe, admitted()),
        ..Pass::after(&first, wanted, 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        (outcome.composed_segments, outcome.server_side_objects),
        (3, 3)
    );
    assert_eq!(own.most_copies_in_flight.get(), 2, "one probes alone");
    assert!(
        matches!(
            block_on(probe.ask(10 * HOUR + 2, FromPeer::Both)),
            ProbeAnswer::Copy(Some(_))
        ),
        "the first .log still shows whether the store reports a CRC32C"
    );
}

#[test]
fn given_a_store_that_refuses_copies_when_merged_segments_copy_their_indexes_should_ask_it_once() {
    let (peer, own, first, wanted) = three_merges();
    *own.copies_from.borrow_mut() = Some(Rc::clone(&peer));
    own.copy_yields.set(true);
    own.copy_error.set(Some(|| {
        ObjectStoreError::Auth("403 AccessDenied".to_owned())
    }));

    let outcome = Pass {
        server_side: try_server_side(),
        ..Pass::after(&first, wanted, 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(own.copies.borrow().len(), 1);
    assert_eq!(outcome.composed_segments, 3);
    assert_eq!(
        outcome.streamed,
        BTreeMap::from([(CopyFallback::Denied, 3)])
    );
}

/// The `.log` of (0, 9) probes the store, and waits for its slot for good.
#[test]
fn given_a_log_that_still_probes_when_its_index_was_copied_should_not_hold_the_index_of_a_merged_segment()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19), (20, 29)], &[(10, 19), (20, 29)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(10, 19), (20, 29)]);
    *own.copies_from.borrow_mut() = Some(Rc::clone(&peer));
    own.copy_yields.set(true);
    *own.queued.borrow_mut() = Some(key(&copy_root(), 0, 9, SegmentObject::Log));
    let pass = Pass {
        server_side: try_server_side(),
        ..Pass::after(&first, listing(vec![segment(0, 9), merged]), 10 * HOUR + 1)
    }
    .copy_pass();
    let scopes = PassScopes::default();

    let outcome = poll_to_end(pass.run(&own, Some(unheld(peer)), &scopes).boxed_local());

    assert!(outcome.is_none(), "the .log waits");
    assert_eq!(own.manifest(), Some(listing(vec![merged])));
}

#[test]
fn given_a_join_that_waits_when_its_segment_is_listed_should_start_the_grace_of_the_sources_then() {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 0, 19, SegmentObject::Log));
    let clock = Rc::new(TestClock::default());
    let started_at = 10 * HOUR + 1;
    let mut pass = Pass::after(&first, listing(vec![merged]), started_at).copy_pass();
    pass.runtime = Rc::clone(&clock) as Rc<dyn ReadRuntime>;
    let scopes = PassScopes::default();
    let mut run = pass.run(&own, Some(unheld(peer)), &scopes).boxed_local();
    assert!(run.as_mut().now_or_never().is_none(), "the join waits");
    let waited = Duration::from_mins(2);
    clock.pass(waited);

    let outcome = poll_to_end(run).expect("the pass ends");

    assert_eq!(outcome.composed_segments, 1);
    let left_at = started_at + u64::try_from(waited.as_micros()).unwrap();
    for source in keys_of(&[(0, 9), (10, 19)]) {
        let pending = outcome.pending.iter().find(|pending| pending.key == source);
        assert_eq!(pending.map(|pending| pending.since), Some(left_at));
    }
}

/// The copies of the sources failed here at first, another primary listed
/// them, and this one reads its version after the merge committed.
#[test]
fn given_sources_queued_long_ago_that_the_loaded_manifest_lists_when_a_merge_replaces_them_should_start_their_grace_again()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    copied(&own, &peer, &[(0, 9), (10, 19)]);
    let wanted = listing(vec![merged]);
    let sources = keys_of(&[(0, 9), (10, 19)]);
    let started_at = 12 * HOUR;

    let outcome = Pass {
        pending: sources
            .iter()
            .map(|key| PendingDelete {
                key: key.clone(),
                since: 10 * HOUR,
            })
            .collect(),
        now: started_at,
        ..Pass::of(wanted.clone())
    }
    .run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.composed_segments, 1);
    assert_eq!(own.manifest(), Some(wanted.clone()));
    assert_eq!(outcome.deleted, 0, "polls planned before may read them");
    assert_eq!(queued(&outcome), sources);
    assert!(
        outcome
            .pending
            .iter()
            .all(|pending| pending.since == started_at)
    );

    let later = Pass::after(&outcome, wanted, started_at + HOUR).run(&own, Some(&peer));

    assert_eq!(later.error, None);
    assert_eq!(objects(own.deletes.borrow().iter()).len(), 4);
}

/// A store that joins one source per part. Once armed, it refuses the next
/// version of a copy manifest while the first part copy is in flight, and
/// that part copy ends only after the pass heard of it.
#[derive(Default)]
struct JoinsInParts {
    objects: MemoryStore,
    armed: Cell<bool>,
    version_refused: Cell<bool>,
    part_copies: Cell<usize>,
    completions: Cell<usize>,
    aborts: Cell<usize>,
    deletes: Cell<usize>,
}

impl ObjectStore for JoinsInParts {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        if self.armed.get() && copy_root().parse_manifest_version_key(key).is_some() {
            while self.part_copies.get() == 0 {
                yield_once().await;
            }
            self.version_refused.set(true);
            return Err(ObjectStoreError::Auth("403 AccessDenied".to_owned()));
        }
        self.objects.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        ObjectStore::get_range(&self.objects, key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        ObjectStore::head(&self.objects, key).await
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        self.deletes.set(self.deletes.get() + 1);
        self.objects.delete(keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        self.objects.list(request).await
    }

    fn compose_parts<'a>(
        &self,
        sources: &'a [ComposeSource],
    ) -> Result<Vec<&'a [ComposeSource]>, ObjectStoreError> {
        Ok(sources.chunks(1).collect())
    }

    fn begin_parts(
        &self,
        key: &str,
        _options: &PutOptions,
        _layout: &KeyLayout,
    ) -> impl Future<Output = Result<PartsUpload, ObjectStoreError>> {
        future::ready(Ok(PartsUpload {
            key: key.to_owned(),
            id: "upload".to_owned(),
        }))
    }

    async fn copy_part(
        &self,
        _upload: &PartsUpload,
        number: u32,
        sources: &[ComposeSource],
    ) -> Result<StoredPart, ObjectStoreError> {
        self.part_copies.set(self.part_copies.get() + 1);
        while !self.version_refused.get() {
            yield_once().await;
        }
        // The refusal passes the tasks of the tier service and the pass.
        for _ in 0..64 {
            yield_once().await;
        }
        Ok(StoredPart {
            number,
            tag: "etag".to_owned(),
            crc32c: sources[0].crc32c,
        })
    }

    fn complete_parts(
        &self,
        _upload: &PartsUpload,
        _parts: &[StoredPart],
        _options: &PutOptions,
        _len: u64,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        self.completions.set(self.completions.get() + 1);
        future::ready(Ok(()))
    }

    fn abort_parts(
        &self,
        _upload: &PartsUpload,
        _parts: u32,
    ) -> impl Future<Output = Result<(), ObjectStoreError>> {
        self.aborts.set(self.aborts.get() + 1);
        future::ready(Ok(()))
    }
}

/// A tier service over a fresh [`JoinsInParts`] with one part slot.
fn one_part_at_a_time() -> TierService<JoinsInParts, Rc<IggyMessageBus>> {
    let config = TierServiceConfig {
        calls: StoreCallPolicy {
            parts: PartsPolicy {
                in_flight: 1,
                ..PartsPolicy::default()
            },
            ..StoreCallPolicy::default()
        },
        ..TierServiceConfig::default()
    };
    TierService::with_writer(
        JoinsInParts::default(),
        Rc::new(IggyMessageBus::new(0)),
        &config,
        StoreWriter {
            layout: Some(own_root()),
            ..StoreWriter::default()
        },
    )
}

#[compio::test]
async fn given_a_join_between_two_part_copies_when_its_pass_halts_should_abort_it_and_copy_nothing_from_the_peer()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19), (30, 39)], &[(0, 9), (10, 19)]);
    let service = one_part_at_a_time();
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let reads = unheld(peer);
    let sources = manifest(None, &[(0, 9), (10, 19)]);
    let first = Pass::of(sources.clone())
        .copy_pass()
        .run(&own, Some(Rc::clone(&reads)), &PassScopes::default())
        .await;
    assert_eq!(first.copied_segments, 2);
    let store = service.store().provider();
    store.armed.set(true);
    let pass = Pass::after(
        &first,
        listing(vec![merged, segment(30, 39)]),
        10 * HOUR + 1,
    )
    .copy_pass();
    let scopes = PassScopes::default();

    let outcome = compio::time::timeout(
        Duration::from_secs(10),
        pass.run(&own, Some(reads), &scopes),
    )
    .await
    .expect("the pass waited for a join that it stopped");

    assert!(store.version_refused.get());
    assert_eq!(
        (
            store.part_copies.get(),
            store.completions.get(),
            store.aborts.get()
        ),
        (1, 0, 1)
    );
    assert_eq!(outcome.composed_segments, 0);
    assert_eq!(outcome.compose_fallbacks, []);
    assert_eq!(outcome.failed, [], "the stop cut the join short");
    assert_eq!(store.deletes.get(), 0);
    let log = key(&copy_root(), 0, 19, SegmentObject::Log);
    assert!(matches!(
        ObjectStore::head(&store.objects, &log).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
    let pending = queued(&outcome);
    for key in keys_of(&[(0, 19), (30, 39)]) {
        assert!(pending.contains(&key.as_str()), "{key}");
    }
    assert_eq!(outcome.held.map(|held| held.manifest), Some(sources));
}

/// The shard ends the pass, which is not polled again.
#[compio::test]
async fn given_a_join_between_two_part_copies_when_the_shard_ends_its_pass_should_send_nothing_more()
 {
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19)], &[(0, 9), (10, 19)]);
    let service = one_part_at_a_time();
    let own = ExecutorPeerCopyStore::new(service.clone(), own_root());
    let reads = unheld(peer);
    let first = Pass::of(manifest(None, &[(0, 9), (10, 19)]))
        .copy_pass()
        .run(&own, Some(Rc::clone(&reads)), &PassScopes::default())
        .await;
    assert_eq!(first.copied_segments, 2);
    let store = service.store().provider();
    let pass = Pass::after(&first, listing(vec![merged]), 10 * HOUR + 1).copy_pass();
    let scopes = Rc::<PassScopes>::default();
    let running = RunningPass {
        id: 1,
        scopes: Rc::clone(&scopes),
        progress: Rc::clone(&pass.progress),
        first: false,
    };
    let mut run = pass.run(&own, Some(reads), &scopes).boxed_local();
    poll_until(&mut run, || store.part_copies.get() == 1).await;

    drop(running);
    store.version_refused.set(true);
    let freed = async {
        while service.load(TierJobClass::PeerCopy).running > 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    compio::time::timeout(Duration::from_secs(10), freed)
        .await
        .expect("the join went on");

    assert_eq!((store.part_copies.get(), store.completions.get()), (1, 0));
    let log = key(&copy_root(), 0, 19, SegmentObject::Log);
    assert!(matches!(
        ObjectStore::head(&store.objects, &log).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
}
