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

use super::*;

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
        failed.copied_bytes, 0,
        "nothing crossed between the regions"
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

/// The merged segment is still joining when the version of another copy
/// fails, and its `.index` must not follow.
#[test]
fn given_a_version_that_fails_while_a_join_is_in_flight_when_passing_should_start_no_other_object()
{
    let (peer, merged) = peer_with_merge(&[(0, 9), (10, 19), (30, 39)], &[(0, 9), (10, 19)]);
    let own = joining_bucket();
    let first = copied(&own, &peer, &[(0, 9), (10, 19)]);
    let (version, _) = own.current().unwrap();
    *own.slow_copy.borrow_mut() = Some(key(&copy_root(), 0, 19, SegmentObject::Log));
    *own.refuse.borrow_mut() = Some(format!("manifest-{:020}.bin", version + 1).leak());
    let wanted = listing(vec![merged, segment(30, 39)]);

    let outcome = Pass::after(&first, wanted, 10 * HOUR + 1).run(&own, Some(&peer));

    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("storing the copy manifest failed")),
        "{outcome:?}"
    );
    assert_eq!(own.composes.borrow().len(), 1, "the join was in flight");
    assert_eq!(own.holds(0, 19, SegmentObject::Index), None);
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
