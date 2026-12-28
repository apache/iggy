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

//! What a pass keeps of the copy once the committed peer manifest names
//! another writer, as after the rewind that follows an origin recovery.

use iggy_object_store::ManifestWriter;

use super::*;

/// The cluster that an origin recovery retired.
const RETIRED_CLUSTER: u128 = 0xA;
/// The cluster that took the store over from it.
const SUCCESSOR_CLUSTER: u128 = 0xB;

fn written_by(manifest: PartitionManifest, cluster_uid: u128) -> PartitionManifest {
    PartitionManifest {
        writer: ManifestWriter {
            cluster_uid,
            ..ManifestWriter::default()
        },
        ..manifest
    }
}

/// The log of the retired cluster, which stored segments past the 9 that
/// its successor took.
fn retired_log() -> PartitionManifest {
    manifest(None, &[(0, 9), (10, 19), (20, 29)])
}

/// The successor's log after the rewind: shorter segments at the offsets
/// where the retired one stored its own, ending below them.
fn successor_log() -> PartitionManifest {
    manifest(None, &[(0, 9), (10, 14), (15, 17)])
}

fn peer_of_both() -> Rc<MemoryStore> {
    peer_with(&[
        (0, 9),
        (10, 19),
        (20, 29),
        (10, 14),
        (15, 17),
        (18, 25),
        (26, 30),
    ])
}

#[test]
fn given_a_rewind_below_segments_of_a_retired_writer_when_passing_should_drop_them_and_copy_the_successors()
 {
    let peer = peer_of_both();
    let own = Bucket::default();
    let retired = written_by(retired_log(), RETIRED_CLUSTER);
    let first = Pass::of(retired).run(&own, Some(&peer));
    assert_eq!(first.error, None);
    let rewound = written_by(successor_log(), SUCCESSOR_CLUSTER);

    let outcome = Pass::after(&first, rewound.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.copied_segments, 2,
        "the retired segments no longer hold back the successor's that overlap them"
    );
    assert_eq!(own.manifest(), Some(rewound.clone()));
    assert_eq!(
        objects(outcome.pending.iter().map(|pending| &pending.key)),
        [
            key(&copy_root(), 10, 19, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Index),
            key(&copy_root(), 20, 29, SegmentObject::Log),
            key(&copy_root(), 20, 29, SegmentObject::Index),
        ]
    );
    assert_eq!(
        outcome.deleted, 0,
        "their objects wait until the committed manifest retires them"
    );
    own.puts.borrow_mut().clear();

    let again = Pass::after(&outcome, rewound.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

    assert_eq!(again.error, None);
    assert_eq!(again.copied_segments, 0);
    assert!(
        own.puts.borrow().is_empty(),
        "the version records the successor, so nothing is dropped again: {:?}",
        own.puts.borrow()
    );
    assert_eq!(own.manifest(), Some(rewound));
}

/// The primary copies the retired writer's segments before any manifest
/// commits. The copy records that writer, not one of 0, so the rewind to the
/// successor drops them as it would after a committed manifest.
#[test]
fn given_a_first_copy_before_any_manifest_committed_when_a_rewind_commits_should_drop_the_retired_segments()
 {
    let peer = peer_of_both();
    let own = Bucket::default();
    let retired = written_by(retired_log(), RETIRED_CLUSTER);
    let first = Pass {
        committed: None,
        ..Pass::of(retired.clone())
    }
    .run(&own, Some(&peer));
    assert_eq!(first.error, None);
    assert_eq!(own.manifest(), Some(retired));
    let rewound = written_by(successor_log(), SUCCESSOR_CLUSTER);

    let outcome = Pass::after(&first, rewound.clone(), 10 * HOUR + 1).run(&own, Some(&peer));

    assert_eq!(outcome.error, None);
    assert_eq!(outcome.copied_segments, 2);
    assert_eq!(own.manifest(), Some(rewound));
}

#[test]
fn given_a_writer_of_zero_on_either_side_when_a_rewind_lowers_the_floor_should_keep_the_retired_segments_until_the_floor_passes_them()
 {
    for (copied_by, rewound_by) in [(0, SUCCESSOR_CLUSTER), (RETIRED_CLUSTER, 0)] {
        let peer = peer_of_both();
        let own = Bucket::default();
        let retired = written_by(retired_log(), copied_by);
        let first = Pass::of(retired.clone()).run(&own, Some(&peer));
        assert_eq!(first.error, None);

        let held_back = Pass::after(
            &first,
            written_by(successor_log(), rewound_by),
            10 * HOUR + 1,
        )
        .run(&own, Some(&peer));

        assert_eq!(held_back.error, None);
        assert_eq!(
            held_back.copied_segments, 0,
            "an unknown writer supersedes nothing: {copied_by:#x} then {rewound_by:#x}"
        );
        assert_eq!(own.manifest(), Some(retired));

        let passed = written_by(
            manifest(None, &[(0, 9), (10, 14), (15, 17), (18, 25), (26, 30)]),
            rewound_by,
        );
        let caught_up =
            Pass::after(&held_back, passed.clone(), 10 * HOUR + 2).run(&own, Some(&peer));

        assert_eq!(caught_up.error, None);
        assert_eq!(caught_up.copied_segments, 4);
        assert_eq!(
            own.manifest().map(|copied| copied.segments),
            Some(passed.segments)
        );
    }
}

/// The successor's segment past the retired log is copied while the rewind
/// is proposed, and the rewind commits before the manifest it leads to.
#[test]
fn given_successor_segments_copied_before_the_rewind_committed_when_it_commits_should_keep_them() {
    let peer = peer_with(&[(0, 9), (10, 19), (10, 14), (15, 24), (25, 34)]);
    let own = Bucket::default();
    let retired = written_by(manifest(None, &[(0, 9), (10, 19)]), RETIRED_CLUSTER);
    let proposed = written_by(
        manifest(None, &[(0, 9), (10, 14), (15, 24), (25, 34)]),
        SUCCESSOR_CLUSTER,
    );
    let first = Pass::of(retired.clone()).run(&own, Some(&peer));

    let early = Pass {
        committed: Some(retired),
        ..Pass::after(&first, proposed.clone(), 10 * HOUR + 1)
    }
    .run(&own, Some(&peer));

    assert_eq!(early.error, None);
    assert_eq!(early.copied_segments, 1);
    assert_eq!(
        own.manifest(),
        Some(written_by(
            manifest(None, &[(0, 9), (10, 19), (25, 34)]),
            RETIRED_CLUSTER
        )),
        "the version records the committed writer, not the proposed one"
    );
    own.puts.borrow_mut().clear();

    let rewound = Pass {
        committed: Some(written_by(manifest(None, &[(0, 9)]), SUCCESSOR_CLUSTER)),
        ..Pass::after(&early, proposed.clone(), 10 * HOUR + 2)
    }
    .run(&own, Some(&peer));

    assert_eq!(rewound.error, None);
    assert_eq!(rewound.copied_segments, 2);
    assert_eq!(own.manifest(), Some(proposed));
    assert_eq!(
        objects(rewound.pending.iter().map(|pending| &pending.key)),
        [
            key(&copy_root(), 10, 19, SegmentObject::Log),
            key(&copy_root(), 10, 19, SegmentObject::Index),
        ],
        "only the retired segment leaves the copy"
    );
    assert!(
        own.holds(25, 34, SegmentObject::Log).is_some()
            && !own
                .puts
                .borrow()
                .contains(&key(&copy_root(), 25, 34, SegmentObject::Log)),
        "the successor's segment is not copied again"
    );
}
