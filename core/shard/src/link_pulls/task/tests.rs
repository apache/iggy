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

//! A pull that catches up from the origin's bucket while a successor of the
//! origin's cluster asks this node about its shadows.

use iggy_object_store::{KeyLayout, ManifestSegment, MemoryStore, SEGMENT_HASH_LEN};
use metadata::stm::stream::LinkedShadowSource;
use partitions::LinkGeneration;

use super::super::catch_up::SegmentStart;
use super::super::tests::piece_of;
use super::*;
use crate::peers::{PeerIdentity, PeerStatus, SharedPeerStatus};

const ORIGIN: &str = "dc-a";
/// The cluster that the shadow stream came from, as the node reads the
/// origin's root.
const CLUSTER: u128 = 0x0a0a;
/// Where the shadow ends, and the segment read of the bucket starts.
const SHADOW_NEXT: u64 = 100;

/// The shard as the pull sees it: it leads one linked shadow partition that
/// ends at [`SHADOW_NEXT`], and its pump takes a handover only while `room`.
struct Logs {
    bucket: PeerBucket,
    room: Cell<bool>,
    /// The first offset of each batch of each handover the pump took.
    handed: RefCell<Vec<Vec<u64>>>,
    /// The outcomes of the handovers taken, which never resolve.
    outcomes: RefCell<Vec<oneshot::Sender<HandoverOutcome>>>,
}

impl LinkedLogs for Logs {
    fn shard_id(&self) -> u16 {
        0
    }

    fn metrics(&self) -> ShardMetrics {
        ShardMetrics::for_shard()
    }

    fn peer_links(&self) -> Rc<crate::peer_links::PeerLinks> {
        Rc::default()
    }

    fn peer_bucket(&self, origin: &str) -> Option<PeerBucket> {
        (origin == ORIGIN).then(|| self.bucket.clone())
    }

    fn linked_partitions(&self) -> Vec<LinkedShadowPartition> {
        vec![member()]
    }

    fn linked_log(&self, _: IggyNamespace, _: u64) -> LinkedLogView {
        LinkedLogView::Leading {
            next: SHADOW_NEXT,
            committed_next: SHADOW_NEXT,
            generation: LinkGeneration::NONE,
        }
    }

    fn hand_over(
        &self,
        _: IggyNamespace,
        _: u64,
        handovers: Vec<Handover>,
        _: Option<crate::link_pulls::BucketFence>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>> {
        if !self.room.get() {
            return Err(handovers);
        }
        self.handed.borrow_mut().push(
            handovers
                .iter()
                .map(|handover| handover.batch.first_offset())
                .collect(),
        );
        let (sender, receiver) = oneshot::channel();
        self.outcomes.borrow_mut().push(sender);
        Ok(receiver)
    }

    fn spawn(&self, _: LocalBoxFuture<'static, ()>) {}
}

fn member() -> LinkedShadowPartition {
    LinkedShadowPartition {
        namespace: IggyNamespace::new(1, 0, 0),
        created_revision: 5,
        source: LinkedShadowSource {
            origin: ORIGIN.to_owned(),
            cluster_uid: CLUSTER,
            stream_id: 1,
            topic_id: 0,
            incarnation: 7,
            tiers: true,
        },
    }
}

/// A pull of [`member`] whose pump takes handovers while `room`, and the
/// status of the origin's bucket that the node reads as [`CLUSTER`].
fn started_pull(room: bool) -> (TopicPull<Logs>, Rc<Logs>, SharedPeerStatus) {
    let status = SharedPeerStatus::default();
    status.set(PeerStatus {
        identity: PeerIdentity::Verified {
            cluster_uid: CLUSTER,
        },
        ..PeerStatus::default()
    });
    let logs = Rc::new(Logs {
        bucket: PeerBucket {
            objects: Rc::new(MemoryStore::new()),
            layout: KeyLayout::new("iggy").unwrap(),
            status: status.clone(),
        },
        room: Cell::new(room),
        handed: RefCell::default(),
        outcomes: RefCell::default(),
    });
    let mut pull = TopicPull::new(
        Rc::clone(&logs),
        TopicKey::of(&member()),
        Rc::new(TopicMembers::new(vec![member()])),
        Rc::new(LinkPullSettings::new("dc-b".to_owned())),
        Rc::default(),
    );
    pull.refresh();
    (pull, logs, status)
}

/// A read of the segment from [`SHADOW_NEXT`] that is out, and what it
/// brought: two batches of ten messages.
fn read_out(pull: &mut TopicPull<Logs>) -> (SegmentRead, SegmentChunk) {
    pull.partitions.get_mut(&0).unwrap().phase = Phase::Reading;
    let read = SegmentRead {
        segment: ManifestSegment {
            start_offset: SHADOW_NEXT,
            end_offset: SHADOW_NEXT + 19,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            size: 1_000,
            crc32c: 0,
            hash: [0; SEGMENT_HASH_LEN],
        },
        keyed_by_both_offsets: false,
        from: SHADOW_NEXT,
        until: SHADOW_NEXT + 20,
        start: SegmentStart::Position(0),
        after_gap: None,
    };
    let chunk = SegmentChunk {
        batches: vec![piece_of(SHADOW_NEXT, 10), piece_of(SHADOW_NEXT + 10, 10)],
        next_position: 1_000,
    };
    (read, chunk)
}

#[test]
fn given_a_successor_that_asks_about_the_shadow_while_a_segment_read_is_out_when_the_read_returns_should_hand_over_nothing()
 {
    let (mut unasked, unasked_logs, _) = started_pull(true);
    let (unasked_read, unasked_chunk) = read_out(&mut unasked);
    let unasked_entry = unasked.partitions[&0].entry;
    unasked.on_segment_read((0, unasked_entry), unasked_read, Ok(unasked_chunk));
    assert_eq!(
        *unasked_logs.handed.borrow(),
        vec![vec![SHADOW_NEXT, SHADOW_NEXT + 10]],
        "without a question the read goes to the pump"
    );

    let (mut pull, logs, status) = started_pull(true);
    let (read, chunk) = read_out(&mut pull);
    let _: bool = status.note_recovery_probe(CLUSTER, Instant::now());
    let entry = pull.partitions[&0].entry;
    pull.on_segment_read((0, entry), read, Ok(chunk));

    assert!(logs.handed.borrow().is_empty());
    assert!(pull.partitions[&0].pending.is_empty());
}

#[test]
fn given_the_rest_of_a_bucket_read_that_waits_for_the_pump_when_a_successor_asks_about_the_shadow_should_drop_it()
 {
    let (mut pull, logs, status) = started_pull(false);
    let (read, chunk) = read_out(&mut pull);
    let entry = pull.partitions[&0].entry;
    pull.on_segment_read((0, entry), read, Ok(chunk));
    assert_eq!(pull.partitions[&0].pending.len(), 2, "the pump had no room");
    assert!(matches!(pull.partitions[&0].phase, Phase::Waiting { .. }));

    let _: bool = status.note_recovery_probe(CLUSTER, Instant::now());
    logs.room.set(true);
    pull.on_wake((0, entry));

    assert!(logs.handed.borrow().is_empty());
    assert!(pull.partitions[&0].pending.is_empty());
}
