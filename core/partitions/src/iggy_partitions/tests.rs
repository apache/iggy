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
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]

use super::*;

use crate::handover::GroupCut;
use crate::journal::{BodyPosition, EvictedHeader, MessageLookup};
use crate::repair_memory::LOW_WATERMARK_DIVISOR;
use crate::{DiskSample, FreeSpaceReserve};
use crate::{RepairRingBudget, Segment};
use bytes::Bytes;
use consensus::{ConfigurationEpoch, GroupConfiguration, LocalPipeline, ReplicaSet, Sequencer};
use iggy_binary_protocol::Operation;
use iggy_common::{IggyByteSize, PartitionStats, PollingStrategy, StorageIncarnation};
use journal::Journal as _;
use message_bus::IggyMessageBus;

use server_common::DiskUsage;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, PREPARE_SPLIT_POINT, SendMessagesOwned,
    stamp_prepare_for_persistence,
};
use server_common::{
    Message, SegmentStorage,
    iobuf::{Frozen, Owned},
};
use std::fmt::Debug;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

const TEST_CLUSTER: u128 = 1;
const RING_OPS: RangeInclusive<u64> = 1..=4;

fn remote_segments() -> Rc<crate::RemoteSegments> {
    Rc::new(crate::RemoteSegments::new(
        Rc::new(iggy_object_store::MemoryStore::new()),
        iggy_object_store::KeyLayout::new("iggy").unwrap(),
    ))
}

fn partitions() -> IggyPartitions<IggyMessageBus> {
    IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: IggyByteSize::from(1024 * 1024),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: false,
            segment_size: IggyByteSize::from(1024 * 1024),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: crate::PartitionPathLayout::default(),
        },
    )
}

#[test]
fn given_recovery_across_shards_when_transfers_back_off_should_keep_the_node_busy_for_placement() {
    static USAGE: DiskUsage = DiskUsage::new();
    let node = Arc::new(FreeSpaceReserve::new(0, &USAGE));
    let shard = |id| {
        IggyPartitions::<IggyMessageBus>::new(ShardId::new(id), shard_config())
            .with_transfer_space(Some(Arc::clone(&node)))
    };
    let first = shard(0);
    let second = shard(1);
    let cap = 2;
    first.set_recovering_partitions(1);
    first.set_recovering_partitions(1);
    assert!(!second.recovery_at_capacity(cap));
    second.set_recovering_partitions(1);
    assert!(first.recovery_at_capacity(cap));
    assert!(second.try_transfer_slot(cap).is_some());
    first.set_recovering_partitions(0);
    assert!(!second.recovery_at_capacity(cap));
    second.set_recovering_partitions(cap);
    assert!(first.recovery_at_capacity(cap));
    drop(second);
    assert!(!first.recovery_at_capacity(cap));
}

#[test]
fn given_two_receiving_shards_when_staging_partitions_should_share_slots_and_disk_until_release() {
    const RESERVE: u64 = 1024;
    const USED: u64 = 1 << 30;
    static USAGE: DiskUsage = DiskUsage::new();
    let node = Arc::new(FreeSpaceReserve::new(RESERVE, &USAGE));
    let (sample, settled_bytes) = USAGE
        .rebase(|| {
            let sample = DiskSample {
                total: 2 * USED,
                free: RESERVE + 100,
            };
            Some((sample, USED))
        })
        .expect("the measurement succeeds");
    node.observe(sample, settled_bytes);
    let shard = |id| {
        IggyPartitions::<IggyMessageBus>::new(ShardId::new(id), shard_config())
            .with_transfer_space(Some(Arc::clone(&node)))
    };
    let first = shard(0);
    let second = shard(1);
    let active = first.try_transfer_slot(2).expect("first shard starts");
    assert!(!second.transfer_slots_full(2));
    let stalled = second.try_transfer_slot(2).expect("second shard starts");
    assert!(first.transfer_slots_full(2));
    assert!(
        second.try_transfer_slot(2).is_none(),
        "two transfers already own the node slots"
    );
    assert!(active.reserve(70, 7, 10));
    assert!(
        !stalled.reserve(31, 1, 10),
        "two shards cannot reserve the same space"
    );
    assert!(
        !stalled.reserve(30, 4, 10),
        "buffer bytes are shared across shards"
    );
    assert!(stalled.reserve(30, 3, 10));
    assert_eq!(node.pending_bytes(), 100);
    let pending_io = stalled.clone();
    drop(stalled);
    assert!(second.try_transfer_slot(2).is_none());
    assert_eq!(node.pending_bytes(), 100);
    drop(pending_io);
    assert!(!first.transfer_slots_full(2));
    let retry = second
        .try_transfer_slot(2)
        .expect("a failed transfer returns its node slot");
    assert!(retry.reserve(30, 3, 10));
    drop((retry, active));
    assert_eq!(node.pending_bytes(), 0);
    assert!(
        first
            .try_transfer_slot(2)
            .expect("subsequent transfer")
            .reserve(100, 10, 10)
    );
}

#[test]
fn given_a_remote_store_when_a_partition_is_inserted_should_hand_it_the_store() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = partitions();
    partitions.set_remote_segments(remote_segments());

    partitions.insert(namespace, build_partition());

    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .has_remote_segments()
    );
}

#[test]
fn given_copies_with_and_without_a_settled_history_when_inserted_should_watch_only_the_unsettled() {
    let settled = IggyNamespace::new(1, 1, 0);
    let marked = IggyNamespace::new(1, 1, 1);
    let partitions = partitions();
    partitions.insert(settled, build_partition());
    let copy = build_partition();
    copy.consensus()
        .set_copy_history(consensus::CopyHistory::Unbuilt);
    partitions.insert(marked, copy);

    assert_eq!(partitions.unsettled_history(), vec![marked]);
    partitions.settle_history(&marked);
    assert_eq!(partitions.unsettled_history(), Vec::<IggyNamespace>::new());
}

#[test]
fn given_a_partition_inserted_before_the_remote_store_when_it_is_polled_should_take_the_store() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = partitions();
    partitions.insert(namespace, build_partition());
    partitions.set_remote_segments(remote_segments());
    assert!(
        !partitions
            .get_by_ns(&namespace)
            .unwrap()
            .has_remote_segments()
    );

    let plan = partitions.build_poll_snapshot(
        &namespace,
        PollingConsumer::Consumer(7, 0),
        &PollingArgs::new(PollingStrategy::next(), 1, false),
    );

    assert!(plan.is_some());
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .has_remote_segments()
    );
}

/// The origin's partition incarnation that a follower reads.
const ORIGIN_PREFIX: iggy_object_store::ObjectPrefix = iggy_object_store::ObjectPrefix {
    stream_id: 3,
    topic_id: 1,
    partition_id: 0,
    created_revision: 12,
};

fn holds(partition: &IggyPartition<IggyMessageBus>, remote: &Rc<crate::RemoteSegments>) -> bool {
    partition
        .remote_segments()
        .is_some_and(|held| Rc::ptr_eq(held, remote))
}

#[test]
fn given_a_partition_that_follows_a_peer_when_inserted_and_polled_should_read_only_its_peers_store()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = partitions();
    let own = remote_segments();
    partitions.set_remote_segments(Rc::clone(&own));
    let mut follower = build_partition();
    follower.follow_peer_log("dc-b", ORIGIN_PREFIX).unwrap();

    partitions.insert(namespace, follower);

    assert!(
        !partitions
            .get_by_ns(&namespace)
            .unwrap()
            .has_remote_segments(),
        "the node's own store holds other objects under the same keys"
    );

    let (dc_b, dc_c) = (remote_segments(), remote_segments());
    partitions.set_peer_remote_segments(vec![
        ("dc-c".to_owned(), Rc::clone(&dc_c)),
        ("dc-b".to_owned(), Rc::clone(&dc_b)),
    ]);
    let plan = partitions.build_poll_snapshot(
        &namespace,
        PollingConsumer::Consumer(7, 0),
        &PollingArgs::new(PollingStrategy::next(), 1, false),
    );

    assert!(plan.is_some());
    let follower = partitions.get_by_ns(&namespace).unwrap();
    assert!(holds(follower, &dc_b));
    assert!(!holds(follower, &dc_c) && !holds(follower, &own));
}

#[test]
fn given_peer_stores_when_a_partition_of_this_cluster_is_inserted_should_hand_it_the_nodes_store() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = partitions();
    let own = remote_segments();
    partitions.set_remote_segments(Rc::clone(&own));
    partitions.set_peer_remote_segments(vec![("dc-b".to_owned(), remote_segments())]);

    partitions.insert(namespace, build_partition());

    assert!(holds(partitions.get_by_ns(&namespace).unwrap(), &own));
}

/// A store of one object under every key, whose GETs wait until the
/// test sends on what [`Gated::new`] returns.
struct Gated {
    object: Bytes,
    gate: futures::future::Shared<futures::channel::oneshot::Receiver<()>>,
}

impl Gated {
    fn new(object: Bytes) -> (Rc<Self>, futures::channel::oneshot::Sender<()>) {
        let (open, gate) = futures::channel::oneshot::channel();
        let gated = Self {
            object,
            gate: futures::FutureExt::shared(gate),
        };
        (Rc::new(gated), open)
    }
}

impl crate::RemoteObjects for Gated {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        range: std::ops::Range<u64>,
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError>,
    > {
        let gate = self.gate.clone();
        futures::FutureExt::boxed_local(async move {
            let _ = gate.await;
            let end = usize::try_from(range.end).unwrap().min(self.object.len());
            Ok(iggy_object_store::ObjectRange {
                bytes: self
                    .object
                    .slice(usize::try_from(range.start).unwrap()..end),
                etag: String::new(),
                size: self.object.len() as u64,
            })
        })
    }
}

/// A partition removed from the shard keeps nothing of what a GET in
/// flight for it fetches, and a tombstoned one nothing once its removal
/// follows.
#[compio::test]
async fn given_a_get_in_flight_when_its_partition_leaves_the_shard_should_keep_nothing_it_fetched()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    for removed in [true, false] {
        let partitions = partitions();
        let (store, open) = Gated::new(Bytes::from(vec![7; 4096]));
        let cache = crate::ReadCache::new(crate::ReadCacheSettings {
            cache_bytes: 64 * 1024 * 1024,
            block_bytes: 4096,
            read_ahead: 0,
            read_ahead_fetches: 4,
            read_ahead_fetch_bytes: 32 * 1024 * 1024,
        });
        let remote = Rc::new(
            crate::RemoteSegments::new(
                Rc::clone(&store) as _,
                iggy_object_store::KeyLayout::new("iggy").unwrap(),
            )
            .with_cache(Rc::clone(&store) as _, &cache),
        );
        partitions.set_remote_segments(Rc::clone(&remote));
        partitions.insert(namespace, build_partition());
        let created_revision = partitions.get_by_ns(&namespace).unwrap().created_revision();
        // The settings that the partition's polls read with.
        let settings = partitions
            .get_by_ns(&namespace)
            .unwrap()
            .placed_read_plan(None)
            .read_settings
            .current(None);
        let segment = crate::remote_segments::RemoteRange {
            key: iggy_object_store::SegmentKey {
                prefix: crate::object_prefix(namespace, created_revision),
                start_offset: 0,
                object: iggy_object_store::SegmentObject::Log,
            },
            keyed_end_offset: None,
            range: 0..4096,
        };
        let mut read = Box::pin(remote.read(&segment, 0, 100, None, None, &settings));
        assert!(futures::poll!(read.as_mut()).is_pending());

        if removed {
            assert!(partitions.remove(&namespace).is_some());
        } else {
            partitions.tombstone(namespace);
        }
        open.send(()).unwrap();
        assert!(read.await.is_ok());
        if !removed {
            assert!(partitions.remove(&namespace).is_some());
        }

        assert_eq!(cache.take_metrics().cached_bytes, 0, "removed: {removed}");
    }
}

fn build_partition() -> IggyPartition<IggyMessageBus> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        1,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.init();
    IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    )
}

#[compio::test]
async fn loopback_readiness_tracks_mount_tombstone_and_replacement() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: IggyByteSize::from(1024 * 1024_u64),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(1024 * 1024_u64),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout::default(),
    };
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    let first = build_partition();
    let incarnation = first.incarnation();
    let header = PrepareHeader {
        command: Command::Prepare,
        cluster: TEST_CLUSTER,
        group: namespace.inner(),
        checksum: 42,
        ..Default::default()
    };
    consensus::send_prepare_ok(first.consensus(), &header, true).await;
    partitions.insert(namespace, first);
    assert_eq!(
        partitions.take_ready_loopbacks().get(&namespace),
        Some(&incarnation)
    );
    assert!(!partitions.has_ready_loopbacks());

    let mut messages = Vec::new();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.consensus().drain_loopback_into(&mut messages);
    consensus::send_prepare_ok(partition.consensus(), &header, true).await;
    assert!(partitions.has_ready_loopbacks());
    partitions.tombstone(namespace);
    assert!(!partitions.has_ready_loopbacks());
    assert!(partition.teardown_handle().io.is_retiring());
    partition.consensus().drain_loopback_into(&mut messages);
    consensus::send_prepare_ok(partition.consensus(), &header, true).await;
    assert!(
        !partitions.has_ready_loopbacks(),
        "tombstoned owners cannot notify"
    );
    let teardown = partitions.capture_teardown(&namespace).unwrap();
    assert!(partition.teardown_handle().io.is_deleting());
    teardown.drain().await.unwrap();
    let retired = Box::new(partitions.remove(&namespace).unwrap());
    partitions.untombstone(&namespace);
    assert!(!partitions.has_ready_loopbacks());
    retired.consensus().drain_loopback_into(&mut messages);
    consensus::send_prepare_ok(retired.consensus(), &header, true).await;
    assert!(
        !partitions.has_ready_loopbacks(),
        "retired notifier was detached"
    );

    let replacement = build_partition();
    assert_ne!(replacement.incarnation(), incarnation);
    let replacement_incarnation = replacement.incarnation();
    consensus::send_prepare_ok(replacement.consensus(), &header, true).await;
    partitions.insert(namespace, replacement);
    assert_eq!(
        partitions.take_ready_loopbacks().get(&namespace),
        Some(&replacement_incarnation)
    );
    let replacement = partitions.get_mut_by_ns(&namespace).unwrap();
    replacement.consensus().drain_loopback_into(&mut messages);
    consensus::send_prepare_ok(replacement.consensus(), &header, true).await;
    assert!(partitions.has_ready_loopbacks());
    let removed = Box::new(partitions.remove(&namespace).unwrap());
    assert!(!partitions.has_ready_loopbacks());
    removed.consensus().drain_loopback_into(&mut messages);
    consensus::send_prepare_ok(removed.consensus(), &header, true).await;
    assert!(
        !partitions.has_ready_loopbacks(),
        "removed notifier was detached"
    );
}

/// `build_partition` for a replicated group. The replica count is what
/// decides whether the journal retains evicted entries for repair, so a
/// single-replica partition cannot exercise anything that reads the ring.
fn build_replicated_partition(namespace: IggyNamespace) -> IggyPartition<IggyMessageBus> {
    let consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.init();
    IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    )
}

/// One-message `SendMessages` journal entry stamped at `op` / `base_offset`.
/// Reuses the production blob builder + checksum stamping so the entry
/// decodes through `decode_prepare_slice` and indexes into `offset_to_op`,
/// the map `candidate_start_op` and the contiguity guard read.
fn build_send_messages_entry(namespace: IggyNamespace, op: u64, base_offset: u64) -> Frozen<4096> {
    let mut batch = IggyMessages::with_capacity(1);
    batch.push(IggyMessage {
        header: IggyMessageHeader {
            payload_length: 8,
            ..Default::default()
        },
        payload: Bytes::from_static(b"abcdefgh"),
        user_headers: None,
    });
    let owned =
        SendMessagesOwned::from_messages(namespace, &batch).expect("build send_messages batch");

    let total_size = PREPARE_SPLIT_POINT + owned.blob.len();
    let prepare = Message::<PrepareHeader>::new(total_size).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::SendMessages;
            header.op = op;
            header.size = u32::try_from(total_size).expect("size fits u32");
        },
    );

    let mut prepare = prepare;
    {
        let bytes = prepare.as_mut_slice();
        owned
            .header
            .encode_into(&mut bytes[std::mem::size_of::<PrepareHeader>()..PREPARE_SPLIT_POINT]);
        bytes[PREPARE_SPLIT_POINT..PREPARE_SPLIT_POINT + owned.blob.len()]
            .copy_from_slice(&owned.blob);
    }

    let (prepare, _command, _count) = stamp_prepare_for_persistence(prepare, base_offset, 1)
        .expect("stamp prepare for persistence");
    prepare.into_frozen()
}

/// Resident-tail straddle continuation over the OWNED snapshot, equivalent
/// to the removed `journal_get_contiguous`. Reproduces the disk->journal
/// straddle gap: a commit between the plan snapshot and the splice persists
/// offsets `D+1..R-1` and evicts them, leaving `oldest_resident > D+1`. The
/// continuation must be refused there (so the poll returns disk-only and the
/// next poll re-routes the evicted run to the flushed disk tier) instead of
/// silently splicing the next resident op `R` over the gap.
///
/// `count: 1` makes `last_matching_offset` the single matched offset, so the
/// skip is provable without decoding fragment bytes: a lookup that asked for
/// offset 1 returning offset 3 means 1 and 2 were skipped. This drives the
/// exact `select_resident` walk + `oldest_resident <= from_offset` gate that
/// `ResidentTailSnapshot::straddle_continuation` + `PollPlan::execute` apply.
#[compio::test]
async fn straddle_continuation_refuses_journal_when_oldest_resident_advanced_past_gap() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partition = build_partition();

    // Journal offsets 0..=4 (op N carries message offset N).
    for offset in 0..=4u64 {
        partition
            .log
            .journal()
            .inner
            .append(build_send_messages_entry(namespace, offset + 1, offset))
            .await
            .expect("append journal entry");
    }

    // Commit-time flush of the prefix: offsets 0,1,2 leave the journal,
    // so the oldest resident offset advances to 3 (the gap edge).
    let prefix = partition.log.journal().inner.committed_prefix(3);
    assert_eq!(prefix.len(), 3, "ops for offsets 0,1,2 are the prefix");
    partition.log.journal().inner.evict_prefix(prefix.len());

    // Snapshot the resident tail the way `build_poll_plan` does.
    let oldest_resident = partition.log.journal().inner.oldest_resident_offset();
    let entries = partition.log.journal().inner.resident_entries();
    assert_eq!(
        oldest_resident,
        Some(3),
        "offsets 0,1,2 evicted; 3 is the oldest resident",
    );

    // D = 0 (last disk match), so a straddle would continue at offset 1.
    // A raw snapshot walk from offset 1 falls through to the next resident
    // op (offset 3): exactly the silent skip the gate prevents.
    let (_, leaky_offset, _) = crate::journal::select_resident(
        &entries,
        MessageLookup::Offset {
            offset: 1,
            count: 1,
            ceiling: u64::MAX,
        },
    )
    .expect("raw snapshot walk still returns the post-gap batch");
    assert_eq!(
        leaky_offset,
        Some(3),
        "raw select_resident skips the evicted 1,2 and serves offset 3 (the hazard)",
    );

    // The contiguity gate refuses that continuation: oldest_resident (3) > 1.
    let from_offset = 1u64;
    let contiguous = oldest_resident.is_some_and(|oldest| oldest <= from_offset);
    assert!(
        !contiguous,
        "contiguity gate must not serve offset 1 over the eviction gap",
    );

    // A contiguous continuation (start == oldest_resident) passes the gate
    // and serves the resident tail.
    let from_offset = 3u64;
    let contiguous = oldest_resident.is_some_and(|oldest| oldest <= from_offset);
    assert!(contiguous, "offset 3 is resident; gate must allow it");
    let (_, contiguous_offset, _) = crate::journal::select_resident(
        &entries,
        MessageLookup::Offset {
            offset: from_offset,
            count: 1,
            ceiling: u64::MAX,
        },
    )
    .expect("offset 3 is resident, continuation must serve it");
    assert_eq!(
        contiguous_offset,
        Some(3),
        "contiguous continuation returns the resident tail starting at 3",
    );
}

/// A flush evicts the committed prefix up to and INCLUDING `commit_max`, so
/// a caught-up replica keeps no resident header at its own commit point. The
/// `DoViewChange` suffix is floored there and cannot nack it, so reading the
/// resident headers alone sends the commit point out blank, which a quorum of
/// senders turns into a view change that never starts.
///
/// The entry is still servable (`repair_entry` answers from the evicted
/// ring), so the suffix reads through `repair_header`, over the same range.
#[compio::test]
async fn evicted_commit_point_still_answers_for_the_view_change_suffix() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partition = build_replicated_partition(namespace);

    for offset in 0..=2u64 {
        partition
            .log
            .journal()
            .inner
            .append(build_send_messages_entry(namespace, offset + 1, offset))
            .await
            .expect("append journal entry");
    }

    let commit_max = 3;
    let prefix = partition.log.journal().inner.committed_prefix(commit_max);
    assert_eq!(prefix.len(), 3, "the whole log is committed and flushable");
    partition.log.journal().inner.evict_prefix(prefix.len());

    assert!(
        partition
            .log
            .journal()
            .inner
            .header_by_op(commit_max)
            .is_none(),
        "the flush evicted the commit point from the resident headers",
    );
    assert!(
        partition
            .log
            .journal()
            .inner
            .repair_entry(commit_max)
            .is_some(),
        "yet the entry is still servable from the evicted ring",
    );

    let header = partition
        .log
        .journal()
        .inner
        .repair_header(commit_max)
        .expect("the commit point must stay describable for the DVC suffix");
    assert_eq!(header.op, commit_max);
}

/// The resident journal holds replicated-but-uncommitted prepares ahead of
/// the commit frontier. A poll must clamp at `ceiling` (the commit offset)
/// so it never returns a dirty read of view-change-rollbackable data, even
/// when the requested count would otherwise reach into the uncommitted tail.
#[compio::test]
async fn poll_clamps_at_commit_ceiling() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partition = build_partition();

    // Offsets 0..=5 all resident; only 0..=2 are committed.
    for offset in 0..=5u64 {
        partition
            .log
            .journal()
            .inner
            .append(build_send_messages_entry(namespace, offset + 1, offset))
            .await
            .expect("append journal entry");
    }

    let entries = partition.log.journal().inner.resident_entries();
    let (_, last, _) = crate::journal::select_resident(
        &entries,
        MessageLookup::Offset {
            offset: 0,
            count: 10,
            ceiling: 2,
        },
    )
    .expect("offsets 0..=2 are within the ceiling and must be served");
    assert_eq!(
        last,
        Some(2),
        "poll must stop at the commit ceiling, never serving 3..=5",
    );

    // A poll starting past the ceiling returns nothing.
    assert!(
        crate::journal::select_resident(
            &entries,
            MessageLookup::Offset {
                offset: 3,
                count: 10,
                ceiling: 2,
            },
        )
        .is_none(),
        "no committed message at or after offset 3, so the poll is empty",
    );
}

#[compio::test]
#[should_panic(expected = "accepted poll namespace missing or tombstoned")]
async fn given_accepted_poll_when_namespace_is_tombstoned_should_trip_invariant() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let config = PartitionsConfig {
        messages_required_to_save: 1,
        size_of_messages_required_to_save: IggyByteSize::from(1024 * 1024),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: false,
        segment_size: IggyByteSize::from(1024 * 1024),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout::default(),
    };
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    partitions.insert(namespace, build_partition());
    let consumer = PollingConsumer::Consumer(7, 0);
    let auto_commit = true;
    let mut read_result = partitions
        .build_poll_snapshot(
            &namespace,
            consumer,
            &PollingArgs::new(PollingStrategy::next(), 1, auto_commit),
        )
        .expect("snapshot the current history")
        .execute_resident();

    // Supply a nonempty result with the captured history so acceptance
    // assigns an automatic commit, without needing message I/O for this test.
    read_result
        .fragments
        .push(crate::Fragment::whole(Owned::<4096>::zeroed(8).into()));
    read_result.last_matching_offset = Some(0);
    let replication = partitions
        .complete_poll(&namespace, read_result)
        .expect("accept automatic commit")
        .replication
        .expect("assign a prepare");
    let partition = partitions.get_by_ns(&namespace).expect("partition exists");
    let prepare_header = partition
        .consensus()
        .pipeline_head_header()
        .expect("acceptance queued the prepare");
    assert_eq!(prepare_header.operation, Operation::StoreConsumerOffset);
    assert!(!partition.log.journal().inner.holds_op(prepare_header.op));

    // A future caller that yields after acceptance could permit this
    // tombstone. The partition still exists and must not lose its prepare.
    partitions.tombstone(namespace);
    assert!(partitions.local_idx(&namespace).is_some());
    partitions
        .replicate_poll_completion(&namespace, replication)
        .await;
}

/// Under disk-bound load a primary's quorum commits wait for the writer,
/// so `commit_min` stays below `commit_max`. Those commits can seal the
/// active segment but never change a sealed one.
#[test]
fn given_commits_waiting_for_the_writer_when_resolving_segment_delete_should_settle_sealed_offsets()
{
    const SEALED_END: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    let segment_size = IggyByteSize::from(1024 * 1024);
    let config = PartitionsConfig {
        messages_required_to_save: 1,
        size_of_messages_required_to_save: segment_size,
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: false,
        segment_size,
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout::default(),
    };
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    partitions.insert(namespace, build_replicated_partition(namespace));
    let resolve = |count| {
        partitions
            .segment_delete_resolution(&namespace, count)
            .map(|(up_to_offset, lagging, _)| (up_to_offset, lagging))
    };
    assert_eq!(
        resolve(1),
        Some((None, false)),
        "a converged primary settles the no-op"
    );

    {
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        consensus.advance_commit_max(consensus.commit_min() + 1);
    }
    assert_eq!(
        resolve(1),
        Some((None, true)),
        "the waiting commits can still seal the first segment"
    );

    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let first = &mut partition.log.segments_mut()[0];
    first.end_offset = SEALED_END;
    first.sealed = true;
    partition.log.add_persisted_segment(
        Segment::new(SEALED_END + 1, segment_size),
        SegmentStorage::default(),
        None,
        None,
    );
    for count in [1, 2] {
        assert_eq!(
            resolve(count),
            Some((Some(SEALED_END), false)),
            "count {count} resolves to a sealed segment, which the waiting commits cannot change"
        );
    }
}

/// Commits a cut of `partition` to a new configuration, which seals this copy
/// as the source of the move.
async fn seal_as_source(partition: &mut IggyPartition<IggyMessageBus>, config: &PartitionsConfig) {
    partition
        .register_builtin_state_machines()
        .expect("registers the handover");
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[0, 1, 3]).expect("members"),
        &[100, 101, 103].map(StorageIncarnation::from),
    )
    .expect("target");
    let cut = GroupCut {
        authorized_op: 1,
        source_epoch: ConfigurationEpoch::STATIC,
        target,
        designated: 0,
    };
    let request = partition.cut_request(&cut, 2).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    let op = partition.consensus().sequencer().current_sequence();
    partition.consensus().advance_commit_max(op);
    partition.commit_journal(config).await;
    partition.end_handover_drain();
    assert!(
        partition.sealed_source(),
        "the committed cut seals the source"
    );
}

/// A sealed source handed its history to the move target, so resolving a
/// segment delete on it must report the copy as lagging rather than truncate
/// against history it no longer owns.
#[compio::test]
async fn given_a_sealed_source_when_resolving_segment_delete_should_report_lagging() {
    const SEALED_END: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    let segment_size = IggyByteSize::from(1024 * 1024);
    let config = PartitionsConfig {
        messages_required_to_save: 1,
        size_of_messages_required_to_save: segment_size,
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: false,
        segment_size,
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout::default(),
    };
    let partitions = IggyPartitions::new(ShardId::new(0), config.clone());
    partitions.insert(namespace, build_replicated_partition(namespace));
    {
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        let first = &mut partition.log.segments_mut()[0];
        first.end_offset = SEALED_END;
        first.sealed = true;
        partition.log.add_persisted_segment(
            Segment::new(SEALED_END + 1, segment_size),
            SegmentStorage::default(),
            None,
            None,
        );
    }
    assert_eq!(
        partitions
            .segment_delete_resolution(&namespace, 1)
            .map(|(up_to_offset, lagging, _)| (up_to_offset, lagging)),
        Some((Some(SEALED_END), false)),
        "a converged primary resolves the sealed segment"
    );

    seal_as_source(partitions.get_mut_by_ns(&namespace).unwrap(), &config).await;
    assert_eq!(
        partitions
            .segment_delete_resolution(&namespace, 1)
            .map(|(_, lagging, _)| lagging),
        Some(true),
        "a sealed source reports itself lagging"
    );
}

/// A shard whose repair rings share `bytes_max`, holding a replicated
/// partition for each of `namespaces`.
fn shard_with_ring_budget(
    bytes_max: usize,
    namespaces: &[IggyNamespace],
) -> IggyPartitions<IggyMessageBus> {
    let partitions = IggyPartitions::new(ShardId::new(0), shard_config())
        .with_repair_rings(Rc::new(RepairRingBudget::new(bytes_max)));
    for namespace in namespaces {
        partitions.insert(*namespace, build_replicated_partition(*namespace));
    }
    partitions
}

#[test]
fn given_shards_sharing_one_receive_slot_when_a_session_ends_should_admit_the_other_shard() {
    let slots = TransferSlots::new(1);
    let first = shard_with_ring_budget(1024, &[]).with_transfer_slots(slots.clone());
    let second = shard_with_ring_budget(1024, &[]).with_transfer_slots(slots);
    let session = first.try_transfer_slot(4).unwrap();
    assert!(second.try_transfer_slot(4).is_none());
    assert_eq!(first.transfers_inflight(), 1);
    drop(session);
    assert_eq!(first.transfers_inflight(), 0);
    first.set_recovering_partitions(2);
    assert!(first.recovery_at_capacity(4));
    assert!(second.try_transfer_slot(4).is_some());
    first.set_recovering_partitions(0);
    assert!(!first.recovery_at_capacity(4));
}

#[test]
fn given_two_shards_when_install_holds_a_slot_should_block_only_its_donor() {
    const CAPACITY: usize = 2;
    let slots = TransferSlots::new(CAPACITY);
    let first = shard_with_ring_budget(1024, &[]).with_transfer_slots(slots.clone());
    let second = shard_with_ring_budget(1024, &[]).with_transfer_slots(slots);
    let namespace = IggyNamespace::new(1, 1, 0);
    let other = IggyNamespace::new(1, 1, 1);
    let session = first.try_recovery_slot(CAPACITY, 0, namespace).unwrap();
    let install = session.clone();
    drop(session);
    assert!(second.try_recovery_slot(CAPACITY, 0, other).is_none());
    assert!(second.try_recovery_slot(CAPACITY, 1, other).is_some());
    drop(install);
    assert!(second.try_recovery_slot(CAPACITY, 0, other).is_some());
}

#[compio::test]
async fn given_many_replicated_partitions_with_small_prepares_when_shedding_should_reduce_the_allocated_charge()
 {
    const PARTITIONS: usize = 37;
    const OPS: u64 = 32;
    const SHARE: usize = 1 << 20;
    let namespaces: Vec<_> = (0..PARTITIONS)
        .map(|id| IggyNamespace::new(1, 1, id))
        .collect();
    let partitions = shard_with_ring_budget(SHARE, &namespaces);
    for &namespace in &namespaces {
        grow_ring(&partitions, namespace, 1..=OPS).await;
    }
    let usage = || partitions.repair_rings.as_ref().unwrap().usage();
    assert!(usage().charged_bytes >= PARTITIONS * usize::try_from(OPS).unwrap() * 4096);
    for _ in 0..PARTITIONS {
        partitions.shed_repair_rings();
    }
    assert!(usage().charged_bytes <= SHARE);
    assert!(usage().floor_bytes >= PARTITIONS * 4096);
    for namespace in namespaces {
        assert_eq!(ring_layout(&partitions, namespace, OPS..=OPS), "B");
    }
}

/// Evicts `ops` into the ring of `namespace` as a flush does: one-message
/// batches that a segment holds.
async fn grow_ring(
    partitions: &IggyPartitions<IggyMessageBus>,
    namespace: IggyNamespace,
    ops: RangeInclusive<u64>,
) {
    let journal = &partitions
        .get_by_ns(&namespace)
        .unwrap()
        .log
        .journal()
        .inner;
    let count = ops.clone().count();
    for op in ops {
        journal
            .append(build_send_messages_entry(namespace, op, op - 1))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(count, |op| {
        Some(BodyPosition {
            segment_start: 0,
            position: op,
        })
    });
}

/// The ring of `namespace` over `ops`: `B` for a body in memory, `H` for a
/// header whose body went back to its segment, `-` for a dropped op.
fn ring_layout(
    partitions: &IggyPartitions<IggyMessageBus>,
    namespace: IggyNamespace,
    ops: RangeInclusive<u64>,
) -> String {
    let journal = &partitions
        .get_by_ns(&namespace)
        .unwrap()
        .log
        .journal()
        .inner;
    ops.map(|op| {
        if journal.repair_entry(op).is_some() {
            'B'
        } else if journal.evicted_header(op).is_some() {
            'H'
        } else {
            '-'
        }
    })
    .collect()
}

const HEADER: usize = size_of::<EvictedHeader>();
/// A ring that released one to four bodies holds this many header slots:
/// `VecDeque` starts with four.
const FIRST_HEADER_SLOTS: usize = 4 * HEADER;

/// What one body of [`grow_ring`] charges to the ring budget.
async fn ring_body_bytes() -> usize {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = shard_with_ring_budget(usize::MAX, &[namespace]);
    grow_ring(&partitions, namespace, 1..=1).await;
    partitions.shed_repair_rings().unwrap().usage.charged_bytes
}

/// The budget under which a shed releases bodies until the rings hold
/// `sheddable` bytes on top of the `floor` of their newest entries.
const fn budget_releasing_down_to(floor: usize, sheddable: usize) -> usize {
    floor + sheddable * LOW_WATERMARK_DIVISOR / (LOW_WATERMARK_DIVISOR - 1) + LOW_WATERMARK_DIVISOR
}

/// Past its budget a shard releases the bodies of the ring that grew
/// first, then those of the next ring, down to the low watermark, and
/// drops no entry while a body is left to release.
#[compio::test]
async fn given_rings_past_the_shard_budget_when_shedding_should_release_the_earliest_growth_first()
{
    let (first, second) = (IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1));
    let body = ring_body_bytes().await;
    // The low watermark is one release into the second ring.
    let released = 4 * HEADER + (2 * body + 4 * HEADER);
    let budget = budget_releasing_down_to(2 * body, released);
    let partitions = shard_with_ring_budget(budget, &[first, second]);
    grow_ring(&partitions, first, RING_OPS).await;
    grow_ring(&partitions, second, RING_OPS).await;

    let shed = partitions.shed_repair_rings().unwrap();

    assert_eq!(ring_layout(&partitions, first, RING_OPS), "HHHB");
    assert_eq!(ring_layout(&partitions, second, RING_OPS), "HBBB");
    assert_eq!((shed.bodies_released, shed.entries_dropped), (4, 0));
    assert_eq!(shed.usage.charged_bytes, 2 * body + released);
    assert_eq!(
        partitions.shed_repair_rings().unwrap().bodies_released,
        0,
        "a shard under its budget sheds nothing"
    );
}

/// Once no ring has a body left to release, a shard drops the oldest
/// entries of the ring whose bodies it released first, and only as many
/// as bring it back within the budget.
#[compio::test]
async fn given_no_body_left_to_release_when_shedding_should_drop_the_oldest_entries_first() {
    let (first, second) = (IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1));
    let body = ring_body_bytes().await;
    // The first ring has to go down to one header, in one slot.
    let budget = (body + HEADER) + (body + FIRST_HEADER_SLOTS);
    let partitions = shard_with_ring_budget(budget, &[first, second]);
    grow_ring(&partitions, first, RING_OPS).await;
    grow_ring(&partitions, second, RING_OPS).await;

    let shed = partitions.shed_repair_rings().unwrap();

    assert_eq!(ring_layout(&partitions, first, RING_OPS), "--HB");
    assert_eq!(ring_layout(&partitions, second, RING_OPS), "HHHB");
    assert_eq!((shed.bodies_released, shed.entries_dropped), (6, 2));
    assert_eq!(shed.usage.charged_bytes, budget);
}

/// A budget below the newest entries leaves every ring its newest entry,
/// so the commit point stays servable, and shedding still returns. The
/// header slots go back with the headers, so nothing but those entries
/// stays charged.
#[compio::test]
async fn given_a_budget_below_the_newest_entries_when_shedding_should_keep_each_newest_entry() {
    let (first, second) = (IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1));
    let body = ring_body_bytes().await;
    let partitions = shard_with_ring_budget(0, &[first, second]);
    grow_ring(&partitions, first, RING_OPS).await;
    grow_ring(&partitions, second, RING_OPS).await;

    let shed = partitions.shed_repair_rings().unwrap();
    partitions.shed_repair_rings();

    assert_eq!(ring_layout(&partitions, first, RING_OPS), "---B");
    assert_eq!(ring_layout(&partitions, second, RING_OPS), "---B");
    assert_eq!((shed.bodies_released, shed.entries_dropped), (6, 6));
    assert_eq!(
        shed.usage,
        crate::RepairRingUsage {
            budget_bytes: 0,
            charged_bytes: 2 * body,
            resident_bytes: 0,
            command_bytes: 0,
            relief_bytes: 0,
            relief_excluded_bytes: 0,
            floor_bytes: 2 * body,
        }
    );
}

/// A partition that leaves the shard returns its charge, and the ticket
/// it left queued does not shed the partition that takes its namespace.
#[compio::test]
async fn given_a_recreated_partition_when_shedding_should_skip_the_ticket_of_the_removed_one() {
    let (recreated, other) = (IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1));
    let body = ring_body_bytes().await;
    // The low watermark is every body the other ring can release.
    let budget = budget_releasing_down_to(2 * body, FIRST_HEADER_SLOTS + 3 * body);
    let partitions = shard_with_ring_budget(budget, &[recreated, other]);
    grow_ring(&partitions, recreated, RING_OPS).await;
    drop(partitions.remove(&recreated));
    grow_ring(&partitions, other, RING_OPS).await;
    partitions.insert(recreated, build_replicated_partition(recreated));
    grow_ring(&partitions, recreated, RING_OPS).await;

    partitions.shed_repair_rings();

    assert_eq!(ring_layout(&partitions, other, RING_OPS), "HHHB");
    assert_eq!(ring_layout(&partitions, recreated, RING_OPS), "BBBB");
}

/// A partition fenced for delete still holds its ring until it leaves,
/// so the shed takes from that ring as from any other.
#[compio::test]
async fn given_a_partition_fenced_for_delete_when_shedding_should_shed_its_ring() {
    let (fenced, other) = (IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1));
    let body = ring_body_bytes().await;
    let partitions = shard_with_ring_budget(0, &[fenced, other]);
    grow_ring(&partitions, fenced, RING_OPS).await;
    grow_ring(&partitions, other, RING_OPS).await;
    partitions.tombstone(fenced);

    let shed = partitions.shed_repair_rings().unwrap();

    assert_eq!(shed.usage.charged_bytes, 2 * body);
    partitions.untombstone(&fenced);
    assert_eq!(ring_layout(&partitions, fenced, RING_OPS), "---B");
    assert_eq!(ring_layout(&partitions, other, RING_OPS), "---B");
}

/// A snapshot lease needs the bodies from its op on in memory. The shed
/// leaves them and takes the ring out of its queues, so it does not visit
/// the ring on every tick. A lease that moves puts the ring back.
#[compio::test]
async fn given_a_snapshot_lease_when_shedding_should_keep_its_tail_until_the_lease_moves() {
    const LEASE_FROM: u64 = 2;
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = shard_with_ring_budget(0, &[namespace]);
    grow_ring(&partitions, namespace, RING_OPS).await;
    let journal = &partitions
        .get_by_ns(&namespace)
        .unwrap()
        .log
        .journal()
        .inner;
    let memory = Arc::new(crate::RepairMemoryBudget::new(usize::MAX));
    let lease = journal.retain_repair_from(LEASE_FROM, memory.reservation());

    let shed = partitions.shed_repair_rings().unwrap();
    assert_eq!(ring_layout(&partitions, namespace, RING_OPS), "-BBB");
    assert_eq!((shed.bodies_released, shed.entries_dropped), (1, 1));
    let idle = partitions.shed_repair_rings().unwrap();
    assert_eq!((idle.bodies_released, idle.entries_dropped), (0, 0));

    lease.advance(*RING_OPS.end());
    partitions.shed_repair_rings();
    assert_eq!(ring_layout(&partitions, namespace, RING_OPS), "---B");
}

fn shard_config() -> PartitionsConfig {
    PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: IggyByteSize::from(1024 * 1024_u64),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(1024 * 1024_u64),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: crate::PartitionPathLayout::default(),
    }
}

/// A shard holding a replicated partition for each of `namespaces`,
/// inserted in that order.
fn shard_with(namespaces: &[IggyNamespace]) -> IggyPartitions<IggyMessageBus> {
    let partitions = IggyPartitions::new(ShardId::new(0), shard_config());
    for namespace in namespaces {
        partitions.insert(*namespace, build_replicated_partition(*namespace));
    }
    partitions
}

/// The partition ids of a walk over the shard.
fn walk(partitions: &IggyPartitions<IggyMessageBus>) -> Vec<usize> {
    partitions
        .namespaces()
        .map(IggyNamespace::partition_id)
        .collect()
}

/// A removal frees only its own slot: the other partitions keep theirs,
/// and the next insert takes the freed one.
#[test]
fn given_a_removed_partition_when_inserting_should_reuse_its_slot() {
    let [first, removed, last, newcomer] = [0, 1, 2, 3].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&[first, removed, last]);
    let (first_slot, last_slot) = (partitions.local_idx(&first), partitions.local_idx(&last));
    let freed = partitions.local_idx(&removed);
    let (_, sent) = partitions.sent_report(&removed).unwrap();
    sent.set(SentReport {
        view: 3,
        placed: true,
        primary: true,
        queued: true,
        ..SentReport::default()
    });

    drop(partitions.remove(&removed));
    assert_eq!(partitions.len(), 2, "len counts live partitions, not slots");
    assert_eq!(partitions.local_idx(&first), first_slot);
    assert_eq!(partitions.local_idx(&last), last_slot);

    let newcomer_slot = partitions.insert(newcomer, build_replicated_partition(newcomer));
    assert_eq!(Some(newcomer_slot), freed);
    assert_eq!(partitions.len(), 3);
    assert!(partitions.get_by_ns(&removed).is_none());
    assert_eq!(
        partitions
            .get_by_ns(&newcomer)
            .map(|partition| partition.consensus().group()),
        Some(newcomer.inner()),
        "a lookup after the reuse finds the new partition"
    );
    assert_eq!(
        partitions.sent_report(&newcomer).unwrap().1.get(),
        SentReport::default(),
        "a reused slot owes a first report, not the removed partition's"
    );
}

/// Walks follow the slots and skip the vacant ones, so the same inserts
/// and removes always give the same order, even out of numeric order.
#[test]
fn given_vacant_and_reused_slots_when_walking_should_follow_slot_order() {
    let replay = || {
        let [five, six, seven, one] = [5, 6, 7, 1].map(|id| IggyNamespace::new(1, 1, id));
        let partitions = shard_with(&[five, six, seven]);
        drop(partitions.remove(&six));
        let with_hole = walk(&partitions);
        partitions.insert(one, build_replicated_partition(one));
        (with_hole, walk(&partitions))
    };

    let (with_hole, reused) = replay();
    assert_eq!(with_hole, [5, 7], "a vacant slot is skipped");
    assert_eq!(reused, [5, 1, 7], "the reused slot keeps its place");
    assert_eq!(replay(), (with_hole, reused));
}

/// A walk in parts reads one item per slot, so it can bound the slots of
/// a part and go on at the next slot, vacant slots included.
#[test]
fn given_a_vacant_slot_when_reading_slots_from_one_should_yield_one_item_per_slot() {
    let [five, six, seven] = [5, 6, 7].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&[five, six, seven]);
    drop(partitions.remove(&six));

    let slots = |first_slot, limit| partitions.slot_namespaces(first_slot, limit);

    assert_eq!(slots(0, usize::MAX), [Some(five), None, Some(seven)]);
    assert_eq!(slots(1, usize::MAX), [None, Some(seven)]);
    assert_eq!(slots(0, 2), [Some(five), None], "a vacant slot counts");
    assert_eq!(slots(2, 2), [Some(seven)]);
    assert_eq!(slots(0, 0), []);
    assert_eq!(slots(3, usize::MAX), []);
    assert_eq!(slots(usize::MAX, usize::MAX), []);
}

/// The slot array holds boxes, so its growth moves pointers and never a
/// partition.
#[test]
fn given_a_mutably_borrowed_partition_when_inserts_grow_the_slots_should_keep_its_address() {
    const INSERTS_MAX: usize = 64;
    let first = IggyNamespace::new(1, 1, 0);
    let partitions = shard_with(&[first]);
    let borrowed: *const IggyPartition<IggyMessageBus> = partitions.get_mut_by_ns(&first).unwrap();
    let slots_before = partitions.slots().as_ptr();

    let mut id = 1;
    while partitions.slots().as_ptr() == slots_before {
        assert!(id <= INSERTS_MAX, "the slot array never moved");
        let namespace = IggyNamespace::new(1, 1, id);
        partitions.insert(namespace, build_replicated_partition(namespace));
        id += 1;
    }
    assert!(std::ptr::eq(
        partitions.get_mut_by_ns(&first).unwrap(),
        borrowed
    ));
}

/// A second insert of a namespace replaces its partition in the same
/// slot, so a walk still meets the namespace once.
#[test]
fn given_a_live_namespace_when_inserting_it_again_should_replace_its_partition() {
    let [replaced, other] = [0, 1].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&[replaced, other]);
    let slot = partitions.local_idx(&replaced);
    let replacement = build_replicated_partition(replaced);
    let incarnation = replacement.incarnation();

    assert_eq!(Some(partitions.insert(replaced, replacement)), slot);
    assert_eq!(partitions.len(), 2);
    assert_eq!(walk(&partitions), [0, 1]);
    assert_eq!(
        partitions
            .get_by_ns(&replaced)
            .map(IggyPartition::incarnation),
        Some(incarnation)
    );
}

/// The partition ids that a shard tick at `now` visits.
fn due(partitions: &IggyPartitions<IggyMessageBus>, now: u64) -> Vec<usize> {
    let mut due = Vec::new();
    partitions.due_namespaces(now, 0, &mut due);
    due.iter().map(IggyNamespace::partition_id).collect()
}

#[test]
fn given_a_slow_tick_when_the_bus_deadline_passes_should_visit_before_the_logical_timeout() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = shard_with(&[namespace]);
    let deadline = WakeAt {
        tick: 10,
        micros: 500,
    };
    partitions.settle(&namespace, Some(deadline));
    let mut due = Vec::new();
    partitions.due_namespaces(1, deadline.micros - 1, &mut due);
    assert_eq!(due, []);
    partitions.due_namespaces(2, deadline.micros, &mut due);
    assert_eq!(due, [namespace]);
}

#[test]
fn given_a_settled_partition_when_ticks_pass_should_be_due_from_its_wake_tick_on() {
    let [quiet, busy] = [0, 1].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&[quiet, busy]);
    assert_eq!(due(&partitions, 1), [0, 1], "a new partition is due");

    partitions.settle(
        &quiet,
        Some(WakeAt {
            tick: 10,
            ..WAKE_NEVER
        }),
    );
    partitions.settle(&busy, None);
    assert_eq!(due(&partitions, 9), [1]);
    assert_eq!(due(&partitions, 10), [0, 1]);
    assert_eq!(due(&partitions, 11), [0, 1], "due until the next settle");
}

/// No path that reaches a partition through the table leaves it asleep.
#[test]
fn given_a_sleeping_partition_when_the_table_hands_it_out_should_be_due_again() {
    type Access = fn(&IggyPartitions<IggyMessageBus>, IggyNamespace);
    let accesses: [(&str, Access); 9] = [
        ("get_by_ns", |partitions, namespace| {
            partitions.get_by_ns(&namespace).unwrap();
        }),
        ("get_mut_by_ns", |partitions, namespace| {
            partitions.get_mut_by_ns(&namespace).unwrap();
        }),
        ("with_partition", |partitions, namespace| {
            partitions.with_partition(&namespace, |_| ()).unwrap();
        }),
        ("get_io_owner", |partitions, namespace| {
            partitions.get_io_owner(&namespace).unwrap();
        }),
        ("sent_report", |partitions, namespace| {
            partitions.sent_report(&namespace).unwrap();
        }),
        ("capture_teardown", |partitions, namespace| {
            partitions.capture_teardown(&namespace).unwrap();
        }),
        ("tombstone", |partitions, namespace| {
            partitions.tombstone(namespace);
        }),
        ("fence", |partitions, namespace| {
            partitions.fence(namespace, 1);
        }),
        ("untombstone", |partitions, namespace| {
            partitions.untombstone(&namespace);
        }),
    ];
    let namespace = IggyNamespace::new(1, 1, 0);
    for (name, access) in accesses {
        let partitions = shard_with(&[namespace]);
        partitions.settle(&namespace, Some(WAKE_NEVER));
        assert!(due(&partitions, 1).is_empty(), "{name}: asleep");
        assert!(partitions.sleeper(0, 1).is_some(), "{name}: a sleeper");

        access(&partitions, namespace);
        assert_eq!(due(&partitions, 1), [0], "{name}");
        assert!(partitions.sleeper(0, 1).is_none(), "{name}: awake");
    }
}

#[test]
fn given_a_sleeping_partition_when_removed_should_leave_its_slot_awake_for_the_next_one() {
    let [removed, newcomer] = [0, 1].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&[removed]);
    partitions.settle(&removed, Some(WAKE_NEVER));

    drop(partitions.remove(&removed));
    assert!(due(&partitions, 1).is_empty(), "a vacant slot is never due");
    assert!(
        partitions.sleeper(0, 1).is_none(),
        "a vacant slot is no sleeper"
    );

    partitions.insert(newcomer, build_replicated_partition(newcomer));
    assert_eq!(due(&partitions, 1), [1]);
}

#[test]
fn given_sleeping_partitions_when_waking_all_should_make_each_one_due() {
    let namespaces = [0, 1, 2].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with(&namespaces);
    drop(partitions.remove(&namespaces[1]));
    partitions.settle(&namespaces[0], Some(WAKE_NEVER));
    partitions.settle(
        &namespaces[2],
        Some(WakeAt {
            tick: 50,
            ..WAKE_NEVER
        }),
    );

    partitions.wake_all();
    assert_eq!(due(&partitions, 1), [0, 2]);
}

/// The shed looks at every ring on every tick, so it wakes only the
/// partitions it takes memory from.
#[compio::test]
async fn given_sleeping_ring_owners_when_shedding_should_wake_only_the_shed_ones() {
    let [shed, kept] = [0, 1].map(|id| IggyNamespace::new(1, 1, id));
    let body = ring_body_bytes().await;
    // The low watermark is one release into the first ring.
    let budget = budget_releasing_down_to(2 * body, 4 * HEADER + 4 * body);
    let partitions = shard_with_ring_budget(budget, &[shed, kept]);
    grow_ring(&partitions, shed, RING_OPS).await;
    grow_ring(&partitions, kept, RING_OPS).await;
    partitions.settle(&shed, Some(WAKE_NEVER));
    partitions.settle(&kept, Some(WAKE_NEVER));

    assert!(partitions.shed_repair_rings().unwrap().bodies_released > 0);
    assert_eq!(due(&partitions, 1), [0]);
    // The layout read hands the partition out, so it comes after.
    assert_eq!(ring_layout(&partitions, kept, RING_OPS), "BBBB");

    partitions.settle(&shed, Some(WAKE_NEVER));
    partitions.settle(&kept, Some(WAKE_NEVER));
    assert_eq!(partitions.shed_repair_rings().unwrap().bodies_released, 0);
    assert!(
        due(&partitions, 1).is_empty(),
        "nothing shed, nothing woken"
    );
}

/// The sums count a sleeping partition at the levels of its last settle,
/// and a removed one not at all.
#[compio::test]
async fn given_settled_partitions_when_reading_the_gauge_sums_should_count_each_last_share() {
    let [first, second] = [0, 1].map(|id| IggyNamespace::new(1, 1, id));
    let partitions = shard_with_ring_budget(usize::MAX, &[first, second]);
    grow_ring(&partitions, first, RING_OPS).await;
    grow_ring(&partitions, second, 1..=1).await;
    assert_eq!(partitions.gauge_sums(), GaugeShare::default());

    partitions.settle(&first, Some(WAKE_NEVER));
    let first_share = partitions.gauge_sums();
    assert_eq!(first_share.repair_ring_entries, RING_OPS.count());
    assert!(first_share.repair_ring_bytes > 0);
    assert!(partitions.sleeper(0, 1).unwrap().gauge_share_current);

    partitions.settle(&second, None);
    assert_eq!(
        partitions.gauge_sums().repair_ring_entries,
        RING_OPS.count() + 1
    );

    // The ring grows with no settle: the sums keep the old share, and the
    // check for missed wake-ups sees the difference.
    partitions.settle(&second, Some(WAKE_NEVER));
    let journal = &partitions.slots()[1].as_ref().unwrap().partition().log;
    journal
        .journal()
        .inner
        .append(build_send_messages_entry(second, 2, 1))
        .await
        .unwrap();
    journal.journal().inner.evict_prefix_located(1, |op| {
        Some(BodyPosition {
            segment_start: 0,
            position: op,
        })
    });
    assert!(!partitions.sleeper(1, 1).unwrap().gauge_share_current);

    drop(partitions.remove(&second));
    assert_eq!(partitions.gauge_sums(), first_share);
    drop(partitions.remove(&first));
    assert_eq!(partitions.gauge_sums(), GaugeShare::default());
}

#[compio::test]
async fn given_a_tombstoned_copy_when_settling_should_keep_only_its_resource_charges() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let partitions = shard_with_ring_budget(usize::MAX, &[namespace]);
    grow_ring(&partitions, namespace, RING_OPS).await;
    partitions
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .begin_storage_recovery();
    partitions.settle(&namespace, None);
    let before = partitions.gauge_sums();
    assert_eq!(before.storage_recovering, 1);
    assert_eq!(before.recovery_backlog, 1);
    assert!(before.repair_ring_bytes > 0);
    partitions.tombstone(namespace);
    partitions.settle(&namespace, None);
    assert_eq!(
        partitions.gauge_sums(),
        GaugeShare {
            storage_recovering: 0,
            recovery_backlog: 0,
            ..before
        }
    );
    drop(partitions.remove(&namespace));
    assert_eq!(partitions.gauge_sums(), GaugeShare::default());
}

/// The marker is the only sign of a refused partition that a node which
/// boots and exits 0 leaves, so the refusal itself has to write it.
#[test]
fn given_a_partition_when_recovery_refuses_it_should_fence_it_and_log_the_marker() {
    let namespace = IggyNamespace::new(1, 1, 0);
    // Another test thread that registers the log line while this test
    // installs its subscriber can cache that no one listens to it. The
    // next attempt, after a rebuild of the interest cache, sees the line.
    for _ in 0..3 {
        let partitions = shard_with(&[namespace]);
        let messages = LogMessages::default();
        let _collecting = tracing::subscriber::set_default(messages.clone());
        tracing::callsite::rebuild_interest_cache();

        partitions.refuse(namespace, 7);

        assert_eq!(partitions.failed_revision(&namespace), Some(7));
        let logged = messages.0.lock().unwrap().clone();
        if logged.is_empty() {
            continue;
        }
        assert!(
            logged
                .iter()
                .any(|message| message.starts_with(PARTITION_REFUSED_MARKER)),
            "{logged:?}"
        );
        return;
    }
    panic!("the log line of the refusal never reached the subscriber");
}

/// Keeps the message of every event.
#[derive(Clone, Default)]
struct LogMessages(Arc<Mutex<Vec<String>>>);

impl Subscriber for LogMessages {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = LogMessage::default();
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[derive(Default)]
struct LogMessage(String);

impl Visit for LogMessage {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}
