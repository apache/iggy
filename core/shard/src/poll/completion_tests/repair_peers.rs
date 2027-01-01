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

use super::*;
use iggy_binary_protocol::PrepareProgressHeader;
use message_bus::SendError;
use partitions::PRIMARY_FLOW_ANSWER_TICKS;
use std::cell::Cell;

/// Long enough that no sweep arms before a test drives the debounce down.
const DEBOUNCE_TICKS: u32 = 1_000;

/// The peer, end and window of the repair round of
/// [`requests_after_a_repair_round`].
const ROUND_PEER: u8 = 1;
const ROUND_NONCE: u128 = 0xf200;
const ROUND_CHUNK_LAST: u64 = 4;
const ROUND_TO_OP: u64 = 12;

/// A backup at view 1 of five, behind its own `commit_max`.
fn gap_stopped_backup(
    namespace: IggyNamespace,
    commit_max: u64,
) -> (CompletionTestShard, SentFrames) {
    gap_stopped_backup_on(namespace, commit_max, Rc::default())
}

/// [`gap_stopped_backup`] on a bus that refuses every replica frame while
/// `refusing` is set.
fn gap_stopped_backup_on(
    namespace: IggyNamespace,
    commit_max: u64,
    refusing: Rc<Cell<bool>>,
) -> (CompletionTestShard, SentFrames) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        if refusing.get() {
            return Err(SendError::ReplicaNotConnected(peer));
        }
        captured.borrow_mut().push((peer, frame));
        Ok(())
    }));
    for peer in 1..5 {
        crate::test_support::connect_replica_on(&bus, peer, 1);
    }
    let config = partitions_config();
    let metadata = IggyMetadata::new(None, None, None, None, PollTestMetadata::default(), None);
    let (owner, _sender) = owner_in_cluster(&bus, config.clone(), namespace, metadata, 5);
    let mut consensus = VsrConsensus::new(1, 0, 5, namespace.inner(), bus, LocalPipeline::new());
    consensus.init();
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.advance_commit_max(commit_max);
    let partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        config.segment_size,
    );
    owner.plane.partitions().insert(namespace, partition);
    owner.set_repair_gap_debounce_ticks(1);
    owner.set_repair_retry_ticks(1);
    (owner, sent)
}

/// Tick until the partition's repair session targets a peer other than
/// `previous`, and return it.
async fn tick_until_repair_peer_changes(
    owner: &CompletionTestShard,
    namespace: IggyNamespace,
    previous: Option<u8>,
) -> u8 {
    let mut scratch = Vec::new();
    for _ in 0..64 {
        assert!(owner.tick_partitions(&mut scratch).await.is_none());
        scratch.clear();
        let peer = owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("the partition stays registered")
            .repair()
            .map(|session| session.peer);
        if let Some(peer) = peer
            && Some(peer) != previous
        {
            return peer;
        }
    }
    panic!("the repair session never moved off {previous:?}");
}

/// The gap-repair arm and the stall rotation both aim at the primary this
/// replica last heard from, which is not the primary of its own view.
#[compio::test]
async fn given_a_primary_heard_at_a_newer_view_when_the_partition_gap_stops_should_repair_from_it()
{
    const HEARD_VIEW: u32 = 3;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sent) = gap_stopped_backup(namespace, 5);
    let (own_view_primary, heard_primary) = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        (
            consensus.primary_index(consensus.view()),
            consensus.primary_index(HEARD_VIEW),
        )
    };
    assert_eq!((own_view_primary, heard_primary), (1, 3));
    let heartbeat = primary_commit(namespace, heard_primary, HEARD_VIEW, 5);
    owner.on_commit(&heartbeat).await;

    let armed = tick_until_repair_peer_changes(&owner, namespace, None).await;
    assert_eq!(armed, heard_primary, "the gap arm asks the heard primary");

    let rotated = tick_until_repair_peer_changes(&owner, namespace, Some(armed)).await;
    assert_eq!(
        rotated, own_view_primary,
        "a stalled heard primary is forgotten, leaving the primary of this view"
    );

    owner.on_commit(&heartbeat).await;
    let back = tick_until_repair_peer_changes(&owner, namespace, Some(rotated)).await;
    assert_eq!(
        back, heard_primary,
        "the stall rotation goes to the primary heard again"
    );
}

/// A gap-stopped metadata backup of a five-replica cluster at view 1.
async fn gap_stopped_metadata_backup(commit_max: u64) -> (CompletionTestShard, tempfile::TempDir) {
    let bus = Rc::new(IggyMessageBus::new(0));
    bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    for peer in 1..5 {
        crate::test_support::connect_replica_on(&bus, peer, 1);
    }
    let dir = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let mut consensus = VsrConsensus::new(
        1,
        0,
        5,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.advance_commit_max(commit_max);
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        None,
    );
    let (owner, _sender) = owner_in_cluster(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
        5,
    );
    owner.set_repair_gap_debounce_ticks(1);
    owner.set_repair_retry_ticks(1);
    (owner, dir)
}

/// Tick until the metadata repair session targets a peer other than
/// `previous`, and return it.
async fn tick_until_metadata_repair_peer_changes(
    owner: &CompletionTestShard,
    previous: Option<u8>,
) -> u8 {
    for _ in 0..64 {
        owner.tick_metadata().await;
        let peer = owner
            .metadata_repair
            .borrow()
            .as_ref()
            .map(|session| session.peer);
        if let Some(peer) = peer
            && Some(peer) != previous
        {
            return peer;
        }
    }
    panic!("the metadata repair session never moved off {previous:?}");
}

/// The pump ages state-transfer offers once per tick on every shard, so the
/// metadata tick must not age them a second time.
#[compio::test]
async fn given_a_served_offer_when_the_metadata_tick_runs_should_leave_its_age() {
    const REQUESTER: u8 = 1;
    let (owner, _dir) = gap_stopped_metadata_backup(5).await;
    let key = (
        IggyNamespace::new(0, 0, 0).inner(),
        TransferPeer::Member(REQUESTER),
    );
    let offer = partitions::state_transfer::PartitionStateTransferOffer {
        commit_op: 0,
        segments: Vec::new(),
        chain: None,
        offsets: (
            consensus::StateArtifact::for_bytes(consensus::artifact_kind::CONSUMER_OFFSETS, 0, &[]),
            Rc::new(Vec::new()),
        ),
    };
    owner.state_transfer_offers.borrow_mut().insert(
        key,
        crate::ServedStateTransfer {
            nonce: 0,
            offer: crate::ServedOffer::Partition(Rc::new(offer)),
            view: 0,
            idle_ticks: 0,
            fully_served: false,
            pulled: true,
        },
    );

    owner.tick_metadata().await;

    assert_eq!(owner.state_transfer_offers.borrow()[&key].idle_ticks, 0);
}

/// The metadata plane aims its gap-repair arm and stall rotation at the
/// primary it last heard from, as the partition plane does.
#[compio::test]
async fn given_a_primary_heard_at_a_newer_view_when_the_metadata_gap_stops_should_repair_from_it() {
    const HEARD_VIEW: u32 = 3;
    let (owner, _dir) = gap_stopped_metadata_backup(5).await;
    let (own_view_primary, heard_primary) = {
        let metadata = owner.plane.metadata();
        let consensus = metadata
            .consensus
            .as_ref()
            .expect("the fixture builds metadata consensus");
        (
            consensus.primary_index(consensus.view()),
            consensus.primary_index(HEARD_VIEW),
        )
    };
    assert_eq!((own_view_primary, heard_primary), (1, 3));
    let heartbeat = primary_commit(
        IggyNamespace::from_raw(server_common::sharding::METADATA_GROUP),
        heard_primary,
        HEARD_VIEW,
        5,
    );
    owner.on_commit(&heartbeat).await;

    let armed = tick_until_metadata_repair_peer_changes(&owner, None).await;
    assert_eq!(armed, heard_primary, "the gap arm asks the heard primary");

    let rotated = tick_until_metadata_repair_peer_changes(&owner, Some(armed)).await;
    assert_eq!(
        rotated, own_view_primary,
        "a stalled heard primary is forgotten, leaving the primary of this view"
    );

    owner.on_commit(&heartbeat).await;
    let back = tick_until_metadata_repair_peer_changes(&owner, Some(rotated)).await;
    assert_eq!(
        back, heard_primary,
        "the stall rotation goes to the primary heard again"
    );
}

/// A primary's commit outruns the next prepare of a backup at view 1 whose
/// commit point is 5, and the backup's repair session after it, if any.
async fn heartbeat_past_the_next_prepare(
    owner: &CompletionTestShard,
    namespace: IggyNamespace,
) -> Option<RepairSession> {
    let primary = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        consensus.primary_index(consensus.view())
    };
    owner
        .on_commit(&primary_commit(namespace, primary, 1, 8))
        .await;
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("the partition stays registered")
        .repair()
        .copied()
}

/// An overloaded node takes its prepares out of its inbox long after the
/// commits that announce them, so the commit heartbeat leaves the gap to the
/// debounced sweep while the prepares arrive in order.
#[compio::test]
async fn given_an_overloaded_backup_when_a_commit_outruns_its_next_prepare_should_leave_the_gap_to_the_sweep()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sent) = gap_stopped_backup(namespace, 5);
    owner.set_repair_gap_debounce_ticks(DEBOUNCE_TICKS);
    let _: i64 = owner.senders[usize::from(owner.id)]
        .placement()
        .pump_overloaded
        .set(1);

    assert!(
        heartbeat_past_the_next_prepare(&owner, namespace)
            .await
            .is_none()
    );

    owner.set_repair_gap_debounce_ticks(1);
    tick_until_repair_peer_changes(&owner, namespace, None).await;
}

#[compio::test]
async fn given_a_backup_that_keeps_up_when_a_commit_outruns_its_next_prepare_should_arm_repair_at_once()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sent) = gap_stopped_backup(namespace, 5);
    owner.set_repair_gap_debounce_ticks(DEBOUNCE_TICKS);

    let session = heartbeat_past_the_next_prepare(&owner, namespace).await;

    assert_eq!(session.map(|session| session.fetch_to_op), Some(8));
}

/// The primary of the backup's view probes it, and the backup answers.
async fn answer_primary_probe(owner: &CompletionTestShard, namespace: IggyNamespace) {
    let probe = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        Message::<PrepareProgressHeader>::new(size_of::<PrepareProgressHeader>()).transmute_header(
            |_, header: &mut PrepareProgressHeader| {
                header.command = Command::PrepareProgress;
                header.size = u32::try_from(size_of::<PrepareProgressHeader>()).unwrap();
                header.cluster = consensus.cluster();
                header.view = consensus.view();
                header.replica = consensus.primary_index(consensus.view());
                header.group = namespace.inner();
                header.partition_incarnation = consensus.partition_incarnation();
                header.nonce = 1;
                header.kind = PrepareProgressHeader::PROBE;
                header.seal();
            },
        )
    };
    owner.on_prepare_progress(&probe).await;
}

/// Tick until the backup sends a `RequestPrepares`, and return the tick and
/// the requests.
async fn tick_until_prepares_requested(
    owner: &CompletionTestShard,
    sent: &SentFrames,
    ticks_max: u64,
) -> (u64, Vec<(u8, u64, u64)>) {
    let mut scratch = Vec::new();
    for _ in 0..ticks_max {
        assert!(owner.tick_partitions(&mut scratch).await.is_none());
        let requests = drain_prepare_requests(sent);
        if !requests.is_empty() {
            return (owner.ticks(), requests);
        }
    }
    panic!("the backup never asked for prepares in {ticks_max} ticks");
}

/// The primary replays every op past the held prefix that a backup reports
/// in its answer to a probe, so the gap sweep leaves those ops to the replay
/// until the answer ages.
#[compio::test]
async fn given_a_backup_that_answered_the_probe_of_its_primary_when_its_gap_stops_should_arm_repair_once_the_answer_ages()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = gap_stopped_backup(namespace, 5);
    answer_primary_probe(&owner, namespace).await;
    let answered_at = owner.ticks();

    let (armed_at, _) =
        tick_until_prepares_requested(&owner, &sent, 2 * PRIMARY_FLOW_ANSWER_TICKS).await;

    assert!(
        armed_at >= answered_at + PRIMARY_FLOW_ANSWER_TICKS,
        "armed at tick {armed_at}, answered at tick {answered_at}"
    );
}

/// An answer that never left told the primary nothing to replay, so the
/// backup repairs the gap itself, even after an earlier answer that left.
#[compio::test]
async fn given_a_probe_answer_the_bus_refused_when_its_gap_stops_should_arm_repair_at_once() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let refusing = Rc::new(Cell::new(false));
    let (owner, sent) = gap_stopped_backup_on(namespace, 5, Rc::clone(&refusing));
    answer_primary_probe(&owner, namespace).await;
    refusing.set(true);
    answer_primary_probe(&owner, namespace).await;
    refusing.set(false);
    let answered_at = owner.ticks();

    let (armed_at, _) =
        tick_until_prepares_requested(&owner, &sent, 2 * PRIMARY_FLOW_ANSWER_TICKS).await;

    assert!(
        armed_at < answered_at + PRIMARY_FLOW_ANSWER_TICKS,
        "armed at tick {armed_at}, answered at tick {answered_at}"
    );
}

#[compio::test]
async fn given_an_open_repair_when_the_backup_answers_the_probe_of_its_primary_should_not_ask_again_until_the_answer_ages()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = gap_stopped_backup(namespace, 5);
    let _: (u64, _) = tick_until_prepares_requested(&owner, &sent, 64).await;
    answer_primary_probe(&owner, namespace).await;
    let answered_at = owner.ticks();

    let (asked_at, _) =
        tick_until_prepares_requested(&owner, &sent, 2 * PRIMARY_FLOW_ANSWER_TICKS).await;

    assert!(
        asked_at >= answered_at + PRIMARY_FLOW_ANSWER_TICKS,
        "asked again at tick {asked_at}, answered at tick {answered_at}"
    );
}

/// A backup that asked `ROUND_PEER` for ops 1 to `ROUND_TO_OP` and holds the
/// ops of `held`.
async fn backup_in_a_repair_round(
    namespace: IggyNamespace,
    held: impl IntoIterator<Item = u64>,
) -> (CompletionTestShard, SentFrames) {
    let (owner, sent) = gap_stopped_backup(namespace, ROUND_TO_OP);
    {
        let partitions = owner.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("the fixture registers the partition");
        partition.set_repair(Some(RepairSession {
            nonce: ROUND_NONCE,
            view: partition.consensus().view(),
            from_op: 1,
            commit_to_op: ROUND_TO_OP,
            fetch_to_op: ROUND_TO_OP,
            floor: None,
            peer: ROUND_PEER,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(1),
        }));
        journal_control_prepares(partition, namespace, held).await;
    }
    (owner, sent)
}

async fn journal_control_prepares(
    partition: &IggyPartition<Rc<IggyMessageBus>>,
    namespace: IggyNamespace,
    ops: impl IntoIterator<Item = u64>,
) {
    for op in ops {
        partition
            .log
            .journal()
            .inner
            .append(control_prepare(namespace, op).into_frozen())
            .await
            .expect("journal append");
    }
}

/// A repair round ends while the backup still lacks ops, and the
/// `RequestPrepares` that the round sends next. The backup holds the ops of
/// the round and those of `held_past_the_round`.
async fn requests_after_a_repair_round(
    answer_probe: bool,
    held_past_the_round: &[u64],
) -> Vec<(u8, u64, u64)> {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = backup_in_a_repair_round(
        namespace,
        (1..=ROUND_CHUNK_LAST).chain(held_past_the_round.iter().copied()),
    )
    .await;
    if answer_probe {
        answer_primary_probe(&owner, namespace).await;
    }

    owner.on_repair_range_reply(&round_done(namespace)).await;

    drain_prepare_requests(&sent)
}

/// The `RepairDone` that ends the round of [`backup_in_a_repair_round`] at
/// `ROUND_CHUNK_LAST`.
fn round_done(namespace: IggyNamespace) -> Message<RepairRangeReplyHeader> {
    Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>()).transmute_header(
        |_, header: &mut RepairRangeReplyHeader| {
            header.command = Command::RepairDone;
            header.size = u32::try_from(size_of::<RepairRangeReplyHeader>()).unwrap();
            header.group = namespace.inner();
            header.cluster = 1;
            header.replica = ROUND_PEER;
            header.nonce = ROUND_NONCE;
            header.op = ROUND_CHUNK_LAST;
            header.seal();
        },
    )
}

/// The next chunk of a round is a request of its own, so its answer wait
/// counts from when it left, and a chunk that answers late lengthens the wait
/// of the stall retry.
#[compio::test]
async fn given_a_repair_round_that_ends_when_the_next_chunk_answers_late_should_wait_longer_before_asking_again()
 {
    const WAITED_TICKS: u32 = 50;
    const RETRY_TICKS: u32 = 1_000;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = backup_in_a_repair_round(namespace, 1..=ROUND_CHUNK_LAST).await;
    let partitions = owner.plane.partitions();
    let answered = |partitions: &IggyPartitions<_>| {
        partitions
            .get_mut_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .note_repair_answer();
    };
    answered(partitions);

    owner.on_repair_range_reply(&round_done(namespace)).await;
    assert_eq!(
        drain_prepare_requests(&sent),
        vec![(ROUND_PEER, ROUND_CHUNK_LAST + 1, ROUND_TO_OP)]
    );
    let partition = partitions
        .get_mut_by_ns(&namespace)
        .expect("the fixture registers the partition");
    for _ in 0..WAITED_TICKS {
        partition.age_repair_request();
    }
    answered(partitions);

    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .repair_answer_wait_ticks(RETRY_TICKS),
        2 * WAITED_TICKS
    );
}

/// The retry interval of the next chunk counts from its own request, however
/// late the `RepairDone` of the round before it arrived.
#[compio::test]
async fn given_a_repair_done_just_before_the_retry_when_the_next_chunk_leaves_should_not_ask_for_it_again_on_the_next_tick()
 {
    const RETRY_TICKS: u32 = 100;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = backup_in_a_repair_round(namespace, 1..=ROUND_CHUNK_LAST).await;
    owner.set_repair_retry_ticks(RETRY_TICKS);
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .and_then(IggyPartition::repair_mut)
        .expect("the fixture opens a repair session")
        .idle_ticks = RETRY_TICKS - 1;

    owner.on_repair_range_reply(&round_done(namespace)).await;
    let asked_at = owner.ticks();
    assert_eq!(drain_prepare_requests(&sent).len(), 1, "the next chunk");

    let (asked_again_at, _) =
        tick_until_prepares_requested(&owner, &sent, 2 * u64::from(RETRY_TICKS)).await;
    assert_eq!(asked_again_at, asked_at + u64::from(RETRY_TICKS));
}

#[compio::test]
async fn given_a_backup_that_answered_the_probe_of_its_primary_when_a_repair_round_ends_should_leave_the_next_chunk_to_the_primary()
 {
    assert_eq!(
        Box::pin(requests_after_a_repair_round(false, &[])).await,
        vec![(ROUND_PEER, ROUND_CHUNK_LAST + 1, ROUND_TO_OP)]
    );
    assert_eq!(
        Box::pin(requests_after_a_repair_round(true, &[])).await,
        Vec::new()
    );
}

/// A donor serves a window from its bottom up, so the next chunk ends below
/// the ops that the backup holds past the round.
#[compio::test]
async fn given_held_ops_past_the_next_hole_when_a_repair_round_ends_should_ask_only_for_that_hole()
{
    assert_eq!(
        Box::pin(requests_after_a_repair_round(
            false,
            &[ROUND_CHUNK_LAST + 3, ROUND_CHUNK_LAST + 4]
        ))
        .await,
        vec![(ROUND_PEER, ROUND_CHUNK_LAST + 1, ROUND_CHUNK_LAST + 2)]
    );
}

#[compio::test]
async fn given_held_ops_past_a_hole_when_a_stalled_repair_asks_again_should_ask_only_for_the_hole()
{
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = backup_in_a_repair_round(namespace, [3, 4]).await;

    let (_, requests) = tick_until_prepares_requested(&owner, &sent, 64).await;

    assert_eq!(requests, vec![(ROUND_PEER, 1, 2)]);
}

/// The commit walk owns the held run above the commit point, so a repair
/// that arms asks for the hole past it and ends below the ops held past the
/// hole.
#[compio::test]
async fn given_held_ops_around_a_hole_when_repair_arms_should_ask_only_for_the_hole() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = gap_stopped_backup(namespace, ROUND_TO_OP);
    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_mut_by_ns(&namespace)
        .expect("the fixture registers the partition");
    journal_control_prepares(partition, namespace, [1, 2, 3, 6, 7]).await;

    assert!(
        owner
            .maybe_request_partition_repair(partition, ROUND_PEER)
            .await
    );

    assert_eq!(drain_prepare_requests(&sent), vec![(ROUND_PEER, 4, 5)]);
}

/// The incarnation fence runs before the heartbeat names a primary, so a
/// stale incarnation's heartbeat cannot steer repair toward its replica.
#[compio::test]
async fn given_a_heartbeat_of_another_incarnation_when_it_names_a_newer_primary_should_keep_the_hint()
 {
    const HEARD_VIEW: u32 = 3;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sent) = gap_stopped_backup(namespace, 5);
    let primary_hint = || {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus()
            .primary_hint()
    };
    let (own_view_primary, heard_primary, hosted_incarnation) = {
        let partitions = owner.plane.partitions();
        let partition = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition");
        let consensus = partition.consensus();
        (
            consensus.primary_index(consensus.view()),
            consensus.primary_index(HEARD_VIEW),
            partition.created_revision(),
        )
    };
    assert_ne!(own_view_primary, heard_primary);
    let stale = primary_commit_at(
        namespace,
        hosted_incarnation + 1,
        heard_primary,
        HEARD_VIEW,
        5,
    );

    owner.on_commit(&stale).await;
    assert_eq!(primary_hint(), Some(own_view_primary));

    owner
        .on_commit(&primary_commit(namespace, heard_primary, HEARD_VIEW, 5))
        .await;
    assert_eq!(primary_hint(), Some(heard_primary));
}

/// A floor holds the walk and the served chunk above it carries no message, so
/// nothing anchors the window. Pulling again from `commit_min + 1` would
/// re-serve that same chunk forever.
#[compio::test]
async fn given_a_floor_holding_the_walk_when_a_chunk_without_messages_lands_should_pull_the_next_chunk()
 {
    const PEER: u8 = 1;
    const NONCE: u128 = 0xf100;
    const FLOOR: u64 = 5;
    const FIRST_CHUNK_LAST: u64 = FLOOR + REPAIR_CHUNK_MAX;
    const TO_OP: u64 = FIRST_CHUNK_LAST + 10;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = gap_stopped_backup(namespace, TO_OP);
    {
        let partitions = owner.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("the fixture registers the partition");
        partition.set_repair(Some(RepairSession {
            nonce: NONCE,
            view: partition.consensus().view(),
            from_op: partition.consensus().commit_min() + 1,
            commit_to_op: TO_OP,
            fetch_to_op: TO_OP,
            floor: Some(FLOOR),
            peer: PEER,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(partition.consensus().commit_min() + 1),
        }));
        for op in FLOOR + 1..=FIRST_CHUNK_LAST {
            partition
                .log
                .journal()
                .inner
                .append(control_prepare(namespace, op).into_frozen())
                .await
                .expect("journal append");
        }
    }
    let repair_done = |served_through: u64| {
        Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>())
            .transmute_header(|_, header: &mut RepairRangeReplyHeader| {
                header.command = Command::RepairDone;
                header.size = u32::try_from(size_of::<RepairRangeReplyHeader>()).unwrap();
                header.group = namespace.inner();
                header.cluster = 1;
                header.replica = PEER;
                header.nonce = NONCE;
                header.op = served_through;
                header.seal();
            })
    };

    owner
        .on_repair_range_reply(&repair_done(FIRST_CHUNK_LAST))
        .await;

    assert_eq!(
        drain_prepare_requests(&sent),
        vec![(PEER, FIRST_CHUNK_LAST + 1, TO_OP)]
    );

    owner
        .on_repair_range_reply(&repair_done(FIRST_CHUNK_LAST))
        .await;
    assert!(
        sent.borrow().is_empty(),
        "a reply that delivered nothing new leaves the rest to the stall retry"
    );

    let mut scratch = Vec::new();
    assert!(owner.tick_partitions(&mut scratch).await.is_none());
    assert_eq!(
        drain_prepare_requests(&sent),
        vec![(PEER, FIRST_CHUNK_LAST + 1, TO_OP)],
        "the stall retry starts past the resident chunk too"
    );
}

/// A floor holds the walk and every op up to `fetch_to_op` is resident, so the
/// pull start lies past the window. Only a `RepairDone` concludes the session.
/// No batch above the floor anchors it, so that conclusion is a refusal that
/// hands recovery to state transfer.
async fn resident_window_backup(
    namespace: IggyNamespace,
    peer: u8,
    nonce: u128,
    floor: u64,
    to_op: u64,
) -> (CompletionTestShard, SentFrames) {
    resident_window_backup_with(namespace, peer, nonce, floor, to_op, |op| {
        control_prepare(namespace, op)
    })
    .await
}

/// [`resident_window_backup`] with the window's ops built by `prepare_at`.
async fn resident_window_backup_with(
    namespace: IggyNamespace,
    peer: u8,
    nonce: u128,
    floor: u64,
    to_op: u64,
    prepare_at: impl Fn(u64) -> Message<PrepareHeader>,
) -> (CompletionTestShard, SentFrames) {
    let (owner, sent) = gap_stopped_backup(namespace, to_op);
    {
        let partitions = owner.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("the fixture registers the partition");
        partition.set_repair(Some(RepairSession {
            nonce,
            view: partition.consensus().view(),
            from_op: partition.consensus().commit_min() + 1,
            commit_to_op: to_op,
            fetch_to_op: to_op,
            floor: Some(floor),
            peer,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(partition.consensus().commit_min() + 1),
        }));
        for op in floor + 1..=to_op {
            partition
                .log
                .journal()
                .inner
                .append(prepare_at(op).into_frozen())
                .await
                .expect("journal append");
        }
    }
    (owner, sent)
}

#[compio::test]
async fn given_a_resident_window_when_the_last_repair_done_is_lost_should_re_request_and_convert_to_state_transfer()
 {
    const PEER: u8 = 1;
    const NONCE: u128 = 0xf100;
    const FLOOR: u64 = 5;
    const TO_OP: u64 = FLOOR + 10;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = resident_window_backup(namespace, PEER, NONCE, FLOOR, TO_OP).await;

    re_request_lost_repair_done(&owner, &sent, namespace, PEER, NONCE, TO_OP).await;

    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_by_ns(&namespace)
        .expect("the partition stays registered");
    assert!(
        partition.repair().is_none(),
        "the re-served RepairDone concludes the session"
    );
    assert_ne!(
        partition.consensus().state_transfer_stage(),
        consensus::StateTransferStage::Idle,
        "an unanchored floor over a complete window converts to state transfer"
    );
    assert_eq!(partition.transfer().map(|session| session.peer), Some(PEER));
    assert_eq!(partition.consensus().commit_min(), 0);
}

/// The first op above the floor is a batch at offset 0, which connects to
/// the empty log, so the re-served `RepairDone` accepts the floor and the walk
/// commits the window.
#[compio::test]
async fn given_a_connecting_resident_window_when_the_last_repair_done_is_lost_should_re_request_and_commit_it()
 {
    const PEER: u8 = 1;
    const NONCE: u128 = 0xf100;
    const FLOOR: u64 = 5;
    const TO_OP: u64 = FLOOR + 10;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, sent) = resident_window_backup_with(namespace, PEER, NONCE, FLOOR, TO_OP, |op| {
        if op == FLOOR + 1 {
            send_messages_prepare(namespace, op, 0)
        } else {
            control_prepare(namespace, op)
        }
    })
    .await;

    re_request_lost_repair_done(&owner, &sent, namespace, PEER, NONCE, TO_OP).await;

    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_by_ns(&namespace)
        .expect("the partition stays registered");
    assert_eq!(partition.consensus().commit_min(), TO_OP);
    assert!(
        partition.repair().is_none(),
        "the re-served RepairDone concludes the session"
    );
    assert_eq!(
        partition.consensus().state_transfer_stage(),
        consensus::StateTransferStage::Idle
    );
}

/// Tick until the stall retry asks again for `to_op`, the last op of a fully
/// resident window, then deliver the `RepairDone` that request draws.
async fn re_request_lost_repair_done(
    owner: &CompletionTestShard,
    sent: &SentFrames,
    namespace: IggyNamespace,
    peer: u8,
    nonce: u128,
    to_op: u64,
) {
    let mut scratch = Vec::new();
    assert!(owner.tick_partitions(&mut scratch).await.is_none());
    assert_eq!(
        drain_prepare_requests(sent),
        vec![(peer, to_op, to_op)],
        "the stall retry asks again for the last op to draw a fresh RepairDone"
    );

    let repair_done = Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>())
        .transmute_header(|_, header: &mut RepairRangeReplyHeader| {
            header.command = Command::RepairDone;
            header.size = u32::try_from(size_of::<RepairRangeReplyHeader>()).unwrap();
            header.group = namespace.inner();
            header.cluster = 1;
            header.replica = peer;
            header.nonce = nonce;
            header.op = to_op;
            header.seal();
        });
    owner.on_repair_range_reply(&repair_done).await;
}

#[compio::test]
async fn given_a_resident_window_when_the_serving_peer_is_dead_should_rotate_to_another_peer() {
    const PEER: u8 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, _sent) = resident_window_backup(namespace, PEER, 0xf100, 5, 15).await;

    let rotated = tick_until_repair_peer_changes(&owner, namespace, Some(PEER)).await;
    assert_ne!(rotated, PEER);
}

/// A `SendMessages` prepare at `op` carrying one message at `base_offset`.
fn send_messages_prepare(
    namespace: IggyNamespace,
    op: u64,
    base_offset: u64,
) -> Message<PrepareHeader> {
    let payload = b"repaired";
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            payload_length: u32::try_from(payload.len()).unwrap(),
            ..Default::default()
        },
        payload: payload.to_vec().into(),
        user_headers: None,
    });
    let mut batch =
        SendMessagesOwned::from_messages(namespace, &messages).expect("encode the batch");
    batch.header.base_offset = base_offset;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let body_start = size_of::<PrepareHeader>();
    let size = body_start + COMMAND_HEADER_SIZE + batch.blob.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    let body = &mut prepare.as_mut_slice()[body_start..];
    batch.header.encode_into(&mut body[..COMMAND_HEADER_SIZE]);
    body[COMMAND_HEADER_SIZE..].copy_from_slice(&batch.blob);
    prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.session = 1;
        header.request = op;
        header.op = op;
        header.operation = Operation::SendMessages;
        header.group = namespace.inner();
        header.size = u32::try_from(size).unwrap();
    })
}

/// A bare non-`SendMessages` prepare at `op`, as the commit walk skips it.
fn control_prepare(namespace: IggyNamespace, op: u64) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.session = 1;
        header.request = op;
        header.op = op;
        header.operation = Operation::CreateStream;
        header.group = namespace.inner();
        header.size = u32::try_from(size).unwrap();
    })
}
