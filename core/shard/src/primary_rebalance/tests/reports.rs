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

fn own_status(namespace: u64, view: u32, in_sync_nodes: u32) -> PartitionStatusEntry {
    PartitionStatusEntry {
        namespace,
        created_revision: 1,
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes,
    }
}

#[test]
fn given_outbox_reports_when_no_shard_refreshes_them_should_keep_cycling_them() {
    let outbox = PartitionStatusOutbox::default();
    let reports = [own_status(1, 0, 0b11), own_status(2, 0, 0b11)];
    outbox.record(&reports);
    assert_eq!(outbox.next_batch(2).0, reports, "first reports are changes");
    for _ in 0..STATUS_ENTRIES_PER_FRAME {
        assert_eq!(outbox.next_batch(1).0, [reports[0]]);
        assert_eq!(outbox.next_batch(1).0, [reports[1]], "the cursor wraps");
    }
    assert_eq!(outbox.namespaces(), [1, 2]);
}

/// A report that never changes goes out only through the cycle, so changes
/// must leave it room in every batch, or the report goes stale.
#[test]
fn given_changes_in_every_batch_when_batching_should_still_cycle_a_quiet_report() {
    for reports in [STATUS_ENTRIES_PER_FRAME, STATUS_ENTRIES_PER_FRAME + 1] {
        let quiet = u64::try_from(reports).unwrap();
        let busy = |in_sync_nodes| -> Vec<_> {
            (1..quiet)
                .map(|namespace| own_status(namespace, 0, in_sync_nodes))
                .collect()
        };
        let outbox = PartitionStatusOutbox::default();
        outbox.record(&busy(0b11));
        outbox.record(&[own_status(quiet, 0, 0b11)]);
        outbox.next_batch(reports);

        let carried = [0b111, 0b11]
            .into_iter()
            .cycle()
            .take(2 * reports.div_ceil(STATUS_ENTRIES_PER_FRAME))
            .any(|in_sync_nodes| {
                outbox.record(&busy(in_sync_nodes));
                outbox
                    .next_batch(STATUS_ENTRIES_PER_FRAME)
                    .0
                    .iter()
                    .any(|status| status.namespace == quiet)
            });
        assert!(
            carried,
            "{reports} reports: the quiet one goes out within twice the batches they fill"
        );
    }
}

#[test]
fn given_a_retraction_when_a_batch_carries_it_should_leave_the_outbox() {
    let outbox = PartitionStatusOutbox::default();
    let kept = own_status(2, 0, 0b11);
    outbox.record(&[own_status(1, 0, 0b11), kept]);
    outbox.next_batch(2);
    let retraction = own_status(1, 0, 0);
    outbox.record(&[retraction]);
    assert_eq!(outbox.namespaces(), [1, 2], "it waits for one send");

    assert_eq!(outbox.next_batch(1).0, [retraction]);
    assert_eq!(outbox.namespaces(), [2]);
    assert_eq!(
        outbox.next_batch(STATUS_ENTRIES_PER_FRAME).0,
        [kept],
        "the cycle no longer carries it"
    );
}

/// A new voter set restarts its views, so its primary can report the view a
/// source primary already reported.
#[test]
fn given_a_report_when_its_partition_moves_to_the_same_view_should_send_it_as_a_change() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=2)
        .map(|namespace| own_status(namespace, 5, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    let moved = PartitionStatusEntry {
        configuration_epoch: 1,
        ..reports[1]
    };
    outbox.record(&[moved]);
    assert_eq!(outbox.next_batch(1).0, [moved], "the move is a change");
}

#[test]
fn given_changes_and_a_cycle_when_batching_should_send_the_changes_first() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=4)
        .map(|namespace| own_status(namespace, 0, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    assert_eq!(outbox.next_batch(1).0, [reports[0]]);

    let moved = own_status(3, 1, 0b11);
    let counted = PartitionStatusEntry {
        commit: COMMITTED,
        ..reports[3]
    };
    outbox.record(&[counted, moved]);
    assert_eq!(
        outbox.next_batch(2).0,
        [moved, reports[1]],
        "the change, then the cycle after its cursor"
    );
    assert_eq!(
        outbox.next_batch(2).0,
        [moved, counted],
        "new counters wait for the cycle"
    );
}

#[test]
fn given_a_refused_batch_when_forgetting_it_should_send_it_again() {
    let outbox = PartitionStatusOutbox::default();
    let reports: Vec<_> = (1..=3)
        .map(|namespace| own_status(namespace, 0, 0b11))
        .collect();
    outbox.record(&reports);
    outbox.next_batch(reports.len());
    outbox.next_batch(1);
    let retraction = own_status(2, 0, 0);
    let moved = own_status(3, 1, 0b11);
    outbox.record(&[retraction, moved]);

    let (batch, unsent) = outbox.next_batch(3);
    assert_eq!(batch, [retraction, moved, moved]);
    outbox.forget_unsent(&batch, unsent);
    assert_eq!(outbox.namespaces(), [1, 2, 3], "the retraction is back");
    assert_eq!(outbox.next_batch(3).0, batch);
}

/// The bus refused the reply, so the metadata primary never got its reports.
#[compio::test]
async fn given_a_refused_reply_when_the_next_probe_arrives_should_carry_its_changes_again() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let outbox = &shard.partition_status_outbox;
    outbox.record(&[own_status(1, 0, 0b11), own_status(2, 0, 0b11)]);
    outbox.next_batch(2);
    let retraction = own_status(1, 0, 0);
    outbox.record(&[retraction]);
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;

    shard.bus.disconnected.set(true);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(outbox.namespaces(), [1, 2]);
    assert_eq!(outbox.next_batch(1).0, [retraction]);
}

#[compio::test]
async fn given_a_report_backlog_when_probing_should_drain_changes_then_resume_normal_pacing() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME * 2;
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id| IggyNamespace::new(1, 1, id);
    let last = namespace(PARTITIONS - 1);
    streams.seed_namespace(last, last.inner(), 0);
    let retractions: Vec<_> = (0..PARTITIONS)
        .map(|id| PartitionStatusEntry {
            created_revision: streams
                .created_revision_for_namespace(namespace(id))
                .unwrap(),
            ..own_status(namespace(id).inner(), 0, 0)
        })
        .collect();
    shard.record_partition_statuses(&retractions);
    let outbox = PartitionStatusOutbox::default();
    let winners: Vec<_> = retractions
        .iter()
        .map(|status| PartitionStatusEntry {
            view: 1,
            in_sync_nodes: 0b111,
            ..*status
        })
        .collect();
    outbox.record(&winners);

    let probe = |at| {
        shard.bus.now.set(Some(at));
        shard
            .plan_rebalance_tick(consensus, at)
            .outgoing
            .into_iter()
            .find_map(|(replica, probe)| (replica == SOURCE).then_some(probe))
    };
    let start = shard.bus.monotonic_now();
    let mut at = start;
    for (changed, expected_mask) in [
        (STATUS_ENTRIES_PER_FRAME, 0),
        (STATUS_ENTRIES_PER_FRAME / 2, 0),
        (STATUS_ENTRIES_PER_FRAME / 2, 0b111),
        (0, 0b111),
    ] {
        let mut reply = probe(at).expect("a full batch of changes warrants a follow-up");
        reply.replica = SOURCE;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        let (batch, sent) = outbox.next_batch(STATUS_ENTRIES_PER_FRAME);
        assert_eq!(sent.changes_sent, changed);
        assert_eq!(batch.len(), STATUS_ENTRIES_PER_FRAME);
        shard.on_primary_rebalance(reply, batch).await;
        assert_eq!(
            streams.partition_status(last).unwrap().in_sync_nodes,
            expected_mask,
            "keep the old retraction until superseded"
        );
        assert!(probe(at + STATUS_BURST_INTERVAL / 2).is_none());
        at += STATUS_BURST_INTERVAL;
    }
    assert!(at < start + PROBE_INTERVAL);
    assert!(
        probe(at).is_none(),
        "a full quiet cycle must not sustain the burst"
    );
    assert!(!shard.primary_rebalance.borrow().eligible[usize::from(SOURCE)]);
    let remaining = PROBE_INTERVAL.checked_sub(STATUS_BURST_INTERVAL).unwrap();
    assert!(probe(at + remaining).is_some());
}

#[compio::test]
async fn given_busy_voters_when_a_burst_reply_is_lost_should_preserve_probe_fairness_and_freshness()
{
    let replicas = u8::try_from(PROBES_PER_TICK + 2).unwrap();
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, replicas, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let start = shard.bus.monotonic_now();
    let first = shard.plan_rebalance_tick(consensus, start).outgoing;
    assert_eq!(first.len(), PROBES_PER_TICK);
    for (replica, mut reply) in first {
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        let batch = (0..STATUS_ENTRIES_PER_FRAME)
            .map(|id| own_status(IggyNamespace::new(1, 1, id).inner(), u32::from(replica), 0))
            .collect();
        shard.on_primary_rebalance(reply, batch).await;
    }
    let at = start + STATUS_BURST_INTERVAL;
    let burst = shard.plan_rebalance_tick(consensus, at).outgoing;
    assert_eq!(burst.len(), PROBES_PER_TICK);
    assert!(
        burst.iter().any(|(replica, _)| *replica == replicas - 1),
        "the first tick skipped this voter"
    );
    let (peer, dropped) = burst
        .into_iter()
        .find(|(peer, _)| *peer != replicas - 1)
        .unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    assert!(frontier.partition_requests_allowed(at));
    let during_timeout = shard.plan_rebalance_tick(consensus, at + PROBE_TIMEOUT);
    assert!(
        !during_timeout
            .outgoing
            .iter()
            .any(|(replica, _)| *replica == peer)
    );
    let state = shard.primary_rebalance.borrow();
    assert_eq!(state.peers[usize::from(peer)].nonce, Some(dropped.nonce));
    assert_eq!(state.peers[usize::from(peer)].answered_at, Some(start));
    assert!(!frontier.partition_requests_allowed(start + FRESHNESS_WINDOW));
}

/// A peer that does not store a partition routes from what the metadata
/// primary relays, so a new primary must go out in the next probe rather than
/// once the cycle through every partition reaches it again.
#[compio::test]
async fn given_more_reports_than_a_probe_carries_when_a_primary_changes_should_send_it_first() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME + STATUS_ENTRIES_PER_FRAME / 2;
    const PEER: u8 = 1;
    const MOVED: usize = PARTITIONS / 2;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, Instant::now());
    shard.primary_rebalance.borrow_mut().peers = vec![Peer::default(); usize::from(REPLICAS)];
    let sent: usize = (0..2).map(|_| shard.next_status_batch(PEER).0.len()).sum();
    assert!(sent > PARTITIONS, "every first report went out once");

    streams.record_partition_statuses(&[status(MOVED, 1)], 0, REPLICAS, Instant::now());
    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        batch.len(),
        STATUS_ENTRIES_PER_FRAME,
        "the cycle fills the rest"
    );
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(MOVED).inner(), 1)
    );
}

/// A new metadata view rebuilds the peers. The partition primaries a failover
/// moves report after it, so they must not wait behind every older change.
#[compio::test]
async fn given_a_new_metadata_view_when_a_primary_changes_should_send_it_before_older_changes() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME * 2;
    const PEER: u8 = 1;
    const MOVED: usize = PARTITIONS - 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, Instant::now());
    shard.primary_rebalance.borrow_mut().view = None;
    // The probes this tick sends fail, so the cursors stay where the view
    // started them.
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);
    assert_eq!(
        shard.primary_rebalance.borrow().peers.len(),
        usize::from(REPLICAS),
        "the new view rebuilt the peers"
    );

    streams.record_partition_statuses(&[status(MOVED, 1)], 0, REPLICAS, Instant::now());
    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(MOVED).inner(), 1)
    );
}

/// The failover that makes a node metadata primary can also give it
/// partitions, which its shards may report before its metadata view starts.
/// No metadata primary relayed those reports, so they go before older changes.
#[compio::test]
async fn given_own_reports_from_before_the_metadata_view_when_it_starts_should_send_them_first() {
    const PARTITIONS: usize = STATUS_ENTRIES_PER_FRAME * 2;
    const PEER: u8 = 1;
    const TAKEN_OVER: usize = PARTITIONS - 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = |id: usize| IggyNamespace::new(1, 1, id);
    streams.seed_namespace(namespace(PARTITIONS - 1), 1, 0);
    let status = |id: usize, view: u32| PartitionStatusEntry {
        namespace: namespace(id).inner(),
        created_revision: streams
            .created_revision_for_namespace(namespace(id))
            .unwrap(),
        configuration_epoch: 0,
        view,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0,
    };
    let now = shard.bus.monotonic_now();
    let reports: Vec<_> = (0..PARTITIONS).map(|id| status(id, 0)).collect();
    streams.record_partition_statuses(&reports, 0, REPLICAS, now);
    // As the router takes in this node's own report while it is a backup.
    let taken_over = [status(TAKEN_OVER, 1)];
    shard.partition_status_outbox.record(&taken_over);
    streams.record_partition_statuses(&taken_over, 0, REPLICAS, now);
    shard.primary_rebalance.borrow_mut().view = None;
    // The probes this tick sends fail, so the cursors stay where the view
    // started them.
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);

    let (batch, _) = shard.next_status_batch(PEER);
    assert_eq!(
        (batch[0].namespace, batch[0].view),
        (namespace(TAKEN_OVER).inner(), 1)
    );
}

/// The bus refused the probe, so the peer never got its reports.
#[compio::test]
async fn given_an_unsent_probe_when_probing_again_should_carry_its_reports() {
    const PEER: u8 = 1;
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            configuration_epoch: 0,
            view: 2,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0,
        }],
        0,
        REPLICAS,
        Instant::now(),
    );
    shard.primary_rebalance.borrow_mut().peers = vec![Peer::default(); usize::from(REPLICAS)];
    let (sent, unsent) = shard.next_status_batch(PEER);
    assert_eq!(sent.len(), 2, "the change, then the cycle");
    shard
        .primary_rebalance
        .borrow_mut()
        .forget_unsent(PEER, PEER, NONCE, unsent);
    let (again, _) = shard.next_status_batch(PEER);
    assert_eq!(again, sent);
}

#[test]
fn given_more_reports_than_a_probe_carries_when_sizing_the_stale_wait_should_allow_four_passes_each()
 {
    assert_eq!(report_stale_after(1), Duration::from_secs(8));
    assert_eq!(
        report_stale_after(STATUS_ENTRIES_PER_FRAME + 1),
        Duration::from_secs(12)
    );
}

/// A primary reports only while it leads, so a report nobody refreshes names
/// a partition no member leads. One received before the coordinator's view
/// came through the last metadata primary and gets a full wait in this view.
#[compio::test]
async fn given_a_report_no_primary_refreshes_when_the_coordinator_scans_should_count_no_member_in_sync()
 {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    let start = shard.bus.monotonic_now();
    let received = start.checked_sub(Duration::from_secs(60)).unwrap();
    streams.record_partition_statuses(
        &[PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            configuration_epoch: 0,
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0b111,
        }],
        0,
        REPLICAS,
        received,
    );
    // The probes carry reports, which the recording bus does not take.
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;
    let scan = async |at: Instant| {
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
            peer.live_at = Some(at);
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
        shard.primary_rebalance.borrow().partition_replication()
    };

    assert_eq!(
        scan(start + PROBE_INTERVAL).await,
        PartitionReplication::default(),
        "the view is younger than the wait"
    );
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0b111
    );
    let aged = start + report_stale_after(1) + PROBE_INTERVAL;
    assert_eq!(
        scan(aged).await,
        PartitionReplication {
            under_replicated: 1,
            below_write_quorum: 1,
        }
    );
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0
    );
}

/// A stop assessment trusts an unmarked report only once a whole pass of the
/// coordinator's view could mark it stale.
#[compio::test]
async fn given_a_new_metadata_view_when_assessing_a_stop_should_use_the_later_cutoff() {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace(IggyNamespace::new(1, 1, 0), 1, 0);
    // The probes carry reports, which the recording bus does not take.
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;
    let start = shard.bus.monotonic_now();
    let scan = async |at: Instant| {
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
            peer.live_at = Some(at);
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
        shard.partition_report_cutoff()
    };

    assert_eq!(
        scan(start + PROBE_INTERVAL).await,
        Some(shard.primary_rebalance.borrow().view_since)
    );
    assert_eq!(
        scan(start + report_stale_after(streams.partition_status_count()) + PROBE_INTERVAL).await,
        Some(start + PROBE_INTERVAL)
    );
    shard.primary_rebalance.borrow_mut().view = None;
    assert!(shard.partition_report_cutoff().is_none());
}

/// Answers the newest probe sent to `peer`, reporting `tiered_storage_ready`.
async fn answer_newest_probe(shard: &TestShard, peer: u8, tiered_storage_ready: u8) {
    let (_, mut reply) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(replica, probe)| {
            *replica == peer && probe.kind == PrimaryRebalanceKind::MetadataProbe
        })
        .expect("the peer was probed");
    reply.replica = peer;
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.commit = 0;
    reply.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    reply.ready = 1;
    reply.tiered_storage_ready = tiered_storage_ready;
    shard.on_primary_rebalance(reply, Vec::new()).await;
}

/// Moves the clock one probe interval on, probes, and has both peers answer.
async fn probe_round(shard: &TestShard, tiered_storage_ready: [u8; 2]) -> bool {
    let at = shard.bus.monotonic_now() + PROBE_INTERVAL;
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
    for (peer, ready) in [1, 2].into_iter().zip(tiered_storage_ready) {
        answer_newest_probe(shard, peer, ready).await;
    }
    shard.tick_primary_rebalance().await;
    shard.plane.metadata().tiered_storage_cluster_ready()
}

#[compio::test]
async fn given_peer_tiered_storage_reports_when_the_coordinator_ticks_should_admit_only_while_every_member_is_ready()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    frontier.set_store_identity_verified(true);
    frontier.set_tiered_storage_ready(true);

    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "no peer was heard in this view"
    );
    answer_newest_probe(&shard, 1, 1).await;
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "one peer is still unheard"
    );

    assert!(!probe_round(&shard, [1, 0]).await, "a peer reports 0");
    let heir = ReportClusterTransitionRequest::StoreDuty {
        node: 1,
        duty: WireStoreDuty::ObjectsSettled { successor: Some(2) },
    };
    assert!(!shard.store_heir_ready(&heir));
    assert!(probe_round(&shard, [1, 1]).await, "every member is ready");
    assert!(shard.store_heir_ready(&heir));

    frontier.set_tiered_storage_ready(false);
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "this node is not ready itself"
    );
    frontier.set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());

    let_one_peer_age_out(&shard).await;
}

#[compio::test]
async fn given_a_bound_learner_when_checking_store_readiness_should_require_its_verified_root() {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let metadata = shard.plane.metadata();
    let frontier = metadata.applied_frontier();
    frontier.set_store_identity_verified(true);
    frontier.set_tiered_storage_ready(true);
    assert!(
        !probe_round(&shard, [1, 1]).await,
        "learner has not answered"
    );
    answer_newest_probe(&shard, LEARNER_NODE, 1).await;
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());
    let at = shard.bus.monotonic_now() + PROBE_INTERVAL;
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
    answer_newest_probe(&shard, LEARNER_NODE, 0).await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the learner lost its root"
    );
}

/// From a ready cluster: one peer stops answering, and its report ages out.
async fn let_one_peer_age_out(shard: &TestShard) {
    let metadata = shard.plane.metadata();
    let reported = shard.bus.monotonic_now();
    for elapsed in [PROBE_INTERVAL, PROBE_INTERVAL * 2, PROBE_TIMEOUT] {
        shard.bus.now.set(Some(reported + elapsed));
        shard.tick_primary_rebalance().await;
        answer_newest_probe(shard, 1, 1).await;
        shard.tick_primary_rebalance().await;
        assert!(
            metadata.tiered_storage_cluster_ready(),
            "a report stays fresh for the probe timeout, at {elapsed:?}"
        );
    }
    shard
        .bus
        .now
        .set(Some(reported + PROBE_TIMEOUT + Duration::from_nanos(1)));
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the silent peer's report aged out"
    );
}

#[compio::test]
async fn given_a_ready_cluster_when_a_peer_reports_not_ready_should_refuse_before_the_next_tick() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(probe_round(&shard, [1, 1]).await);

    shard
        .bus
        .now
        .set(Some(shard.bus.monotonic_now() + PROBE_INTERVAL));
    shard.tick_primary_rebalance().await;
    assert!(metadata.tiered_storage_cluster_ready());
    answer_newest_probe(&shard, 2, 0).await;
    assert!(!metadata.tiered_storage_cluster_ready());
}

#[compio::test]
async fn given_a_ready_cluster_when_the_metadata_view_is_contested_should_refuse_until_peers_are_heard_again()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    shard.tick_primary_rebalance().await;
    assert!(probe_round(&shard, [1, 1]).await);

    let heartbeat_of_a_newer_view = MessageBag::Commit(
        encode_commit_batch(
            CLUSTER,
            1,
            &[CommitEntry::new(
                METADATA_GROUP,
                0,
                1,
                0,
                0,
                HeartbeatState::Busy,
                1,
                0,
            )],
        )
        .unwrap(),
    );
    shard.fence_rebalance_authority(&heartbeat_of_a_newer_view);
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "the fence drops the verdict with the authority"
    );
    shard.tick_primary_rebalance().await;
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "reports from before the fence do not carry over"
    );
    assert!(
        shard
            .primary_rebalance
            .borrow()
            .peers
            .iter()
            .all(|peer| peer.tiered_storage_ready_at.is_none())
    );
    assert!(probe_round(&shard, [1, 1]).await);
}

#[compio::test]
async fn given_a_backup_when_the_coordinator_ticks_should_hold_no_tiered_storage_verdict() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    metadata.applied_frontier().set_tiered_storage_ready(true);
    metadata.observe_tiered_storage_readiness(true);
    shard.tick_primary_rebalance().await;
    assert!(!metadata.tiered_storage_cluster_ready());
}

#[compio::test]
async fn given_a_single_node_when_the_coordinator_ticks_should_follow_its_own_tiered_storage_flag()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, 1, 0);
    let metadata = shard.plane.metadata();
    metadata
        .applied_frontier()
        .set_store_identity_verified(true);
    shard.tick_primary_rebalance().await;
    assert!(!metadata.tiered_storage_cluster_ready());
    for ready in [true, false, true] {
        metadata.applied_frontier().set_tiered_storage_ready(ready);
        shard.tick_primary_rebalance().await;
        assert_eq!(metadata.tiered_storage_cluster_ready(), ready);
    }
}

#[compio::test]
async fn given_a_metadata_probe_when_a_node_answers_should_report_its_tiered_storage_flag() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let metadata = shard.plane.metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    // A node that fails the store identity check reports 0 however its
    // partitions read.
    for (nonce, ready, verified) in [
        (NONCE, false, true),
        (NONCE + 1, true, true),
        (NONCE + 2, true, false),
        (NONCE + 3, false, true),
    ] {
        metadata.applied_frontier().set_tiered_storage_ready(ready);
        metadata
            .applied_frontier()
            .set_store_identity_verified(verified);
        let mut probe = probe_header(consensus, nonce);
        probe.replica = 0;
        shard.on_primary_rebalance(probe, Vec::new()).await;
        let (target, reply) = *shard
            .bus
            .sent
            .borrow()
            .last()
            .expect("the probe is answered");
        assert_eq!(target, 0);
        assert_eq!(reply.kind, PrimaryRebalanceKind::MetadataReply);
        assert_eq!(reply.nonce, nonce);
        assert_eq!(reply.tiered_storage_ready, u8::from(ready && verified));
    }
}

#[test]
fn given_no_shard_confirmation_when_replying_to_probes_should_expire_the_mask() {
    let outbox = PartitionStatusOutbox::default();
    let report = own_status(1, 0, 0b111);
    let at = Instant::now();
    outbox.record_at(&[report], at);
    assert_eq!(outbox.next_batch_at(1, at).0, [report]);
    let later = at + PROBE_TIMEOUT;
    assert_eq!(outbox.next_batch_at(1, later).0[0].in_sync_nodes, 0);
    outbox.record_at(&[report], later);
    assert_eq!(outbox.next_batch_at(1, later).0, [report]);
}

#[compio::test]
async fn given_a_stalled_partition_shard_when_the_metadata_primary_scans_should_expire_its_report()
{
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, 1, 0);
    let own = [PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: 0b111,
    }];
    // As the router takes in the one report its shards send.
    shard.partition_status_outbox.record(&own);
    shard.record_partition_statuses(&own);
    // The probes carry reports, which the recording bus does not take.
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;

    let start = shard.bus.monotonic_now();
    let aged = start + report_stale_after(1) + PROBE_INTERVAL;
    let mut at = start;
    while at < aged {
        at += PROBE_INTERVAL;
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
            peer.live_at = Some(at);
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
    }
    assert_eq!(
        streams.partition_status(namespace).unwrap().in_sync_nodes,
        0
    );
}

/// A tree larger than a chunk takes a tick per chunk and publishes its counts
/// when the pass ends. The next pass waits for the probe interval.
#[compio::test]
async fn given_more_partitions_than_a_chunk_when_scanning_should_publish_each_pass_when_it_ends() {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    // Created in view 1, so node 1 leads them, and no peer ever answers.
    streams.seed_namespace(IggyNamespace::new(1, 1, PARTITION_REPLICATION_CHUNK), 1, 1);
    shard.bus.disconnected.set(true);
    shard.primary_rebalance.borrow_mut().view = None;
    shard.tick_primary_rebalance().await;
    let start = shard.bus.monotonic_now();
    let tick = async |at: Instant| {
        for peer in &mut shard.primary_rebalance.borrow_mut().peers {
            peer.heard = true;
        }
        shard.bus.now.set(Some(at));
        shard.tick_primary_rebalance().await;
        shard.primary_rebalance.borrow().partition_replication()
    };
    let counted = |partitions| PartitionReplication {
        under_replicated: partitions,
        below_write_quorum: partitions,
    };
    let first_pass = PARTITION_REPLICATION_CHUNK + 1;

    assert_eq!(
        tick(start).await,
        PartitionReplication::default(),
        "the first chunk publishes nothing"
    );
    assert_eq!(
        tick(start).await,
        counted(first_pass),
        "the second chunk ends the pass"
    );
    streams.seed_namespace(IggyNamespace::new(1, 2, 0), 2, 1);
    assert_eq!(tick(start).await, counted(first_pass));
    assert!(
        !shard
            .primary_rebalance
            .borrow()
            .replication_pass
            .in_progress(),
        "no pass starts before the probe interval"
    );
    let next = start + PROBE_INTERVAL;
    assert_eq!(tick(next).await, counted(first_pass));
    assert_eq!(tick(next).await, counted(first_pass + 1));
}

const LEARNER_NODE: u8 = 3;

#[compio::test]
async fn given_a_replaced_learner_when_probing_should_forget_the_old_disks_answer() {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    shard.tick_primary_rebalance().await;
    answer_probe_of(&shard, LEARNER_NODE).await;
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("metadata group");
    let incarnation = StorageIncarnation::from(700);
    consensus
        .register_learners(
            LearnerSet::new(
                &consensus.members(),
                &[Learner {
                    node: LEARNER_NODE,
                    incarnation,
                }],
            )
            .expect("replacement learner"),
        )
        .expect("register replacement");
    shard.tick_primary_rebalance().await;
    let observations = shard.peer_observations();
    let observed = observations
        .iter()
        .find(|peer| peer.node == LEARNER_NODE)
        .expect("replacement");
    assert_eq!(observed.role, GroupRole::Learner { incarnation });
    assert_eq!(observed.answered_at, None);
}

/// Shard 0 of the metadata primary of a group of `members`, this node first.
fn coordinator_of(members: &[u8], learners: &[u8]) -> (TestShard, Receiver<ShardFrame>) {
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    let members = ReplicaSet::new(members).expect("members");
    let consensus = VsrConsensus::with_members(
        CLUSTER,
        members.nodes()[0],
        members,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    let learners: Vec<_> = learners
        .iter()
        .map(|node| Learner {
            node: *node,
            incarnation: StorageIncarnation::from(u128::from(*node) + 100),
        })
        .collect();
    consensus
        .register_learners(LearnerSet::new(&members, &learners).expect("learners"))
        .expect("registers");
    consensus.init();
    owner_of(bus, consensus, None, MuxStateMachine::default())
}

async fn answer_probe_of(shard: &TestShard, node: u8) {
    let (_, mut reply) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(target, probe)| {
            *target == node && probe.kind == PrimaryRebalanceKind::MetadataProbe
        })
        .expect("the node was probed");
    reply.replica = node;
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.commit = 0;
    reply.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
}

#[compio::test]
async fn given_a_metadata_group_ordered_unlike_its_node_ids_when_probing_should_address_peers_by_node_id()
 {
    let (shard, _inbox) = coordinator_of(&[2, 0, 1], &[]);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    assert!(consensus.is_primary(), "view 0 names member 0, node 2");
    let frontier = shard.plane.metadata().applied_frontier();

    shard.tick_primary_rebalance().await;

    let probed: Vec<(u8, u8)> = shard
        .bus
        .sent
        .borrow()
        .iter()
        .map(|(target, probe)| (*target, probe.replica))
        .collect();
    assert_eq!(
        probed,
        vec![(0, 2), (1, 2)],
        "targets and sender are node ids"
    );
    for node in [0, 1] {
        answer_probe_of(&shard, node).await;
    }
    assert!(frontier.partition_requests_allowed(shard.bus.monotonic_now()));
    let observations = shard.peer_observations();
    assert_eq!(
        observations
            .iter()
            .map(|observation| (observation.node, observation.role, observation.reachability))
            .collect::<Vec<_>>(),
        vec![
            (
                2,
                GroupRole::Voter { member: 0 },
                PeerReachability::Reachable
            ),
            (
                0,
                GroupRole::Voter { member: 1 },
                PeerReachability::Reachable
            ),
            (
                1,
                GroupRole::Voter { member: 2 },
                PeerReachability::Reachable
            ),
        ]
    );
}

#[compio::test]
async fn given_only_a_learner_answering_fresh_when_crediting_should_keep_no_admission_or_maintenance_evidence()
 {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let frontier = shard.plane.metadata().applied_frontier();
    let view = shard.plane.metadata().consensus.as_ref().unwrap().view();
    let start = shard.bus.monotonic_now();
    shard.tick_primary_rebalance().await;
    for node in [1, 2, LEARNER_NODE] {
        answer_probe_of(&shard, node).await;
    }
    assert!(frontier.partition_requests_allowed(start));

    // Past the probe timeout every voter answer is stale. Only the learner
    // answers its next probe.
    let later = start + PROBE_TIMEOUT + PROBE_INTERVAL;
    shard.bus.now.set(Some(later));
    shard.tick_primary_rebalance().await;
    answer_probe_of(&shard, LEARNER_NODE).await;

    let observations = shard.peer_observations();
    let learner = observations
        .iter()
        .find(|observation| observation.node == LEARNER_NODE)
        .expect("the learner is observed");
    assert_eq!(learner.reachability, PeerReachability::Reachable);
    assert_eq!(learner.answered_at, Some(later));
    assert!(
        observations.iter().all(|observation| observation
            .voter_evidence(view, later, PROBE_TIMEOUT)
            .is_none()),
        "no fresh voter evidence, so no maintenance approval"
    );
    assert_eq!(
        shard.primary_rebalance.borrow().quorum_evidence(
            &shard.plane.metadata().consensus.as_ref().unwrap().members(),
            0,
            2,
            later
        ),
        Some(start),
        "the learner's answer is no voter evidence"
    );
    assert!(
        !frontier.partition_requests_allowed(start + FRESHNESS_WINDOW),
        "the learner cannot keep partition admission open"
    );
}

#[compio::test]
async fn given_an_isolated_learner_when_voters_answer_should_open_admission_and_readiness_without_it()
 {
    let (shard, _inbox) = coordinator_of(&[0, 1, 2], &[LEARNER_NODE]);
    let frontier = shard.plane.metadata().applied_frontier();
    shard.tick_primary_rebalance().await;
    assert!(
        shard
            .bus
            .sent
            .borrow()
            .iter()
            .any(|(target, _)| *target == LEARNER_NODE),
        "the learner is probed for health"
    );
    for node in [1, 2] {
        answer_probe_of(&shard, node).await;
    }
    shard.tick_primary_rebalance().await;

    assert!(frontier.partition_requests_allowed(shard.bus.monotonic_now()));
    assert!(shard.primary_rebalance.borrow().readiness_known);
    let learner = shard
        .peer_observations()
        .into_iter()
        .find(|observation| observation.node == LEARNER_NODE)
        .expect("the learner is observed");
    assert_eq!(learner.reachability, PeerReachability::Unknown);
    assert!(matches!(learner.role, GroupRole::Learner { .. }));
}

#[test]
fn given_a_new_metadata_view_when_probed_should_require_fresh_owner_confirmation() {
    let outbox = PartitionStatusOutbox::default();
    let at = Instant::now();
    let reports = [own_status(1, 0, 0b11), own_status(2, 0, 0b11)];
    outbox.record_at(&reports, at);
    assert_eq!(outbox.next_batch_at(2, at).0, reports);
    outbox.observe_probe_view(2, 0, at);
    let expired = outbox.next_batch_at(1, at).0;
    assert_eq!(expired[0].namespace, reports[0].namespace);
    assert_eq!(expired[0].in_sync_nodes, 0);
    let later = at + Duration::from_millis(1);
    outbox.record_at(&reports, later);
    outbox.observe_probe_view(2, 0, later);
    assert_eq!(
        outbox.next_batch_at(1, later).0,
        [reports[0]],
        "reconfirmed before the cursor wraps"
    );
    assert_eq!(outbox.next_batch_at(1, later).0, [reports[1]]);
    outbox.observe_probe_view(3, 0, later);
    assert_eq!(outbox.next_batch_at(1, later).0[0].in_sync_nodes, 0);
}

#[compio::test]
async fn given_a_metadata_primary_when_retaining_should_forget_deleted_reports_without_refreshing_live_ones()
 {
    let (shard, _inbox) = owner();
    let streams = shard.plane.metadata().mux_stm.streams();
    let current = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(current, 1, 0);
    let status = PartitionStatusEntry {
        created_revision: streams.created_revision_for_namespace(current).unwrap(),
        ..own_status(current.inner(), 0, 0b11)
    };
    let removed = IggyNamespace::new(1, 1, 1);
    let retracted = IggyNamespace::new(1, 1, 2);
    let outbox = &shard.partition_status_outbox;
    let now = shard.bus.monotonic_now();
    outbox.record_at(
        &[
            status,
            own_status(removed.inner(), 0, 0b11),
            own_status(retracted.inner(), 0, 0),
        ],
        now,
    );
    shard.retain_partition_directories(now + PROBE_TIMEOUT, true);
    assert_eq!(outbox.namespaces(), [current.inner()]);
    assert_eq!(
        outbox.next_batch_at(1, now + PROBE_TIMEOUT).0[0].in_sync_nodes,
        0
    );
}
