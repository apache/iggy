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

/// A node is ready for primaries by its metadata consensus alone. What its
/// partitions repair is the business of each partition probe.
#[compio::test]
async fn given_a_metadata_probe_should_answer_ready_only_while_the_metadata_consensus_is_settled() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 1);
    consensus.observe_newer_view(consensus.view() + 1);
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().last().unwrap().1.ready, 0);
}

#[compio::test]
async fn given_three_or_five_replicas_when_a_quorum_answers_not_ready_should_credit_probe_send_times()
 {
    for replicas in [3, 5] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, replicas, 0);
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        let frontier = shard.plane.metadata().applied_frontier();
        let epoch = shard.bus.monotonic_now();
        shard.tick_primary_rebalance().await;
        assert_eq!(shard.bus.sent.borrow().len(), usize::from(replicas - 1));
        assert!(
            shard
                .bus
                .sent
                .borrow()
                .iter()
                .all(|(_, header)| header.quorum_age_ns
                    == PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE)
        );
        assert!(!frontier.partition_requests_allowed(epoch));
        shard.bus.now.set(Some(epoch + Duration::from_secs(3)));
        for peer in 1..=2 {
            let mut reply = shard.bus.sent.borrow()[usize::from(peer - 1)].1;
            reply.replica = peer;
            reply.kind = PrimaryRebalanceKind::MetadataReply;
            reply.ready = 0;
            // The second challenge was sent later; receipt time is identical.
            if peer == 2 {
                shard.primary_rebalance.borrow_mut().peers[usize::from(peer)].sent_at =
                    Some(epoch + Duration::from_secs(2));
            }
            shard.on_primary_rebalance(reply, Vec::new()).await;
            assert_eq!(
                frontier.partition_requests_allowed(shard.bus.monotonic_now()),
                replicas == 3 || peer == 2
            );
        }
        let deadline = epoch + Duration::from_secs(if replicas == 3 { 10 } else { 8 });
        assert!(
            frontier
                .partition_requests_allowed(deadline.checked_sub(Duration::from_nanos(1)).unwrap())
        );
        assert!(!frontier.partition_requests_allowed(deadline));
        assert_eq!(
            shard.primary_rebalance.borrow().quorum_evidence(
                &consensus.members(),
                consensus.replica(),
                consensus.quorum_replication(),
                shard.bus.monotonic_now()
            ),
            Some(epoch + Duration::from_secs(if replicas == 3 { 2 } else { 0 }))
        );
        consensus.begin_view_probe();
        shard.tick_primary_rebalance().await;
        assert!(
            frontier
                .partition_requests_allowed(deadline.checked_sub(Duration::from_nanos(1)).unwrap()),
            "authority loss must not shorten credit"
        );
        assert!(!frontier.partition_requests_allowed(deadline));
    }
}

#[compio::test]
async fn given_a_refused_probe_when_the_interval_elapses_should_probe_again_without_waiting_for_the_timeout()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    shard.bus.disconnected.set(false);
    shard.bus.now.set(Some(
        (epoch + PROBE_INTERVAL)
            .checked_sub(Duration::from_nanos(1))
            .unwrap(),
    ));
    shard.tick_primary_rebalance().await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a refused probe must still pace the peer"
    );
    shard.bus.now.set(Some(epoch + PROBE_INTERVAL));
    shard.tick_primary_rebalance().await;
    assert_eq!(shard.bus.sent.borrow().len(), usize::from(REPLICAS - 1));
}

#[compio::test]
async fn given_admission_opening_when_peers_answered_earlier_probes_should_reprobe_each_once_with_evidence()
 {
    let (primary, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let (backup, _backup_inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, 0);
    let epoch = primary.bus.monotonic_now();
    let advance = |millis| {
        primary
            .bus
            .now
            .set(Some(epoch + Duration::from_millis(millis)));
    };
    let sent = |index: usize| primary.bus.sent.borrow()[index];
    let answer = |index: usize| {
        let (replica, mut reply) = sent(index);
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply
    };

    primary.tick_primary_rebalance().await;
    advance(10);
    primary.on_primary_rebalance(answer(0), Vec::new()).await;
    assert!(
        primary
            .plane
            .metadata()
            .applied_frontier()
            .partition_requests_allowed(primary.bus.monotonic_now())
    );
    advance(20);
    primary.tick_primary_rebalance().await;
    assert_eq!(
        primary.bus.sent.borrow().len(),
        3,
        "only the peer that already answered is probed again"
    );
    let (replica, reprobe) = sent(2);
    assert_eq!(replica, 1);
    assert_ne!(
        reprobe.quorum_age_ns,
        PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE
    );

    let backup_frontier = backup.plane.metadata().applied_frontier();
    backup.on_primary_rebalance(sent(0).1, Vec::new()).await;
    assert!(!backup_frontier.partition_requests_allowed(backup.bus.monotonic_now()));
    backup.on_primary_rebalance(reprobe, Vec::new()).await;
    assert!(backup_frontier.partition_requests_allowed(backup.bus.monotonic_now()));

    advance(30);
    primary.on_primary_rebalance(answer(1), Vec::new()).await;
    advance(40);
    primary.tick_primary_rebalance().await;
    assert_eq!(primary.bus.sent.borrow().len(), 4);
    let (replica, reprobe) = sent(3);
    assert_eq!(replica, 2);
    assert_ne!(
        reprobe.quorum_age_ns,
        PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE
    );

    advance(50);
    primary.on_primary_rebalance(answer(2), Vec::new()).await;
    primary.on_primary_rebalance(answer(3), Vec::new()).await;
    advance(60);
    primary.tick_primary_rebalance().await;
    assert_eq!(
        primary.bus.sent.borrow().len(),
        4,
        "one opening re-probes each peer once"
    );
}

#[compio::test]
async fn given_backup_credit_when_probes_are_stale_replayed_or_lack_evidence_should_not_extend_it()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch));
    shard.bus.now.set(Some(epoch + Duration::from_secs(1)));
    for altered in ["replay", "reordered", "view", "cluster", "primary"] {
        let mut invalid = probe;
        match altered {
            "replay" => {}
            "reordered" => invalid.nonce -= 1,
            "view" => invalid.view += 1,
            "cluster" => invalid.cluster += 1,
            "primary" => invalid.replica = 2,
            _ => unreachable!(),
        }
        shard.on_primary_rebalance(invalid, Vec::new()).await;
        assert!(
            !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
            "{altered}"
        );
    }
    shard.primary_rebalance.borrow_mut().reset_authority();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    probe.nonce += 1;
    probe.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
        "an absent-evidence probe is consumed too"
    );
    probe.nonce += 1;
    probe.quorum_age_ns = u64::try_from(Duration::from_secs(8).as_nanos()).unwrap();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    probe.nonce += 1;
    probe.quorum_age_ns = u64::try_from(Duration::from_secs(1).as_nanos()).unwrap();
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch + Duration::from_secs(8)),
        "receipt must not hide the advertised evidence age"
    );
    probe.nonce += 1;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch + Duration::from_secs(8)));
    assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(9)));
}

/// Under a steady metadata load a probe names a commit that reaches the
/// backup a moment later. Its credit waits for that commit. The wait does not
/// make the evidence younger.
#[compio::test]
async fn given_a_probe_ahead_of_the_applied_frontier_when_the_backup_applies_its_commit_should_credit_it()
 {
    const APPLY_DELAY: Duration = Duration::from_secs(2);
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "no credit before the commit of the probe is applied"
    );

    shard.bus.now.set(Some(epoch + APPLY_DELAY));
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    let last_fresh = epoch + FRESHNESS_WINDOW.saturating_sub(Duration::from_secs(1));
    assert!(frontier.partition_requests_allowed(last_fresh));
    assert!(
        !frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit ends where that of a probe applied on arrival ends"
    );
}

/// A backup that applies a commit later than the next probe arrives never
/// reaches the commit of the newest probe. The earlier probe keeps its place.
#[compio::test]
async fn given_a_held_probe_when_a_later_probe_arrives_before_its_commit_is_applied_should_credit_it()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    shard.bus.now.set(Some(epoch + PROBE_INTERVAL));
    probe.nonce += 1;
    probe.commit = COMMITTED + 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    let last_fresh = epoch + FRESHNESS_WINDOW.saturating_sub(Duration::from_secs(1));
    assert!(frontier.partition_requests_allowed(last_fresh));
    assert!(
        !frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit is that of the earlier probe"
    );
}

/// An idle primary repeats the commit that a slow backup has not applied.
/// Each of those probes proves a later contact with the quorum, so the credit
/// must be that of the newest one, or it ends early for no reason.
#[compio::test]
async fn given_a_held_probe_when_a_later_probe_of_the_same_commit_arrives_should_credit_the_younger_evidence()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    // The evidence of a probe is as old as the receipt of the one before
    // it, so the second repeat is the first that is younger than the held one.
    for repeat in 1..=2 {
        shard.bus.now.set(Some(epoch + PROBE_INTERVAL * repeat));
        probe.nonce += 1;
        shard.on_primary_rebalance(probe, Vec::new()).await;
    }
    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    assert!(
        frontier.partition_requests_allowed(epoch + FRESHNESS_WINDOW),
        "the credit is that of the newest probe"
    );
    assert!(!frontier.partition_requests_allowed(epoch + PROBE_INTERVAL + FRESHNESS_WINDOW));
}

/// A probe held across a view change stands for the old view.
#[compio::test]
async fn given_a_held_probe_when_the_view_changes_before_its_commit_is_applied_should_drop_it() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    let start = Message::<StartViewHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.cluster = CLUSTER;
            header.command = Command::StartView;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.group = METADATA_GROUP;
            header.view = 3;
            header.replica = 0;
            header.op = COMMITTED;
            header.commit = COMMITTED;
        },
    );
    consensus.handle_start_view(PlaneKind::Metadata, start.header(), &[]);
    assert_eq!(consensus.view(), 3);

    frontier.advance(COMMITTED);
    shard.tick_primary_rebalance().await;

    assert!(!frontier.partition_requests_allowed(epoch));
}

#[compio::test]
async fn given_a_backup_entering_a_configuration_when_probed_should_require_its_cut_in_the_entry_view()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::all(3),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.advance_commit_max(1);
    consensus.advance_commit_min(1);
    consensus.enter_configuration_in_place(target, 3).unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    assert_eq!(shard.applied_probe_commit(consensus, 3, 0), None);
    assert_eq!(shard.applied_probe_commit(consensus, 3, 1), Some(false));
    frontier.advance(1);
    assert_eq!(shard.applied_probe_commit(consensus, 3, 1), Some(true));
    assert_eq!(shard.applied_probe_commit(consensus, 4, 1), None);
}

#[compio::test]
async fn given_an_adopted_view_when_its_head_is_not_applied_and_advertised_should_not_credit_a_probe()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let start = Message::<StartViewHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.cluster = CLUSTER;
            header.command = Command::StartView;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.group = METADATA_GROUP;
            header.view = 3;
            header.replica = 0;
            header.op = COMMITTED;
            header.commit = COMMITTED;
        },
    );
    let mut header = *start.header();
    consensus.handle_start_view(PlaneKind::Metadata, &header, &[]);
    assert_eq!(consensus.adopted_view_head(), Some((3, COMMITTED)));
    header.replica = 2;
    header.op += 10;
    consensus.handle_start_view(PlaneKind::Metadata, &header, &[]);
    assert_eq!(
        consensus.adopted_view_head(),
        Some((3, COMMITTED)),
        "rejected offers cannot raise the floor"
    );
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    probe.commit = COMMITTED - 1;
    frontier.advance(COMMITTED - 1);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch));
    probe.nonce += 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(!frontier.partition_requests_allowed(epoch));
    frontier.advance(COMMITTED);
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "an earlier discarded packet cannot become fresh by replay"
    );
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(frontier.partition_requests_allowed(epoch));
}

#[test]
fn given_empty_primary_restart_with_lower_nonce_when_metadata_advances_should_resume_without_accepting_old_probes()
 {
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut state = PrimaryRebalance::default();
    let epoch = Instant::now();
    let at = |seconds| epoch + Duration::from_secs(seconds);
    let mut probe = probe_header(consensus, 100);
    assert_eq!(state.accept_probe(&probe, at(0)), None);
    probe.nonce = 1;
    assert_eq!(state.accept_probe(&probe, at(1)), None);
    probe.commit = 1;
    assert_eq!(
        state.accept_probe(&probe, at(2)),
        Some(at(0)),
        "the lower nonce must not have been accepted"
    );
    let mut old = probe;
    old.commit = 0;
    old.nonce = 101;
    assert_eq!(state.accept_probe(&old, at(3)), None);
    state.reset_authority();
    assert_eq!(state.accept_probe(&probe, at(4)), None);
    probe.nonce += 1;
    assert_eq!(
        state.accept_probe(&probe, at(5)),
        Some(at(2)),
        "replay protection must survive the authority reset"
    );
}

#[compio::test]
async fn given_a_delayed_probe_when_crediting_a_backup_should_age_its_evidence_from_the_previous_probe()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let window = FRESHNESS_WINDOW;
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "nothing bounds when the first probe of a view left the primary"
    );
    let transit = Duration::from_secs(3);
    shard.bus.now.set(Some(epoch + transit));
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        frontier.partition_requests_allowed(
            (epoch + window)
                .checked_sub(Duration::from_nanos(1))
                .unwrap()
        )
    );
    assert!(
        !frontier.partition_requests_allowed(epoch + window),
        "the transit of the probe must not extend the credit"
    );
}

#[compio::test]
async fn given_an_overdue_probe_when_probing_again_should_withhold_evidence_until_the_peer_replies()
{
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    let advance = |millis| {
        shard
            .bus
            .now
            .set(Some(epoch + Duration::from_millis(millis)));
    };
    let sent = |index: usize| shard.bus.sent.borrow()[index];
    let answer = |index: usize| {
        let (replica, mut reply) = sent(index);
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply
    };
    let carries_evidence =
        |index: usize| sent(index).1.quorum_age_ns != PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;

    shard.tick_primary_rebalance().await;
    advance(10);
    shard.on_primary_rebalance(answer(0), Vec::new()).await;
    advance(3_100);
    shard.tick_primary_rebalance().await;
    assert_eq!(sent(2).0, 1);
    assert!(carries_evidence(2), "a peer that answered gets evidence");
    assert_eq!(sent(3).0, 2);
    assert!(
        !carries_evidence(3),
        "the overdue probe can still reach the peer after this one"
    );
    advance(3_200);
    shard.on_primary_rebalance(answer(3), Vec::new()).await;
    advance(4_200);
    shard.tick_primary_rebalance().await;
    assert_eq!(sent(4).0, 2);
    assert!(carries_evidence(4), "the reply restores the evidence");
}

/// The backup ages the evidence of a probe from its receipt of the probe
/// before, so the primary ages it to the answer to that probe. An age taken
/// at the send would count the time between the two probes twice.
#[compio::test]
async fn given_an_answered_probe_when_probing_again_later_should_age_the_evidence_to_the_answer() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    let advance = |millis| {
        shard
            .bus
            .now
            .set(Some(epoch + Duration::from_millis(millis)));
    };
    let sent = |index: usize| shard.bus.sent.borrow()[index];
    let answer = |index: usize| {
        let (replica, mut reply) = sent(index);
        reply.replica = replica;
        reply.kind = PrimaryRebalanceKind::MetadataReply;
        reply
    };
    let age = |millis| u64::try_from(Duration::from_millis(millis).as_nanos()).unwrap();

    shard.tick_primary_rebalance().await;
    advance(10);
    shard.on_primary_rebalance(answer(0), Vec::new()).await;
    advance(400);
    shard.tick_primary_rebalance().await;
    let (replica, reprobe) = sent(2);
    assert_eq!(replica, 1);
    assert_eq!(
        reprobe.quorum_age_ns,
        age(10),
        "the evidence of the probe sent at 0 ms is aged to its answer at 10 ms"
    );

    advance(450);
    shard.on_primary_rebalance(answer(2), Vec::new()).await;
    advance(1_400);
    shard.tick_primary_rebalance().await;
    let (replica, probe) = sent(3);
    assert_eq!(replica, 1);
    assert_eq!(
        probe.quorum_age_ns,
        age(50),
        "the evidence of the probe sent at 400 ms is aged to its answer at 450 ms"
    );
}

/// A probe carries the metadata configuration epoch of its primary. A backup
/// that entered a newer epoch must not refresh its admission from a primary
/// still in the old one, the direction a revoked user's write takes, or it
/// keeps writing past the freshness window.
#[compio::test]
async fn given_a_metadata_probe_from_an_older_configuration_epoch_should_not_credit_admission() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::all(3),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.advance_commit_max(1);
    consensus.advance_commit_min(1);
    consensus.enter_configuration_in_place(target, 3).unwrap();
    frontier.advance(1);

    // The old primary, still in epoch 0, probes this backup, now in epoch 1.
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    probe.commit = 1;
    probe.configuration_epoch = consensus.configuration_epoch() - 1;
    let mut previous = probe;
    previous.nonce -= 1;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(epoch),
        "a probe from an older configuration epoch gives no freshness credit"
    );

    // A probe in this backup's own epoch opens admission on the same evidence.
    probe.configuration_epoch = consensus.configuration_epoch();
    probe.nonce += 10;
    let mut matching_previous = probe;
    matching_previous.nonce -= 1;
    shard
        .on_primary_rebalance(matching_previous, Vec::new())
        .await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
    assert!(
        frontier.partition_requests_allowed(epoch),
        "the same evidence in this backup's epoch opens admission"
    );
}

/// A reply carries the configuration epoch of the probe it answers. A primary
/// that has entered a new epoch must not credit admission from a voter still
/// in the old one.
#[compio::test]
async fn given_a_metadata_reply_from_another_configuration_epoch_should_not_credit_admission() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    shard.tick_primary_rebalance().await;
    shard.bus.now.set(Some(epoch + Duration::from_secs(3)));
    let now = shard.bus.monotonic_now();
    let mut reply = shard.bus.sent.borrow()[0].1;
    reply.replica = 1;
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.ready = 0;
    reply.configuration_epoch = consensus.configuration_epoch() + 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        !frontier.partition_requests_allowed(now),
        "a reply from another configuration epoch gives no freshness credit"
    );

    reply.configuration_epoch = consensus.configuration_epoch();
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        frontier.partition_requests_allowed(now),
        "the same reply in this epoch opens admission"
    );
}

/// A backup holds a probe whose commit it has not applied. Once that probe's
/// evidence outruns the freshness window, a later probe of a higher commit
/// takes its place instead of being thrown away, so admission reopens the
/// moment the backup catches up.
#[compio::test]
async fn given_an_expired_held_probe_when_a_fresh_probe_arrives_should_credit_the_fresh_evidence() {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let frontier = shard.plane.metadata().applied_frontier();
    let epoch = shard.bus.monotonic_now();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    probe.commit = COMMITTED;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    // The held probe ages past the window while probes keep arriving for the
    // commit the backup still cannot apply.
    let stale = FRESHNESS_WINDOW + Duration::from_secs(1);
    shard.bus.now.set(Some(epoch + stale));
    probe.nonce += 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    // The primary commits past it and probes for the new commit with fresh
    // evidence, which replaces the expired held probe.
    probe.nonce += 1;
    probe.commit = COMMITTED + 1;
    shard.on_primary_rebalance(probe, Vec::new()).await;

    frontier.advance(COMMITTED + 1);
    shard.tick_primary_rebalance().await;

    let now = epoch + stale;
    assert!(
        frontier.partition_requests_allowed(
            (now + FRESHNESS_WINDOW)
                .checked_sub(Duration::from_nanos(1))
                .unwrap()
        ),
        "the fresh probe replaces the expired held one and credits admission"
    );
    assert!(
        !frontier.partition_requests_allowed(now + FRESHNESS_WINDOW),
        "the credit is that of the fresh probe, not the expired held one"
    );
}

/// A matching configuration epoch is not proof of a live quorum on its own. Two
/// isolated source voters that hold the committed cut stay in the old epoch and
/// probe each other with matching epochs, so a backup whose log holds the cut
/// must withhold admission credit, or a revoked principal keeps writing past
/// the freshness window.
#[compio::test]
async fn given_a_held_metadata_cut_when_probed_in_the_source_epoch_should_withhold_admission() {
    // A backup with no open cut credits admission from a fresh, matching-epoch
    // probe: the same evidence the sealed backup below receives.
    let (healthy, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    prime_and_credit_backup(&healthy).await;
    assert!(
        healthy
            .plane
            .metadata()
            .applied_frontier()
            .partition_requests_allowed(healthy.bus.monotonic_now()),
        "a fresh matching-epoch probe opens admission without a held cut"
    );

    // The same probe, to a backup whose log holds the committed cut out of its
    // epoch, credits nothing: the epoch comparison cannot tell its stale quorum
    // apart from a live one, so the seal of the source must close admission.
    let (sealed, _inbox) =
        owner_with_metadata_transition::<PingPongSuperblock>(1, 3, 0, source_cut_transition());
    let consensus = sealed.plane.metadata().consensus.as_ref().unwrap();
    assert!(
        sealed.plane.metadata().source_sealed_by_cut(consensus),
        "the held cut seals the source epoch"
    );
    prime_and_credit_backup(&sealed).await;
    assert!(
        !sealed
            .plane
            .metadata()
            .applied_frontier()
            .partition_requests_allowed(sealed.bus.monotonic_now()),
        "a backup holding the cut must not credit admission from its stale epoch"
    );
}

/// A probe of a configuration this node has not entered yet waits for the
/// entry. The primary drops the answer to a probe past `PROBE_TIMEOUT`, so a
/// probe kept longer than that is dropped on entry and answers nothing.
#[test]
fn given_a_kept_probe_of_a_newer_configuration_when_entered_past_the_probe_timeout_should_drop_it()
{
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let received = Instant::now();
    let mut probe = probe_header(consensus, 100);
    probe.configuration_epoch = consensus.configuration_epoch() + 1;
    let entered = probe.configuration_epoch;

    for (waited, kept) in [
        (PROBE_TIMEOUT, true),
        (PROBE_TIMEOUT + Duration::from_millis(1), false),
    ] {
        let mut state = PrimaryRebalance::default();
        state.hold_early_probe(probe, Vec::new(), received);
        let taken = state.take_entered_probe(entered, received + waited);
        assert_eq!(
            taken.map(|early| early.header.nonce),
            kept.then_some(probe.nonce),
            "a probe kept for {waited:?}"
        );
        assert!(state.early_probe.is_none(), "the entry takes the probe");
    }
}

/// The primary drops the answer to a probe older than one this node accepted
/// since, so a kept probe that a probe accepted after it outranks is dropped
/// on entry and answers nothing.
#[test]
fn given_a_kept_probe_of_a_newer_configuration_when_a_newer_probe_was_accepted_since_should_drop_it()
 {
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let now = Instant::now();
    let mut probe = probe_header(consensus, 100);
    probe.configuration_epoch = consensus.configuration_epoch() + 1;
    let entered = probe.configuration_epoch;

    for (accepted_nonce, kept) in [(99, true), (100, false), (101, false)] {
        let mut state = PrimaryRebalance::default();
        state.hold_early_probe(probe, Vec::new(), now);
        let mut accepted = probe;
        accepted.nonce = accepted_nonce;
        let _: Option<Instant> = state.accept_probe(&accepted, now);
        let taken = state.take_entered_probe(entered, now);
        assert_eq!(
            taken.map(|early| early.header.nonce),
            kept.then_some(probe.nonce),
            "a probe kept beside an accepted one of nonce {accepted_nonce}"
        );
        assert!(state.early_probe.is_none(), "the entry takes the probe");
    }
}

/// Prime a backup with a first probe and credit it from a second, both fresh
/// and in the backup's own epoch. The second carries the evidence.
async fn prime_and_credit_backup(shard: &TestShard) {
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, 100);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    let mut previous = probe;
    previous.nonce -= 1;
    shard.on_primary_rebalance(previous, Vec::new()).await;
    shard.on_primary_rebalance(probe, Vec::new()).await;
}

/// A committed cut of the metadata group out of epoch 0 toward epoch 1, as the
/// log of a source voter holds it before the voter enters the target.
fn source_cut_transition() -> MetadataTransitionRecord {
    MetadataTransitionRecord {
        operation_id: 20,
        request_id: 1,
        source: StoredConfiguration {
            epoch: 0,
            members: vec![0, 1, 2],
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: vec![0, 1],
            incarnations: [0x10, 0x11].map(StorageIncarnation::from).to_vec(),
        },
        primary_node: 0,
        staged_nodes: 0,
        phase: BootstrapPhase::Cut {
            cut_op: 5,
            cut_view: 0,
            target_view: 1,
        },
        created_at_us: 0,
        updated_op: 0,
    }
}
