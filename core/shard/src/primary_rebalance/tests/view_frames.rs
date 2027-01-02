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

use super::handoffs::insert_led_partition;
use super::*;
use iggy_binary_protocol::{PrepareHeader, StateTransferTargetHeader};
use partitions::state_transfer::PartitionTransferSession;

const LED_VIEW: u32 = 0;

fn led() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// A shard whose partition [`led`] drains for a transfer of its primary.
fn draining_primary() -> TestShard {
    let (shard, _inbox) = owner();
    insert_led_partition(&shard, led());
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&led()).unwrap();
    let request = PreparedPrimaryTransfer {
        created_revision: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
        expected_view: LED_VIEW,
        target: TARGET,
        expires_at: shard.bus.monotonic_now() + GRANT_TIMEOUT,
        origin: PrimaryTransferOrigin::Coordinator,
    };
    assert!(partition.defer_primary_transfer(request));
    assert!(partition.history_is_busy());
    shard
}

fn led_incarnation(shard: &TestShard) -> u64 {
    shard
        .plane
        .partitions()
        .get_by_ns(&led())
        .unwrap()
        .created_revision()
}

fn do_view_change(shard: &TestShard, view: u32, replica: u8, flags: u8) -> MessageBag {
    let partition_incarnation = led_incarnation(shard);
    MessageBag::DoViewChange(
        Message::<DoViewChangeHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut DoViewChangeHeader| {
                header.cluster = CLUSTER;
                header.group = led().inner();
                header.partition_incarnation = partition_incarnation;
                header.view = view;
                header.replica = replica;
                header.flags = flags;
                header.command = Command::DoViewChange;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

/// A `StartView` that carries numbers only, or with `corrupt_body` a suffix
/// entry that its checksum does not match.
fn start_view(shard: &TestShard, view: u32, replica: u8, corrupt_body: bool) -> MessageBag {
    let partition_incarnation = led_incarnation(shard);
    let size = if corrupt_body {
        HEADER_SIZE + size_of::<PrepareHeader>()
    } else {
        HEADER_SIZE
    };
    MessageBag::StartView(Message::<StartViewHeader>::new(size).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.cluster = CLUSTER;
            header.group = led().inner();
            header.partition_incarnation = partition_incarnation;
            header.view = view;
            header.replica = replica;
            header.checksum_body = u128::from(corrupt_body);
            header.command = Command::StartView;
            header.size = u32::try_from(size).unwrap();
        },
    ))
}

fn transfer_target(shard: &TestShard, nonce: u128) -> MessageBag {
    let partition_incarnation = led_incarnation(shard);
    MessageBag::StateTransferTarget(
        Message::<StateTransferTargetHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut StateTransferTargetHeader| {
                header.cluster = CLUSTER;
                header.group = led().inner();
                header.partition_incarnation = partition_incarnation;
                header.view = LED_VIEW;
                header.replica = SOURCE;
                header.nonce = nonce;
                header.available = 1;
                header.command = Command::StateTransferTarget;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

fn transfer_pending(shard: &TestShard) -> bool {
    shard
        .plane
        .partitions()
        .get_by_ns(&led())
        .unwrap()
        .primary_transfer_pending()
}

/// Only a frame that consensus acts on ends the drain of a granted transfer.
/// Nobody tells the coordinator or the handoff pass of a cancel, so a frame
/// that changes nothing would leave both waiting for a view change that never
/// comes.
#[compio::test]
async fn given_a_draining_primary_when_a_view_frame_consensus_ignores_arrives_should_keep_the_transfer()
 {
    type Frame = fn(&TestShard) -> MessageBag;
    let cases: [(&str, Frame); 8] = [
        ("lone vote for the next view", |shard| {
            vote_of_node_1(led().inner(), led_incarnation(shard), LED_VIEW + 1)
        }),
        ("late do_view_change of the current view", |shard| {
            do_view_change(
                shard,
                LED_VIEW,
                SOURCE,
                DoViewChangeHeader::FLAG_LOG_SCANNED,
            )
        }),
        ("empty vote of a barred replica", |shard| {
            do_view_change(
                shard,
                LED_VIEW + 1,
                SOURCE,
                DoViewChangeHeader::FLAG_UNTRUSTED_LOG,
            )
        }),
        (
            "start_view of a replica that is not the view's primary",
            |shard| start_view(shard, LED_VIEW + 1, TARGET, false),
        ),
        ("start_view whose body fails its checksum", |shard| {
            start_view(shard, LED_VIEW + 1, SOURCE, true)
        }),
        ("start_view of the view the primary leads", |shard| {
            start_view(shard, LED_VIEW, 0, false)
        }),
        ("transfer descriptor of no session", |shard| {
            transfer_target(shard, NONCE)
        }),
        ("transfer descriptor after the last chunk", |shard| {
            let partitions = shard.plane.partitions();
            partitions.get_mut_by_ns(&led()).unwrap().set_transfer(Some(
                PartitionTransferSession {
                    nonce: NONCE,
                    peer: SOURCE,
                    commit_op: 0,
                    artifacts: Vec::new(),
                    target_accepted: true,
                    hash_seals: false,
                    idle_ticks: 0,
                    local_writer_wait_ticks: 0,
                    spill: None,
                    scan: None,
                    seed: None,
                    pulled_len: 0,
                    slot: partitions.transfer_slot(),
                },
            ));
            transfer_target(shard, NONCE)
        }),
    ];
    let mut cancelled = Vec::new();
    for (case, frame) in cases {
        let shard = draining_primary();
        let message = frame(&shard);
        shard.dispatch_message(message, None).await;
        if !transfer_pending(&shard) {
            cancelled.push(case);
        }
    }
    assert!(cancelled.is_empty(), "cancelled by: {cancelled:?}");
}

/// A vote two views ahead shows that its sender left the view, so the primary
/// joins it, and the drain must give way.
#[compio::test]
async fn given_a_draining_primary_when_a_vote_consensus_joins_arrives_should_cancel_the_transfer() {
    let shard = draining_primary();
    let vote = vote_of_node_1(led().inner(), led_incarnation(&shard), LED_VIEW + 2);
    shard.dispatch_message(vote, None).await;
    assert!(!transfer_pending(&shard));
}

const GROUP: u64 = 5;
/// Two votes of five are no quorum, so a primary that joined one stays in
/// its view.
const VOTERS: u8 = 5;
/// A view that replica 0 leads.
const VIEW: u32 = 5;

fn partition_consensus(replica: u8) -> VsrConsensus<Rc<RecordingBus>> {
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    let mut consensus =
        VsrConsensus::new(CLUSTER, replica, VOTERS, GROUP, bus, LocalPipeline::new());
    consensus.init();
    consensus.set_view(VIEW);
    consensus.set_log_view(VIEW);
    consensus
}

/// What a frame that consensus ignores leaves as it was.
fn observed(
    consensus: &VsrConsensus<Rc<RecordingBus>>,
) -> (consensus::Status, u32, u32, bool, bool, bool, u64) {
    (
        consensus.status(),
        consensus.view(),
        consensus.log_view(),
        consensus.votes_to_leave_view(),
        consensus.declined_early_vote(),
        consensus.has_observed_newer_view(),
        consensus.commit_max(),
    )
}

/// A normal primary, a normal backup, a primary that joined a vote to leave
/// its view but still leads it, and the primary of a view that ceded its role
/// when it restarted.
fn replica_states() -> [(&'static str, VsrConsensus<Rc<RecordingBus>>); 4] {
    let voted = partition_consensus(0);
    let vote = Message::<StartViewChangeHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut StartViewChangeHeader| {
            header.cluster = CLUSTER;
            header.group = GROUP;
            header.view = VIEW + 2;
            header.replica = 1;
            header.command = Command::StartViewChange;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
        },
    );
    let _: Vec<_> = voted.handle_start_view_change(PlaneKind::Partitions, vote.header());
    assert!(voted.is_normal() && voted.votes_to_leave_view());
    let ceded = partition_consensus(0);
    ceded.init_as_backup();
    assert!(ceded.is_primary() && ceded.is_normal() && ceded.has_ceded_primaryship());
    [
        ("primary", partition_consensus(0)),
        ("backup", partition_consensus(1)),
        ("primary that voted", voted),
        ("primary that ceded", ceded),
    ]
}

fn do_view_change_header(view: u32, sender: u8, flags: u8) -> DoViewChangeHeader {
    *Message::<DoViewChangeHeader>::new(HEADER_SIZE)
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.cluster = CLUSTER;
            header.group = GROUP;
            header.view = view;
            header.replica = sender;
            header.flags = flags;
            header.command = Command::DoViewChange;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
        })
        .header()
}

/// The shard drops view frames that consensus ignores, by rules that mirror
/// those of consensus. Each frame a rule drops goes to consensus here, so a
/// consensus that starts to act on one fails this test.
#[test]
fn given_a_view_frame_the_shard_drops_when_consensus_handles_it_should_change_nothing() {
    let mut dropped = Vec::new();
    for view in VIEW - 1..=VIEW + 3 {
        for sender in 0..VOTERS {
            for (state, consensus) in replica_states() {
                let header = *Message::<StartViewChangeHeader>::new(HEADER_SIZE)
                    .transmute_header(|_, header: &mut StartViewChangeHeader| {
                        header.cluster = CLUSTER;
                        header.group = GROUP;
                        header.view = view;
                        header.replica = sender;
                        header.command = Command::StartViewChange;
                        header.size = u32::try_from(HEADER_SIZE).unwrap();
                    })
                    .header();
                if !crate::view_changes::primary_refuses_vote(&consensus, sender, view) {
                    continue;
                }
                let before = observed(&consensus);
                let actions = consensus.handle_start_view_change(PlaneKind::Partitions, &header);
                let case = format!("{state}: start_view_change({view}) of {sender}");
                assert!(actions.is_empty(), "{case}");
                assert_eq!(observed(&consensus), before, "{case}");
                dropped.push(case);
            }
            for flags in [
                DoViewChangeHeader::FLAG_UNTRUSTED_LOG,
                DoViewChangeHeader::FLAG_LOG_SCANNED,
            ] {
                for (state, consensus) in replica_states() {
                    let header = do_view_change_header(view, sender, flags);
                    if !crate::view_changes::ignores_do_view_change(&consensus, &header, &[]) {
                        continue;
                    }
                    let before = observed(&consensus);
                    let actions =
                        consensus.handle_do_view_change(PlaneKind::Partitions, &header, &[]);
                    let case = format!("{state}: do_view_change({view}, {flags}) of {sender}");
                    assert!(actions.is_empty(), "{case}");
                    assert_eq!(observed(&consensus), before, "{case}");
                    dropped.push(case);
                }
            }
            for (state, consensus) in replica_states() {
                let header = *Message::<StartViewHeader>::new(HEADER_SIZE)
                    .transmute_header(|_, header: &mut StartViewHeader| {
                        header.cluster = CLUSTER;
                        header.group = GROUP;
                        header.view = view;
                        header.replica = sender;
                        header.command = Command::StartView;
                        header.size = u32::try_from(HEADER_SIZE).unwrap();
                    })
                    .header();
                if !crate::view_changes::ignores_start_view(&consensus, &header) {
                    continue;
                }
                let before = observed(&consensus);
                let actions =
                    consensus.try_handle_start_view(PlaneKind::Partitions, &header, &[], |_| None);
                let case = format!("{state}: start_view({view}) of {sender}");
                assert!(actions.is_ok_and(|actions| actions.is_empty()), "{case}");
                assert_eq!(observed(&consensus), before, "{case}");
                dropped.push(case);
            }
        }
    }
    for expected in [
        format!("primary: start_view_change({}) of 1", VIEW + 1),
        format!(
            "primary: do_view_change({}, {}) of 1",
            VIEW + 1,
            DoViewChangeHeader::FLAG_UNTRUSTED_LOG
        ),
        format!(
            "backup: do_view_change({VIEW}, {}) of 0",
            DoViewChangeHeader::FLAG_LOG_SCANNED
        ),
        format!("primary: start_view({VIEW}) of 0"),
        format!("backup: start_view({}) of 2", VIEW + 1),
    ] {
        assert!(dropped.contains(&expected), "not dropped: {expected}");
    }
}

/// Only a primary that keeps its view refuses the vote of a backup for sure,
/// so consensus judges the votes that reach the others.
#[test]
fn given_a_primary_that_voted_or_ceded_when_a_backup_votes_should_leave_the_vote_to_consensus() {
    let vote = do_view_change_header(VIEW + 1, 2, DoViewChangeHeader::FLAG_UNTRUSTED_LOG);
    for (state, consensus) in replica_states() {
        let refuses = state == "primary";
        assert_eq!(
            (
                crate::view_changes::primary_refuses_vote(&consensus, 2, VIEW + 1),
                crate::view_changes::ignores_do_view_change(&consensus, &vote, &[]),
            ),
            (refuses, refuses),
            "{state}"
        );
    }
}

/// A metadata view that node 0 leads.
const METADATA_VIEW_OF_0: u32 = 0;

/// The vote of node `replica` to leave [`METADATA_VIEW_OF_0`] for the view
/// after the next, which a replica joins even while it hears its primary.
fn metadata_vote(replica: u8) -> MessageBag {
    MessageBag::StartViewChange(
        Message::<StartViewChangeHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut StartViewChangeHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.view = METADATA_VIEW_OF_0 + 2;
                header.replica = replica;
                header.command = Command::StartViewChange;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

/// A primary that joined a vote to leave its view still leads it, until a
/// quorum joins. The next tick must not arm again the authority that the
/// vote fenced.
#[compio::test]
async fn given_a_metadata_primary_that_voted_to_leave_its_view_when_the_coordinator_ticks_should_hold_no_authority()
 {
    let (primary, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, METADATA_VIEW_OF_0);
    primary.tick_primary_rebalance().await;
    assert_eq!(
        primary.primary_rebalance.borrow().view,
        Some(METADATA_VIEW_OF_0)
    );

    // Consensus answers the vote with frames that this bus does not record.
    primary.bus.disconnected.set(true);
    primary.deliver_message(metadata_vote(1), None).await;
    primary.bus.disconnected.set(false);
    let consensus = primary.plane.metadata().consensus.as_ref().unwrap();
    assert!(consensus.is_normal() && consensus.votes_to_leave_view());
    primary.tick_primary_rebalance().await;

    assert_eq!(primary.primary_rebalance.borrow().view, None);
}

/// A follower that stops hearing the metadata primary votes to leave its view
/// and stays in normal status until a quorum joins. `GET /ready` checks no
/// quorum, so the node stays ready.
#[compio::test]
async fn given_a_follower_that_voted_to_leave_its_metadata_view_when_probed_should_stay_ready() {
    let (follower, _inbox) = owner_at::<PingPongSuperblock>(None, 1, VOTERS, METADATA_VIEW_OF_0);
    assert!(follower.metadata_ready());

    follower.bus.disconnected.set(true);
    follower.deliver_message(metadata_vote(2), None).await;
    follower.bus.disconnected.set(false);
    let consensus = follower.plane.metadata().consensus.as_ref().unwrap();
    assert!(consensus.is_normal() && consensus.votes_to_leave_view());

    assert!(follower.metadata_ready());
}
