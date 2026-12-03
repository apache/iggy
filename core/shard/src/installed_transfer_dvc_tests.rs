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

//! A lagging replica adopts a `StartView` and later installs a state
//! transfer below that view's head. The install keeps that head, so each
//! `DoViewChange` the replica sends afterwards stays readable and
//! describes every uncommitted op of the adopted view. With a third
//! replica down, or back with an untrusted log, the view change has no
//! other quorum of readable votes.

use super::*;
use crate::test_support::advance_and_tick;

use consensus::PlaneKind;
use consensus::encode_prepare_headers;
use consensus::{LocalPipeline, TimeoutManager, dvc_suffix_decode};

use iggy_binary_protocol::DoViewChangeHeader;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::StartViewChangeHeader;
use iggy_binary_protocol::StartViewHeader;

use iggy_common::{IggyByteSize, PartitionStats};
use journal::prepare_journal::PrepareJournal;
use message_bus::IggyMessageBus;
use server_common::iobuf::Owned;
use std::sync::Arc;

const CLUSTER: u128 = 1;
const REPLICA_COUNT: u8 = 3;
const GROUP: u64 = 42;
/// Adopts the view, then installs the transfer.
const LAGGING: u8 = 2;
/// Led by replica 0.
const ADOPTED_VIEW: u32 = 3;
/// Led by replica 1, which receives the lagging replica's vote.
const NEXT_VIEW: u32 = 4;
const HEAD: u64 = 300;
/// Two below the head, so the adopted view still carries uncommitted ops.
const COMMIT: u64 = HEAD - 2;

#[compio::test]
async fn given_a_transfer_installed_below_the_adopted_head_when_a_view_change_follows_should_send_a_readable_do_view_change()
 {
    // Inside the 128-entry window: only the header op can disagree with the suffix.
    let transfer = HEAD - 100;
    // Boxed: the setup future carries a whole partition.
    let (vote, message) = Box::pin(vote_after_install(transfer)).await;
    let VsrAction::SendDoViewChange { suffix, .. } = &vote else {
        unreachable!("matched in vote_after_install");
    };
    let header = message.header();
    // What `decode_peer_suffix` runs on the receiving replica.
    if let Err(error) = dvc_suffix_decode(
        &message.as_slice()[size_of::<DoViewChangeHeader>()..],
        header.op,
        header.nack_bitset,
        header.present_bitset,
    ) {
        panic!(
            "replica {LAGGING} adopted a view with head {HEAD} and then installed a state \
             transfer at op {transfer}. Its DoViewChange carries op {} in the header but starts \
             its suffix at op {}, so the receiver drops it as unreadable ({error}) and the \
             view change cannot complete without a vote from the third replica",
            header.op,
            suffix.headers().first().map_or(0, |entry| entry.op),
        );
    }
}

#[compio::test]
async fn given_a_transfer_installed_far_below_the_adopted_head_when_a_view_change_follows_should_describe_every_uncommitted_op()
 {
    // Past the 128-entry window.
    let transfer = HEAD - 200;
    let (vote, _) = Box::pin(vote_after_install(transfer)).await;
    let VsrAction::SendDoViewChange { commit, suffix, .. } = &vote else {
        unreachable!("matched in vote_after_install");
    };
    let floor = suffix.headers().last().map_or(0, |entry| entry.op);
    assert!(
        floor <= *commit,
        "replica {LAGGING}'s DoViewChange window starts at op {floor}, above its commit point \
         {commit}, so ops {}..={} go out described by nobody and the view change cannot decide \
         them. The install put the sequencer {} ops below the adopted head, past the \
         {DVC_HEADERS_MAX}-entry window that `build_dvc_suffix` treats as unreachable",
        commit + 1,
        floor.saturating_sub(1),
        HEAD - transfer,
    );
}

#[compio::test]
async fn given_a_transfer_installed_above_the_adopted_head_when_the_view_log_is_reconciled_should_prove_the_log_at_the_checkpoint()
 {
    let transfer = HEAD + 3;
    // Boxed: the setup future carries a whole partition.
    let mut partition = Box::pin(lagging_after_install(IggyMessageBus::new(0), transfer)).await;

    // `finish_partition_install`: the repair pass reconciles an open proof.
    let pending = partition.consensus().pending_view_log();
    reconcile_partition_view_divergence(0, &mut partition, pending.as_ref()).await;

    let consensus = partition.consensus();
    assert!(
        !consensus.view_log_unproven(),
        "the checkpoint at op {transfer} holds every op of the adopted view up to its head \
         {HEAD}, so nothing is left to prove"
    );
    assert!(
        !consensus.view_log_is_pending(),
        "the adopted log still ends at op {HEAD}, below the commit point {}",
        consensus.commit_min(),
    );
    assert_eq!(consensus.sequencer().current_sequence(), transfer);
}

/// The lagging replica's vote for `NEXT_VIEW`, and the frame the shard sends
/// for it. Before the vote, the replica adopts the `ADOPTED_VIEW` `StartView`,
/// installs a peer's state transfer at `transfer`, and then stops hearing the
/// primary of `ADOPTED_VIEW`, which is down.
#[allow(clippy::future_not_send)]
async fn vote_after_install(transfer: u64) -> (VsrAction, Message<DoViewChangeHeader>) {
    let bus = IggyMessageBus::new(0);
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    for peer in (0..REPLICA_COUNT).filter(|&peer| peer != LAGGING) {
        crate::test_support::connect_replica_on(&bus, peer, 1);
    }
    let partition = Box::pin(lagging_after_install(bus, transfer)).await;

    // The heartbeat timeout votes to leave the view, so the `StartViewChange`
    // of replica 1 completes a quorum of votes.
    let voted = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .flat_map(|_| advance_and_tick(partition.consensus(), PlaneKind::Partitions))
        .any(|action| {
            matches!(action, VsrAction::SendStartViewChange { view, .. } if view == NEXT_VIEW)
        });
    assert!(voted, "the lagging replica votes to leave the view");

    // `on_start_view_change`: snapshot the suffix, then vote.
    refresh_partition_dvc_suffix(&partition);
    let consensus = partition.consensus();
    let actions =
        consensus.handle_start_view_change(PlaneKind::Partitions, start_view_change().header());
    let vote = actions
        .iter()
        .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        .cloned()
        .expect("the lagging replica votes");
    dispatch_partition_wire_actions::<_, _, PrepareJournal, _>(consensus, &partition, actions)
        .await;
    let message = sent
        .borrow()
        .iter()
        .find_map(|frame| {
            Message::<DoViewChangeHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).ok()
        })
        .expect("the vote goes out on the wire");
    (vote, message)
}

/// The lagging replica on `bus`, after it adopts the `ADOPTED_VIEW` `StartView`
/// and then installs a peer's state transfer at `transfer`.
#[allow(clippy::future_not_send)]
async fn lagging_after_install(
    bus: IggyMessageBus,
    transfer: u64,
) -> IggyPartition<IggyMessageBus> {
    let consensus = VsrConsensus::new(
        CLUSTER,
        LAGGING,
        REPLICA_COUNT,
        GROUP,
        bus,
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition: IggyPartition<IggyMessageBus> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    );

    // `on_start_view`: adopt, then reconcile the journal against the view.
    let announce = start_view();
    let actions = partition
        .consensus()
        .try_handle_start_view(
            PlaneKind::Partitions,
            announce.header(),
            &announce.as_slice()[size_of::<StartViewHeader>()..],
            |op| partition.applied_header(op),
        )
        .expect("the StartView is well formed");
    assert!(!actions.is_empty(), "the lagging replica adopts the view");
    let pending = partition.consensus().pending_view_log();
    reconcile_partition_view_divergence(0, &mut partition, pending.as_ref()).await;

    // Repair finds the gap evicted at every peer, so a transfer follows. The
    // install cannot run here: its offsets artifact is a type private to
    // `partitions`. So these are its journal wipe and then the consensus step
    // of `publish_installed_consensus`, with a checkpoint prepare built here in
    // place of the origin's.
    let checkpoint = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            *header = prepare_header(transfer, 0);
        },
    );
    partition.log.journal().inner.clear_all();
    partition.log.journal().inner.restore_checkpoint_prepare(
        transfer,
        Owned::<MESSAGE_ALIGN>::copy_from_slice(checkpoint.as_slice()).into(),
        None,
    );
    partition.consensus().note_journal_mutation();
    partition
        .consensus()
        .install_checkpoint(transfer, Some(checkpoint.header().checksum));
    partition
}

/// The `ADOPTED_VIEW` `StartView`: its head and commit point, with the
/// hash-chained headers of `COMMIT..=HEAD`, high-to-low.
fn start_view() -> Message<StartViewHeader> {
    let mut headers = Vec::new();
    let mut parent = 0;
    for op in COMMIT..=HEAD {
        let header = prepare_header(op, parent);
        parent = header.checksum;
        headers.push(header);
    }
    headers.reverse();
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + size_of_val(headers.as_slice());
    let mut message = Message::<StartViewHeader>::new(total);
    encode_prepare_headers(&headers, &mut message.as_mut_slice()[header_size..total]);
    message.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = CLUSTER;
        header.view = ADOPTED_VIEW;
        header.op = HEAD;
        header.commit = COMMIT;
        header.replica = 0;
        header.group = GROUP;
        header.size = u32::try_from(total).unwrap();
    })
}

fn start_view_change() -> Message<StartViewChangeHeader> {
    Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>()).transmute_header(
        |_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = CLUSTER;
            header.view = NEXT_VIEW;
            header.replica = 1;
            header.group = GROUP;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
        },
    )
}

/// A body-less prepare header at `op` in `ADOPTED_VIEW`, chained to `parent`.
fn prepare_header(op: u64, parent: u128) -> PrepareHeader {
    let mut header = PrepareHeader {
        command: Command::Prepare,
        cluster: CLUSTER,
        group: GROUP,
        operation: Operation::StoreConsumerOffset,
        size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
        op,
        commit: op - 1,
        timestamp: op,
        parent,
        view: ADOPTED_VIEW,
        ..PrepareHeader::default()
    };
    header.checksum = header.identity_checksum();
    header
}
