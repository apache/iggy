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

use super::test_bus::NoopBus;
use super::*;
use crate::client_table::{ClientTable, ClientTableMode};
use iggy_binary_protocol::{Command, Operation};
use iggy_common::ConsumerKind;
use server_common::poll::AutoCommitReservationToken;
use server_common::sharding::METADATA_GROUP;
use std::cell::Cell;
use std::rc::Rc;

fn make_request(client: u128, request_num: u64) -> Message<RoutedRequestHeader> {
    request_for(client, request_num, Operation::SendMessages)
}

fn request_for(
    client: u128,
    request_num: u64,
    operation: Operation,
) -> Message<RoutedRequestHeader> {
    let header_size = std::mem::size_of::<RoutedRequestHeader>();
    let mut msg = Message::<RoutedRequestHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are valid");
    *header = RoutedRequestHeader {
        command: Command::Request,
        client,
        session: 1,
        request: request_num,
        operation,
        ..RoutedRequestHeader::default()
    };
    msg
}

#[test]
fn given_queued_commands_when_the_queue_changes_should_count_only_pending_commands() {
    let mut pipeline = LocalPipeline::with_capacities(1, 3);
    let command =
        |client| RequestEntry::new(request_for(client, 1, Operation::StateMachineCommand));
    pipeline
        .push_request(RequestEntry::new(make_request(1, 1)))
        .unwrap();
    assert!(!pipeline.has_queued_commands());
    pipeline.push_request(command(2)).unwrap();
    pipeline.push_request(command(3)).unwrap();
    assert!(pipeline.push_request(command(4)).is_err());
    assert_eq!(pipeline.queued_command_count(), 2);
    assert!(pipeline.has_queued_commands());
    pipeline.retain_requests(|request| request.message.header().client != 2);
    assert_eq!(pipeline.queued_command_count(), 1);
    assert!(pipeline.has_queued_commands());
    assert!(pipeline.pop_request().is_some());
    assert!(pipeline.has_queued_commands());
    assert!(pipeline.pop_request().is_some());
    assert!(!pipeline.has_queued_commands());
    pipeline.push_request(command(5)).unwrap();
    pipeline.clear_request_queue();
    assert!(!pipeline.has_queued_commands());
    pipeline
        .push_request(RequestEntry::new(make_request(6, 1)))
        .unwrap();
    *pipeline
        .last_request_mut(|_| true)
        .expect("one parked request") = command(7);
    assert_eq!(pipeline.queued_commands.get(), Some(1));
    assert!(pipeline.has_queued_commands());
    *pipeline.last_request_mut(|_| true).expect("one command") =
        RequestEntry::new(make_request(8, 1));
    assert_eq!(pipeline.queued_commands.get(), Some(0));
    pipeline.clear();
    assert!(!pipeline.has_queued_commands());
}

#[test]
fn given_pending_clients_when_checking_capacity_should_reserve_distinct_unprotected_clients() {
    const CAPACITY: usize = 3;
    let mut table = ClientTable::with_mode(CAPACITY, ClientTableMode::PartitionSlice);
    table.commit_capacity(CAPACITY).unwrap();
    table.commit_request(1, 1, 1, 1).unwrap();
    let consensus = VsrConsensus::new(1, 0, 1, METADATA_GROUP, NoopBus, LocalPipeline::new());
    assert!(consensus.has_retry_capacity(&table, 2));
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.push(PipelineEntry::new(PrepareHeader {
            client: 2,
            op: 1,
            ..PrepareHeader::default()
        }));
        for client in [0, message_bus::AUTO_COMMIT_CLIENT_ID, 1, 2] {
            pipeline
                .push_request(RequestEntry::new(make_request(client, 1)))
                .unwrap();
        }
    });
    assert!(
        consensus.has_retry_capacity(&table, 3),
        "only client 2 reserves a new slot"
    );
    consensus.with_pipeline_mut(|pipeline| {
        pipeline
            .push_request(RequestEntry::new(make_request(3, 1)))
            .unwrap();
    });
    assert!(
        !consensus.has_retry_capacity(&table, 4),
        "both queues must reserve capacity"
    );
    assert!(
        consensus.has_retry_capacity(&table, 1),
        "committed protection is reusable"
    );
    assert!(
        consensus.has_retry_capacity(&table, 2),
        "a pending client already owns its reservation"
    );
    consensus.with_pipeline_mut(LocalPipeline::clear_request_queue);
    assert!(
        consensus.has_retry_capacity(&table, 3),
        "queue reset must release its reservations"
    );
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the prepare reservation must survive queue reset"
    );
}

#[test]
fn given_retry_slots_when_later_clients_take_them_should_refuse_the_first_past_the_capacity() {
    const CAPACITY: usize = 3;
    let mut table = ClientTable::with_mode(CAPACITY, ClientTableMode::PartitionSlice);
    table.commit_capacity(CAPACITY).unwrap();
    table.commit_request(1, 1, 1, 1).unwrap();
    let consensus = VsrConsensus::new(1, 0, 1, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.with_pipeline_mut(|pipeline| {
        pipeline
            .push_request(RequestEntry::new(make_request(2, 1)))
            .unwrap();
    });

    let mut slots = consensus.retry_slots(&table);

    assert!(slots.admit(&table, 2), "a queued client holds its slot");
    assert!(slots.admit(&table, 3), "the last slot");
    assert!(!slots.admit(&table, 4), "client 3 took the last slot");
    assert!(slots.admit(&table, 3), "client 3 keeps its slot");
    assert!(slots.admit(&table, 1), "committed protection is reusable");
    assert!(slots.admit(&table, message_bus::AUTO_COMMIT_CLIENT_ID));
    assert!(
        consensus.has_retry_capacity(&table, 4),
        "the queues reserve nothing for client 3"
    );
}

#[test]
fn queued_contexts_keep_each_reservation_until_their_own_removal() {
    let consumer_id = 7;
    let client_id = 1;
    let reclaim_epoch = Rc::new(Cell::new(0));
    let active_keys = Rc::new(Cell::new(0));
    let token = Rc::new(AutoCommitReservationToken::new(
        ConsumerKind::Consumer,
        consumer_id,
        reclaim_epoch,
        Rc::clone(&active_keys),
    ));
    let mut pipeline = LocalPipeline::new();

    // Each queued request holds its own guard for the same consumer key.
    // The queue stores these messages without interpreting their payloads.
    for request_number in 1..=2 {
        let context = AutoCommitRequestContext {
            reservation: token.acquire(),
        };
        pipeline
            .push_request(RequestEntry::with_auto_commit(
                make_request(client_id, request_number),
                context,
            ))
            .expect("both requests fit in the queue");
    }

    // Removing the first entry transfers its context to the caller, as
    // promotion would. Releasing it must preserve the second reservation.
    let mut first_request = pipeline.pop_request().expect("first queued request");
    let first_context = first_request
        .take_auto_commit()
        .expect("context follows first request");
    assert_eq!(first_request.message.header().request, 1);
    drop(first_context);
    assert_eq!(token.active_count(), 1);
    assert_eq!(
        active_keys.get(),
        1,
        "the queued request still holds the key"
    );

    // Clearing the queue drops the remaining context and frees the key.
    pipeline.clear_request_queue();
    assert_eq!(token.active_count(), 0);
    assert_eq!(active_keys.get(), 0);
}

#[test]
fn push_request_buffers_when_prepare_queue_full() {
    let mut pipeline = LocalPipeline::new();
    // Buffer one with empty prepare queue.
    let entry = RequestEntry::new(make_request(1, 1));
    pipeline.push_request(entry).expect("request queue empty");
    assert_eq!(pipeline.request_queue_len(), 1);
    assert!(!pipeline.request_queue_full());
    // Symmetric drain.
    let popped = pipeline.pop_request().expect("just-pushed entry");
    assert_eq!(popped.message.header().client, 1);
    assert_eq!(popped.message.header().request, 1);
    assert_eq!(pipeline.request_queue_len(), 0);
}

#[test]
fn push_request_returns_err_when_queue_full() {
    let mut pipeline = LocalPipeline::new();
    for i in 0..PIPELINE_REQUEST_QUEUE_MAX {
        let entry = RequestEntry::new(make_request(i as u128 + 1, 1));
        pipeline
            .push_request(entry)
            .expect("under capacity must succeed");
    }
    assert!(pipeline.request_queue_full());

    // Over capacity: entry returned as Err.
    let overflow = RequestEntry::new(make_request(0xFFFF, 1));
    let err = pipeline
        .push_request(overflow)
        .expect_err("over capacity must reject");
    assert_eq!(err.message.header().client, 0xFFFF);
}

#[test]
fn has_message_from_client_scans_both_queues() {
    let mut pipeline = LocalPipeline::new();

    // Push only into request queue.
    pipeline
        .push_request(RequestEntry::new(make_request(0xCAFE, 1)))
        .expect("request queue empty");

    // Both queues scanned.
    assert!(pipeline.has_message_from_client(0xCAFE));
    assert!(!pipeline.has_message_from_client(0xBEEF));
}

// pipeline.clear() must clear both queues, old-view buffered requests
// must not leak into new view.
#[test]
fn clear_drops_both_queues() {
    let mut pipeline = LocalPipeline::new();
    pipeline
        .push_request(RequestEntry::new(make_request(1, 1)))
        .unwrap();
    pipeline
        .push_request(RequestEntry::new(make_request(2, 1)))
        .unwrap();
    assert_eq!(pipeline.request_queue_len(), 2);

    pipeline.clear();
    assert!(pipeline.request_queue_is_empty());
    assert!(pipeline.is_empty());
}

// View-change *reset* drops request_queue, preserves prepare_queue
// for DVC log reconciliation. Wired in `reset_view_change_state` via
// `cancel_all_subscribers` + `clear_request_queue`.
#[test]
fn clear_request_queue_drops_only_request_queue() {
    let mut pipeline = LocalPipeline::new();

    // Two requests buffered, one prepare in flight.
    pipeline
        .push_request(RequestEntry::new(make_request(1, 1)))
        .unwrap();
    pipeline
        .push_request(RequestEntry::new(make_request(2, 1)))
        .unwrap();
    let prepare_header = PrepareHeader {
        op: 7,
        ..PrepareHeader::default()
    };
    pipeline.push(PipelineEntry::new(prepare_header));
    assert_eq!(pipeline.request_queue_len(), 2);
    assert_eq!(pipeline.prepare_count(), 1);

    pipeline.clear_request_queue();

    assert!(
        pipeline.request_queue_is_empty(),
        "request queue must be drained at view-change reset"
    );
    assert_eq!(
        pipeline.prepare_count(),
        1,
        "prepare queue must survive view-change reset for DVC log reconciliation"
    );
    let head = pipeline
        .prepare_head()
        .expect("prepare must still be there");
    assert_eq!(head.header.op, 7);
}

#[test]
fn given_pipeline_with_entries_when_shrinking_should_keep_them_and_free_the_rest() {
    let mut pipeline = LocalPipeline::new();
    pipeline.push(PipelineEntry::new(PrepareHeader {
        op: 1,
        ..PrepareHeader::default()
    }));
    pipeline
        .push_request(RequestEntry::new(make_request(1, 1)))
        .unwrap();

    pipeline.shrink_to_fit();
    assert_eq!(
        pipeline.prepare_head().map(|entry| entry.header.op),
        Some(1)
    );
    assert_eq!(pipeline.request_queue_len(), 1);

    assert!(pipeline.pop_message().is_some());
    assert!(pipeline.pop_request().is_some());
    pipeline.shrink_to_fit();
    assert_eq!(pipeline.prepare_queue.capacity(), 0);
    assert_eq!(pipeline.request_queue.capacity(), 0);
}

// is_full() tracks ONLY prepare_queue, splits "backpressure" signal
// from "drop the request" signal.
#[test]
fn is_full_tracks_only_prepare_queue() {
    let mut pipeline = LocalPipeline::new();
    // Full request queue must not flip is_full.
    for i in 0..PIPELINE_REQUEST_QUEUE_MAX {
        pipeline
            .push_request(RequestEntry::new(make_request(i as u128 + 1, 1)))
            .unwrap();
    }
    assert!(pipeline.request_queue_full());
    assert!(
        !pipeline.is_full(),
        "request queue full does not imply is_full"
    );
}

#[test]
fn given_a_prepare_queue_at_its_depth_when_routing_a_request_should_report_it_full() {
    const DEPTH: u64 = 2;
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::with_capacities(usize::try_from(DEPTH).unwrap(), 1),
    );
    for op in 1..=DEPTH {
        assert!(!consensus.pipeline_is_full(), "before op {op}");
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.push(PipelineEntry::new(PrepareHeader {
                op,
                ..PrepareHeader::default()
            }));
        });
    }
    assert!(consensus.pipeline_is_full());
}

/// A primary that has not committed its client capacity yet sizes retries
/// by the capacity the oldest prepare carries, and by the table's own when
/// that prepare carries none.
#[test]
fn given_an_uncommitted_capacity_when_sizing_retries_should_take_the_one_the_oldest_prepare_carries()
 {
    const TABLE_CAPACITY: usize = 8;
    const CARRIED: u32 = 3;
    let table = ClientTable::with_mode(TABLE_CAPACITY, ClientTableMode::PartitionSlice);
    for (carried, expected) in [(CARRIED, CARRIED as usize), (0, TABLE_CAPACITY)] {
        let consensus = VsrConsensus::new(1, 0, 1, METADATA_GROUP, NoopBus, LocalPipeline::new());
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.push(PipelineEntry::new(PrepareHeader {
                op: 1,
                retry_capacity: carried,
                ..PrepareHeader::default()
            }));
        });
        assert_eq!(
            consensus.retry_capacity(&table),
            expected,
            "carried {carried}"
        );
    }
}

/// One slot is left, and a prepare in flight already holds it for its
/// client, so a new client finds none while the request queue is empty.
#[test]
fn given_the_last_slot_held_by_a_prepare_when_a_new_client_retries_should_find_no_capacity() {
    const CAPACITY: usize = 2;
    let mut table = ClientTable::with_mode(CAPACITY, ClientTableMode::PartitionSlice);
    table.commit_capacity(CAPACITY).unwrap();
    table.commit_request(1, 1, 1, 1).unwrap();
    let consensus = VsrConsensus::new(1, 0, 1, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.push(PipelineEntry::new(PrepareHeader {
            client: 2,
            op: 1,
            ..PrepareHeader::default()
        }));
    });

    assert!(!consensus.has_retry_capacity(&table, 3));
    assert!(
        consensus.has_retry_capacity(&table, 2),
        "the prepare's own client already holds the slot"
    );
}

#[test]
fn given_a_configured_request_depth_when_filling_the_queue_should_report_that_depth() {
    const REQUEST_DEPTH: usize = 3;
    let mut pipeline = LocalPipeline::with_capacities(1, REQUEST_DEPTH);
    assert_eq!(pipeline.request_queue_capacity(), REQUEST_DEPTH);
    assert!(pipeline.request_queue_is_empty());
    for client in 1..=REQUEST_DEPTH as u128 {
        pipeline
            .push_request(RequestEntry::new(make_request(client, 1)))
            .expect("below the configured depth");
        assert!(!pipeline.request_queue_is_empty());
    }
    assert!(
        pipeline
            .push_request(RequestEntry::new(make_request(0xFF, 1)))
            .is_err()
    );
}

/// A request admitted before `order`, or one rebuilt from the journal
/// without a local order, runs ahead of it, in either queue.
#[test]
fn given_one_entry_in_either_queue_when_asking_for_an_earlier_request_should_compare_admission_order()
 {
    const ASKED: u64 = 5;
    let order = |value: u64| LocalRequestOrder(NonZeroU64::new(value).expect("non-zero"));
    assert!(
        !LocalPipeline::new().has_request_before(order(ASKED)),
        "an empty pipeline holds nothing earlier"
    );
    for in_prepare_queue in [true, false] {
        for (admitted, earlier) in [
            (None, true),
            (Some(ASKED - 1), true),
            (Some(ASKED), false),
            (Some(ASKED + 1), false),
        ] {
            let mut pipeline = LocalPipeline::new();
            let local_order = admitted.map(order);
            if in_prepare_queue {
                let mut entry = PipelineEntry::new(PrepareHeader {
                    op: 1,
                    ..PrepareHeader::default()
                });
                entry.local_order = local_order;
                pipeline.push(entry);
            } else {
                let mut entry = RequestEntry::new(make_request(1, 1));
                entry.local_order = local_order;
                pipeline.push_request(entry).expect("empty request queue");
            }
            assert_eq!(
                pipeline.has_request_before(order(ASKED)),
                earlier,
                "prepare queue {in_prepare_queue}, admitted {admitted:?}"
            );
        }
    }
}

fn queued_clients(pipeline: &LocalPipeline) -> Vec<u128> {
    pipeline
        .pending_requests()
        .map(|entry| entry.message.header().client)
        .collect()
}

#[test]
fn given_queued_requests_when_removing_some_should_keep_the_rest_in_arrival_order() {
    let mut pipeline = LocalPipeline::new();
    for client in 1..=4 {
        pipeline
            .push_request(RequestEntry::new(make_request(client, 1)))
            .expect("room in the request queue");
    }
    assert_eq!(queued_clients(&pipeline), [1, 2, 3, 4]);

    pipeline.retain_requests(|entry| entry.message.header().client % 2 == 0);

    assert_eq!(queued_clients(&pipeline), [2, 4]);
}

/// A retry updates the newest request its client queued, in place.
#[test]
fn given_two_queued_requests_of_one_client_when_updating_should_reach_the_newest() {
    const STAMP: u64 = 77;
    let mut pipeline = LocalPipeline::new();
    for (client, request) in [(1, 1), (2, 1), (1, 2), (3, 1)] {
        pipeline
            .push_request(RequestEntry::new(make_request(client, request)))
            .expect("room in the request queue");
    }
    let mut newest = pipeline
        .last_request_mut(|entry| entry.message.header().client == 1)
        .expect("client 1 queued requests");
    assert_eq!(newest.message.header().request, 2);
    newest.received_at = STAMP;
    drop(newest);
    assert_eq!(pipeline.queued_commands.get(), Some(0));

    let stamps: Vec<u64> = pipeline
        .pending_requests()
        .map(|entry| entry.received_at)
        .collect();
    assert_eq!(stamps, [0, 0, STAMP, 0]);
    assert!(
        pipeline
            .last_request_mut(|entry| entry.message.header().client == 9)
            .is_none()
    );
}

#[test]
fn given_a_request_with_and_without_an_auto_commit_context_when_inspecting_should_tell_them_apart()
{
    let token = Rc::new(AutoCommitReservationToken::new(
        ConsumerKind::Consumer,
        7,
        Rc::new(Cell::new(0)),
        Rc::new(Cell::new(0)),
    ));
    let with_context = RequestEntry::with_auto_commit(
        make_request(1, 1),
        AutoCommitRequestContext {
            reservation: token.acquire(),
        },
    );

    assert!(with_context.auto_commit().is_some());
    assert!(
        RequestEntry::new(make_request(1, 2))
            .auto_commit()
            .is_none()
    );
    assert_eq!(
        token.active_count(),
        1,
        "inspecting takes no further reservation"
    );
}

/// Promotion moves a queued subscriber's sender into its prepare, so the
/// reply reaches the awaiter after the queued entry is gone.
#[test]
fn given_a_queued_subscriber_when_promoted_should_hand_its_sender_to_the_prepare_once() {
    let (mut queued, receiver) = RequestEntry::with_subscriber(make_request(1, 1));
    let mut prepare = PipelineEntry::with_sender(
        PrepareHeader::default(),
        queued
            .take_reply_sender()
            .expect("a subscriber's entry holds a sender"),
    );
    assert!(
        queued.take_reply_sender().is_none(),
        "the sender moves once"
    );
    drop(queued);

    assert!(prepare.has_reply_sender());
    let _: Option<()> = prepare
        .take_reply_sender()
        .expect("the prepare holds the sender")
        .send(Message::<ReplyHeader>::new(size_of::<ReplyHeader>()))
        .ok();
    assert!(!prepare.has_reply_sender());
    assert!(
        futures::executor::block_on(receiver).is_ok(),
        "the awaiter gets the reply, not Canceled"
    );
}

/// The realtime clock can step back between park and promotion.
#[test]
fn given_a_parked_request_when_measuring_its_wait_should_saturate_at_zero() {
    const PARKED_AT: u64 = 1_000;
    let mut entry = RequestEntry::new(make_request(1, 1));
    entry.received_at = PARKED_AT;
    for (now, waited) in [(PARKED_AT + 250, 250), (PARKED_AT, 0), (PARKED_AT - 1, 0)] {
        assert_eq!(entry.queue_wait_micros(now), waited, "now {now}");
    }
}

/// Acks land on the entry the pipeline holds for their op.
#[test]
fn given_queued_prepares_when_acking_by_op_should_update_that_entry_in_place() {
    const HEAD: u64 = 5;
    let mut pipeline = LocalPipeline::new();
    for op in HEAD..HEAD + 2 {
        pipeline.push(PipelineEntry::new(PrepareHeader {
            op,
            ..PrepareHeader::default()
        }));
    }

    let _: usize = pipeline
        .message_by_op_mut(HEAD)
        .expect("the head")
        .add_ack(1);
    let _: usize = pipeline
        .message_by_op_mut(HEAD + 1)
        .expect("the tail")
        .add_ack(2);

    assert!(pipeline.message_by_op_mut(HEAD - 1).is_none());
    assert!(pipeline.message_by_op_mut(HEAD + 2).is_none());
    let acks = |op| {
        pipeline
            .message_by_op(op)
            .map(|entry| (entry.has_ack(1), entry.has_ack(2)))
    };
    assert_eq!(acks(HEAD), Some((true, false)));
    assert_eq!(acks(HEAD + 1), Some((false, true)));
}

#[test]
fn given_a_queue_that_breaks_one_invariant_when_verifying_should_panic() {
    let header = |op, parent, checksum| PrepareHeader {
        op,
        parent,
        checksum,
        ..PrepareHeader::default()
    };
    let chained = [header(1, 0, 10), header(2, 10, 20)];
    for (case, headers, depth, broken) in [
        ("a chained queue", chained, 2, false),
        ("deeper than its bound", chained, 1, true),
        (
            "an op skipped",
            [header(1, 0, 10), header(3, 10, 20)],
            2,
            true,
        ),
        (
            "a broken chain",
            [header(1, 0, 10), header(2, 11, 20)],
            2,
            true,
        ),
    ] {
        let mut pipeline = LocalPipeline::with_capacities(depth, 1);
        pipeline
            .prepare_queue
            .extend(headers.map(PipelineEntry::new));
        let verified = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Pipeline::verify(&pipeline);
        }));
        assert_eq!(verified.is_err(), broken, "{case}");
    }
}

/// The primary checks its pipeline before each new prepare, so a broken
/// chain stops it instead of being extended.
#[test]
#[should_panic(expected = "must be hash-chained")]
fn given_a_broken_chain_when_the_consensus_verifies_its_pipeline_should_panic() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.prepare_queue.extend(
            [
                PrepareHeader {
                    op: 1,
                    checksum: 10,
                    ..PrepareHeader::default()
                },
                PrepareHeader {
                    op: 2,
                    parent: 11,
                    ..PrepareHeader::default()
                },
            ]
            .map(PipelineEntry::new),
        );
    });

    consensus.verify_pipeline();
}

/// A view change drops the requests the old primary queued; its prepares
/// stay for the log merge.
#[test]
fn given_queued_requests_when_a_view_change_starts_should_drop_them_and_keep_the_prepares() {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.push(PipelineEntry::new(PrepareHeader {
            op: 1,
            ..PrepareHeader::default()
        }));
        pipeline
            .push_request(RequestEntry::new(make_request(1, 1)))
            .expect("empty request queue");
    });

    // Replica 1 already left view 1, so the primary joins its vote.
    let _: Vec<VsrAction> = consensus.handle_start_view_change(
        PlaneKind::Metadata,
        test_bus::make_start_view_change(2, 1).header(),
    );

    assert_eq!(consensus.status(), Status::ViewChange);
    assert_eq!(
        consensus
            .with_pipeline(|pipeline| (pipeline.prepare_count(), pipeline.request_queue_len())),
        (1, 0)
    );
}
