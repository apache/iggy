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
        operation: Operation::SendMessages,
        ..RoutedRequestHeader::default()
    };
    msg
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
