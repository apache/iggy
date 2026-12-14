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

//! Pin `PipelineEntry::reply_sender` lifecycle relied on by metadata +
//! partition commit handlers.
//!
//! Contract: commit caller takes sender after slot update, fires reply.
//! Reverting to header-destructure (the original bug) would wake every
//! subscriber `Canceled` even on happy path. Tests pin both halves.

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use iggy_binary_protocol::{Command, ReplyHeader};
use server_common::Message;

fn make_reply(client: u128, request: u64) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let mut msg = Message::<ReplyHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are valid");
    *header = ReplyHeader {
        command: Command::Reply,
        client,
        request,
        ..ReplyHeader::default()
    };
    msg
}

/// Happy path: take sender, fire reply.
#[test]
fn with_subscriber_take_and_send_delivers_reply() {
    let header = PrepareHeader::default();
    let (mut entry, receiver) = PipelineEntry::with_subscriber(header);

    let sender = entry
        .take_reply_sender()
        .expect("with_subscriber entry must hold a sender");
    let reply = make_reply(0xCAFE, 7);
    sender.send(reply).ok();

    let delivered = futures::executor::block_on(receiver)
        .expect("receiver must resolve to the reply, not Canceled");
    assert_eq!(delivered.header().client, 0xCAFE);
    assert_eq!(delivered.header().request, 7);
}

/// Pre-fix bug: dropping entry without firing sender cancels receiver.
/// What `for entry in drained { let header = entry.header; ... }` did.
/// Regression marker for any refactor that loses the explicit fire.
#[test]
fn drop_entry_without_take_yields_canceled() {
    let header = PrepareHeader::default();
    let (entry, receiver) = PipelineEntry::with_subscriber(header);

    // Exactly what the buggy commit path did via destructure-with-`..`.
    drop(entry);

    let outcome = futures::executor::block_on(receiver);
    assert!(
        outcome.is_err(),
        "dropped sender must wake receiver Canceled (distinguishes \
         'consensus reset' from 'reply delivered')"
    );
}

/// `take_reply_sender` idempotent: later calls return `None`, no panic.
#[test]
fn take_reply_sender_is_idempotent() {
    let header = PrepareHeader::default();
    let (mut entry, _receiver) = PipelineEntry::with_subscriber(header);

    assert!(entry.take_reply_sender().is_some(), "first take wins");
    assert!(
        entry.take_reply_sender().is_none(),
        "subsequent takes return None"
    );
}

/// `new()` (no subscriber) → `take_reply_sender()` returns `None`.
/// Commit handler's `if let Some(_) = ...` relies on this.
#[test]
fn new_entry_has_no_sender() {
    let header = PrepareHeader::default();
    let mut entry = PipelineEntry::new(header);
    assert!(entry.take_reply_sender().is_none());
}

/// A pipeline configured deeper than [`PIPELINE_PREPARE_QUEUE_MAX`] must
/// verify a full queue instead of tripping the capacity assert: the bound
/// tracks the configured depth, not the default const.
#[test]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn given_prepare_queue_depth_above_default_when_verify_should_not_panic() {
    let depth = PIPELINE_PREPARE_QUEUE_MAX * 2;
    let mut pipeline = LocalPipeline::with_capacities(depth, depth * 2);

    let mut parent = 0u128;
    for op in 1..=depth as u64 {
        let checksum = u128::from(op);
        let header = PrepareHeader {
            command: Command::Prepare,
            size: std::mem::size_of::<PrepareHeader>() as u32,
            op,
            parent,
            checksum,
            ..Default::default()
        };
        pipeline.push(PipelineEntry::new(header));
        parent = checksum;
    }

    assert!(
        pipeline.prepare_queue_full(),
        "queue filled to the configured depth"
    );
    // Would panic on the old `len() <= PIPELINE_PREPARE_QUEUE_MAX` assert.
    pipeline.verify();
}

/// The deepest pipeline the config ceiling admits still fits the suffix a
/// `DoViewChange` addresses. One deeper is refused at boot.
#[test]
fn given_the_prepare_queue_ceiling_when_building_a_pipeline_should_accept_it_and_refuse_one_more() {
    let pipeline = LocalPipeline::with_capacities(PREPARE_QUEUE_CEILING, 1);
    assert_eq!(
        Pipeline::prepare_queue_max(&pipeline),
        PREPARE_QUEUE_CEILING
    );
    assert!(
        std::panic::catch_unwind(|| {
            LocalPipeline::with_capacities(PREPARE_QUEUE_CEILING + 1, 1)
        })
        .is_err()
    );
}

/// A replica's ack counts once however often it arrives.
#[test]
fn given_repeated_acks_when_counting_should_count_each_replica_once() {
    let mut entry = PipelineEntry::new(PrepareHeader::default());
    assert_eq!(entry.ack_count(), 0);
    for replica in [2, 0, 2] {
        entry.add_ack(replica);
    }
    assert_eq!(entry.ack_count(), 2);
}
