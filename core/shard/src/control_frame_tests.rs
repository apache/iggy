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

//! A control frame's body must be verified on a rule corruption cannot switch
//! off. Keying on `checksum_body` looking sealed is bypassable by zeroing it.

use super::{control_body_checksum, control_suffix_body_verified};
use iggy_binary_protocol::{Command, DoViewChangeHeader, PrepareHeader};
use server_common::Message;
use std::mem::size_of;

/// A `DoViewChange` frame carrying `entries` blank suffix headers.
fn frame(entries: usize, checksum_body: u128) -> Message<DoViewChangeHeader> {
    let header_size = size_of::<DoViewChangeHeader>();
    let total = header_size + entries * size_of::<PrepareHeader>();
    let mut msg = Message::<DoViewChangeHeader>::new(total);
    for (index, byte) in msg.as_mut_slice()[header_size..total]
        .iter_mut()
        .enumerate()
    {
        *byte = u8::try_from(index % 251).expect("modulus fits u8");
    }
    msg.transmute_header(|_, header: &mut DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.checksum_body = checksum_body;
        header.size = u32::try_from(total).expect("frame fits u32");
    })
}

#[test]
fn given_a_sealed_body_when_verifying_should_accept() {
    let header_size = size_of::<DoViewChangeHeader>();
    let unsealed = frame(2, 0);
    let sealed_value =
        control_body_checksum(&unsealed.as_slice()[header_size..unsealed.header().size as usize]);
    let msg = frame(2, sealed_value);

    assert!(
        control_suffix_body_verified(&msg, msg.header().checksum_body).is_some(),
        "a correctly sealed body must be accepted"
    );
}

#[test]
fn given_a_body_with_a_zeroed_checksum_when_verifying_should_reject() {
    // A non-empty body always came from a sender that seals it, so a zero here is
    // corruption. Treating it as "unsealed, skip" disables the layer by clearing
    // the one field that decides whether anything is checked.
    let msg = frame(2, 0);
    assert!(
        control_suffix_body_verified(&msg, msg.header().checksum_body).is_none(),
        "a non-empty body with a zeroed checksum must be rejected, not waved through"
    );
}

#[test]
fn given_a_corrupted_body_when_verifying_should_reject() {
    let header_size = size_of::<DoViewChangeHeader>();
    let unsealed = frame(2, 0);
    let sealed_value =
        control_body_checksum(&unsealed.as_slice()[header_size..unsealed.header().size as usize]);
    let mut msg = frame(2, sealed_value);
    msg.as_mut_slice()[header_size] ^= 0xFF;

    assert!(
        control_suffix_body_verified(&msg, msg.header().checksum_body).is_none(),
        "a body that does not match its checksum must be rejected"
    );
}

#[test]
fn given_a_header_only_frame_when_verifying_should_accept() {
    // A sender with nothing uncommitted contributes numbers only, no body.
    let msg = frame(0, 0);
    let body = control_suffix_body_verified(&msg, msg.header().checksum_body)
        .expect("a header-only frame has nothing to verify");
    assert_eq!(body, b"");
}
