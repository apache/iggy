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

use super::{Command, Message, Pipeline, PipelineEntry, PlaneKind, VsrAction, VsrConsensus};
use iggy_binary_protocol::{
    CommitEntry, CommitReplyEntry, ConsensusHeader, HeartbeatState, StartViewChangeHeader,
    StartViewHeader,
};
use message_bus::{BusMessage, MessageBus};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Frozen;
use server_common::sharding::METADATA_GROUP;

/// One tick of a group that has a clock of its own: advance the clock,
/// then tick, as the shard drivers do.
pub fn advance_and_tick<B, P>(consensus: &VsrConsensus<B, P>, plane: PlaneKind) -> Vec<VsrAction>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    consensus.tick_clock().advance();
    consensus.tick(plane)
}

/// A `StartView` at `view` announcing head `op`. `commit == op` is the steady
/// case (no suffix); a lower `commit` keeps an uncommitted suffix.
///
/// # Panics
/// Never: a zeroed buffer of the right size is a valid `StartViewHeader`.
#[must_use]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
pub fn make_start_view(
    view: u32,
    op: u64,
    commit: u64,
    replica: u8,
    incarnation: u128,
) -> Message<StartViewHeader> {
    let size = std::mem::size_of::<StartViewHeader>();
    let mut msg = Message::<StartViewHeader>::new(size);
    let header =
        bytemuck::checked::try_from_bytes_mut::<StartViewHeader>(&mut msg.as_mut_slice()[..size])
            .expect("zeroed bytes are a valid StartViewHeader");
    header.command = Command::StartView;
    header.cluster = 1;
    header.view = view;
    header.op = op;
    header.commit = commit;
    header.replica = replica;
    header.incarnation = incarnation;
    header.group = METADATA_GROUP;
    header.size = size as u32;
    msg
}

/// A busy `Commit` heartbeat entry from member `replica` in `view` stamped
/// with `counter`.
#[must_use]
pub const fn make_commit(view: u32, replica: u8, counter: u64) -> CommitEntry {
    CommitEntry::new(
        METADATA_GROUP,
        0,
        view,
        0,
        counter,
        HeartbeatState::Busy,
        replica,
        0,
    )
}

/// A `CommitReply` entry from member `replica` echoing `counter` in `view`.
#[must_use]
pub const fn make_commit_reply(view: u32, replica: u8, counter: u64) -> CommitReplyEntry {
    CommitReplyEntry::new(METADATA_GROUP, 0, view, counter, replica, 0)
}

/// A `StartViewChange` from `replica` that votes for `view`.
///
/// # Panics
/// Never: the header size fits in `u32`.
#[must_use]
pub fn make_start_view_change(view: u32, replica: u8) -> Message<StartViewChangeHeader> {
    Message::<StartViewChangeHeader>::new(std::mem::size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = 1;
            header.replica = replica;
            header.view = view;
            header.group = METADATA_GROUP;
            header.size = u32::try_from(std::mem::size_of::<StartViewChangeHeader>()).unwrap();
            header.seal();
        })
}

/// A [`MessageBus`] that accepts everything and remembers nothing.
#[derive(Clone)]
pub struct NoopBus;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the stub accepts every send at once and never waits"
)]
impl MessageBus for NoopBus {
    fn monotonic_micros(&self) -> u64 {
        0
    }

    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), message_bus::SendError> {
        Ok(())
    }

    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), message_bus::SendError> {
        Ok(())
    }

    fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
    fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}
}
