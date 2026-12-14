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

use bytemuck::{CheckedBitPattern, NoUninit};
use enumset::EnumSetType;

/// VSR message type discriminant.
#[derive(Default, Debug, EnumSetType)]
#[repr(u8)]
pub enum Command {
    /// Zero value of the `command` byte. No frame carries it.
    #[default]
    Reserved = 0,

    /// Replica ping. Kept in the registry, but the inbound dispatch path refuses it.
    Ping = 1,
    /// Answer to [`Self::Ping`]. Refused on the inbound dispatch path like `Ping`.
    Pong = 2,
    /// Client ping. Kept in the registry, but the inbound dispatch path refuses it. Clients ping
    /// with a `NonReplicated` request.
    PingClient = 3,
    /// Answer to [`Self::PingClient`]. Refused on the inbound dispatch path like `PingClient`.
    PongClient = 4,

    /// Client request: [`RequestHeader`](super::RequestHeader) on the client wire,
    /// [`RoutedRequestHeader`](super::RoutedRequestHeader) between nodes.
    Request = 5,
    /// Primary to backups: replicate one operation.
    Prepare = 6,
    /// Backup to primary: acknowledges a prepare after the replication and persistence work that
    /// its operation requires.
    PrepareOk = 7,
    /// Server to client: the answer to one request. Refused on replica ingress.
    Reply = 8,
    /// Primary to a node: a batch of commit points and heartbeats, one per group.
    Commit = 9,

    /// A replica suspects the primary and proposes a new view.
    StartViewChange = 10,
    /// A replica's vote for the new view, with the suffix of its log.
    DoViewChange = 11,
    /// The new primary starts its view, with the suffix of its log.
    StartView = 12,
    /// Server to client: the session is over. Refused on replica ingress.
    Eviction = 13,

    // Replica-to-replica auth handshake (the server consensus plane).
    /// First message of the replica handshake, from the dialer: its identity, the link placement
    /// and its build identities.
    ReplicaHello = 14,
    /// Second message of the replica handshake: the acceptor's answer, or a refusal with a status.
    ReplicaChallenge = 15,
    /// Third and last message of the replica handshake, from the dialer.
    ReplicaFinish = 16,

    // Replica recovery: a restarted replica asks for the current view's
    // `StartView` instead of trusting stale local state; only that view's
    // primary answers (with a targeted `StartView`).
    /// Ask the current primary to resend the `StartView` of its view.
    RequestStartView = 17,

    // Journal repair: fetch committed prepares a replica is missing (rejoin
    // window or interior hole). `RepairPrepare` carries a journaled prepare
    // verbatim; `RangeEvicted` is the honest answer when the serving peer no
    // longer retains the front of the range.
    /// Ask a peer for the journaled prepares of an op range.
    RequestPrepares = 18,
    /// One journaled prepare, sent verbatim to repair a peer's journal.
    RepairPrepare = 19,
    /// Ends a repair stream and names the last op served.
    RepairDone = 20,
    /// Ends a repair stream whose front the peer no longer retains, and names its oldest retained
    /// op.
    RangeEvicted = 21,

    // State transfer (metadata plane): a restarted replica replaces its
    // snapshot-shaped state (metadata snapshot + client table) from the
    // current primary, then journal repair covers the tail. Pull-based:
    // the requester asks for the target descriptor, then fetches each
    // artifact in bounded chunks (per-peer bus queues drop overruns
    // silently, so push cannot work).
    /// Ask the primary for a state transfer descriptor.
    RequestStateTransfer = 22,
    /// The state transfer descriptor, or a refusal.
    StateTransferTarget = 23,
    /// Ask for one bounded chunk of a manifest artifact.
    RequestStateChunk = 24,
    /// One chunk of artifact bytes.
    StateChunk = 25,

    // Register forwarding: a client that dialed a backup authenticates
    // there, and only the consensus proposal travels to the primary. The
    // backup forwards the verified identity and parks the login on the
    // matching `ForwardRegisterResult`.
    /// A backup forwards a login it authenticated to the metadata primary.
    ForwardRegister = 26,
    /// The metadata primary's verdict on a `ForwardRegister`.
    ForwardRegisterResult = 27,

    // Logout forwarding: a session bound on a backup asks the primary to
    // commit its replicated teardown, then the backup answers the client on
    // the connection it owns.
    /// A backup asks the metadata primary to commit a session teardown.
    ForwardLogout = 28,
    /// The metadata primary's verdict on a `ForwardLogout`.
    ForwardLogoutResult = 29,

    // Backups report transport-bound sessions to the metadata primary. No reply.
    /// A backup reports the consumer sessions bound to its transports.
    ConsumerSessionHeartbeat = 30,
    /// A backup reports the watermark of its session retirement walk.
    SessionRetirementProgress = 31,

    // A backup relays a partition completion to the metadata primary, which
    // may hold no replica of that partition. No reply: the commit replicates
    // back.
    /// A backup relays a partition completion or a retention truncation for the metadata primary to
    /// propose.
    ForwardCompletion = 32,

    // Fresh metadata and partition readiness for primary rebalancing.
    /// A probe, reply or grant of a partition primary move, coordinated by the metadata primary.
    PrimaryRebalance = 33,
    /// The metadata primary asks a partition primary to resolve a segment count to an offset.
    SegmentDelete = 34,
    /// Backup to primary: a batch of heartbeat echoes, which prove that the backup still answers.
    CommitReply = 35,
    /// A replication progress probe or reply, or a storage recovery probe or reply.
    PrepareProgress = 36,
    /// A release activation challenge or reply on the current authenticated metadata link.
    ActivationReadiness = 37,
}

// SAFETY: Command is #[repr(u8)] with no padding bytes.
#[expect(
    unsafe_code,
    reason = "`Command` is `#[repr(u8)]` with no padding, so each value is one initialized byte"
)]
unsafe impl NoUninit for Command {}

// SAFETY: Command is #[repr(u8)]; is_valid_bit_pattern matches all defined discriminants.
#[expect(
    unsafe_code,
    reason = "`Command` is `#[repr(u8)]` with the contiguous discriminants 0 to \
              `ActivationReadiness`, and `is_valid_bit_pattern` accepts exactly that range"
)]
unsafe impl CheckedBitPattern for Command {
    type Bits = u8;

    fn is_valid_bit_pattern(bits: &u8) -> bool {
        *bits <= Self::ActivationReadiness as u8
    }
}

#[cfg(test)]
mod tests {
    use crate::consensus::GenericHeader;
    use aligned_vec::{AVec, ConstAlign};

    #[test]
    fn invalid_bit_pattern_rejected() {
        // 16-byte aligned (see `ConsensusHeader` doc); `BytesMut` fails Miri.
        let mut buf: AVec<u8, ConstAlign<16>> = AVec::new(16);
        buf.resize(256, 0);
        buf[60] = 99;
        let result = bytemuck::checked::try_from_bytes::<GenericHeader>(&buf);
        assert!(result.is_err());
    }

    #[test]
    fn replica_auth_commands_are_valid_bit_patterns() {
        for command in 14u8..=37 {
            let mut buf: AVec<u8, ConstAlign<16>> = AVec::new(16);
            buf.resize(256, 0);
            buf[60] = command;
            assert!(bytemuck::checked::try_from_bytes::<GenericHeader>(&buf).is_ok());
        }
        let mut buf: AVec<u8, ConstAlign<16>> = AVec::new(16);
        buf.resize(256, 0);
        buf[60] = 38;
        assert!(bytemuck::checked::try_from_bytes::<GenericHeader>(&buf).is_err());
    }
}
