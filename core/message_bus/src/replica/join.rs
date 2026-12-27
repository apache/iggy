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

//! Admission of a node outside the cluster over a join link.
//!
//! The hello body starts with a [`JoinHello`] both handshake MACs cover. After
//! the seed's MAC verifies, the joiner sends one bind request and the seed
//! answers one [`JoinDecision`], each a `u32` little-endian length, the body and a MAC.

use crate::DirectoryPeer;
use crate::replica::auth::{JoinFrameSender, MAC_LEN, ReplicaAuth, Transcript};
use compio::BufResult;
use compio::buf::{IntoInner, IoBuf};
use compio::io::{AsyncReadExt, AsyncWriteExt};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_common::ReplicaEndpoint;
use iggy_common::{JoinGrantSecret, StorageIncarnation};
use server_common::replica_endpoint::{
    EndpointError, MAX_ENDPOINT_LEN, decode_endpoint, encode_endpoint,
};
use std::fmt;
use std::io;
use thiserror::Error;
use zeroize::Zeroizing;

pub(crate) const JOIN_SECRET_LEN: usize = 32;
/// Length of the [`JoinHello`] block at the start of a join hello body:
/// operation id, storage incarnation and eight reserved zero bytes.
pub const JOIN_BLOCK_LEN: usize = 32;
/// Most members a join answer lists, the cluster size limit.
pub const MAX_JOIN_MEMBERS: usize = CLUSTER_NODE_SLOTS as usize;
/// Secret, slot and the longest endpoint.
pub(crate) const MAX_BIND_REQUEST_LEN: usize = JOIN_SECRET_LEN + 1 + MAX_ENDPOINT_LEN;
const MEMBER_HEADER_LEN: usize = 1 + 16;
const MAX_MEMBER_LEN: usize = MEMBER_HEADER_LEN + MAX_ENDPOINT_LEN;
const MAX_ACCEPTED_HEADER_LEN: usize = 1 + 1 + MAX_ENDPOINT_LEN + 8 + 1;
pub(crate) const MAX_JOIN_ANSWER_LEN: usize =
    MAX_ACCEPTED_HEADER_LEN + MAX_JOIN_MEMBERS * MAX_MEMBER_LEN + JoinVoters::MAX_LEN;
/// Header replica byte of a join hello and finish. No slot is ever this high.
pub const JOIN_DIALER_ID: u8 = u8::MAX;

const ANSWER_PENDING: u8 = 0;
const ANSWER_ACCEPTED: u8 = 1;
const ANSWER_REFUSED: u8 = 2;
const ANSWER_CONFIGURED: u8 = 3;
const ANSWER_REMOVED: u8 = 4;
const REFUSAL_SLOT_MISMATCH: u8 = 8;
const REFUSAL_DISK_RELEASED: u8 = 9;
const LENGTH_PREFIX_LEN: usize = size_of::<u32>();

/// What a joiner asks a seed for, after both handshake MACs verified.
#[derive(Clone, Debug)]
pub struct JoinRequest {
    /// Id of the join operation the operator started on the cluster.
    pub operation_id: u64,
    /// The slot the joiner runs as, its `--replica-id`.
    pub slot: u8,
    /// Grant secret of the operation, which the seed checks against its
    /// verifier.
    pub secret: JoinGrantSecret,
    /// Storage incarnation of the joiner's disk.
    pub storage_incarnation: StorageIncarnation,
    /// Replica address the joiner listens on.
    pub endpoint: ReplicaEndpoint,
}

/// A seed's answer to one bind request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinDecision {
    /// The binding is not committed yet. The joiner asks again later.
    Pending,
    /// The binding is committed. The joiner may start as a member.
    Accepted(JoinAcceptance),
    /// The seed will not bind the joiner.
    Refused(JoinRefusal),
    /// Committed metadata bootstrap evidence proving the presenting disk was
    /// removed from the metadata group.
    Removed(Vec<u8>),
}

/// A committed binding: the joiner's slot and the directory it joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinAcceptance {
    /// Committed metadata voters to follow when the roster has been reconfigured.
    pub configuration: Option<JoinVoters>,
    /// The slot the joiner is bound to.
    pub slot: u8,
    /// The replica address bound to the slot.
    pub endpoint: ReplicaEndpoint,
    /// Revision of the cluster directory that `members` reflects.
    pub directory_revision: u64,
    /// Every current member of the directory, at most [`MAX_JOIN_MEMBERS`].
    pub members: Vec<DirectoryMember>,
}

/// The committed group a newly admitted disk follows without a vote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinVoters {
    /// Formation members whose static slots were released before this admission.
    pub released_slots: u32,
    /// Encoded formation record for the active metadata configuration.
    pub formation: Vec<u8>,
    /// Configuration epoch of the metadata voters.
    pub epoch: u64,
    /// Voter identities and their replica endpoints in member order.
    pub members: Vec<DirectoryPeer>,
}

impl JoinVoters {
    const MEMBER_BYTES: usize = MAX_MEMBER_LEN + 1 + 32;
    /// Maximum encoded length of the voter directory and formation record.
    pub const MAX_LEN: usize =
        4 + 9 + MAX_JOIN_MEMBERS * Self::MEMBER_BYTES + iggy_binary_protocol::MAX_RECORD_SIZE;

    /// Append the voter configuration to a join answer.
    pub fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.released_slots.to_le_bytes());
        bytes.extend_from_slice(&self.epoch.to_le_bytes());
        bytes.push(u8::try_from(self.members.len()).unwrap_or(u8::MAX));
        for peer in &self.members {
            bytes.push(peer.slot);
            bytes.extend_from_slice(&u128::from(peer.storage_incarnation).to_le_bytes());
            encode_endpoint(bytes, &peer.endpoint);
            bytes.push(u8::from(peer.certificate.is_some()));
            bytes.extend_from_slice(&peer.certificate.unwrap_or_default());
        }
        bytes.extend_from_slice(&self.formation);
    }

    /// # Errors
    /// Refuses malformed voters and repeated slots, disks or endpoints.
    pub fn decode(bytes: &[u8]) -> Result<Self, JoinWireError> {
        let (releases, bytes) = bytes
            .split_first_chunk()
            .ok_or(JoinWireError::Configuration)?;
        Self::decode_members(bytes, Some(u32::from_le_bytes(*releases)))
    }

    /// The original IP-only record had no release mask.
    ///
    /// # Errors
    /// Refuses malformed or non-IP voter entries.
    pub fn decode_v1(bytes: &[u8]) -> Result<Self, JoinWireError> {
        Self::decode_members(bytes, None)
    }

    fn decode_members(mut bytes: &[u8], releases: Option<u32>) -> Result<Self, JoinWireError> {
        let header = take::<9>(&mut bytes)?;
        let epoch = u64::from_le_bytes(array(header));
        let count = usize::from(header[8]);
        if epoch == 0 || count == 0 || count > MAX_JOIN_MEMBERS {
            return Err(JoinWireError::Configuration);
        }
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            let entry = take::<MEMBER_HEADER_LEN>(&mut bytes)?;
            let slot = checked_slot(entry[0])?;
            let storage_incarnation =
                StorageIncarnation::from(u128::from_le_bytes(array(&entry[1..])));
            let endpoint = decode_endpoint(&mut bytes)?;
            if releases.is_none() && endpoint.socket().is_none() {
                return Err(JoinWireError::Configuration);
            }
            let fingerprint = take::<33>(&mut bytes)?;
            let digest = array(&fingerprint[1..]);
            let certificate = match fingerprint[0] {
                0 if digest == [0; 32] => None,
                1 => Some(digest),
                _ => return Err(JoinWireError::Configuration),
            };
            if !storage_incarnation.is_bound()
                || members.iter().any(|peer: &DirectoryPeer| {
                    peer.slot == slot
                        || peer.storage_incarnation == storage_incarnation
                        || peer.endpoint == endpoint
                })
            {
                return Err(JoinWireError::Configuration);
            }
            members.push(DirectoryPeer {
                slot,
                endpoint,
                certificate,
                storage_incarnation,
            });
        }
        if bytes.len() > iggy_binary_protocol::MAX_RECORD_SIZE {
            return Err(JoinWireError::Configuration);
        }
        Ok(Self {
            released_slots: releases.unwrap_or_default(),
            epoch,
            members,
            formation: bytes.to_vec(),
        })
    }
}

/// One current member of the cluster directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryMember {
    /// Replica id of the member.
    pub slot: u8,
    /// Storage incarnation the member is bound to.
    pub storage_incarnation: StorageIncarnation,
    /// Replica address of the member.
    pub endpoint: ReplicaEndpoint,
}

/// Why a seed will not bind the joiner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinRefusal {
    /// No join operation has the requested id.
    UnknownOperation,
    /// The grant secret does not match the verifier of the operation.
    SecretMismatch,
    /// The operation is bound to another storage incarnation.
    Consumed,
    /// The operation ran out of time before a joiner bound it.
    Expired,
    /// The operation is cancelled or in no state that a joiner can bind.
    Cancelled,
    /// This seed cannot decide admissions now.
    Unavailable,
    /// The joiner's endpoint differs from the one the operation reserved.
    EndpointMismatch,
    /// The joiner's disk left this slot in an evacuation or a replacement, and
    /// no admission binds it there again.
    DiskReleased,
    /// The operation reserved slot `admitted`, not the joiner's. Nothing was bound.
    SlotMismatch {
        /// The slot the operation reserved.
        admitted: u8,
    },
}

impl JoinRefusal {
    /// Stable lowercase label for structured logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnknownOperation => "unknown_operation",
            Self::SecretMismatch => "secret_mismatch",
            Self::Consumed => "consumed",
            Self::Expired => "expired",
            Self::Cancelled => "cancelled",
            Self::Unavailable => "unavailable",
            Self::EndpointMismatch => "endpoint_mismatch",
            Self::DiskReleased => "disk_released",
            Self::SlotMismatch { .. } => "slot_mismatch",
        }
    }

    const fn code(self) -> u8 {
        match self {
            Self::UnknownOperation => 1,
            Self::SecretMismatch => 2,
            Self::Consumed => 3,
            Self::Expired => 4,
            Self::Cancelled => 5,
            Self::Unavailable => 6,
            Self::EndpointMismatch => 7,
            Self::DiskReleased => REFUSAL_DISK_RELEASED,
            Self::SlotMismatch { .. } => REFUSAL_SLOT_MISMATCH,
        }
    }

    fn decode(body: &[u8]) -> Result<Self, JoinWireError> {
        let Some((&code, rest)) = body.split_first() else {
            return Err(JoinWireError::Length {
                expected: 1,
                actual: 0,
            });
        };
        let refusal = match code {
            1 => Self::UnknownOperation,
            2 => Self::SecretMismatch,
            3 => Self::Consumed,
            4 => Self::Expired,
            5 => Self::Cancelled,
            6 => Self::Unavailable,
            7 => Self::EndpointMismatch,
            REFUSAL_DISK_RELEASED => Self::DiskReleased,
            REFUSAL_SLOT_MISMATCH => {
                exact(rest, 1)?;
                return Ok(Self::SlotMismatch {
                    admitted: checked_slot(rest[0])?,
                });
            }
            other => return Err(JoinWireError::Refusal(other)),
        };
        exact(rest, 0)?;
        Ok(refusal)
    }
}

impl fmt::Display for JoinRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Decides bind requests on a seed, once per join link after the joiner
/// proved the cluster secret. The request still has to prove its own secret.
pub trait JoinAuthority {
    /// The answer to `request`. Shard 0 of the seed calls it once per join
    /// link, after both handshake MACs verified.
    fn decide(&self, request: &JoinRequest, certificate: Option<[u8; 32]>) -> JoinDecision;
}

/// The fields a join hello body starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinHello {
    /// Id of the join operation the joiner asks to bind.
    pub operation_id: u64,
    /// Storage incarnation of the joiner's disk, as a raw `u128`.
    pub storage_incarnation: u128,
}

impl JoinHello {
    /// The block as it goes on the wire: both fields little-endian, then
    /// eight zero bytes.
    #[must_use]
    pub fn encode(self) -> [u8; JOIN_BLOCK_LEN] {
        let mut block = [0u8; JOIN_BLOCK_LEN];
        block[..8].copy_from_slice(&self.operation_id.to_le_bytes());
        block[8..24].copy_from_slice(&self.storage_incarnation.to_le_bytes());
        block
    }

    /// Refuses a body shorter than the block and nonzero reserved bytes.
    pub(crate) fn decode(body: &[u8]) -> Result<Self, JoinWireError> {
        let block = body.get(..JOIN_BLOCK_LEN).ok_or(JoinWireError::Length {
            expected: JOIN_BLOCK_LEN,
            actual: body.len(),
        })?;
        if block[24..].iter().any(|&byte| byte != 0) {
            return Err(JoinWireError::NonzeroReserved);
        }
        Ok(Self {
            operation_id: u64::from_le_bytes(array(&block[..8])),
            storage_incarnation: u128::from_le_bytes(array(&block[8..24])),
        })
    }
}

/// Why a join frame or block does not decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum JoinWireError {
    /// The answer contains a malformed metadata voter configuration.
    #[error("invalid metadata voter configuration in a join answer")]
    Configuration,
    /// A body or field has the wrong length.
    #[error("join frame body is {actual} bytes, expected {expected}")]
    Length {
        /// Length the format requires, in bytes.
        expected: usize,
        /// Length that arrived, in bytes.
        actual: usize,
    },
    /// A length prefix announces more than the frame limit.
    #[error("join frame body of {length} bytes exceeds the {max} byte limit")]
    TooLong {
        /// Announced length, in bytes.
        length: usize,
        /// Limit of the frame kind, in bytes.
        max: usize,
    },
    /// The reserved tail of a [`JoinHello`] block is not zero.
    #[error("join hello block has nonzero reserved bytes")]
    NonzeroReserved,
    /// An endpoint failed to decode.
    #[error(transparent)]
    Endpoint(#[from] EndpointError),
    /// An answer starts with an unknown kind byte.
    #[error("unknown join answer kind {0}")]
    AnswerKind(u8),
    /// A refusal carries an unknown code.
    #[error("unknown join refusal {0}")]
    Refusal(u8),
    /// An answer lists more members than [`MAX_JOIN_MEMBERS`].
    #[error("join answer lists {0} members, more than the cluster limit")]
    MemberCount(u8),
    /// An answer names a slot at or above the cluster slot limit.
    #[error("join answer names slot {0}, outside the cluster limit")]
    Slot(u8),
    /// An answer lists one slot twice.
    #[error("join answer lists slot {0} twice")]
    DuplicateMember(u8),
}

#[must_use]
pub(crate) fn encode_bind_request(request: &JoinRequest) -> Zeroizing<Vec<u8>> {
    let mut body = Zeroizing::new(Vec::with_capacity(MAX_BIND_REQUEST_LEN));
    body.extend_from_slice(request.secret.expose_bytes());
    body.push(request.slot);
    encode_endpoint(&mut body, &request.endpoint);
    body
}

pub(crate) fn decode_bind_request(
    hello: JoinHello,
    mut body: &[u8],
) -> Result<JoinRequest, JoinWireError> {
    let secret = take::<JOIN_SECRET_LEN>(&mut body)?;
    let slot = take::<1>(&mut body)?[0];
    let endpoint = decode_endpoint(&mut body)?;
    exact(body, 0)?;
    Ok(JoinRequest {
        operation_id: hello.operation_id,
        slot,
        secret: JoinGrantSecret::from(secret),
        storage_incarnation: StorageIncarnation::from(hello.storage_incarnation),
        endpoint,
    })
}

/// Refuses more than [`MAX_JOIN_MEMBERS`] members or a slot outside the cluster limit.
pub(crate) fn encode_decision(decision: &JoinDecision) -> Result<Vec<u8>, JoinWireError> {
    match decision {
        JoinDecision::Pending => Ok(vec![ANSWER_PENDING]),
        JoinDecision::Refused(JoinRefusal::SlotMismatch { admitted }) => Ok(vec![
            ANSWER_REFUSED,
            REFUSAL_SLOT_MISMATCH,
            checked_slot(*admitted)?,
        ]),
        JoinDecision::Refused(refusal) => Ok(vec![ANSWER_REFUSED, refusal.code()]),
        JoinDecision::Removed(bootstrap) => {
            if bootstrap.is_empty() || bootstrap.len() >= MAX_JOIN_ANSWER_LEN {
                return Err(JoinWireError::Configuration);
            }
            let mut body = Vec::with_capacity(1 + bootstrap.len());
            body.push(ANSWER_REMOVED);
            body.extend_from_slice(bootstrap);
            Ok(body)
        }
        JoinDecision::Accepted(acceptance) => {
            let count = u8::try_from(acceptance.members.len())
                .ok()
                .filter(|&count| usize::from(count) <= MAX_JOIN_MEMBERS)
                .ok_or(JoinWireError::MemberCount(u8::MAX))?;
            if let Some(voters) = &acceptance.configuration
                && (voters.members.is_empty()
                    || voters.members.len() > MAX_JOIN_MEMBERS
                    || voters.formation.len() > iggy_binary_protocol::MAX_RECORD_SIZE)
            {
                return Err(JoinWireError::Configuration);
            }
            let mut body = Vec::with_capacity(
                MAX_ACCEPTED_HEADER_LEN + acceptance.members.len() * MAX_MEMBER_LEN,
            );
            body.push(if acceptance.configuration.is_some() {
                ANSWER_CONFIGURED
            } else {
                ANSWER_ACCEPTED
            });
            body.push(checked_slot(acceptance.slot)?);
            encode_endpoint(&mut body, &acceptance.endpoint);
            body.extend_from_slice(&acceptance.directory_revision.to_le_bytes());
            body.push(count);
            for member in &acceptance.members {
                body.push(checked_slot(member.slot)?);
                body.extend_from_slice(&u128::from(member.storage_incarnation).to_le_bytes());
                encode_endpoint(&mut body, &member.endpoint);
            }
            if let Some(configuration) = &acceptance.configuration {
                configuration.encode(&mut body);
            }
            Ok(body)
        }
    }
}

pub(crate) fn decode_decision(body: &[u8]) -> Result<JoinDecision, JoinWireError> {
    let Some((&kind, rest)) = body.split_first() else {
        return Err(JoinWireError::Length {
            expected: 1,
            actual: 0,
        });
    };
    match kind {
        ANSWER_PENDING => exact(rest, 0).map(|()| JoinDecision::Pending),
        ANSWER_REFUSED => JoinRefusal::decode(rest).map(JoinDecision::Refused),
        ANSWER_ACCEPTED | ANSWER_CONFIGURED => decode_acceptance(body),
        ANSWER_REMOVED => {
            if rest.is_empty() || rest.len() >= MAX_JOIN_ANSWER_LEN {
                return Err(JoinWireError::Configuration);
            }
            Ok(JoinDecision::Removed(rest.to_vec()))
        }
        other => Err(JoinWireError::AnswerKind(other)),
    }
}

fn decode_acceptance(mut body: &[u8]) -> Result<JoinDecision, JoinWireError> {
    let [kind, slot] = *take::<2>(&mut body)?;
    let slot = checked_slot(slot)?;
    let endpoint = decode_endpoint(&mut body)?;
    let directory_revision = u64::from_le_bytes(*take(&mut body)?);
    let count = take::<1>(&mut body)?[0];
    if usize::from(count) > MAX_JOIN_MEMBERS {
        return Err(JoinWireError::MemberCount(count));
    }
    let mut members = Vec::with_capacity(usize::from(count));
    let mut seen = 0u32;
    for _ in 0..count {
        let entry = take::<MEMBER_HEADER_LEN>(&mut body)?;
        let member_slot = checked_slot(entry[0])?;
        if seen & (1 << member_slot) != 0 {
            return Err(JoinWireError::DuplicateMember(member_slot));
        }
        seen |= 1 << member_slot;
        members.push(DirectoryMember {
            slot: member_slot,
            storage_incarnation: StorageIncarnation::from(u128::from_le_bytes(array(&entry[1..]))),
            endpoint: decode_endpoint(&mut body)?,
        });
    }
    let configuration = if kind == ANSWER_CONFIGURED {
        let voters = JoinVoters::decode(body)?;
        if voters.members.iter().any(|voter| voter.slot == slot) {
            return Err(JoinWireError::Configuration);
        }
        Some(voters)
    } else {
        exact(body, 0)?;
        None
    };
    Ok(JoinDecision::Accepted(JoinAcceptance {
        configuration,
        slot,
        endpoint,
        directory_revision,
        members,
    }))
}

pub(crate) async fn write_join_frame<S: AsyncWriteExt>(
    stream: &mut S,
    auth: &ReplicaAuth,
    transcript: &Transcript,
    sender: JoinFrameSender,
    body: &[u8],
) -> io::Result<()> {
    let length =
        u32::try_from(body.len()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    let mut frame = Zeroizing::new(Vec::with_capacity(LENGTH_PREFIX_LEN + body.len() + MAC_LEN));
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(body);
    frame.extend_from_slice(&auth.join_frame_mac(transcript, sender, body));
    let BufResult(result, written) = stream.write_all(std::mem::take(&mut *frame)).await;
    drop(Zeroizing::new(written));
    result?;
    stream.flush().await
}

/// Read one join frame of at most `max_body` bytes and verify its MAC from
/// `sender`. The length is checked before the body buffer is allocated.
pub(crate) async fn read_join_frame<S: AsyncReadExt>(
    stream: &mut S,
    auth: &ReplicaAuth,
    transcript: &Transcript,
    sender: JoinFrameSender,
    max_body: usize,
) -> Result<Zeroizing<Vec<u8>>, JoinFrameError> {
    let prefix = Vec::<u8>::with_capacity(LENGTH_PREFIX_LEN).slice(..LENGTH_PREFIX_LEN);
    let BufResult(result, prefix) = stream.read_exact(prefix).await;
    result.map_err(JoinFrameError::Io)?;
    let prefix = prefix.into_inner();
    let length = usize::try_from(u32::from_le_bytes(array(&prefix))).unwrap_or(usize::MAX);
    if length > max_body {
        return Err(JoinFrameError::Wire(JoinWireError::TooLong {
            length,
            max: max_body,
        }));
    }
    let frame = Vec::<u8>::with_capacity(length + MAC_LEN).slice(..length + MAC_LEN);
    let BufResult(frame_result, frame) = stream.read_exact(frame).await;
    let mut frame = Zeroizing::new(frame.into_inner());
    frame_result.map_err(JoinFrameError::Io)?;
    let mut mac = [0u8; MAC_LEN];
    mac.copy_from_slice(&frame[length..]);
    if !auth.verify_join_frame_mac(transcript, sender, &frame[..length], &mac) {
        return Err(JoinFrameError::Mac);
    }
    frame.truncate(length);
    Ok(frame)
}

/// Why a join frame could not be read.
#[derive(Debug, Error)]
pub enum JoinFrameError {
    /// Reading the frame from the socket failed.
    #[error("join frame read failed: {0}")]
    Io(#[source] io::Error),
    /// The frame does not decode, for example a length prefix above the
    /// limit.
    #[error(transparent)]
    Wire(#[from] JoinWireError),
    /// The MAC of the frame did not verify.
    #[error("join frame MAC did not verify")]
    Mac,
}

fn take<'a, const N: usize>(bytes: &mut &'a [u8]) -> Result<&'a [u8; N], JoinWireError> {
    let (value, rest) = bytes.split_first_chunk().ok_or(JoinWireError::Length {
        expected: N,
        actual: bytes.len(),
    })?;
    *bytes = rest;
    Ok(value)
}

const fn checked_slot(slot: u8) -> Result<u8, JoinWireError> {
    if slot >= CLUSTER_NODE_SLOTS {
        return Err(JoinWireError::Slot(slot));
    }
    Ok(slot)
}

const fn exact(bytes: &[u8], expected: usize) -> Result<(), JoinWireError> {
    if bytes.len() != expected {
        return Err(JoinWireError::Length {
            expected,
            actual: bytes.len(),
        });
    }
    Ok(())
}

fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut value = [0u8; N];
    value.copy_from_slice(&bytes[..N]);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replica::auth::{ChannelBinding, LinkPlacement, NONCE_LEN};
    use std::net::SocketAddr;

    const IP_ENDPOINT_LEN: usize = 1 + 16 + 2;
    const MEMBER_LEN: usize = MEMBER_HEADER_LEN + IP_ENDPOINT_LEN;
    const ACCEPTED_FIXED_LEN: usize = 1 + 1 + IP_ENDPOINT_LEN + 8 + 1;
    const SECRET_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const CLUSTER: u128 = 0xCAFE;
    const HELLO: JoinHello = JoinHello {
        operation_id: 41,
        storage_incarnation: 0xfeed_beef,
    };

    fn secret() -> JoinGrantSecret {
        SECRET_HEX.parse().expect("valid secret")
    }

    fn request() -> JoinRequest {
        JoinRequest {
            operation_id: 41,
            slot: 3,
            secret: secret(),
            storage_incarnation: StorageIncarnation::from(0xfeed_beef),
            endpoint: "10.0.0.9:8071".parse().expect("endpoint"),
        }
    }

    fn acceptance(members: usize) -> JoinAcceptance {
        JoinAcceptance {
            configuration: None,
            slot: 3,
            endpoint: "[2001:db8::9]:8071".parse().expect("endpoint"),
            directory_revision: 12,
            members: (0..members)
                .map(|slot| {
                    let slot = u8::try_from(slot).expect("slot");
                    DirectoryMember {
                        slot,
                        storage_incarnation: StorageIncarnation::from(u128::from(slot) + 100),
                        endpoint: SocketAddr::from(([10, 0, 0, slot], 8071))
                            .try_into()
                            .unwrap(),
                    }
                })
                .collect(),
        }
    }

    fn transcript() -> Transcript {
        Transcript {
            hello_hash: blake3::hash(b"hello"),
            binary_identity: [0x5a; 32],
            placement: LinkPlacement { links: 0, link: 0 },
            cluster_id: CLUSTER,
            dialer_id: JOIN_DIALER_ID,
            acceptor_id: 1,
            nonce_d: [0x11; NONCE_LEN],
            nonce_a: [0x22; NONCE_LEN],
            binding: ChannelBinding::Plaintext,
            extension: Some(crate::replica::auth::LinkExtension::Join(HELLO)),
        }
    }

    #[test]
    fn given_secret_when_formatted_should_print_no_byte_of_it() {
        let printed = format!("{:?} {:?}", secret(), request());
        assert!(printed.contains("<redacted>"));
        assert!(!printed.contains("0a0b0c"), "{printed}");
        assert!(!printed.contains("10, 11, 12"), "{printed}");
    }

    #[test]
    fn given_secret_text_when_parsing_should_accept_only_64_hex_characters() {
        assert_eq!(secret().expose_bytes()[31], 0x1f);
        assert!(SECRET_HEX[..62].parse::<JoinGrantSecret>().is_err());
        let mut wrong = SECRET_HEX.to_owned();
        wrong.replace_range(..1, "g");
        assert!(wrong.parse::<JoinGrantSecret>().is_err());
    }

    #[test]
    fn given_verifier_when_matching_should_bind_secret_and_cluster() {
        let verifier = secret().verifier(CLUSTER);
        assert_eq!(secret().verifier(CLUSTER), verifier);
        assert_ne!(secret().verifier(CLUSTER + 1), verifier);
        assert_ne!(
            JoinGrantSecret::from(&[7; JOIN_SECRET_LEN]).verifier(CLUSTER),
            verifier
        );
        let mut material = CLUSTER.to_le_bytes().to_vec();
        material.extend_from_slice(secret().expose_bytes());
        assert_eq!(
            *verifier.as_bytes(),
            blake3::derive_key("apache.iggy join grant v1", &material)
        );
    }

    #[test]
    fn given_join_hello_when_round_tripping_should_refuse_short_or_reserved_bodies() {
        let mut body = HELLO.encode().to_vec();
        body.extend_from_slice(&[0x5a; 32]);
        assert_eq!(JoinHello::decode(&body), Ok(HELLO));
        assert!(matches!(
            JoinHello::decode(&body[..JOIN_BLOCK_LEN - 1]),
            Err(JoinWireError::Length { .. })
        ));
        body[JOIN_BLOCK_LEN - 1] = 1;
        assert_eq!(
            JoinHello::decode(&body),
            Err(JoinWireError::NonzeroReserved)
        );
    }

    #[test]
    fn given_bind_request_when_round_tripping_should_keep_every_field_and_refuse_other_lengths() {
        let encoded = encode_bind_request(&request());
        assert_eq!(&encoded[..JOIN_SECRET_LEN], secret().expose_bytes());
        assert_eq!(
            &encoded[JOIN_SECRET_LEN..],
            &[
                3, 4, 10, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x87, 0x1f
            ],
            "slot, then family, address and port 8071 little endian"
        );
        let other_hello = JoinHello {
            operation_id: 42,
            storage_incarnation: 7,
        };
        let decoded = decode_bind_request(other_hello, encoded.as_slice()).expect("decodes");
        assert_eq!(
            (decoded.operation_id, decoded.storage_incarnation),
            (42, StorageIncarnation::from(7)),
            "the operation and the incarnation come from the hello"
        );
        assert_eq!(decoded.slot, 3);
        assert_eq!(decoded.secret.expose_bytes(), secret().expose_bytes());
        assert_eq!(decoded.endpoint, request().endpoint);
        let with = |index: usize, byte: u8| {
            let mut body = encoded.to_vec();
            body[index] = byte;
            body
        };
        let short = encoded[..encoded.len() - 1].to_vec();
        let short_error = JoinWireError::Endpoint(EndpointError::Truncated);
        for (body, error) in [
            (short, short_error),
            (
                with(JOIN_SECRET_LEN + 1, 5),
                JoinWireError::Endpoint(EndpointError::Family(5)),
            ),
            (
                with(JOIN_SECRET_LEN + 7, 1),
                JoinWireError::Endpoint(EndpointError::Padding),
            ),
        ] {
            assert_eq!(decode_bind_request(HELLO, &body).err(), Some(error));
        }
        let high_slot = decode_bind_request(HELLO, &with(JOIN_SECRET_LEN, u8::MAX));
        assert_eq!(high_slot.expect("the seed judges the slot").slot, u8::MAX);
    }

    #[test]
    fn given_every_decision_when_round_tripping_should_decode_the_same_decision() {
        let mut configured = acceptance(2);
        configured.endpoint = "new.cluster.local:9090".parse().unwrap();
        configured.members[0].endpoint = "seed.cluster.local:9090".parse().unwrap();
        configured.configuration = Some(JoinVoters {
            released_slots: 1,
            formation: vec![1, 2],
            epoch: 7,
            members: configured
                .members
                .iter()
                .rev()
                .map(|member| DirectoryPeer {
                    slot: member.slot,
                    endpoint: member.endpoint.clone(),
                    storage_incarnation: member.storage_incarnation,
                    certificate: Some([member.slot; 32]),
                })
                .collect(),
        });
        for decision in [
            JoinDecision::Pending,
            JoinDecision::Refused(JoinRefusal::Consumed),
            JoinDecision::Refused(JoinRefusal::EndpointMismatch),
            JoinDecision::Refused(JoinRefusal::SlotMismatch { admitted: 31 }),
            JoinDecision::Accepted(acceptance(0)),
            JoinDecision::Accepted(acceptance(MAX_JOIN_MEMBERS)),
            JoinDecision::Accepted(configured),
        ] {
            let body = encode_decision(&decision).expect("encodes");
            assert!(body.len() <= MAX_JOIN_ANSWER_LEN);
            assert_eq!(decode_decision(&body), Ok(decision));
        }
        let mut full = acceptance(MAX_JOIN_MEMBERS);
        let label = "a".repeat(63);
        let longest: ReplicaEndpoint = format!("{label}.{label}.{label}.{}:9090", "b".repeat(61))
            .parse()
            .unwrap();
        for member in &mut full.members {
            member.endpoint = longest.clone();
        }
        full.endpoint = longest;
        let directory = JoinDecision::Accepted(full);
        assert_eq!(
            encode_decision(&directory).expect("encodes").len() + JoinVoters::MAX_LEN,
            MAX_JOIN_ANSWER_LEN
        );
    }

    #[test]
    fn given_each_refusal_when_labeled_should_use_its_stable_name() {
        for (refusal, label) in [
            (JoinRefusal::UnknownOperation, "unknown_operation"),
            (JoinRefusal::SecretMismatch, "secret_mismatch"),
            (JoinRefusal::Consumed, "consumed"),
            (JoinRefusal::Expired, "expired"),
            (JoinRefusal::Cancelled, "cancelled"),
            (JoinRefusal::Unavailable, "unavailable"),
            (JoinRefusal::EndpointMismatch, "endpoint_mismatch"),
            (JoinRefusal::DiskReleased, "disk_released"),
            (JoinRefusal::SlotMismatch { admitted: 3 }, "slot_mismatch"),
        ] {
            assert_eq!(refusal.as_str(), label);
            assert_eq!(refusal.to_string(), label);
        }
    }

    #[test]
    fn given_each_refusal_when_encoding_should_write_its_pinned_bytes() {
        for (refusal, bytes) in [
            (JoinRefusal::UnknownOperation, vec![ANSWER_REFUSED, 1]),
            (JoinRefusal::SecretMismatch, vec![ANSWER_REFUSED, 2]),
            (JoinRefusal::Consumed, vec![ANSWER_REFUSED, 3]),
            (JoinRefusal::Expired, vec![ANSWER_REFUSED, 4]),
            (JoinRefusal::Cancelled, vec![ANSWER_REFUSED, 5]),
            (JoinRefusal::Unavailable, vec![ANSWER_REFUSED, 6]),
            (JoinRefusal::EndpointMismatch, vec![ANSWER_REFUSED, 7]),
            (JoinRefusal::DiskReleased, vec![ANSWER_REFUSED, 9]),
            (
                JoinRefusal::SlotMismatch { admitted: 3 },
                vec![ANSWER_REFUSED, 8, 3],
            ),
        ] {
            assert_eq!(
                encode_decision(&JoinDecision::Refused(refusal)),
                Ok(bytes),
                "{refusal}"
            );
        }
    }

    #[test]
    fn given_malformed_answer_when_decoding_should_return_a_typed_error() {
        let accepted = encode_decision(&JoinDecision::Accepted(acceptance(2))).expect("encodes");
        let with = |index: usize, byte: u8| {
            let mut body = accepted.clone();
            body[index] = byte;
            body
        };
        let truncated = accepted[..accepted.len() - 1].to_vec();
        let mut repeated_second_member =
            encode_decision(&JoinDecision::Accepted(acceptance(3))).expect("encodes");
        repeated_second_member[ACCEPTED_FIXED_LEN + 2 * MEMBER_LEN] = 1;
        let length = |expected, actual| JoinWireError::Length { expected, actual };
        for (body, error) in [
            (vec![9], JoinWireError::AnswerKind(9)),
            (vec![ANSWER_REFUSED, 0], JoinWireError::Refusal(0)),
            (vec![ANSWER_PENDING, 0], length(0, 1)),
            (vec![ANSWER_REFUSED], length(1, 0)),
            (vec![ANSWER_REFUSED, 3, 0], length(0, 1)),
            (vec![ANSWER_REFUSED, REFUSAL_SLOT_MISMATCH], length(1, 0)),
            (
                vec![ANSWER_REFUSED, REFUSAL_SLOT_MISMATCH, 3, 0],
                length(1, 2),
            ),
            (
                vec![ANSWER_REFUSED, REFUSAL_SLOT_MISMATCH, 32],
                JoinWireError::Slot(32),
            ),
            (
                with(ACCEPTED_FIXED_LEN - 1, 33),
                JoinWireError::MemberCount(33),
            ),
            (truncated, JoinWireError::Endpoint(EndpointError::Truncated)),
            (with(1, 32), JoinWireError::Slot(32)),
            (
                with(ACCEPTED_FIXED_LEN + MEMBER_LEN, 0),
                JoinWireError::DuplicateMember(0),
            ),
            (repeated_second_member, JoinWireError::DuplicateMember(1)),
        ] {
            assert_eq!(decode_decision(&body), Err(error), "{body:?}");
        }
        let refused = JoinDecision::Refused(JoinRefusal::SlotMismatch { admitted: 32 });
        assert_eq!(encode_decision(&refused), Err(JoinWireError::Slot(32)));
        let crowded = JoinDecision::Accepted(acceptance(MAX_JOIN_MEMBERS + 1));
        assert_eq!(
            encode_decision(&crowded),
            Err(JoinWireError::MemberCount(u8::MAX))
        );
    }

    #[compio::test]
    async fn given_join_frame_when_read_back_should_verify_and_refuse_oversize_before_reading() {
        let auth = ReplicaAuth::new(b"0123456789abcdef0123456789abcdef");
        let transcript = transcript();
        let mut wire = Vec::new();
        write_join_frame(
            &mut wire,
            &auth,
            &transcript,
            JoinFrameSender::Joiner,
            b"body",
        )
        .await
        .expect("write");
        let read = async |mut bytes: &[u8], sender, max_body| {
            read_join_frame(&mut bytes, &auth, &transcript, sender, max_body).await
        };
        let body = read(&wire, JoinFrameSender::Joiner, MAX_BIND_REQUEST_LEN).await;
        assert_eq!(body.expect("read").as_slice(), b"body");
        let wrong_sender = read(&wire, JoinFrameSender::Seed, 64).await;
        assert!(matches!(wrong_sender, Err(JoinFrameError::Mac)));
        let mut oversized = u32::MAX.to_le_bytes().to_vec();
        oversized.extend_from_slice(&[0; 8]);
        let oversized = read(&oversized, JoinFrameSender::Joiner, 64).await;
        assert!(matches!(
            oversized,
            Err(JoinFrameError::Wire(JoinWireError::TooLong { max: 64, .. }))
        ));
    }
}
