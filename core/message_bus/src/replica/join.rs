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

use crate::replica::auth::{JoinFrameSender, MAC_LEN, ReplicaAuth, Transcript};
use compio::BufResult;
use compio::buf::{IntoInner, IoBuf};
use compio::io::{AsyncReadExt, AsyncWriteExt};
use iggy_common::StorageIncarnation;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use thiserror::Error;
use zeroize::Zeroizing;

pub const JOIN_SECRET_LEN: usize = 32;
pub const JOIN_BLOCK_LEN: usize = 32;
/// Most members a join answer lists, the cluster size limit.
pub const MAX_JOIN_MEMBERS: usize = 32;
/// Family, 16 address bytes, port.
const ENDPOINT_LEN: usize = 1 + 16 + 2;
/// Secret, slot, endpoint.
pub(crate) const BIND_REQUEST_LEN: usize = JOIN_SECRET_LEN + 1 + ENDPOINT_LEN;
const MEMBER_LEN: usize = 1 + 16 + ENDPOINT_LEN;
const ACCEPTED_FIXED_LEN: usize = 1 + 1 + ENDPOINT_LEN + 8 + 1;
pub(crate) const MAX_JOIN_ANSWER_LEN: usize = ACCEPTED_FIXED_LEN + MAX_JOIN_MEMBERS * MEMBER_LEN;
/// Header replica byte of a join hello and finish. No slot is ever this high.
pub const JOIN_DIALER_ID: u8 = u8::MAX;

const GRANT_VERIFIER_CONTEXT: &str = "apache.iggy join grant v1";
const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;
const ANSWER_PENDING: u8 = 0;
const ANSWER_ACCEPTED: u8 = 1;
const ANSWER_REFUSED: u8 = 2;
const REFUSAL_SLOT_MISMATCH: u8 = 8;
const LENGTH_PREFIX_LEN: usize = size_of::<u32>();

/// An admission secret the cluster stores only as [`Self::verifier`]. Redacted, zeroed on drop.
#[derive(Clone)]
pub struct JoinSecret(Zeroizing<[u8; JOIN_SECRET_LEN]>);

impl JoinSecret {
    #[must_use]
    pub fn new(bytes: [u8; JOIN_SECRET_LEN]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    /// The raw bytes, only for encoding the bind request.
    #[must_use]
    pub fn expose(&self) -> &[u8; JOIN_SECRET_LEN] {
        &self.0
    }

    /// `blake3::derive_key("apache.iggy join grant v1", cluster_id_le || secret)`,
    /// the value an admission operation stores instead of the secret.
    #[must_use]
    pub fn verifier(&self, cluster_id: u128) -> [u8; 32] {
        let mut material = Zeroizing::new([0u8; 16 + JOIN_SECRET_LEN]);
        material[..16].copy_from_slice(&cluster_id.to_le_bytes());
        material[16..].copy_from_slice(self.expose());
        blake3::derive_key(GRANT_VERIFIER_CONTEXT, material.as_slice())
    }

    /// Whether this secret produced `verifier` for `cluster_id`, in constant time.
    #[must_use]
    pub fn matches(&self, cluster_id: u128, verifier: &[u8; 32]) -> bool {
        blake3::Hash::from_bytes(self.verifier(cluster_id)) == blake3::Hash::from_bytes(*verifier)
    }
}

impl fmt::Debug for JoinSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("JoinSecret(<redacted>)")
    }
}

/// The text form of a join secret: 64 hex characters.
impl FromStr for JoinSecret {
    type Err = JoinSecretError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.len() != 2 * JOIN_SECRET_LEN {
            return Err(JoinSecretError::Length(text.len()));
        }
        let mut bytes = Zeroizing::new([0u8; JOIN_SECRET_LEN]);
        let (pairs, _) = text.as_bytes().as_chunks::<2>();
        for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
            let high = hex_digit(*high).ok_or(JoinSecretError::NotHex)?;
            let low = hex_digit(*low).ok_or(JoinSecretError::NotHex)?;
            *byte = (high << 4) | low;
        }
        Ok(Self(bytes))
    }
}

/// Why a configured join secret is not one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum JoinSecretError {
    #[error("a join secret is 64 hex characters, this one has {0}")]
    Length(usize),
    #[error("a join secret is 64 hex characters, this one has another character")]
    NotHex,
}

/// What a joiner asks a seed for, after both handshake MACs verified.
#[derive(Clone, Debug)]
pub struct JoinRequest {
    pub operation_id: u64,
    /// The slot the joiner runs as, its `--replica-id`.
    pub slot: u8,
    pub secret: JoinSecret,
    pub storage_incarnation: StorageIncarnation,
    pub endpoint: SocketAddr,
}

/// A seed's answer to one bind request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinDecision {
    /// The binding is not committed yet. The joiner asks again later.
    Pending,
    Accepted(JoinAcceptance),
    Refused(JoinRefusal),
}

/// A committed binding: the joiner's slot and the directory it joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinAcceptance {
    pub slot: u8,
    pub endpoint: SocketAddr,
    pub directory_revision: u64,
    pub members: Vec<DirectoryMember>,
}

/// One current member of the cluster directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectoryMember {
    pub slot: u8,
    pub storage_incarnation: StorageIncarnation,
    pub endpoint: SocketAddr,
}

/// Why a seed will not bind the joiner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinRefusal {
    UnknownOperation,
    SecretMismatch,
    /// The operation is bound to another storage incarnation.
    Consumed,
    Expired,
    Cancelled,
    /// This seed cannot decide admissions now.
    Unavailable,
    EndpointMismatch,
    /// The operation reserved slot `admitted`, not the joiner's. Nothing was bound.
    SlotMismatch {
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
    fn decide(&self, request: &JoinRequest) -> JoinDecision;
}

/// The fields a join hello body starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinHello {
    pub operation_id: u64,
    pub storage_incarnation: u128,
}

impl JoinHello {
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
    #[error("join frame body is {actual} bytes, expected {expected}")]
    Length { expected: usize, actual: usize },
    #[error("join frame body of {length} bytes exceeds the {max} byte limit")]
    TooLong { length: usize, max: usize },
    #[error("join hello block has nonzero reserved bytes")]
    NonzeroReserved,
    #[error("unknown endpoint address family {0}")]
    AddressFamily(u8),
    #[error("IPv4 endpoint with nonzero padding")]
    AddressPadding,
    #[error("unknown join answer kind {0}")]
    AnswerKind(u8),
    #[error("unknown join refusal {0}")]
    Refusal(u8),
    #[error("join answer lists {0} members, more than the cluster limit")]
    MemberCount(u8),
    #[error("join answer names slot {0}, outside the cluster limit")]
    Slot(u8),
    #[error("join answer lists slot {0} twice")]
    DuplicateMember(u8),
}

#[must_use]
pub(crate) fn encode_bind_request(request: &JoinRequest) -> Zeroizing<[u8; BIND_REQUEST_LEN]> {
    let mut body = Zeroizing::new([0u8; BIND_REQUEST_LEN]);
    body[..JOIN_SECRET_LEN].copy_from_slice(request.secret.expose());
    body[JOIN_SECRET_LEN] = request.slot;
    body[JOIN_SECRET_LEN + 1..].copy_from_slice(&encode_endpoint(request.endpoint));
    body
}

/// The operation and incarnation come from the MAC-covered `hello`. Any slot
/// byte decodes, the seed compares it with the reserved one.
pub(crate) fn decode_bind_request(
    hello: JoinHello,
    body: &[u8],
) -> Result<JoinRequest, JoinWireError> {
    if body.len() != BIND_REQUEST_LEN {
        return Err(JoinWireError::Length {
            expected: BIND_REQUEST_LEN,
            actual: body.len(),
        });
    }
    Ok(JoinRequest {
        operation_id: hello.operation_id,
        slot: body[JOIN_SECRET_LEN],
        secret: JoinSecret::new(array(body)),
        storage_incarnation: StorageIncarnation::from(hello.storage_incarnation),
        endpoint: decode_endpoint(&body[JOIN_SECRET_LEN + 1..])?,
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
        JoinDecision::Accepted(acceptance) => {
            let count = u8::try_from(acceptance.members.len())
                .ok()
                .filter(|&count| usize::from(count) <= MAX_JOIN_MEMBERS)
                .ok_or(JoinWireError::MemberCount(u8::MAX))?;
            let mut body =
                Vec::with_capacity(ACCEPTED_FIXED_LEN + acceptance.members.len() * MEMBER_LEN);
            body.push(ANSWER_ACCEPTED);
            body.push(checked_slot(acceptance.slot)?);
            body.extend_from_slice(&encode_endpoint(acceptance.endpoint));
            body.extend_from_slice(&acceptance.directory_revision.to_le_bytes());
            body.push(count);
            for member in &acceptance.members {
                body.push(checked_slot(member.slot)?);
                body.extend_from_slice(&u128::from(member.storage_incarnation).to_le_bytes());
                body.extend_from_slice(&encode_endpoint(member.endpoint));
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
        ANSWER_ACCEPTED => decode_acceptance(body),
        other => Err(JoinWireError::AnswerKind(other)),
    }
}

fn decode_acceptance(body: &[u8]) -> Result<JoinDecision, JoinWireError> {
    if body.len() < ACCEPTED_FIXED_LEN {
        return Err(JoinWireError::Length {
            expected: ACCEPTED_FIXED_LEN,
            actual: body.len(),
        });
    }
    let slot = checked_slot(body[1])?;
    let endpoint = decode_endpoint(&body[2..2 + ENDPOINT_LEN])?;
    let directory_revision = u64::from_le_bytes(array(&body[2 + ENDPOINT_LEN..10 + ENDPOINT_LEN]));
    let count = body[ACCEPTED_FIXED_LEN - 1];
    if usize::from(count) > MAX_JOIN_MEMBERS {
        return Err(JoinWireError::MemberCount(count));
    }
    let listed = &body[ACCEPTED_FIXED_LEN..];
    exact(listed, usize::from(count) * MEMBER_LEN)?;
    let mut members = Vec::with_capacity(usize::from(count));
    let mut seen = 0u32;
    let (entries, _) = listed.as_chunks::<MEMBER_LEN>();
    for entry in entries {
        let member_slot = checked_slot(entry[0])?;
        if seen & (1 << member_slot) != 0 {
            return Err(JoinWireError::DuplicateMember(member_slot));
        }
        seen |= 1 << member_slot;
        members.push(DirectoryMember {
            slot: member_slot,
            storage_incarnation: StorageIncarnation::from(u128::from_le_bytes(array(
                &entry[1..17],
            ))),
            endpoint: decode_endpoint(&entry[17..])?,
        });
    }
    Ok(JoinDecision::Accepted(JoinAcceptance {
        slot,
        endpoint,
        directory_revision,
        members,
    }))
}

#[allow(clippy::future_not_send)]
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
#[allow(clippy::future_not_send)]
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
    let BufResult(result, frame) = stream.read_exact(frame).await;
    let mut frame = Zeroizing::new(frame.into_inner());
    result.map_err(JoinFrameError::Io)?;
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
    #[error("join frame read failed: {0}")]
    Io(#[source] io::Error),
    #[error(transparent)]
    Wire(#[from] JoinWireError),
    #[error("join frame MAC did not verify")]
    Mac,
}

fn encode_endpoint(endpoint: SocketAddr) -> [u8; ENDPOINT_LEN] {
    let mut bytes = [0u8; ENDPOINT_LEN];
    match endpoint.ip() {
        IpAddr::V4(address) => {
            bytes[0] = FAMILY_V4;
            bytes[1..5].copy_from_slice(&address.octets());
        }
        IpAddr::V6(address) => {
            bytes[0] = FAMILY_V6;
            bytes[1..17].copy_from_slice(&address.octets());
        }
    }
    bytes[17..].copy_from_slice(&endpoint.port().to_le_bytes());
    bytes
}

fn decode_endpoint(bytes: &[u8]) -> Result<SocketAddr, JoinWireError> {
    let port = u16::from_le_bytes([bytes[17], bytes[18]]);
    let ip = match bytes[0] {
        FAMILY_V4 => {
            if bytes[5..17].iter().any(|&byte| byte != 0) {
                return Err(JoinWireError::AddressPadding);
            }
            IpAddr::V4(Ipv4Addr::new(bytes[1], bytes[2], bytes[3], bytes[4]))
        }
        FAMILY_V6 => IpAddr::V6(Ipv6Addr::from(array::<16>(&bytes[1..]))),
        family => return Err(JoinWireError::AddressFamily(family)),
    };
    Ok(SocketAddr::new(ip, port))
}

const fn checked_slot(slot: u8) -> Result<u8, JoinWireError> {
    if slot as usize >= MAX_JOIN_MEMBERS {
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

const fn hex_digit(character: u8) -> Option<u8> {
    match character {
        b'0'..=b'9' => Some(character - b'0'),
        b'a'..=b'f' => Some(character - b'a' + 10),
        b'A'..=b'F' => Some(character - b'A' + 10),
        _ => None,
    }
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

    const SECRET_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const CLUSTER: u128 = 0xCAFE;
    const HELLO: JoinHello = JoinHello {
        operation_id: 41,
        storage_incarnation: 0xfeed_beef,
    };

    fn secret() -> JoinSecret {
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
            slot: 3,
            endpoint: "[2001:db8::9]:8071".parse().expect("endpoint"),
            directory_revision: 12,
            members: (0..members)
                .map(|slot| {
                    let slot = u8::try_from(slot).expect("slot");
                    DirectoryMember {
                        slot,
                        storage_incarnation: StorageIncarnation::from(u128::from(slot) + 100),
                        endpoint: SocketAddr::from(([10, 0, 0, slot], 8071)),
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
            join: Some(HELLO),
            directory: None,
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
        assert_eq!(secret().expose()[31], 0x1f);
        assert_eq!(
            SECRET_HEX[..62].parse::<JoinSecret>().err(),
            Some(JoinSecretError::Length(62))
        );
        let mut wrong = SECRET_HEX.to_owned();
        wrong.replace_range(..1, "g");
        assert_eq!(
            wrong.parse::<JoinSecret>().err(),
            Some(JoinSecretError::NotHex)
        );
    }

    #[test]
    fn given_verifier_when_matching_should_bind_secret_and_cluster() {
        let verifier = secret().verifier(CLUSTER);
        assert!(secret().matches(CLUSTER, &verifier));
        assert!(!secret().matches(CLUSTER + 1, &verifier));
        assert!(!JoinSecret::new([7; JOIN_SECRET_LEN]).matches(CLUSTER, &verifier));
        let mut material = CLUSTER.to_le_bytes().to_vec();
        material.extend_from_slice(secret().expose());
        assert_eq!(
            verifier,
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
        assert_eq!(&encoded[..JOIN_SECRET_LEN], secret().expose());
        assert_eq!(
            &encoded[JOIN_SECRET_LEN..],
            &[
                3, FAMILY_V4, 10, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x87, 0x1f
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
        assert_eq!(decoded.secret.expose(), secret().expose());
        assert_eq!(decoded.endpoint, request().endpoint);
        let with = |index: usize, byte: u8| {
            let mut body = encoded.to_vec();
            body[index] = byte;
            body
        };
        let short = encoded[..BIND_REQUEST_LEN - 1].to_vec();
        let short_error = JoinWireError::Length {
            expected: BIND_REQUEST_LEN,
            actual: BIND_REQUEST_LEN - 1,
        };
        for (body, error) in [
            (short, short_error),
            (
                with(JOIN_SECRET_LEN + 1, 5),
                JoinWireError::AddressFamily(5),
            ),
            (with(JOIN_SECRET_LEN + 7, 1), JoinWireError::AddressPadding),
        ] {
            assert_eq!(decode_bind_request(HELLO, &body).err(), Some(error));
        }
        let high_slot = decode_bind_request(HELLO, &with(JOIN_SECRET_LEN, u8::MAX));
        assert_eq!(high_slot.expect("the seed judges the slot").slot, u8::MAX);
    }

    #[test]
    fn given_every_decision_when_round_tripping_should_decode_the_same_decision() {
        for decision in [
            JoinDecision::Pending,
            JoinDecision::Refused(JoinRefusal::Consumed),
            JoinDecision::Refused(JoinRefusal::EndpointMismatch),
            JoinDecision::Refused(JoinRefusal::SlotMismatch { admitted: 31 }),
            JoinDecision::Accepted(acceptance(0)),
            JoinDecision::Accepted(acceptance(MAX_JOIN_MEMBERS)),
        ] {
            let body = encode_decision(&decision).expect("encodes");
            assert!(body.len() <= MAX_JOIN_ANSWER_LEN);
            assert_eq!(decode_decision(&body), Ok(decision));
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
            (truncated, length(2 * MEMBER_LEN, 2 * MEMBER_LEN - 1)),
            (with(1, 32), JoinWireError::Slot(32)),
            (
                with(ACCEPTED_FIXED_LEN + MEMBER_LEN, 0),
                JoinWireError::DuplicateMember(0),
            ),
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
        let body = read(&wire, JoinFrameSender::Joiner, BIND_REQUEST_LEN).await;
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
