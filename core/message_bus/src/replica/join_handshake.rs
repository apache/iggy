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

//! Both halves of a join link, see [`crate::replica::join`]. The joiner sends
//! its admission secret only after the seed's MAC verified, so a listener
//! without the cluster secret learns nothing it could replay.

use crate::framing;
use crate::installer::replica::exporter_binding;
use crate::replica::auth::{
    self, ChannelBinding, HandshakeStatus, HeartbeatMismatch, HeartbeatTimings, IDENTITY_LEN,
    JoinFrameSender, LinkExtension, LinkPlacement, ReplicaAuth, Transcript,
};
use crate::replica::handshake::{
    CompatibleRelease, MAX_COMPATIBLE_RELEASES, ReplicaHandshakeCtx, ReplicaTlsCtx,
    accepts_identity, build_challenge_message, build_finish_message, reject, with_identity,
    with_timings,
};
use crate::replica::join::{
    JOIN_BLOCK_LEN, JOIN_DIALER_ID, JoinAuthority, JoinDecision, JoinFrameError, JoinHello,
    JoinRefusal, JoinRequest, JoinWireError, MAX_BIND_REQUEST_LEN, MAX_JOIN_ANSWER_LEN,
    decode_bind_request, decode_decision, encode_bind_request, encode_decision, read_join_frame,
    write_join_frame,
};
use crate::replica::preamble::JOIN_PREAMBLE;
use crate::{
    GenericHeader, IggyMessageBus, JOIN_RATE_WINDOW, JoinSlotRefusal, MAX_INFLIGHT_JOINS, Message,
};
use compio::io::compat::AsyncStream;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::TcpStream;
use compio::tls::TlsStream;
use iggy_binary_protocol::{Command, HEADER_SIZE};
use iggy_common::IggyError;
use iggy_common::ReplicaEndpoint;
use rustls::pki_types::ServerName;
use std::io;
#[cfg(test)]
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tracing::{info, warn};

/// A join link has no link placement. Both ends bind these zero values.
const JOIN_PLACEMENT: LinkPlacement = LinkPlacement { links: 0, link: 0 };

/// What a joiner needs to dial a seed. Auth is mandatory.
#[derive(Clone)]
pub struct JoinerCtx {
    /// Cluster id derived from the cluster name; the seed must match it.
    pub cluster_id: u128,
    /// Build identity of this node.
    pub binary_identity: [u8; IDENTITY_LEN],
    /// Releases this one lists in the release compatibility table.
    pub compatible_releases: Rc<[CompatibleRelease]>,
    /// Heartbeat timings the seed must match.
    pub heartbeat: HeartbeatTimings,
    /// MAC keys of the cluster PSK.
    pub auth: Rc<ReplicaAuth>,
    /// Client side of `cluster.tls`, verifying the seed's configured host.
    pub tls: Option<Arc<rustls::ClientConfig>>,
}

/// Why a seed closed a join link without an answer.
#[derive(Debug, Error)]
pub(crate) enum JoinServeError {
    #[error("join link transport failed: {0}")]
    Transport(#[source] IggyError),
    #[error("join handshake refused: {}", .0.as_str())]
    Rejected(HandshakeStatus),
    #[error("join finish MAC did not verify")]
    JoinerMacMismatch,
    #[error(transparent)]
    Frame(#[from] JoinFrameError),
    #[error(transparent)]
    Wire(#[from] JoinWireError),
    #[error("join answer write failed: {0}")]
    Write(#[source] io::Error),
    #[error("replica TLS accept failed: {0}")]
    Tls(#[source] io::Error),
}

/// Why a joiner got no answer from a seed.
#[derive(Debug, Error)]
pub enum JoinRequestError {
    /// Connecting to the seed failed.
    #[error("join link to the seed failed: {0}")]
    Io(#[source] io::Error),
    /// Writing or reading a handshake frame failed.
    #[error("join link transport failed: {0}")]
    Transport(#[source] IggyError),
    /// The whole exchange did not finish within the given time.
    #[error("no answer from the seed within {0:?}")]
    TimedOut(Duration),
    /// The seed sent a reject challenge with this status.
    #[error("seed refused the join handshake: {}", .0.as_str())]
    Rejected(HandshakeStatus),
    /// The heartbeat timings of the seed differ from ours.
    #[error("join link refused: {0}")]
    HeartbeatMismatch(HeartbeatMismatch),
    /// The seed answered with a command other than a challenge.
    #[error("seed answered with an unexpected frame")]
    UnexpectedFrame,
    /// The challenge names another cluster or a build this node does not
    /// accept.
    #[error("seed runs a build or cluster this node does not accept")]
    IncompatibleSeed,
    /// The MAC of the seed did not verify.
    #[error(
        "seed MAC did not verify, so the seed holds another cluster secret or the link was altered"
    )]
    SeedMacMismatch,
    /// Reading or verifying a join frame after the finish failed.
    #[error(transparent)]
    Frame(#[from] JoinFrameError),
    /// The answer of the seed does not decode.
    #[error(transparent)]
    Wire(#[from] JoinWireError),
    /// The TLS handshake with the seed failed.
    #[error("replica TLS connect failed: {0}")]
    Tls(#[source] io::Error),
}

/// Serve the join link `stream` on shard 0 of a seed. Rejections before the
/// challenge reach the joiner, except a hello without a nonce.
async fn serve_join<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    authority: Option<&dyn JoinAuthority>,
    certificate: Option<[u8; 32]>,
    binding: ChannelBinding,
) -> Result<(JoinRequest, JoinDecision), JoinServeError> {
    let cluster_id = ctx.cluster_id;
    let self_id = ctx.self_id;
    let hello_limit = HEADER_SIZE + JOIN_BLOCK_LEN + MAX_COMPATIBLE_RELEASES * IDENTITY_LEN;
    let hello = framing::read_message(stream, hello_limit)
        .await
        .map_err(JoinServeError::Transport)?;
    let header = hello.header();
    if header.command != Command::ReplicaHello {
        return Err(refuse(stream, ctx, HandshakeStatus::UnknownCommand).await);
    }
    if header.cluster != cluster_id {
        return Err(refuse(stream, ctx, HandshakeStatus::ClusterMismatch).await);
    }
    let Ok(join) = JoinHello::decode(hello.body()) else {
        return Err(refuse(stream, ctx, HandshakeStatus::IncompatibleBuild).await);
    };
    let hello_identity = auth::read_identity(&header.reserved_command);
    let Some(link_identity) =
        ctx.link_identity_of_hello(hello_identity, &hello.body()[JOIN_BLOCK_LEN..])
    else {
        return Err(refuse(stream, ctx, HandshakeStatus::IncompatibleBuild).await);
    };
    let timings = HeartbeatTimings::read(&header.reserved_command);
    if let Some(mismatch) = ctx.heartbeat.first_mismatch(timings) {
        warn!(
            operation_id = join.operation_id,
            "refusing join link: {mismatch}"
        );
        let status = HandshakeStatus::HeartbeatMismatch;
        let refusal = build_challenge_message(cluster_id, self_id, status, None);
        // Best effort: the refusal is logged above, and the link closes either way.
        let _: Option<()> = framing::write_message(stream, with_timings(refusal, ctx.heartbeat))
            .await
            .ok();
        return Err(JoinServeError::Rejected(status));
    }
    let Some(auth) = ctx.auth.as_deref() else {
        return Err(refuse(stream, ctx, HandshakeStatus::JoinRequiresAuth).await);
    };
    if !auth::has_nonce(&header.reserved_command) {
        return Err(JoinServeError::Rejected(HandshakeStatus::AuthRequired));
    }

    let nonce_a = auth::random_nonce().map_err(JoinServeError::Transport)?;
    let transcript = Transcript {
        hello_hash: blake3::hash(hello.as_slice()),
        binary_identity: link_identity,
        placement: JOIN_PLACEMENT,
        cluster_id,
        dialer_id: JOIN_DIALER_ID,
        acceptor_id: self_id,
        nonce_d: auth::read_nonce(&header.reserved_command),
        nonce_a,
        binding,
        extension: Some(LinkExtension::Join(join)),
    };
    let mac_a = auth.acceptor_mac(&transcript);
    let status = HandshakeStatus::Ok;
    let challenge = build_challenge_message(cluster_id, self_id, status, Some((&nonce_a, &mac_a)));
    let challenge = with_timings(with_identity(challenge, &link_identity), ctx.heartbeat);
    framing::write_message(stream, challenge)
        .await
        .map_err(JoinServeError::Transport)?;

    let finish = framing::read_message(stream, HEADER_SIZE)
        .await
        .map_err(JoinServeError::Transport)?;
    let finish_header = finish.header();
    if finish_header.command != Command::ReplicaFinish
        || finish_header.cluster != cluster_id
        || finish_header.replica != JOIN_DIALER_ID
        || auth::read_identity(&finish_header.reserved_command) != link_identity
    {
        return Err(JoinServeError::Rejected(HandshakeStatus::UnknownCommand));
    }
    let finish_mac = auth::read_mac(&finish_header.reserved_command);
    if !auth.verify_dialer_mac(&transcript, &finish_mac) {
        return Err(JoinServeError::JoinerMacMismatch);
    }

    let body = read_join_frame(
        stream,
        auth,
        &transcript,
        JoinFrameSender::Joiner,
        MAX_BIND_REQUEST_LEN,
    )
    .await?;
    let request = decode_bind_request(join, &body)?;
    let decision = decide_join(ctx, authority, certificate, &request);
    let answer = encode_decision(&decision)?;
    write_join_frame(stream, auth, &transcript, JoinFrameSender::Seed, &answer)
        .await
        .map_err(JoinServeError::Write)?;
    Ok((request, decision))
}

fn decide_join(
    ctx: &ReplicaHandshakeCtx,
    authority: Option<&dyn JoinAuthority>,
    certificate: Option<[u8; 32]>,
    request: &JoinRequest,
) -> JoinDecision {
    if ctx.tls.as_deref().is_some_and(|tls| {
        !tls.voter_certificates.is_empty()
            && certificate.is_none_or(|presented| {
                tls.voter_certificates
                    .iter()
                    .enumerate()
                    .any(|(slot, pin)| slot != usize::from(request.slot) && *pin == Some(presented))
            })
    }) {
        JoinDecision::Refused(JoinRefusal::Consumed)
    } else {
        authority.map_or(
            JoinDecision::Refused(JoinRefusal::Unavailable),
            |authority| authority.decide(request, certificate),
        )
    }
}

/// Send `status` as a reject challenge and close.
async fn refuse<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    status: HandshakeStatus,
) -> JoinServeError {
    let (cluster_id, self_id) = (ctx.cluster_id, ctx.self_id);
    // `reject` logs the refusal and always fails; the caller needs only the status.
    let _: Option<()> = reject(stream, cluster_id, self_id, JOIN_DIALER_ID, status, true)
        .await
        .ok();
    JoinServeError::Rejected(status)
}

async fn request_join<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &JoinerCtx,
    request: &JoinRequest,
    binding: ChannelBinding,
) -> Result<JoinDecision, JoinRequestError> {
    let nonce_d = auth::random_nonce().map_err(JoinRequestError::Transport)?;
    let join = JoinHello {
        operation_id: request.operation_id,
        storage_incarnation: u128::from(request.storage_incarnation),
    };
    let hello = build_join_hello(ctx, join, &nonce_d);
    let hello_hash = blake3::hash(hello.as_slice());
    framing::write_message(stream, hello)
        .await
        .map_err(JoinRequestError::Transport)?;

    let challenge = framing::read_message(stream, HEADER_SIZE)
        .await
        .map_err(JoinRequestError::Transport)?;
    let header = challenge.header();
    if header.command != Command::ReplicaChallenge {
        return Err(JoinRequestError::UnexpectedFrame);
    }
    let status = auth::read_status(&header.reserved_command);
    let timings = HeartbeatTimings::read(&header.reserved_command);
    if let Some(mismatch) = ctx.heartbeat.first_mismatch(timings)
        && matches!(
            status,
            HandshakeStatus::Ok | HandshakeStatus::HeartbeatMismatch
        )
    {
        return Err(JoinRequestError::HeartbeatMismatch(mismatch));
    }
    if status != HandshakeStatus::Ok {
        return Err(JoinRequestError::Rejected(status));
    }
    let link_identity = auth::read_identity(&header.reserved_command);
    if header.cluster != ctx.cluster_id
        || !accepts_identity(
            &ctx.binary_identity,
            &ctx.compatible_releases,
            &link_identity,
        )
    {
        return Err(JoinRequestError::IncompatibleSeed);
    }
    let transcript = Transcript {
        hello_hash,
        binary_identity: link_identity,
        placement: JOIN_PLACEMENT,
        cluster_id: ctx.cluster_id,
        dialer_id: JOIN_DIALER_ID,
        acceptor_id: header.replica,
        nonce_d,
        nonce_a: auth::read_nonce(&header.reserved_command),
        binding,
        extension: Some(LinkExtension::Join(join)),
    };
    let mac_a = auth::read_mac(&header.reserved_command);
    if !ctx.auth.verify_acceptor_mac(&transcript, &mac_a) {
        return Err(JoinRequestError::SeedMacMismatch);
    }
    let finish = build_finish_message(
        ctx.cluster_id,
        JOIN_DIALER_ID,
        &ctx.auth.dialer_mac(&transcript),
    );
    framing::write_message(stream, with_identity(finish, &link_identity))
        .await
        .map_err(JoinRequestError::Transport)?;
    write_join_frame(
        stream,
        &ctx.auth,
        &transcript,
        JoinFrameSender::Joiner,
        encode_bind_request(request).as_slice(),
    )
    .await
    .map_err(JoinRequestError::Io)?;
    let answer = read_join_frame(
        stream,
        &ctx.auth,
        &transcript,
        JoinFrameSender::Seed,
        MAX_JOIN_ANSWER_LEN,
    )
    .await?;
    Ok(decode_decision(&answer)?)
}

/// Dial `seed`, open a join link and ask it to bind `request`, all within
/// `timeout`. With `cluster.tls` the seed's certificate must name its configured host.
///
/// # Errors
///
/// Returns why no answer arrived.
pub async fn join_seed(
    seed: &ReplicaEndpoint,
    ctx: &JoinerCtx,
    request: &JoinRequest,
    timeout: Duration,
) -> Result<JoinDecision, JoinRequestError> {
    compio::time::timeout(timeout, async {
        let mut stream = crate::resolver::connect(seed, timeout, timeout, || true)
            .await
            .map_err(JoinRequestError::Io)?;
        stream
            .write_all(JOIN_PREAMBLE.to_vec())
            .await
            .0
            .map_err(JoinRequestError::Io)?;
        let Some(client) = ctx.tls.clone() else {
            return request_join(&mut stream, ctx, request, ChannelBinding::Plaintext).await;
        };
        let tls_stream = futures_rustls::TlsConnector::from(client)
            .connect(
                ServerName::try_from(seed.host().to_string()).map_err(|error| {
                    JoinRequestError::Tls(io::Error::new(io::ErrorKind::InvalidInput, error))
                })?,
                Box::pin(AsyncStream::new(stream)),
            )
            .await
            .map_err(JoinRequestError::Tls)?;
        let binding = exporter_binding(tls_stream.get_ref().1)
            .map_err(|error| JoinRequestError::Tls(io::Error::other(error)))?;
        let mut tls_stream = TlsStream::from(tls_stream);
        request_join(&mut tls_stream, ctx, request, binding).await
    })
    .await
    .map_err(|_| JoinRequestError::TimedOut(timeout))?
}

/// Shard 0: serve the join link `stream` by `deadline`, under the join cap.
/// The link is answered here and dropped, never delegated or installed.
pub(crate) async fn serve_join_link(bus: &IggyMessageBus, stream: TcpStream, deadline: Instant) {
    let peer = stream.peer_addr().ok();
    let Some(ctx) = bus.replica_handshake_ctx() else {
        return;
    };
    let _join_slot = match bus.try_acquire_join_slot() {
        Ok(join_slot) => join_slot,
        Err(JoinSlotRefusal::InFlight) => {
            warn!(
                ?peer,
                cap = MAX_INFLIGHT_JOINS,
                "Join link in-flight cap of {MAX_INFLIGHT_JOINS} reached, dropping the inbound join link."
            );
            return;
        }
        Err(JoinSlotRefusal::Rate) => {
            warn!(
                ?peer,
                cap = MAX_INFLIGHT_JOINS,
                window = ?JOIN_RATE_WINDOW,
                "Join link rate limit of {MAX_INFLIGHT_JOINS} per {JOIN_RATE_WINDOW:?} reached, dropping the inbound join link."
            );
            return;
        }
    };
    let authority = bus.join_authority();
    let authority = authority.as_deref();
    let budget = deadline.saturating_duration_since(Instant::now());
    let served = compio::time::timeout(budget, async {
        let mut stream = stream;
        let Some(tls) = ctx.tls.as_deref() else {
            return serve_join(&mut stream, ctx, authority, None, ChannelBinding::Plaintext).await;
        };
        let tls_stream = futures_rustls::TlsAcceptor::from(Arc::clone(&tls.server))
            .accept(Box::pin(AsyncStream::new(stream)))
            .await
            .map_err(JoinServeError::Tls)?;
        let binding = exporter_binding(tls_stream.get_ref().1)
            .map_err(|error| JoinServeError::Tls(io::Error::other(error)))?;
        let certificate =
            ReplicaTlsCtx::certificate_digest(tls_stream.get_ref().1.peer_certificates());
        let mut tls_stream = TlsStream::from(tls_stream);
        serve_join(&mut tls_stream, ctx, authority, certificate, binding).await
    })
    .await;
    match served {
        Ok(Ok((request, decision))) => info!(
            ?peer,
            operation_id = request.operation_id,
            storage_incarnation = %request.storage_incarnation,
            decision = decision_label(&decision),
            "answered join request of operation {}",
            request.operation_id
        ),
        Ok(Err(error)) => warn!(?peer, "join link closed without an answer: {error}"),
        Err(_) => warn!(?peer, "Join link exceeded handshake_grace, closing it."),
    }
}

const fn decision_label(decision: &JoinDecision) -> &'static str {
    match decision {
        JoinDecision::Pending => "pending",
        JoinDecision::Accepted(_) => "accepted",
        JoinDecision::Refused(refusal) => refusal.as_str(),
        JoinDecision::Removed(_) => "removed",
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the compiled release row is short: even `MAX_COMPATIBLE_RELEASES` identities \
              keep the frame under 5 KiB"
)]
fn build_join_hello(
    ctx: &JoinerCtx,
    join: JoinHello,
    nonce_d: &[u8; auth::NONCE_LEN],
) -> Message<GenericHeader> {
    let size = HEADER_SIZE + JOIN_BLOCK_LEN + ctx.compatible_releases.len() * IDENTITY_LEN;
    let mut hello =
        Message::<GenericHeader>::new(size).transmute_header(|_, header: &mut GenericHeader| {
            header.command = Command::ReplicaHello;
            header.cluster = ctx.cluster_id;
            header.replica = JOIN_DIALER_ID;
            header.size = size as u32;
            header.reserved_command[..auth::NONCE_LEN].copy_from_slice(nonce_d);
        });
    let body = &mut hello.as_mut_slice()[HEADER_SIZE..];
    body[..JOIN_BLOCK_LEN].copy_from_slice(&join.encode());
    let (listed, _) = body[JOIN_BLOCK_LEN..].as_chunks_mut::<{ IDENTITY_LEN }>();
    for (identity, release) in listed.iter_mut().zip(ctx.compatible_releases.iter()) {
        *identity = release.identity;
    }
    with_timings(with_identity(hello, &ctx.binary_identity), ctx.heartbeat)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replica::join::JoinAcceptance;

    /// The decision field of the answered join log line, which operators
    /// filter on.
    #[test]
    fn given_join_decisions_when_labelled_should_name_each_decision() {
        let accepted = JoinDecision::Accepted(JoinAcceptance {
            configuration: None,
            slot: 4,
            endpoint: SocketAddr::from(([127, 0, 0, 1], 9004)).try_into().unwrap(),
            directory_revision: 1,
            members: Vec::new(),
        });

        assert_eq!(decision_label(&JoinDecision::Pending), "pending");
        assert_eq!(decision_label(&accepted), "accepted");
        assert_eq!(
            decision_label(&JoinDecision::Refused(JoinRefusal::Expired)),
            "expired"
        );
    }
}
