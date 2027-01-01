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

//! Connection plumbing shared by the TCP, QUIC and WebSocket clients.

use crate::session_owner::SessionOwner;
use crate::vsr::{decode_reply, encode_request_header};
use bytes::Bytes;
use iggy_binary_protocol::MAX_RECORD_SIZE;
use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, FETCH_MESSAGES_FROM_REPLICA_CODE, POLL_MESSAGES_DEFERRED_CODE,
};
use iggy_binary_protocol::consensus::{HEADER_SIZE, RequestHeader};
use iggy_binary_protocol::requests::messages::{DeferredPollMessagesRequest, FetchMessagesRequest};
use iggy_binary_protocol::responses::messages::FetchMessagesResponse;
use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
#[cfg(test)]
use iggy_common::DiagnosticEvent;
use iggy_common::IggyError;
use iggy_common::transient_retries_off;
use mux::MuxLink;
use quic::QuicLink;
use rustls::crypto::CryptoProvider;
use std::fmt;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit, watch};
use tokio::time::{Instant, sleep, timeout_at};

pub mod connect;
mod dial;
#[cfg(test)]
pub mod fake_cluster;
#[cfg(all(feature = "ipc", target_os = "linux"))]
pub mod ipc;
pub mod mux;
pub mod quic;
mod replicas;

pub use dial::Dialer;
pub use replicas::{ReconnectPolicy, ReplicaLinks, Target};

#[cfg(test)]
pub use crate::diagnostic_events::DIAGNOSTIC_EVENT_CAPACITY as EVENT_CHANNEL_CAPACITY;
pub use crate::diagnostic_events::diagnostic_event_channel as event_channel;

/// The longest that one request waits, from its first attempt to its last
/// reply.
pub const OPERATION_TIMEOUT: Duration = iggy_common::BINARY_OPERATION_TIMEOUT;

/// The pauses between the attempts of one request grow from the base to the
/// cap, see [`backoff`].
pub const RETRY_BACKOFF_BASE: Duration = Duration::from_millis(50);
pub const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(1);

pub fn tls_crypto_provider() -> Result<Arc<CryptoProvider>, IggyError> {
    if CryptoProvider::get_default().is_none() {
        // A concurrent installer may win. Use the process default in either case.
        let _: Option<()> = rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
    }
    CryptoProvider::get_default()
        .cloned()
        .ok_or(IggyError::InvalidConfiguration)
}

/// Takes the one reply of a cancelled committing request, or the error that ended its link.
pub type LateReply = Box<dyn FnOnce(Result<Reply, IggyError>) + Send>;

/// Whether the link may abort a committing deferred request before dispatch when the
/// committing-cancel signal fires. Uncertain replays skip pre-dispatch cancellation so the
/// driver does not mistake them for a fresh refusal and mark a healthy route stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreDispatchCancel {
    Allow,
    Skip,
}

tokio::task_local! {
    /// Turns true when the reader cancels the committing read of this task: at its close, or
    /// for the seek or the offset store of one of its partitions. A committing deferred request
    /// then sends its cancel and still takes its one reply, which tells whether the server
    /// stored.
    pub(crate) static CANCEL_COMMITTING: watch::Receiver<bool>;
    /// Turned true only when cancellation actually prevents dispatch of an unsent committing poll
    /// or sends a server cancel frame for it, so callers can distinguish cancellation from an
    /// independent `TransientNotAccepted` (such as deferred admission timeout or server refusal).
    pub(crate) static CANCEL_TRIGGERED: Arc<AtomicBool>;
    /// Per-consumer share of the client's deferred-request admission limit.
    pub static DEFERRED_CONSUMER_CAPACITY: Arc<Semaphore>;
}

/// Readiness fanout and fetches share the consumer's wire admission limit.
pub struct DeferredLease<'a> {
    _client: SemaphorePermit<'a>,
    _consumer: Option<OwnedSemaphorePermit>,
}

impl<'a> DeferredLease<'a> {
    pub(crate) async fn acquire(
        client: &'a Semaphore,
        deadline: Instant,
        committing: bool,
    ) -> Result<Self, IggyError> {
        if committing && committing_cancel_requested() {
            mark_committing_cancelled();
            // Nothing before this refusal has to wait, so a caller that retries at once would
            // never yield to another task.
            tokio::task::coop::consume_budget().await;
            return Err(IggyError::TransientNotAccepted);
        }
        timeout_at(deadline, async {
            // Queued work from one consumer must not reserve every client slot.
            let consumer = match DEFERRED_CONSUMER_CAPACITY.try_with(Arc::clone) {
                Ok(capacity) => Some(tokio::select! {
                    biased;
                    () = committing_cancelled(), if committing => {
                        mark_committing_cancelled();
                        return Err(IggyError::TransientNotAccepted);
                    }
                    permit = capacity.acquire_owned() => {
                        permit.map_err(|_| IggyError::ClientShutdown)?
                    }
                }),
                Err(_) => None,
            };
            let client = tokio::select! {
                biased;
                () = committing_cancelled(), if committing => {
                    mark_committing_cancelled();
                    return Err(IggyError::TransientNotAccepted);
                }
                permit = client.acquire() => {
                    permit.map_err(|_| IggyError::ClientShutdown)?
                }
            };
            Ok(Self {
                _client: client,
                _consumer: consumer,
            })
        })
        .await
        .map_err(|_| IggyError::TransientNotAccepted)?
    }
}

/// For language bindings: runs `future` under the committing-cancel signal so cancelling a
/// parked committing poll sends its cancel frame and still receives the server's one
/// definitive reply, while `triggered` distinguishes confirmed cancellation from unrelated
/// `TransientNotAccepted` failures.
#[doc(hidden)]
pub fn with_committing_cancel<F: Future>(
    cancel: watch::Receiver<bool>,
    triggered: Arc<AtomicBool>,
    future: F,
) -> impl Future<Output = F::Output> {
    CANCEL_COMMITTING.scope(cancel, CANCEL_TRIGGERED.scope(triggered, future))
}

/// Records that cancellation actually acted on the current committing poll.
pub fn mark_committing_cancelled() {
    let _: Option<()> = CANCEL_TRIGGERED
        .try_with(|flag| {
            flag.store(true, Ordering::Release);
        })
        .ok();
}

/// Resolves once the committing reads of this task are to cancel. Never without the signal.
pub async fn committing_cancelled() {
    let Ok(mut cancel) = CANCEL_COMMITTING.try_with(Clone::clone) else {
        return pending().await;
    };
    if cancel.wait_for(|cancelled| *cancelled).await.is_err() {
        pending::<()>().await;
    }
}

/// Whether the committing reads of this task are to cancel.
pub fn committing_cancel_requested() -> bool {
    CANCEL_COMMITTING
        .try_with(|cancel| *cancel.borrow())
        .unwrap_or(false)
}

/// A connection to one replica.
#[derive(Debug)]
pub enum Link {
    Mux(MuxLink),
    Quic(QuicLink),
}

/// What carries a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// A TCP connection to `peer`, plain or TLS.
    Tcp {
        peer: SocketAddr,
    },
    WebSocket,
    Quic,
    #[cfg_attr(
        not(any(test, all(feature = "ipc", target_os = "linux"))),
        expect(dead_code, reason = "only the ipc feature on Linux opens one")
    )]
    SharedMemory,
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Tcp { .. } => "TCP",
            Self::WebSocket => "WebSocket",
            Self::Quic => "QUIC",
            Self::SharedMemory => "shared memory",
        })
    }
}

impl Link {
    pub(crate) const fn transport(&self) -> Transport {
        match self {
            Self::Mux(link) => link.transport(),
            Self::Quic(_) => Transport::Quic,
        }
    }

    pub(crate) fn no_session_eviction(&self) -> bool {
        match self {
            Self::Mux(link) => link.no_session_eviction(),
            Self::Quic(link) => link.no_session_eviction(),
        }
    }

    /// The address that the connection reached. A name with an address per
    /// node reaches any of them, so only this tells the replica.
    pub(crate) fn peer(&self) -> SocketAddr {
        match self {
            Self::Mux(link) => link.peer(),
            Self::Quic(link) => link.peer(),
        }
    }

    /// Sends `frame` and waits for its reply until `deadline`. `sent` turns
    /// true when the frame can reach the server, and `NotConnected` means
    /// that it cannot have. A frame never leaves at or after its deadline,
    /// because its reply could only time out. A `StaleClient` eviction ends
    /// the frame as `Disconnected`: it removed only the binding of the link,
    /// so the session goes on over a new link.
    pub(crate) async fn send(
        &self,
        frame: Frame,
        deadline: Instant,
        sent: &mut bool,
    ) -> Result<Reply, IggyError> {
        self.send_settled(frame, deadline, sent, None, PreDispatchCancel::Skip)
            .await
            .map_err(|error| {
                if matches!(error, IggyError::StaleClient) {
                    IggyError::Disconnected
                } else {
                    error
                }
            })
    }

    /// [`Self::send`] of a committing deferred request. When its caller leaves after the send,
    /// the link cancels it, and the one reply that the server sends for the cancel goes to
    /// `late`, or the error that ends the link first. A `StaleClient` eviction ends the frame
    /// as `StaleClient`, so its caller can tell a detached session from a lost link.
    pub(crate) async fn send_settled(
        &self,
        frame: Frame,
        deadline: Instant,
        sent: &mut bool,
        late: Option<LateReply>,
        pre_dispatch_cancel: PreDispatchCancel,
    ) -> Result<Reply, IggyError> {
        if Instant::now() >= deadline {
            return Err(IggyError::NotConnected);
        }
        match self {
            Self::Mux(link) => {
                link.send(frame, deadline, sent, late, pre_dispatch_cancel)
                    .await
            }
            Self::Quic(link) => {
                link.send(frame, deadline, sent, late, pre_dispatch_cancel)
                    .await
            }
        }
    }

    /// Returns when the link closes, for any reason.
    pub(crate) async fn closed(&self) {
        match self {
            Self::Mux(link) => link.closed().await,
            Self::Quic(link) => link.closed().await,
        }
    }

    /// Drops any late-reply state held for an abandoned committing request.
    pub(crate) fn forget_cancelled(&self, request: u64) {
        match self {
            Self::Mux(link) => link.forget_cancelled(request),
            Self::Quic(link) => link.forget_cancelled(request),
        }
    }

    /// Fails every request that waits on the link.
    pub(crate) fn close(&self) {
        match self {
            Self::Mux(link) => link.close(),
            Self::Quic(link) => link.close(),
        }
    }

    /// Ends the connection the way its protocol expects. A link that a
    /// request still holds closes at once instead.
    pub(crate) async fn shutdown(link: std::sync::Arc<Self>) {
        match std::sync::Arc::try_unwrap(link) {
            Ok(Self::Mux(link)) => link.shutdown().await,
            Ok(Self::Quic(link)) => link.close(),
            Err(link) => link.close(),
        }
    }
}

/// Sends one request on `link` and decodes its reply, without a retry.
pub async fn exchange(
    session: &SessionOwner,
    link: &Link,
    code: u32,
    body: Bytes,
    deadline: Instant,
) -> Result<Bytes, IggyError> {
    let (header, _) = encode_request_header(&mut *session.session()?, code, &body)?;
    let reply = link
        .send(Frame { header, body }, deadline, &mut false)
        .await?;
    read_reply(session, reply)
}

/// Raises the metadata watermark from `reply` and returns its body, or the
/// refusal that it carries.
pub fn read_reply(session: &SessionOwner, reply: Reply) -> Result<Bytes, IggyError> {
    session.observe_metadata_reply(&reply.header);
    decode_reply(&reply.header, reply.body)
}

/// Whether a request failed because its link went away. Another link, or
/// the same one after a redial, can carry it again. A reply with
/// `StaleClient` is not one: the link stands, but the server no longer
/// attaches it to the session, for example because the session ended.
pub const fn lost_link(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Disconnected | IggyError::EmptyResponse | IggyError::NotConnected
    )
}

/// The full jitter pause before attempt `attempt`: a random time in
/// `[0, min(cap, base * 2^attempt)]`. `draw` is the random fraction of that
/// range, from `[0, 1]`.
pub fn backoff(attempt: u32, base: Duration, cap: Duration, draw: f64) -> Duration {
    let ceiling = 1_u32
        .checked_shl(attempt)
        .and_then(|factor| base.checked_mul(factor))
        .map_or(cap, |pause| pause.min(cap));
    Duration::try_from_secs_f64(ceiling.as_secs_f64() * draw)
        .map_or(Duration::ZERO, |pause| pause.min(ceiling))
}

/// Sleeps the [`backoff`] pause before retry `retry` of a request. Returns
/// false instead if the retry cannot start before `deadline`, or if the caller
/// turned such retries off. `draw` is the random fraction of the pause.
pub async fn pause_before_retry(retry: u32, deadline: Instant, draw: f64) -> bool {
    let pause = backoff(retry, RETRY_BACKOFF_BASE, RETRY_BACKOFF_MAX, draw);
    if transient_retries_off() || Instant::now() + pause >= deadline {
        return false;
    }
    sleep(pause).await;
    // A timer fires on a whole millisecond, so a sleep can end at the
    // deadline.
    Instant::now() < deadline
}

/// A request header and its body. TCP writes them back to back, WebSocket
/// sends them as one message, and QUIC writes them on one stream.
#[derive(Debug, Clone)]
pub struct Frame {
    pub(crate) header: RequestHeader,
    pub(crate) body: Bytes,
}

impl Frame {
    pub(crate) fn response_body_limit(&self) -> Option<usize> {
        let code = u32::from_le_bytes(self.header.reserved[..size_of::<u32>()].try_into().ok()?);
        match code {
            // The server returns a first record above `max_bytes` alone.
            POLL_MESSAGES_DEFERRED_CODE => DeferredPollMessagesRequest::decode_from(&self.body)
                .ok()
                .map(|request| {
                    (request.max_bytes as usize).max(POLL_RESPONSE_HEADER_SIZE + MAX_RECORD_SIZE)
                }),
            FETCH_MESSAGES_CODE | FETCH_MESSAGES_FROM_REPLICA_CODE => {
                FetchMessagesRequest::decode_from(&self.body)
                    .ok()
                    .map(|request| {
                        FetchMessagesResponse::head_size(request.targets.len())
                            + (request.max_bytes as usize).max(MAX_RECORD_SIZE)
                    })
            }
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct Reply {
    pub(crate) header: [u8; HEADER_SIZE],
    pub(crate) body: Bytes,
}

/// Frames and a QUIC server for the tests of the links and the transports.
#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]
pub mod test_support {
    use super::Frame;
    use bytes::Bytes;
    use iggy_binary_protocol::codes::PING_CODE;
    use iggy_binary_protocol::consensus::{
        Command, HEADER_SIZE, Operation, ReplyHeader, RequestHeader,
    };
    use iggy_common::IggyError;
    use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    pub const CLIENT: u128 = 7;
    pub const LOCALHOST: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    /// The buffer of each direction of an in-memory stream.
    pub const DUPLEX_CAPACITY: usize = 64 * 1024;
    pub const SERVER_NAME: &str = "localhost";

    /// A request whose body names its id, so a peer can tell a torn frame.
    pub fn request(id: u64, session: u64) -> Frame {
        request_with_body(id, session, Bytes::copy_from_slice(&id.to_le_bytes()))
    }

    pub fn request_with_body(id: u64, session: u64, body: Bytes) -> Frame {
        let header = RequestHeader::for_request(PING_CODE, CLIENT, id, session, &body).unwrap();
        Frame { header, body }
    }

    pub fn reply(request: u64, body: &[u8]) -> Vec<u8> {
        let header = ReplyHeader {
            command: Command::Reply,
            operation: Operation::NonReplicated,
            client: CLIENT,
            request,
            size: u32::try_from(HEADER_SIZE + body.len()).unwrap(),
            ..Default::default()
        };
        let mut frame = bytemuck::bytes_of(&header).to_vec();
        frame.extend_from_slice(body);
        frame
    }

    /// A reply that refuses the request with the status `error`.
    pub fn refusal(request: u64, error: &IggyError) -> Vec<u8> {
        refusal_in_view(request, error, 0)
    }

    /// [`refusal`] from a replica in `view`.
    pub fn refusal_in_view(request: u64, error: &IggyError, view: u32) -> Vec<u8> {
        let header = ReplyHeader {
            command: Command::Reply,
            operation: Operation::NonReplicated,
            client: CLIENT,
            request,
            size: u32::try_from(HEADER_SIZE).unwrap(),
            status: error.as_code(),
            view,
            ..Default::default()
        };
        bytemuck::bytes_of(&header).to_vec()
    }

    pub fn read_request_header(header: &[u8; HEADER_SIZE]) -> RequestHeader {
        bytemuck::checked::try_pod_read_unaligned(header).unwrap()
    }

    /// A QUIC server on a free local port, and the certificate it presents.
    pub fn quic_server() -> (quinn::Endpoint, CertificateDer<'static>) {
        quic_server_on(LOCALHOST)
    }

    /// A [`quic_server`] limiting concurrent bidirectional streams to `max_bidi`.
    pub fn quic_server_with_max_bidi(max_bidi: u32) -> (quinn::Endpoint, CertificateDer<'static>) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_string()]).unwrap();
        let certificate = certified.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let mut config =
            quinn::ServerConfig::with_single_cert(vec![certificate.clone()], key.into()).unwrap();
        let mut transport = quinn::TransportConfig::default();
        let _ = transport.max_concurrent_bidi_streams(quinn::VarInt::from_u32(max_bidi));
        let _ = config.transport_config(std::sync::Arc::new(transport));
        (
            quinn::Endpoint::server(config, LOCALHOST).unwrap(),
            certificate,
        )
    }

    /// A [`quic_server`] on `address`.
    pub fn quic_server_on(address: SocketAddr) -> (quinn::Endpoint, CertificateDer<'static>) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_string()]).unwrap();
        let certificate = certified.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let config =
            quinn::ServerConfig::with_single_cert(vec![certificate.clone()], key.into()).unwrap();
        (
            quinn::Endpoint::server(config, address).unwrap(),
            certificate,
        )
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::test_support::{DUPLEX_CAPACITY, LOCALHOST, request};
    use super::*;
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    #[test]
    fn given_any_attempt_when_computing_backoff_should_stay_within_full_jitter_bounds() {
        const BASE: Duration = Duration::from_millis(50);
        const CAP: Duration = Duration::from_secs(10);
        const ROUNDING: Duration = Duration::from_nanos(1);
        let ceilings = [
            (0, Duration::from_millis(50)),
            (1, Duration::from_millis(100)),
            (7, Duration::from_millis(6400)),
            (8, CAP),
            (31, CAP),
            (32, CAP),
            (64, CAP),
            (u32::MAX, CAP),
        ];

        for (attempt, ceiling) in ceilings {
            let lowest = backoff(attempt, BASE, CAP, 0.0);
            let highest = backoff(attempt, BASE, CAP, 1.0);
            assert_eq!(lowest, Duration::ZERO, "attempt {attempt}");
            assert!(
                highest <= ceiling && highest + ROUNDING >= ceiling,
                "attempt {attempt}: {highest:?} for {ceiling:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_any_draw_when_pausing_before_a_retry_should_leave_time_for_the_retry() {
        const DRAWS: u32 = 100;
        let mut retries = 0;
        for step in 0..=DRAWS {
            let draw = f64::from(step) / f64::from(DRAWS);
            // Half the first pause, so a draw near one half sleeps to the
            // deadline and a larger draw reaches past it.
            let deadline = Instant::now() + RETRY_BACKOFF_BASE / 2;
            let retry = pause_before_retry(0, deadline, draw).await;
            assert!(Instant::now() <= deadline, "draw {draw}");
            if retry {
                retries += 1;
                assert!(Instant::now() < deadline, "draw {draw}");
            }
        }
        assert!(retries > 0);
    }

    #[tokio::test]
    async fn given_a_passed_deadline_when_sending_should_keep_the_frame_off_the_wire() {
        const BOUND_SESSION: u64 = 3;
        let (client, mut server) = tokio::io::duplex(DUPLEX_CAPACITY);
        let (reader, writer) = tokio::io::split(client);
        let link = Link::Mux(MuxLink::tcp(reader, writer, LOCALHOST));
        let mut sent = false;

        let result = link
            .send(request(1, BOUND_SESSION), Instant::now(), &mut sent)
            .await;

        assert_eq!(result.unwrap_err(), IggyError::NotConnected);
        assert!(!sent);
        Link::shutdown(Arc::new(link)).await;
        let mut written = Vec::new();
        server.read_to_end(&mut written).await.unwrap();
        assert_eq!(written, Vec::<u8>::new());
    }

    #[test]
    fn given_a_full_event_channel_when_publishing_should_drop_the_oldest_event() {
        let (sender, _receiver) = event_channel();
        for _ in 0..EVENT_CHANNEL_CAPACITY {
            sender.try_broadcast(DiagnosticEvent::Disconnected).unwrap();
        }

        assert!(matches!(
            sender.try_broadcast(DiagnosticEvent::SignedIn),
            Ok(Some(DiagnosticEvent::Disconnected))
        ));
    }
}
