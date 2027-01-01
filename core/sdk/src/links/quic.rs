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

//! One QUIC connection that carries each request on its own stream.
//!
//! A stream carries one request and its reply. So a caller that goes away
//! leaves nothing half read on the connection. The echoed request id must
//! still match before its result can settle that request.

use crate::links::{
    Frame, LateReply, PreDispatchCancel, Reply, committing_cancel_requested, committing_cancelled,
    mark_committing_cancelled,
};
use crate::vsr::{decode_eviction, eviction_reason, peek_command, reply_request_id};
use bytes::Bytes;
use futures_util::future::{AbortHandle, Abortable, BoxFuture};
use iggy_binary_protocol::consensus::{Command, EvictionReason, HEADER_SIZE, RequestHeader};
use iggy_common::IggyError;
use quinn::{
    Connection, ConnectionError, ReadToEndError, RecvStream, SendStream, VarInt, WriteError,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::time::{Instant, timeout_at};
use tracing::{debug, error};

/// The application error code of a connection that the client closes.
const CLIENT_CLOSE_CODE: VarInt = VarInt::from_u32(0);

/// A QUIC connection. Dropping the link closes the connection.
#[derive(Debug)]
pub struct QuicLink {
    connection: Connection,
    no_session_eviction: Arc<AtomicBool>,
    /// A longer reply fails its request.
    response_buffer_size: usize,
    /// Captured at link startup so `ReplyStream::drop` can spawn cancel and
    /// late settlement even when dropped outside a Tokio runtime.
    runtime: tokio::runtime::Handle,
    /// In-flight late-reply tasks keyed by request id so abandoning an
    /// operation cancels its task and releases its QUIC stream and buffer.
    cancelled: Arc<Mutex<HashMap<u64, AbortHandle>>>,
}

impl QuicLink {
    pub(crate) fn no_session_eviction(&self) -> bool {
        self.no_session_eviction.load(Ordering::Acquire)
    }

    pub(crate) fn peer(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    pub(crate) fn new(connection: Connection, response_buffer_size: usize) -> Self {
        Self {
            connection,
            no_session_eviction: Arc::default(),
            response_buffer_size,
            runtime: tokio::runtime::Handle::current(),
            cancelled: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Cancels the late-reply task for an abandoned committing request so its
    /// QUIC stream and partial receive buffer are released immediately.
    pub(crate) fn forget_cancelled(&self, request: u64) {
        let handle = self
            .cancelled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&request);
        if let Some(handle) = handle {
            handle.abort();
        }
    }

    /// Sends `frame` on a new stream and waits for its reply until `deadline`.
    /// `sent` turns true when the stream opens, before the first byte goes
    /// out.
    ///
    /// `NotConnected` means no stream opened, so nothing was sent.
    /// `Disconnected` or an eviction reason means the request may have
    /// reached the server, and no reply came.
    pub(crate) async fn send(
        &self,
        frame: Frame,
        deadline: Instant,
        sent: &mut bool,
        late: Option<LateReply>,
        pre_dispatch_cancel: PreDispatchCancel,
    ) -> Result<Reply, IggyError> {
        let request = frame.header.request;
        let cancellation = frame.header.deferred_cancellation();
        let cancel_unsent = matches!(pre_dispatch_cancel, PreDispatchCancel::Allow)
            && cancellation.is_some()
            && late.is_some();
        if cancel_unsent && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(IggyError::TransientNotAccepted);
        }
        // The send stream lives until the reply is read, as one stream carries both.
        let (mut send_stream, mut recv_stream) = tokio::select! {
            biased;
            () = committing_cancelled(), if cancel_unsent => {
                mark_committing_cancelled();
                return Err(IggyError::TransientNotAccepted);
            }
            streams = self.open_streams(request, deadline) => streams?,
        };
        if cancel_unsent && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(IggyError::TransientNotAccepted);
        }
        *sent = true;
        self.write_request(&mut send_stream, &frame, deadline)
            .await?;
        let response_limit = self.response_limit(&frame);
        // A stopped stream cancels the request and loses its reply, so a committing request
        // whose caller leaves cancels on a new stream and keeps reading this one.
        let (cancel, late) = cancellation.zip(late).unzip();
        let mut reading = ReplyStream {
            link: self,
            request,
            reply: Some(Box::pin(async move {
                recv_stream.read_to_end(response_limit).await
            })),
            cancel,
            late,
        };
        let committing = reading.late.is_some();
        let ReplyStream {
            link,
            reply,
            cancel: pending_cancel,
            ..
        } = &mut reading;
        let connection = &link.connection;
        let Some(reply) = reply.as_mut() else {
            return Err(IggyError::Disconnected);
        };
        let read = timeout_at(deadline, async {
            if committing {
                tokio::select! {
                    biased;
                    read = &mut *reply => return read,
                    () = committing_cancelled() => {
                        mark_committing_cancelled();
                    }
                }
                // The server answers the request once more on its own stream, which settles it.
                if let Some(cancel_header) = pending_cancel.take()
                    && let Err(error) = send_cancel(connection, &cancel_header).await
                {
                    debug!(
                        "Failed to cancel request {request} on {}: {error}",
                        connection.remote_address()
                    );
                }
            }
            reply.await
        })
        .await;
        if read.is_ok() {
            reading.late = None;
        }
        let received = match read {
            Ok(Ok(received)) => received,
            Ok(Err(error)) => {
                error!(
                    "Failed to read the reply to request {request} from {}: {error}",
                    self.connection.remote_address()
                );
                return Err(IggyError::Disconnected);
            }
            Err(_) => {
                error!(
                    "No reply to request {request} from {} before its deadline.",
                    self.connection.remote_address()
                );
                return Err(IggyError::Disconnected);
            }
        };
        decode_reply(
            &self.connection,
            &self.no_session_eviction,
            request,
            received,
        )
    }

    /// Opens the stream pair of request `request` within `deadline`. An error means that no
    /// stream opened.
    async fn open_streams(
        &self,
        request: u64,
        deadline: Instant,
    ) -> Result<(SendStream, RecvStream), IggyError> {
        match timeout_at(deadline, self.connection.open_bi()).await {
            Ok(Ok(streams)) => Ok(streams),
            Ok(Err(error)) => {
                error!(
                    "Failed to open a stream to {} for request {request}: {error}",
                    self.connection.remote_address()
                );
                Err(IggyError::NotConnected)
            }
            Err(_) => {
                error!(
                    "No stream to {} opened for request {request} before its deadline.",
                    self.connection.remote_address()
                );
                Err(IggyError::NotConnected)
            }
        }
    }

    fn response_limit(&self, frame: &Frame) -> usize {
        frame
            .response_body_limit()
            .map_or(self.response_buffer_size, |limit| {
                limit
                    .saturating_add(iggy_binary_protocol::HEADER_SIZE)
                    .min(self.response_buffer_size)
            })
    }

    /// Writes `frame` to `send_stream` and finishes the stream within `deadline`.
    async fn write_request(
        &self,
        send_stream: &mut SendStream,
        frame: &Frame,
        deadline: Instant,
    ) -> Result<(), IggyError> {
        let request = frame.header.request;
        let written = timeout_at(deadline, async {
            send_stream
                .write_all(bytemuck::bytes_of(&frame.header))
                .await?;
            send_stream.write_all(&frame.body).await?;
            send_stream.finish()?;
            Ok::<_, WriteError>(())
        })
        .await;
        match written {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                error!(
                    "Failed to send request {request} to {}: {error}",
                    self.connection.remote_address()
                );
                Err(IggyError::Disconnected)
            }
            Err(_) => {
                error!(
                    "Request {request} did not reach {} before its deadline.",
                    self.connection.remote_address()
                );
                Err(IggyError::Disconnected)
            }
        }
    }

    /// Fails every request on the connection, and the peer learns at once
    /// that the client went away.
    pub(crate) fn close(&self) {
        self.connection.close(CLIENT_CLOSE_CODE, b"");
    }

    /// Returns when the connection closes, for any reason.
    pub(crate) async fn closed(&self) {
        let _: ConnectionError = self.connection.closed().await;
    }
}

/// The reply stream of a request. Dropped while `late` holds the settle callback of a committing
/// request, it sends the cancel on a new stream unless it went out already, and hands the one
/// reply of this stream to the callback.
struct ReplyStream<'a> {
    link: &'a QuicLink,
    request: u64,
    reply: Option<BoxFuture<'static, Result<Vec<u8>, ReadToEndError>>>,
    cancel: Option<RequestHeader>,
    late: Option<LateReply>,
}

struct CancelledCleanup {
    cancelled: Arc<Mutex<HashMap<u64, AbortHandle>>>,
    request: u64,
}

impl Drop for CancelledCleanup {
    fn drop(&mut self) {
        let _: Option<AbortHandle> = self
            .cancelled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.request);
    }
}

impl Drop for ReplyStream<'_> {
    fn drop(&mut self) {
        let (Some(late), Some(reply)) = (self.late.take(), self.reply.take()) else {
            return;
        };
        let connection = self.link.connection.clone();
        let no_session_eviction = Arc::clone(&self.link.no_session_eviction);
        let cancelled = Arc::clone(&self.link.cancelled);
        let request = self.request;
        let cancel = self.cancel.take();
        let (abort_handle, registration) = AbortHandle::new_pair();
        {
            let mut map = cancelled.lock().unwrap_or_else(PoisonError::into_inner);
            let _: Option<AbortHandle> = map.insert(request, abort_handle);
        }
        let cleanup = CancelledCleanup { cancelled, request };
        let task = Abortable::new(
            async move {
                if let Some(cancel) = cancel
                    && let Err(error) = send_cancel(&connection, &cancel).await
                {
                    debug!(
                        "Failed to cancel request {request} on {}: {error}",
                        connection.remote_address()
                    );
                }
                let reply = reply.await.map_or_else(
                    |_| Err(IggyError::Disconnected),
                    |bytes| decode_reply(&connection, &no_session_eviction, request, bytes),
                );
                late(reply);
            },
            registration,
        );
        let _: tokio::task::JoinHandle<()> = self.link.runtime.spawn(async move {
            let _cleanup = cleanup;
            let _: Option<()> = task.await.ok();
        });
    }
}

/// Sends the cancel of a deferred request on a stream of its own, which the server finishes
/// without an answer.
async fn send_cancel(connection: &Connection, cancel: &RequestHeader) -> Result<(), WriteError> {
    let (mut send, _no_answer) = connection
        .open_bi()
        .await
        .map_err(WriteError::ConnectionLost)?;
    send.write_all(bytemuck::bytes_of(cancel)).await?;
    send.finish().map_err(|_| WriteError::ClosedStream)
}

fn decode_reply(
    connection: &Connection,
    no_session_eviction: &AtomicBool,
    request: u64,
    bytes: Vec<u8>,
) -> Result<Reply, IggyError> {
    let Some(&header) = bytes.first_chunk::<HEADER_SIZE>() else {
        connection.close(CLIENT_CLOSE_CODE, b"");
        return Err(IggyError::EmptyResponse);
    };
    if peek_command(&header) == Command::Eviction {
        no_session_eviction.store(
            eviction_reason(&header) == Some(EvictionReason::NoSession),
            Ordering::Release,
        );
        connection.close(CLIENT_CLOSE_CODE, b"");
        return Err(decode_eviction(&header));
    }
    if peek_command(&header) != Command::Reply || reply_request_id(&header) != request {
        connection.close(CLIENT_CLOSE_CODE, b"");
        return Err(IggyError::Disconnected);
    }
    Ok(Reply {
        header,
        body: Bytes::from(bytes).slice(HEADER_SIZE..),
    })
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;
    use crate::links::test_support::{
        CLIENT, LOCALHOST, SERVER_NAME, quic_server, quic_server_with_max_bidi,
        read_request_header, reply, request, request_with_body,
    };
    use crate::links::{CANCEL_COMMITTING, LateReply, Link};
    use iggy_binary_protocol::codes::{CANCEL_DEFERRED_REQUEST_CODE, POLL_MESSAGES_DEFERRED_CODE};
    use iggy_binary_protocol::consensus::{EvictionHeader, EvictionReason, RequestHeader};
    use quinn::{ClientConfig, Endpoint, SendStream};
    use rustls::RootCertStore;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{oneshot, watch};
    use tokio::time::timeout;

    const BOUND_SESSION: u64 = 3;
    const RESPONSE_BUFFER_SIZE: usize = 64 * 1024;
    const TEST_BUDGET: Duration = Duration::from_secs(5);
    const LOST_REPLY_BUDGET: Duration = Duration::from_millis(100);
    /// Larger than the stream window of the peer, so the client still writes
    /// when the peer stops reading.
    const LARGE_REQUEST: usize = 4 * 1024 * 1024;
    const STOP_CODE: VarInt = VarInt::from_u32(1);

    /// The server side of a link. It keeps both endpoints alive.
    struct Peer {
        connection: Connection,
        _server: Endpoint,
        _client: Endpoint,
    }

    impl Peer {
        async fn read_request(&self) -> (SendStream, RequestHeader) {
            let (stream, mut request) = self.connection.accept_bi().await.unwrap();
            let request = request.read_to_end(RESPONSE_BUFFER_SIZE).await.unwrap();
            let header = read_request_header(request.first_chunk::<HEADER_SIZE>().unwrap());
            (stream, header)
        }
    }

    async fn answer(mut stream: SendStream, frame: &[u8]) {
        stream.write_all(frame).await.unwrap();
        stream.finish().unwrap();
    }

    async fn send(link: &QuicLink, frame: Frame, deadline: Instant) -> Result<Reply, IggyError> {
        link.send(frame, deadline, &mut false, None, PreDispatchCancel::Skip)
            .await
    }

    async fn quic_link_with_server(
        server: Endpoint,
        certificate: rustls::pki_types::CertificateDer<'static>,
    ) -> (QuicLink, Peer) {
        let mut roots = RootCertStore::empty();
        roots.add(certificate).unwrap();
        let mut client = Endpoint::client(LOCALHOST).unwrap();
        client.set_default_client_config(
            ClientConfig::with_root_certificates(Arc::new(roots)).unwrap(),
        );
        let address = server.local_addr().unwrap();
        let (connection, accepted) = tokio::join!(
            async { client.connect(address, SERVER_NAME).unwrap().await.unwrap() },
            async { server.accept().await.unwrap().await.unwrap() }
        );
        let peer = Peer {
            connection: accepted,
            _server: server,
            _client: client,
        };
        (QuicLink::new(connection, RESPONSE_BUFFER_SIZE), peer)
    }

    async fn quic_link() -> (QuicLink, Peer) {
        let (server, certificate) = quic_server();
        quic_link_with_server(server, certificate).await
    }

    #[tokio::test]
    async fn given_two_requests_on_one_link_when_replies_arrive_reversed_should_deliver_each_to_its_caller()
     {
        let (link, peer) = quic_link().await;
        let deadline = Instant::now() + TEST_BUDGET;
        let answer_reversed = async {
            let (first_stream, first) = peer.read_request().await;
            let (second_stream, second) = peer.read_request().await;
            for (stream, header) in [(second_stream, second), (first_stream, first)] {
                let body = header.request.to_le_bytes();
                answer(stream, &reply(header.request, &body)).await;
            }
        };

        let (first, second, ()) = timeout(TEST_BUDGET, async {
            tokio::join!(
                send(&link, request(1, BOUND_SESSION), deadline),
                send(&link, request(2, BOUND_SESSION), deadline),
                answer_reversed
            )
        })
        .await
        .unwrap();

        assert_eq!(first.unwrap().body[..], 1u64.to_le_bytes());
        assert_eq!(second.unwrap().body[..], 2u64.to_le_bytes());
    }

    /// The server answers a cancelled committing request once on its own stream, so the link
    /// sends the cancel on a new stream and keeps reading the stream of the request.
    #[tokio::test]
    async fn given_a_committing_deferred_request_when_its_caller_leaves_should_cancel_on_a_new_stream_and_settle_with_its_reply()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut left = false;
        let stream = {
            let sent = link.send_settled(
                frame,
                Instant::now() + TEST_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            );
            tokio::pin!(sent);
            tokio::select! {
                result = &mut sent => panic!("no reply was sent: {result:?}"),
                (stream, header) = peer.read_request() => {
                    assert_eq!(header.request, 1);
                    stream
                }
            }
        };

        let (_, cancel) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        answer(stream, &reply(1, b"stored")).await;
        let settled = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();

        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
        assert_eq!((cancel.request, cancel.session), (1, BOUND_SESSION));
        assert_eq!(settled.unwrap().body[..], *b"stored");
    }

    #[tokio::test]
    async fn given_a_committing_deferred_request_past_its_deadline_when_its_reply_arrives_should_cancel_and_settle()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut left = false;
        let (result, (stream, header)) = tokio::join!(
            link.send_settled(
                frame,
                Instant::now() + LOST_REPLY_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            ),
            peer.read_request()
        );
        assert_eq!(header.request, 1);
        assert_eq!(result.unwrap_err(), IggyError::Disconnected);

        let (_, cancel) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        answer(stream, &reply(1, b"stored")).await;
        let settled = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();

        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
        assert_eq!((cancel.request, cancel.session), (1, BOUND_SESSION));
        assert_eq!(settled.unwrap().body[..], *b"stored");
    }

    #[tokio::test]
    async fn given_a_late_eviction_when_a_committing_poll_times_out_should_close_the_connection() {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut left = false;
        let (result, (stream, _)) = tokio::join!(
            link.send_settled(
                frame,
                Instant::now() + LOST_REPLY_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            ),
            peer.read_request()
        );
        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        let _cancel = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        let eviction = EvictionHeader::new(0, 0, 0, CLIENT, EvictionReason::NoSession);
        answer(stream, bytemuck::bytes_of(&eviction)).await;
        assert!(
            timeout(TEST_BUDGET, late_reply)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        timeout(TEST_BUDGET, link.closed()).await.unwrap();
        assert!(link.no_session_eviction());
    }

    #[tokio::test]
    async fn given_a_committing_deferred_request_when_dropped_outside_a_runtime_should_cancel_and_settle_without_panicking()
     {
        let (link, peer) = quic_link().await;
        let link = Arc::new(Link::Quic(link));
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut sent = Box::pin({
            let link = Arc::clone(&link);
            async move {
                let mut left = false;
                link.send_settled(
                    frame,
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                )
                .await
            }
        });
        let stream = tokio::select! {
            result = &mut sent => panic!("no reply was sent: {result:?}"),
            (stream, header) = peer.read_request() => {
                assert_eq!(header.request, 1);
                stream
            }
        };

        std::thread::spawn(move || drop(sent))
            .join()
            .expect("dropping a QUIC ReplyStream outside a Tokio runtime must not panic");

        let (_, cancel) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        answer(stream, &reply(1, b"stored")).await;
        let settled = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();

        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
        assert_eq!(settled.unwrap().body[..], *b"stored");
    }

    /// A reader that closes cancels its committing request, which ends one that waits on the
    /// server at once, and its caller still takes the one reply.
    #[tokio::test]
    async fn given_a_committing_deferred_request_when_its_reader_closes_should_cancel_on_a_new_stream_and_return_its_reply()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let late: LateReply = Box::new(|_| panic!("the caller takes the reply"));
        let (close, closing) = watch::channel(false);
        let mut left = false;
        let sent = CANCEL_COMMITTING.scope(
            closing,
            link.send_settled(
                frame,
                Instant::now() + TEST_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            ),
        );
        tokio::pin!(sent);
        let stream = tokio::select! {
            result = &mut sent => panic!("no reply was sent: {result:?}"),
            (stream, header) = peer.read_request() => {
                assert_eq!(header.request, 1);
                stream
            }
        };

        close.send_replace(true);
        let cancel = tokio::select! {
            result = &mut sent => panic!("no reply was sent: {result:?}"),
            (_, cancel) = peer.read_request() => cancel,
        };
        answer(stream, &reply(1, b"cancelled")).await;
        let replied = timeout(TEST_BUDGET, sent).await.unwrap();

        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
        assert_eq!((cancel.request, cancel.session), (1, BOUND_SESSION));
        assert_eq!(replied.unwrap().body[..], *b"cancelled");
    }

    #[tokio::test]
    async fn given_a_committing_quic_request_parked_on_open_streams_when_cancelled_should_not_open_or_write_a_stream()
     {
        let (server, certificate) = quic_server_with_max_bidi(1);
        let (link, peer) = quic_link_with_server(server, certificate).await;
        // Occupy the single bidirectional stream slot so the committing poll parks in open_streams.
        let (mut held_send, _held_recv) = link.connection.open_bi().await.unwrap();
        held_send.write_all(b"occupy").await.unwrap();
        let (_peer_send, _peer_recv) = peer.connection.accept_bi().await.unwrap();

        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let late: LateReply = Box::new(|_| panic!("unsent cancelled request must not invoke late"));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut left = false;
        let result = {
            let sent = crate::links::with_committing_cancel(
                cancel_rx,
                Arc::clone(&triggered),
                link.send_settled(
                    frame,
                    Instant::now() + TEST_BUDGET,
                    &mut left,
                    Some(late),
                    PreDispatchCancel::Allow,
                ),
            );
            tokio::pin!(sent);
            assert!(
                timeout(Duration::from_millis(50), &mut sent).await.is_err(),
                "committing QUIC send must park inside open_streams while stream limit is full"
            );
            cancel_tx.send_replace(true);
            timeout(TEST_BUDGET, &mut sent).await.unwrap()
        };
        drop(held_send);

        assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
        assert!(!left, "request must not be marked sent");
        assert!(triggered.load(std::sync::atomic::Ordering::Acquire));
        assert!(
            timeout(Duration::from_millis(50), peer.read_request())
                .await
                .is_err(),
            "no QUIC stream may reach the server after pre-dispatch cancel"
        );
    }

    #[tokio::test]
    async fn given_uncertain_quic_committing_replay_with_skip_pre_dispatch_cancel_when_cancel_is_set_should_still_send()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let late: LateReply = Box::new(|_| panic!("caller receives the reply"));
        let (_cancel_tx, cancel_rx) = watch::channel(true);
        let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut left = false;

        let sent = crate::links::with_committing_cancel(
            cancel_rx,
            Arc::clone(&triggered),
            link.send_settled(
                frame,
                Instant::now() + TEST_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Skip,
            ),
        );
        let respond = async {
            let (stream, header) = peer.read_request().await;
            assert_eq!(header.request, 1);
            answer(stream, &reply(1, b"replayed")).await;
        };
        let (result, ()) = tokio::join!(sent, respond);

        assert!(left);
        assert_eq!(result.unwrap().body[..], *b"replayed");
    }

    #[tokio::test]
    async fn given_a_partial_committing_reply_when_its_caller_leaves_should_keep_the_received_bytes()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut left = false;
        let mut stream = {
            let sent = link.send_settled(
                frame,
                Instant::now() + TEST_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            );
            tokio::pin!(sent);
            let mut stream = tokio::select! {
                result = &mut sent => panic!("no reply was sent: {result:?}"),
                (stream, _) = peer.read_request() => stream,
            };
            stream.write_all(&reply(1, b"stored")).await.unwrap();
            assert!(timeout(LOST_REPLY_BUDGET, &mut sent).await.is_err());
            stream
        };

        let (_, cancel) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());
        stream.finish().unwrap();
        let settled = timeout(TEST_BUDGET, late_reply).await.unwrap().unwrap();
        assert_eq!(settled.unwrap().body[..], *b"stored");
    }

    #[tokio::test]
    async fn given_a_closed_connection_when_sending_should_fail_before_the_send_point() {
        let (link, peer) = quic_link().await;
        peer.connection.close(CLIENT_CLOSE_CODE, b"");
        link.connection.closed().await;

        let result = send(
            &link,
            request(1, BOUND_SESSION),
            Instant::now() + TEST_BUDGET,
        )
        .await;

        assert_eq!(result.unwrap_err(), IggyError::NotConnected);
    }

    #[tokio::test]
    async fn given_a_request_without_a_reply_when_its_deadline_passes_should_keep_the_link() {
        let (link, peer) = quic_link().await;
        let hold_request = async { peer.read_request().await.0 };
        let (lost, _unanswered) = timeout(TEST_BUDGET, async {
            tokio::join!(
                send(
                    &link,
                    request(1, BOUND_SESSION),
                    Instant::now() + LOST_REPLY_BUDGET
                ),
                hold_request
            )
        })
        .await
        .unwrap();
        assert_eq!(lost.unwrap_err(), IggyError::Disconnected);

        let answer_next = async {
            let (stream, header) = peer.read_request().await;
            answer(stream, &reply(header.request, &[])).await;
        };
        let (next, ()) = tokio::join!(
            send(
                &link,
                request(2, BOUND_SESSION),
                Instant::now() + TEST_BUDGET
            ),
            answer_next
        );

        assert!(next.unwrap().body.is_empty());
    }

    #[tokio::test]
    async fn given_a_stream_stopped_while_sending_should_fail_after_the_send_point() {
        let (link, peer) = quic_link().await;
        let large = request_with_body(1, BOUND_SESSION, Bytes::from(vec![0; LARGE_REQUEST]));
        let stop = async {
            let (_, mut request) = peer.connection.accept_bi().await.unwrap();
            let mut header = [0; HEADER_SIZE];
            request.read_exact(&mut header).await.unwrap();
            request.stop(STOP_CODE).unwrap();
        };

        let (result, ()) = timeout(TEST_BUDGET, async {
            tokio::join!(send(&link, large, Instant::now() + TEST_BUDGET), stop)
        })
        .await
        .unwrap();

        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
    }

    #[tokio::test]
    async fn given_an_eviction_when_sent_should_fail_and_close_the_connection() {
        let (link, peer) = quic_link().await;
        let evict = async {
            let (stream, _) = peer.read_request().await;
            let eviction = EvictionHeader::new(0, 0, 0, CLIENT, EvictionReason::StaleClient);
            answer(stream, bytemuck::bytes_of(&eviction)).await;
        };
        let deadline = Instant::now() + TEST_BUDGET;
        let (evicted, ()) = tokio::join!(send(&link, request(1, BOUND_SESSION), deadline), evict);
        assert_eq!(evicted.unwrap_err(), IggyError::StaleClient);

        let after = send(&link, request(2, BOUND_SESSION), deadline).await;

        assert_eq!(after.unwrap_err(), IggyError::NotConnected);
    }

    #[tokio::test]
    async fn given_a_reply_for_another_request_when_received_should_fail_and_close_the_connection()
    {
        let (link, peer) = quic_link().await;
        let mismatched = async {
            let (stream, request) = peer.read_request().await;
            answer(stream, &reply(request.request + 1, &[])).await;
        };
        let deadline = Instant::now() + TEST_BUDGET;

        let (result, ()) =
            tokio::join!(send(&link, request(1, BOUND_SESSION), deadline), mismatched);

        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        assert_eq!(
            send(&link, request(2, BOUND_SESSION), deadline)
                .await
                .unwrap_err(),
            IggyError::NotConnected
        );
    }

    #[tokio::test]
    async fn given_an_abandoned_committing_poll_when_forgotten_should_cancel_the_reply_task_and_stop_the_stream()
     {
        let (link, peer) = quic_link().await;
        let link = Link::Quic(link);
        let mut frame = request(1, BOUND_SESSION);
        frame.header.reserved = POLL_MESSAGES_DEFERRED_CODE.to_le_bytes();
        let (settled, mut late_reply) = oneshot::channel();
        let late: LateReply = Box::new(move |reply| {
            let _ = settled.send(reply);
        });
        let mut left = false;
        let stream = {
            let sent = link.send_settled(
                frame,
                Instant::now() + TEST_BUDGET,
                &mut left,
                Some(late),
                PreDispatchCancel::Allow,
            );
            tokio::pin!(sent);
            let mut stream = tokio::select! {
                result = &mut sent => panic!("no reply was sent: {result:?}"),
                (stream, _) = peer.read_request() => stream,
            };
            stream.write_all(&reply(1, b"partial")).await.unwrap();
            assert!(timeout(LOST_REPLY_BUDGET, &mut sent).await.is_err());
            stream
        };

        let (_, cancel) = timeout(TEST_BUDGET, peer.read_request()).await.unwrap();
        assert_eq!(cancel.reserved, CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes());

        link.forget_cancelled(1);

        let stopped = timeout(TEST_BUDGET, stream.stopped()).await.unwrap();
        assert!(
            stopped.is_ok(),
            "peer send stream must observe STOP_SENDING after abandonment: {stopped:?}"
        );
        assert!(
            matches!(
                late_reply.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            ),
            "abandoned late-reply callback must be dropped without settling"
        );
    }

    #[test]
    fn given_a_dropped_reply_stream_during_runtime_shutdown_should_not_deadlock() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (link, _peer) = runtime.block_on(quic_link());
        let stream = ReplyStream {
            link: &link,
            request: 42,
            reply: Some(Box::pin(std::future::pending())),
            cancel: None,
            late: Some(Box::new(|_| {})),
        };
        // Shut down the runtime before dropping `ReplyStream`, so `runtime.spawn` drops the
        // spawned future (and its `CancelledCleanup`) synchronously inside `ReplyStream::drop`.
        runtime.shutdown_background();
        drop(stream);
        assert!(
            link.cancelled
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );
    }
}
