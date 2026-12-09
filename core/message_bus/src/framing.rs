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

//! Consensus wire framing for reading/writing `Message<GenericHeader>` over TCP.
//!
//! Wire format: `[256-byte header][optional body]`
//! where `body_len = header.size - HEADER_SIZE`.
//! Header-only messages have `header.size == HEADER_SIZE` (no body).

use compio::BufResult;
use compio::buf::{IntoInner, IoBuf, IoBufMut};
use compio::io::{AsyncReadExt, AsyncWriteExt};
use iggy_binary_protocol::{GenericHeader, HEADER_SIZE, read_size_field};
use iggy_common::IggyError;
use server_common::{MESSAGE_ALIGN, Message, iobuf::Owned};
use tracing::error;

/// Default hard ceiling on a single wire frame. Frames above this are
/// almost certainly a protocol violation or a malicious peer; we drop
/// the connection rather than try to allocate a massive body buffer.
///
/// Equivalent to `MessageBusConfig::default().max_message_size`; kept in
/// sync with the [`crate::MessageBusConfig::default`] impl. Retained as
/// a named const for test ergonomics and for callers that have no
/// `IggyMessageBus` in scope (e.g. standalone handshake helpers).
pub const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Write a consensus message to a stream. Zero-copy: the message's owned
/// buffer is handed straight to `io_uring` as a `Frozen`.
///
/// Used by the handshake and framing test paths. Hot-path bus traffic
/// goes through the per-transport writer task (see
/// [`crate::transports::tcp`]) which batches many messages into a
/// single `writev` instead.
///
/// The trailing `flush` is load-bearing for TLS streams: rustls holds
/// produced ciphertext in its internal buffer until flushed, so without
/// it a handshake frame written here never reaches the wire. On plain
/// TCP the flush is a no-op.
///
/// # Errors
///
/// Returns `IggyError::TcpError` if the write or flush fails.
#[allow(clippy::future_not_send)]
pub async fn write_message<S: AsyncWriteExt>(
    stream: &mut S,
    message: Message<GenericHeader>,
) -> Result<(), IggyError> {
    let buf = message.into_frozen();
    stream
        .write_all(buf)
        .await
        .0
        .map_err(|_| IggyError::TcpError)?;
    stream.flush().await.map_err(|_| IggyError::TcpError)
}

/// Read a consensus message from a stream, rejecting frames whose
/// reported size field exceeds `max_message_size`.
///
/// Reads the 256-byte fixed header first, inspects `header.size` to
/// determine if there's a body, reads the body if present, and
/// constructs a validated `Message<GenericHeader>`.
///
/// Allocation: one `Owned<MESSAGE_ALIGN>` per frame. The header is read
/// into the first `HEADER_SIZE` bytes, then the body is read into the tail
/// of the same buffer. No intermediate reassembly copy.
///
/// # Cancel-safety
///
/// **Not cancel-safe across multi-read frames.** Internally calls
/// `AsyncReadExt::read_exact`, whose loop holds committed bytes in the
/// caller's `Owned<MESSAGE_ALIGN>` across awaits. If the future is
/// dropped after one inner read returned bytes but before the next
/// completes, those bytes are lost with the dropped frame and the
/// stream has already advanced past them. Callers in cancellable
/// contexts (e.g. `select!`) must accept the resulting framing error
/// and tear the connection down.
///
/// Every current caller is a non-cancellable context: the plaintext TCP
/// reader loops with no `select!` (shutdown arrives via the `SHUT_RD`
/// watchdog), QUIC reads one frame per dedicated bidi stream, and the
/// replica handshake is sequential. A pump that must `select!` over the
/// read instead uses its own resumable accumulator; see
/// `transports::tcp_tls::run_pump` and its `TlsPumpState`.
///
/// # Errors
///
/// Returns `IggyError::ConnectionClosed` on EOF.
/// Returns `IggyError::TcpError` on I/O errors.
/// Returns `IggyError::InvalidCommand` if the header fails validation.
#[allow(clippy::future_not_send)]
pub async fn read_message<S: AsyncReadExt>(
    stream: &mut S,
    max_message_size: usize,
) -> Result<Message<GenericHeader>, IggyError> {
    // Stage 1: allocate one `Owned<MESSAGE_ALIGN>` sized for just the
    // header. `Owned` implements `IoBufMut`, so compio writes directly
    // into its backing AVec and advances the length via `SetLen::set_len`.
    let owned = Owned::<MESSAGE_ALIGN>::with_capacity(HEADER_SIZE);
    let BufResult(result, owned) = stream.read_exact(owned).await;
    result.map_err(|e| to_read_error(&e))?;

    let total_size = read_size_field(owned.as_slice()).ok_or(IggyError::InvalidCommand)? as usize;

    if !(HEADER_SIZE..=max_message_size).contains(&total_size) {
        return Err(IggyError::InvalidCommand);
    }

    if total_size == HEADER_SIZE {
        return Message::<GenericHeader>::try_from(owned).map_err(|_| IggyError::InvalidCommand);
    }

    let body_size = total_size - HEADER_SIZE;

    // Stage 2: grow the same `Owned` in place and fill the tail via a
    // slice read. Total allocations for a body frame: ONE. The header
    // buffer takes a whole `MESSAGE_ALIGN` unit, so a frame up to that
    // size grows inside it and a bigger frame reallocs the backing AVec
    // once. The body lands in this `Owned` in one pass. A
    // buffered read half skips the buffer only on an empty buffer and a
    // caller slice of at least one buffer, so a body of one to two buffers
    // crosses the buffer whole.
    let mut owned = owned;
    // The `.map_err` arm is unreachable today: `Owned<MESSAGE_ALIGN>` is
    // the only `IoBufMut` ever fed here, and its `reserve_exact` impl
    // returns `Ok(())` unconditionally (`AVec::reserve_exact` panics on
    // alloc failure rather than returning `Err`, so an OOM aborts the
    // process before this site ever sees a `Result::Err`).
    //
    // We still propagate the result rather than `unwrap`-ing: the
    // `IoBufMut` trait surface defines `NotSupported`, `ReserveFailed`,
    // and `ExactSizeMismatch` variants for other buffer impls, and
    // silently ignoring an `Err` would leave `owned` at header-only
    // capacity and the subsequent `read_exact` would read into an
    // ungrown buffer. No `IggyError::OutOfMemory` variant exists today;
    // `TcpError` is the closest bucket. If a fallible buffer ever
    // replaces `Owned` here, swap to `try_reserve_exact` plus a
    // dedicated error variant.
    IoBufMut::reserve_exact(&mut owned, body_size).map_err(|e| {
        error!(
            ?e,
            body_size, "framing reserve_exact failed; dropping connection"
        );
        IggyError::TcpError
    })?;
    let BufResult(result, slice) = stream
        .read_exact(owned.slice(HEADER_SIZE..total_size))
        .await;
    result.map_err(|e| to_read_error(&e))?;
    let owned = slice.into_inner();

    Message::<GenericHeader>::try_from(owned).map_err(|_| IggyError::InvalidCommand)
}

fn to_read_error(e: &std::io::Error) -> IggyError {
    if e.kind() == std::io::ErrorKind::UnexpectedEof {
        IggyError::ConnectionClosed
    } else {
        IggyError::TcpError
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReplicaReadStats;
    use crate::transports::tcp::{CountingRead, ReadAhead};
    use compio::net::{TcpListener, TcpStream};
    use iggy_binary_protocol::{Command, SIZE_FIELD_OFFSET};
    use std::rc::Rc;

    #[allow(clippy::cast_possible_truncation)]
    fn make_header_only(command: Command) -> Message<GenericHeader> {
        Message::<GenericHeader>::new(HEADER_SIZE).transmute_header(|_, h: &mut GenericHeader| {
            h.command = command;
            h.size = HEADER_SIZE as u32;
        })
    }

    #[allow(clippy::future_not_send)]
    async fn local_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client_res, accept_res) = futures::join!(connect, accept);
        let (server, _) = accept_res.unwrap();
        (client_res.unwrap(), server)
    }

    #[compio::test]
    #[allow(clippy::future_not_send)]
    async fn write_then_read_header_only() {
        let (mut a, mut b) = local_pair().await;
        let msg = make_header_only(Command::Ping);
        write_message(&mut a, msg).await.unwrap();
        let read = read_message(&mut b, MAX_MESSAGE_SIZE).await.unwrap();
        assert_eq!(read.header().command, Command::Ping);
        assert_eq!(read.header().size as usize, HEADER_SIZE);
    }

    #[compio::test]
    #[allow(clippy::future_not_send)]
    async fn read_rejects_oversize_size_field() {
        use compio::io::AsyncWriteExt;
        let (mut a, mut b) = local_pair().await;

        let mut buf = vec![0u8; HEADER_SIZE];
        let bogus = u32::try_from(MAX_MESSAGE_SIZE + 1)
            .unwrap_or(u32::MAX)
            .to_le_bytes();
        buf[SIZE_FIELD_OFFSET..SIZE_FIELD_OFFSET + 4].copy_from_slice(&bogus);
        a.write_all(buf).await.0.unwrap();

        let res = read_message(&mut b, MAX_MESSAGE_SIZE).await;
        assert!(matches!(res, Err(IggyError::InvalidCommand)));
    }

    /// Frames from one write come out whole on an unbuffered stream. Each
    /// lands in the one alignment unit the header was read into, up to a
    /// frame that fills it, and the read still stops at the size from the
    /// header.
    #[compio::test]
    #[allow(clippy::future_not_send, clippy::cast_possible_truncation)]
    async fn read_splits_back_to_back_frames_that_fit_their_block() {
        const FRAME_LENS: [usize; 3] = [624, 1000, MESSAGE_ALIGN];
        let frames: Vec<_> = FRAME_LENS
            .into_iter()
            .zip(1u8..)
            .map(|(frame_len, fill)| {
                let mut msg = Message::<GenericHeader>::new(frame_len).transmute_header(
                    |_, h: &mut GenericHeader| {
                        h.command = Command::Ping;
                        h.size = frame_len as u32;
                    },
                );
                msg.as_mut_slice()[HEADER_SIZE..].fill(fill);
                msg.into_frozen()
            })
            .collect();
        let expected: Vec<Vec<u8>> = frames.iter().map(|frame| frame.to_vec()).collect();

        let (mut a, mut b) = local_pair().await;
        a.write_vectored_all(frames).await.0.unwrap();

        for frame in &expected {
            let read = read_message(&mut b, MAX_MESSAGE_SIZE)
                .await
                .unwrap()
                .into_frozen();
            assert_eq!(read.as_slice(), frame.as_slice());
            assert_eq!(read.backing_capacity(), MESSAGE_ALIGN);
        }
    }

    /// The one place the batching factor is asserted: here the traffic
    /// shape is controlled, so many frames provably land in one socket
    /// read. On a live link the ratio depends on arrival timing.
    #[compio::test]
    #[allow(clippy::future_not_send)]
    async fn buffered_read_batches_many_frames_per_socket_read() {
        const FRAMES: usize = 64;
        const CAPACITY: usize = 64 * 1024;

        let (mut a, b) = local_pair().await;
        let batch: Vec<_> = (0..FRAMES)
            .map(|_| make_header_only(Command::Ping).into_frozen())
            .collect();
        a.write_vectored_all(batch).await.0.unwrap();

        let stats = Rc::new(ReplicaReadStats::default());
        let mut reader = ReadAhead::new(CAPACITY, CountingRead::new(b, Rc::clone(&stats)));
        for _ in 0..FRAMES {
            let read = read_message(&mut reader, MAX_MESSAGE_SIZE).await.unwrap();
            assert_eq!(read.header().command, Command::Ping);
        }

        let reads = stats.take().reads;
        assert!(
            (1..FRAMES as u64 / 8).contains(&reads),
            "{FRAMES} frames of one write cost {reads} reads; unbuffered would cost {FRAMES}"
        );
    }

    /// A frame several times the buffer decodes intact, and does not
    /// cross the buffer in buffer-sized pieces: a read at least one
    /// buffer long goes straight to the socket.
    #[compio::test]
    #[allow(clippy::future_not_send, clippy::cast_possible_truncation)]
    async fn buffered_read_decodes_frame_larger_than_buffer() {
        const CAPACITY: usize = 4 * 1024;
        const MULTIPLE: usize = 8;
        let frame_len = MULTIPLE * CAPACITY;

        let mut msg = Message::<GenericHeader>::new(frame_len).transmute_header(
            |_, h: &mut GenericHeader| {
                h.command = Command::Ping;
                h.size = frame_len as u32;
            },
        );
        for (at, byte) in msg.as_mut_slice()[HEADER_SIZE..].iter_mut().enumerate() {
            *byte = (at % 251) as u8;
        }
        let expected = msg.as_slice().to_vec();

        let (mut a, b) = local_pair().await;
        let stats = Rc::new(ReplicaReadStats::default());
        let mut reader = ReadAhead::new(CAPACITY, CountingRead::new(b, Rc::clone(&stats)));
        write_message(&mut a, msg).await.unwrap();

        let read = read_message(&mut reader, MAX_MESSAGE_SIZE).await.unwrap();
        assert_eq!(read.as_slice(), expected.as_slice());
        let reads = stats.take().reads;
        assert!(
            reads >= 2,
            "a frame {MULTIPLE}x the buffer cannot arrive in one read"
        );
        assert!(
            reads < MULTIPLE as u64,
            "{MULTIPLE} buffers of body cost {reads} reads; copied through the buffer \
             it cannot cost fewer than {MULTIPLE}"
        );
    }

    /// EOF partway through a header stays a closed connection rather than
    /// a framing error once the read half is buffered.
    #[compio::test]
    #[allow(clippy::future_not_send)]
    async fn buffered_read_reports_eof_after_partial_header() {
        use compio::io::AsyncWriteExt;
        let (mut a, b) = local_pair().await;
        a.write_all(vec![0u8; HEADER_SIZE / 2]).await.0.unwrap();
        drop(a);

        let mut reader = ReadAhead::new(
            4 * 1024,
            CountingRead::new(b, Rc::new(ReplicaReadStats::default())),
        );
        let res = read_message(&mut reader, MAX_MESSAGE_SIZE).await;
        assert!(matches!(res, Err(IggyError::ConnectionClosed)));
    }

    #[compio::test]
    #[allow(clippy::future_not_send)]
    async fn read_rejects_undersize_size_field() {
        use compio::io::AsyncWriteExt;
        let (mut a, mut b) = local_pair().await;

        let mut buf = vec![0u8; HEADER_SIZE];
        let undersize = u32::try_from(HEADER_SIZE - 1).unwrap();
        buf[SIZE_FIELD_OFFSET..SIZE_FIELD_OFFSET + 4].copy_from_slice(&undersize.to_le_bytes());
        a.write_all(buf).await.0.unwrap();

        let res = read_message(&mut b, MAX_MESSAGE_SIZE).await;
        assert!(matches!(res, Err(IggyError::InvalidCommand)));
    }
}
