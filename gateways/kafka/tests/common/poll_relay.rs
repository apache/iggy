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

//! A relay between a bridge and a test `iggy-server` that holds back the polls of some partitions,
//! or every send, or the requests of one kind, or loses a request, as a node does that stops
//! answering, or sends replies slowly or late, as a slow link does.

#![allow(
    dead_code,
    reason = "each test target includes this file through `#[path]` and uses only part of it, \
              and an `expect` is unfulfilled in a target that uses all of it"
)]

use std::mem::offset_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::codes::{
    GET_TOPIC_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
};
use iggy_binary_protocol::consensus::{HEADER_SIZE, Operation, RequestHeader};
use iggy_binary_protocol::requests::messages::{DeferredPollMessagesRequest, PollMessagesRequest};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use iggy_gateway_kafka::bridge::IggyBridgeConfig;

use super::iggy_server::TestServer;

/// Bytes the relay passes back at a time.
const CHUNK: usize = 64 * 1024;

/// A relay in front of a test server for every Iggy connection of one bridge.
///
/// While [`Self::stall`] holds, it keeps each poll of the stalled partitions, and while
/// [`Self::stall_waits`] holds, each of those polls that waits for messages. While
/// [`Self::stall_sends`] holds, it keeps each send of messages, and while
/// [`Self::stall_open_sends`] holds, those on the older connections. While [`Self::stall_reads`]
/// holds a command code, it keeps each read with that code, and while [`Self::stall_writes`] holds
/// an operation, each write of that kind. It sends the kept ones on when their stall ends. Iggy
/// then answers them late, on the connections they came in on. While [`Self::stall_send_replies`]
/// holds, the sends pass, but not their replies, and so do the reads of one kind while
/// [`Self::stall_read_replies`] holds their command code. While [`Self::pace`] holds a rate, it
/// passes replies back at that many bytes a second, and while [`Self::lag`] holds a time, that much
/// later. [`Self::lose_next`] makes it lose one request. It counts the polls and the topic reads
/// that pass, see [`Self::polls`] and [`Self::topic_reads`].
pub struct PollRelay {
    address: String,
    stall: watch::Sender<Stalls>,
    pace: watch::Sender<Option<u64>>,
    lag: watch::Sender<Duration>,
    connections: Arc<AtomicUsize>,
    counts: Arc<Counts>,
}

/// What the relay counts, and the request it loses.
#[derive(Default)]
struct Counts {
    polls: AtomicUsize,
    topic_reads: AtomicUsize,
    kept: AtomicUsize,
    /// The command code of the next request to lose, 0 for none.
    lose: AtomicU32,
}

impl PollRelay {
    /// A relay to `server` that can stall the polls of the `stalled` partitions.
    pub async fn start(server: &TestServer, stalled: &'static [u32]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("relay");
        let address = listener.local_addr().expect("relay address").to_string();
        let upstream = server.test_config().address;
        let (stall, stalls) = watch::channel(Stalls::default());
        let (pace, paces) = watch::channel(None);
        let (lag, lags) = watch::channel(Duration::ZERO);
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::clone(&connections);
        let counts = Arc::new(Counts::default());
        let counted = Arc::clone(&counts);
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                let connection = accepted.fetch_add(1, Ordering::SeqCst);
                let outbound = TcpStream::connect(&upstream).await.expect("upstream");
                let (stalls, paces, lags) = (stalls.clone(), paces.clone(), lags.clone());
                let counted = Arc::clone(&counted);
                tokio::spawn(async move {
                    let (requests, mut replies) = inbound.into_split();
                    let (mut responses, mut writes) = outbound.into_split();
                    let muted = AtomicBool::new(false);
                    let held = (&muted, stalls.clone(), &*counted);
                    let stalls = ((stalled, connection), stalls);
                    tokio::select! {
                        () = pass_requests(requests, &mut writes, stalls, &muted, &counted) => {}
                        () = pass_replies(&mut responses, &mut replies, held, paces, lags) => {}
                    }
                });
            }
        });
        Self {
            address,
            stall,
            pace,
            lag,
            connections,
            counts,
        }
    }

    /// `server`'s bridge config, with every Iggy connection through this relay.
    pub fn config(&self, server: &TestServer) -> IggyBridgeConfig {
        let mut config = server.test_config();
        config.address.clone_from(&self.address);
        // The shared memory link would take the bridge past the relay.
        config.ipc_enabled = false;
        config
    }

    /// Starts or ends the stall of polls. Ending it sends on every poll it kept.
    pub fn stall(&self, stall: bool) {
        let polls = stall.then_some(StalledPolls::All);
        self.stall.send_modify(|stalls| stalls.polls = polls);
    }

    /// Starts or ends the stall of the polls that wait in Iggy for messages. Ending it sends on every
    /// poll it kept.
    pub fn stall_waits(&self, stall: bool) {
        let polls = stall.then_some(StalledPolls::Waiting);
        self.stall.send_modify(|stalls| stalls.polls = polls);
    }

    /// Starts or ends the stall of sends. Ending it sends on every send it kept.
    pub fn stall_sends(&self, stall: bool) {
        let connections = stall.then_some(usize::MAX);
        self.stall.send_modify(|stalls| stalls.sends = connections);
    }

    /// Starts the stall of the sends on the connections that are open now. Those on later ones
    /// pass. [`Self::stall_sends`] ends it.
    pub fn stall_open_sends(&self) {
        let connections = Some(self.connections());
        self.stall.send_modify(|stalls| stalls.sends = connections);
    }

    /// Starts the stall of the reads with the command code `code`, or ends it with `None`. Ending it
    /// sends on every read it kept.
    pub fn stall_reads(&self, code: Option<u32>) {
        self.stall.send_modify(|stalls| stalls.reads = code);
    }

    /// Starts the stall of the writes with the operation `write`, or ends it with `None`. Ending it
    /// sends on every write it kept.
    pub fn stall_writes(&self, write: Option<Operation>) {
        self.stall.send_modify(|stalls| stalls.write = write);
    }

    /// Starts or ends the stall of the replies to sends. A connection that carries a send meanwhile
    /// gets none of its replies. Ending the stall passes every reply it kept.
    pub fn stall_send_replies(&self, stall: bool) {
        self.stall.send_modify(|stalls| stalls.send_replies = stall);
    }

    /// Starts the stall of the replies to the reads with the command code `code`, or ends it with
    /// `None`, as [`Self::stall_send_replies`] does for sends.
    pub fn stall_read_replies(&self, code: Option<u32>) {
        self.stall.send_modify(|stalls| stalls.read_replies = code);
    }

    /// Passes replies back at `bytes_per_second`, or as they come with `None`.
    pub fn pace(&self, bytes_per_second: Option<u64>) {
        self.pace.send_replace(bytes_per_second);
    }

    /// Keeps the replies back for `lag` before it passes them on. The replies that come meanwhile
    /// on a connection wait their turn, so one takes at most twice that.
    pub fn lag(&self, lag: Duration) {
        self.lag.send_replace(lag);
    }

    /// Loses the next request with the command code `code`, so it gets no answer. The requests
    /// after it pass.
    pub fn lose_next(&self, code: u32) {
        self.counts.lose.store(code, Ordering::SeqCst);
    }

    /// Whether the request of [`Self::lose_next`] came and is lost.
    pub fn lost(&self) -> bool {
        self.counts.lose.load(Ordering::SeqCst) == 0
    }

    /// Connections opened through the relay so far.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Polls of messages that came through the relay so far, held back or not. A record wait is a
    /// fetch, not a poll.
    pub fn polls(&self) -> usize {
        self.counts.polls.load(Ordering::SeqCst)
    }

    /// Requests, and chunks of replies, that a stall kept so far, also those that it sent on since.
    pub fn kept(&self) -> usize {
        self.counts.kept.load(Ordering::SeqCst)
    }

    /// Reads of a topic, as a probe of the gateway makes, that came through the relay so far.
    pub fn topic_reads(&self) -> usize {
        self.counts.topic_reads.load(Ordering::SeqCst)
    }
}

/// What the relay holds back.
#[derive(Debug, Clone, Copy, Default)]
struct Stalls {
    /// The polls of the stalled partitions.
    polls: Option<StalledPolls>,
    /// Every send of messages on the first so many connections.
    sends: Option<usize>,
    /// The reads with this command code.
    reads: Option<u32>,
    /// The writes with this operation.
    write: Option<Operation>,
    /// The replies on each connection that carries a send of messages.
    send_replies: bool,
    /// The replies on each connection that carries a read with this command code.
    read_replies: Option<u32>,
}

/// Which polls of the stalled partitions the relay keeps.
#[derive(Debug, Clone, Copy)]
enum StalledPolls {
    All,
    /// Those that wait in Iggy for messages.
    Waiting,
}

impl Stalls {
    /// Whether `frame` waits, on the connection numbered `connection` from 0.
    fn hold(self, frame: &[u8], (stalled, connection): (&[u32], usize)) -> bool {
        let polls = match self.polls {
            None => false,
            Some(StalledPolls::All) => true,
            Some(StalledPolls::Waiting) => waits(frame),
        };
        (polls && polled_partition(frame).is_some_and(|polled| stalled.contains(&polled)))
            || (self
                .sends
                .is_some_and(|connections| connection < connections)
                && is_send(frame))
            || (self.reads.is_some() && self.reads == request_code(frame))
            || self.write.is_some_and(|write| is_write(frame, write))
    }

    /// Whether the replies on the connection of `frame` wait from here on.
    fn mute(self, frame: &[u8]) -> bool {
        (self.send_replies && is_send(frame))
            || (self.read_replies.is_some() && self.read_replies == request_code(frame))
    }

    const fn mutes_nothing(self) -> bool {
        !self.send_replies && self.read_replies.is_none()
    }
}

/// Passes request frames on until a side closes. Keeps each frame that `stalls` holds for the
/// stalled partitions or the connection in `stalled`, and sends the kept ones on, in order, once it
/// no longer does. Sets `muted` before a request whose reply `stalls` holds. Counts each poll and
/// each topic read in `counts`.
async fn pass_requests(
    requests: OwnedReadHalf,
    writes: &mut OwnedWriteHalf,
    (stalled, mut stalls): ((&[u32], usize), watch::Receiver<Stalls>),
    muted: &AtomicBool,
    counts: &Counts,
) {
    // Frames come through a channel, so the end of a stall never wakes the relay mid-frame.
    let (frames, mut incoming) = mpsc::channel(64);
    let reader = tokio::spawn(read_frames(requests, frames));
    let mut kept: Vec<Vec<u8>> = Vec::new();
    loop {
        let frames = tokio::select! {
            frame = incoming.recv() => {
                let Some(frame) = frame else { break };
                if polled_partition(&frame).is_some() {
                    counts.polls.fetch_add(1, Ordering::SeqCst);
                }
                if request_code(&frame) == Some(GET_TOPIC_CODE) {
                    counts.topic_reads.fetch_add(1, Ordering::SeqCst);
                }
                if request_code(&frame).is_some_and(|code| {
                    let taken = counts.lose.compare_exchange(code, 0, Ordering::SeqCst, Ordering::SeqCst);
                    code != 0 && taken.is_ok()
                }) {
                    continue;
                }
                if stalls.borrow().hold(&frame, stalled) {
                    counts.kept.fetch_add(1, Ordering::SeqCst);
                    kept.push(frame);
                    continue;
                }
                vec![frame]
            }
            changed = stalls.changed() => {
                if changed.is_err() {
                    break;
                }
                let now = *stalls.borrow_and_update();
                let (still, released) =
                    std::mem::take(&mut kept).into_iter().partition(|frame| now.hold(frame, stalled));
                kept = still;
                released
            }
        };
        for frame in frames {
            if stalls.borrow().mute(&frame) {
                muted.store(true, Ordering::SeqCst);
            }
            if writes.write_all(&frame).await.is_err() {
                reader.abort();
                return;
            }
        }
    }
    reader.abort();
}

/// Reads whole request frames into `frames` until a side closes.
async fn read_frames(mut requests: OwnedReadHalf, frames: mpsc::Sender<Vec<u8>>) {
    let size_at = offset_of!(RequestHeader, size);
    loop {
        let mut frame = vec![0; HEADER_SIZE];
        if requests.read_exact(&mut frame).await.is_err() {
            return;
        }
        let size = u32::from_le_bytes(frame[size_at..size_at + 4].try_into().expect("4 bytes"));
        frame.resize(usize::try_from(size).expect("a frame size"), 0);
        if requests
            .read_exact(&mut frame[HEADER_SIZE..])
            .await
            .is_err()
            || frames.send(frame).await.is_err()
        {
            return;
        }
    }
}

/// Passes replies back until a side closes, after the time that `lags` holds, at the bytes a second
/// that `paces` holds, if any. While `muted` is set, waits first until `stalls` lets every reply go,
/// and counts what it keeps in `counts`.
async fn pass_replies(
    responses: &mut OwnedReadHalf,
    replies: &mut OwnedWriteHalf,
    (muted, mut stalls, counts): (&AtomicBool, watch::Receiver<Stalls>, &Counts),
    paces: watch::Receiver<Option<u64>>,
    lags: watch::Receiver<Duration>,
) {
    let mut chunk = vec![0; CHUNK];
    loop {
        let read = match responses.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if muted.load(Ordering::SeqCst) {
            counts.kept.fetch_add(1, Ordering::SeqCst);
            if stalls.wait_for(|now| now.mutes_nothing()).await.is_err() {
                return;
            }
            muted.store(false, Ordering::SeqCst);
        }
        let lag = *lags.borrow();
        if !lag.is_zero() {
            tokio::time::sleep(lag).await;
        }
        if replies.write_all(&chunk[..read]).await.is_err() {
            return;
        }
        let pace = *paces.borrow();
        if let Some(bytes_per_second) = pace {
            let read = u64::try_from(read).expect("a chunk size");
            tokio::time::sleep(Duration::from_micros(read * 1_000_000 / bytes_per_second)).await;
        }
    }
}

/// Whether a request frame sends messages.
fn is_send(frame: &[u8]) -> bool {
    is_write(frame, Operation::SendMessages)
}

/// Whether a request frame is a write with the operation `write`.
fn is_write(frame: &[u8], write: Operation) -> bool {
    frame
        .get(offset_of!(RequestHeader, operation))
        .is_some_and(|&operation| operation == write as u8)
}

/// The command code of a request frame that changes nothing, as a read.
fn request_code(frame: &[u8]) -> Option<u32> {
    let header = frame.get(..HEADER_SIZE)?;
    if header[offset_of!(RequestHeader, operation)] != Operation::NonReplicated as u8 {
        return None;
    }
    let code_at = offset_of!(RequestHeader, reserved);
    Some(u32::from_le_bytes(
        header[code_at..code_at + 4].try_into().ok()?,
    ))
}

/// Whether a request frame is a poll that waits for messages.
fn waits(frame: &[u8]) -> bool {
    request_code(frame) == Some(POLL_MESSAGES_DEFERRED_CODE)
        && DeferredPollMessagesRequest::decode(&frame[HEADER_SIZE..])
            .is_ok_and(|(poll, _)| poll.wait_us > 0)
}

/// The partition that a request frame polls, if it is a poll. The SDK sends a poll with options,
/// as the bridge's are, as a deferred poll.
fn polled_partition(frame: &[u8]) -> Option<u32> {
    let body = frame.get(HEADER_SIZE..)?;
    match request_code(frame)? {
        POLL_MESSAGES_CODE => PollMessagesRequest::decode(body).ok()?.0.partition_id,
        POLL_MESSAGES_DEFERRED_CODE => {
            DeferredPollMessagesRequest::decode(body)
                .ok()?
                .0
                .poll
                .partition_id
        }
        _ => None,
    }
}
