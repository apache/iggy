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

//! TCP relays on the replica-to-replica links of a cluster, so a test can cut
//! one node off from its peers and restore it without root or Docker.
//!
//! Node `from` dials peer `to` at the relay for `(from, to)` instead of the
//! peer's real replica port, and the relay forwards to that port. A link is
//! cut while either of its ends is isolated: it drops its live connections
//! and closes new ones, so both sides see the connection end at once (a
//! reset partition, not a silent drop). A link can also drop one live
//! connection and stay up, the way one of several replica links to a peer
//! fails.
//!
//! Each relay also counts the frames that cross it, so a test can measure the
//! peer traffic of a cluster.
//!
//! A directed link can hold every byte for a one-way delay before it passes
//! it on, so one node hears another late while the other way stays prompt.
//! The bytes of each connection keep their order.

use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener as StdTcpListener};
use std::ops::{Add, Sub};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE, MAX_RECORD_REPLY_SIZE};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info, warn};

use crate::harness::error::TestBinaryError;

const ACCEPT_RETRY_PAUSE: Duration = Duration::from_millis(50);
/// The dialer writes `message_bus::replica::preamble::PREAMBLE_LEN` bytes
/// before its first frame.
const PREAMBLE_LEN: usize = 8;
const COPY_BUFFER_LEN: usize = 64 * 1024;
/// Bytes that one direction of a delayed connection holds before it stops
/// reading, so a destination that reads slowly holds the sender back, as a
/// direct connection does, instead of filling the test process's memory.
const DELAYED_BYTES_MAX: usize = 8 * 1024 * 1024;

pub(super) type PeerFrameFilter = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// The frames that crossed the links from one node to another.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerTraffic {
    /// Replica frames of every command.
    pub frames: u64,
    /// Bytes of those frames, headers included.
    pub bytes: u64,
    /// `Commit` frames.
    pub commit_frames: u64,
    /// Bytes of the `Commit` frames, headers included.
    pub commit_bytes: u64,
    /// `CommitReply` frames.
    pub reply_frames: u64,
    /// Bytes of the `CommitReply` frames, headers included.
    pub reply_bytes: u64,
}

/// The sum of two counts.
impl Add for PeerTraffic {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            frames: self.frames + other.frames,
            bytes: self.bytes + other.bytes,
            commit_frames: self.commit_frames + other.commit_frames,
            commit_bytes: self.commit_bytes + other.commit_bytes,
            reply_frames: self.reply_frames + other.reply_frames,
            reply_bytes: self.reply_bytes + other.reply_bytes,
        }
    }
}

/// The traffic since the `earlier` count.
impl Sub for PeerTraffic {
    type Output = Self;

    fn sub(self, earlier: Self) -> Self {
        Self {
            frames: self.frames - earlier.frames,
            bytes: self.bytes - earlier.bytes,
            commit_frames: self.commit_frames - earlier.commit_frames,
            commit_bytes: self.commit_bytes - earlier.commit_bytes,
            reply_frames: self.reply_frames - earlier.reply_frames,
            reply_bytes: self.reply_bytes - earlier.reply_bytes,
        }
    }
}

/// One relay per ordered pair of nodes, serving on its own thread.
pub struct PeerRelays {
    node_count: usize,
    links: Vec<Link>,
    /// The nodes cut off from their peers. A link is cut iff one of its ends
    /// is in here, so healing one node keeps its links to another isolated
    /// node cut.
    isolated: Mutex<Vec<bool>>,
    /// Dropping it ends the relay thread.
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

struct Link {
    from: usize,
    to: usize,
    address: SocketAddr,
    state: Arc<LinkState>,
}

#[derive(Default)]
struct LinkState {
    filter: Option<PeerFrameFilter>,
    cut: AtomicBool,
    notify: Notify,
    /// Wakes one live connection, which closes.
    drop_one: Notify,
    /// Frames from the dialer to the peer.
    sent: TrafficCounter,
    /// Frames from the peer back to the dialer.
    received: TrafficCounter,
    /// How long each byte from the dialer to the peer waits, in microseconds.
    sent_delay_micros: AtomicU64,
    /// How long each byte from the peer back to the dialer waits, in
    /// microseconds.
    received_delay_micros: AtomicU64,
}

/// The frames of one direction of a link.
#[derive(Default)]
struct TrafficCounter {
    frames: AtomicU64,
    bytes: AtomicU64,
    commit_frames: AtomicU64,
    commit_bytes: AtomicU64,
    reply_frames: AtomicU64,
    reply_bytes: AtomicU64,
}

impl TrafficCounter {
    fn record(&self, command: u8, size: u64) {
        self.frames.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(size, Ordering::Relaxed);
        if command == Command::Commit as u8 {
            self.commit_frames.fetch_add(1, Ordering::Relaxed);
            self.commit_bytes.fetch_add(size, Ordering::Relaxed);
        } else if command == Command::CommitReply as u8 {
            self.reply_frames.fetch_add(1, Ordering::Relaxed);
            self.reply_bytes.fetch_add(size, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> PeerTraffic {
        PeerTraffic {
            frames: self.frames.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            commit_frames: self.commit_frames.load(Ordering::Relaxed),
            commit_bytes: self.commit_bytes.load(Ordering::Relaxed),
            reply_frames: self.reply_frames.load(Ordering::Relaxed),
            reply_bytes: self.reply_bytes.load(Ordering::Relaxed),
        }
    }
}

/// Splits a byte stream into frames by the `size` in each header.
struct FrameCounter {
    skip: usize,
    header: Vec<u8>,
    remaining: usize,
}

impl FrameCounter {
    fn new(skip: usize) -> Self {
        Self {
            skip,
            header: Vec::with_capacity(HEADER_SIZE),
            remaining: 0,
        }
    }

    fn feed(&mut self, mut bytes: &[u8], counter: &TrafficCounter) {
        while !bytes.is_empty() {
            let taken = if self.skip > 0 {
                let taken = self.skip.min(bytes.len());
                self.skip -= taken;
                taken
            } else if self.remaining > 0 {
                let taken = self.remaining.min(bytes.len());
                self.remaining -= taken;
                taken
            } else {
                let taken = (HEADER_SIZE - self.header.len()).min(bytes.len());
                self.header.extend_from_slice(&bytes[..taken]);
                if self.header.len() == HEADER_SIZE {
                    let at = std::mem::offset_of!(GenericHeader, size);
                    let size = u32::from_le_bytes([
                        self.header[at],
                        self.header[at + 1],
                        self.header[at + 2],
                        self.header[at + 3],
                    ]) as usize;
                    let command = self.header[std::mem::offset_of!(GenericHeader, command)];
                    counter.record(command, size as u64);
                    self.remaining = size.saturating_sub(HEADER_SIZE);
                    self.header.clear();
                }
                taken
            };
            bytes = &bytes[taken..];
        }
    }
}

impl PeerRelays {
    /// Binds a relay on `loopback` for every ordered pair of nodes.
    /// `replica_addrs[j]` is the real replica port of node `j`.
    pub(crate) fn bind(
        loopback: IpAddr,
        replica_addrs: &[SocketAddr],
        filter: Option<&PeerFrameFilter>,
    ) -> Result<Self, TestBinaryError> {
        let node_count = replica_addrs.len();
        let pair_count = node_count * node_count.saturating_sub(1);
        let mut links = Vec::with_capacity(pair_count);
        let mut relays = Vec::with_capacity(pair_count);
        for from in 0..node_count {
            for (to, &target) in replica_addrs.iter().enumerate() {
                if from == to {
                    continue;
                }
                let listener = StdTcpListener::bind(SocketAddr::new(loopback, 0))
                    .map_err(TestBinaryError::Io)?;
                listener
                    .set_nonblocking(true)
                    .map_err(TestBinaryError::Io)?;
                let address = listener.local_addr().map_err(TestBinaryError::Io)?;
                let state = Arc::new(LinkState {
                    filter: filter.cloned(),
                    ..LinkState::default()
                });
                relays.push((listener, target, Arc::clone(&state)));
                links.push(Link {
                    from,
                    to,
                    address,
                    state,
                });
            }
        }

        let (shutdown, shutdown_rx) = oneshot::channel();
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(TestBinaryError::Io)?;
        // A runtime of its own: the test's runtime may be blocked for seconds
        // by a kill or a restart, and the harness must relay meanwhile.
        let thread = thread::Builder::new()
            .name("peer-relays".to_string())
            .spawn(move || {
                runtime.block_on(async move {
                    for (listener, target, state) in relays {
                        match TcpListener::from_std(listener) {
                            Ok(listener) => {
                                tokio::spawn(relay(listener, target, state));
                            }
                            Err(error) => warn!(%target, %error, "peer relay listener lost"),
                        }
                    }
                    let _ = shutdown_rx.await;
                });
            })
            .map_err(TestBinaryError::Io)?;

        Ok(Self {
            node_count,
            links,
            isolated: Mutex::new(vec![false; node_count]),
            shutdown: Some(shutdown),
            thread: Some(thread),
        })
    }

    /// The address node `from` dials for peer `to`.
    pub(crate) fn address(&self, from: usize, to: usize) -> Option<SocketAddr> {
        self.links
            .iter()
            .find(|link| link.from == from && link.to == to)
            .map(|link| link.address)
    }

    /// The frames that crossed every link from node `from` to node `to`.
    pub(crate) fn traffic(&self, from: usize, to: usize) -> PeerTraffic {
        self.links
            .iter()
            .filter_map(|link| {
                if link.from == from && link.to == to {
                    Some(link.state.sent.snapshot())
                } else if link.from == to && link.to == from {
                    Some(link.state.received.snapshot())
                } else {
                    None
                }
            })
            .fold(PeerTraffic::default(), Add::add)
    }

    /// Cuts every link to and from `node`.
    pub(crate) fn cut_node(&self, node: usize) -> Result<(), TestBinaryError> {
        self.set_node_links(node, true)
    }

    /// Restores every link to and from `node`.
    pub(crate) fn heal_node(&self, node: usize) -> Result<(), TestBinaryError> {
        self.set_node_links(node, false)
    }

    /// Closes one live connection that node `from` dialed to peer `to`. The
    /// link stays up, so the redial goes through.
    pub(crate) fn drop_connection(&self, from: usize, to: usize) -> Result<(), TestBinaryError> {
        let link = self
            .links
            .iter()
            .find(|link| link.from == from && link.to == to)
            .ok_or(TestBinaryError::MissingServer)?;
        link.state.drop_one.notify_one();
        info!(from, to, "dropped one peer connection");
        Ok(())
    }

    /// Holds every byte that node `from` sends to node `to` for `one_way`
    /// before it passes it on, on the links that either node dialed. Live
    /// connections take it from their next read on. Bytes read before keep
    /// the time they were due, and bytes read later wait behind them, so a
    /// change of the delay keeps the order of each connection and a zero delay
    /// passes bytes on at once only after the queued ones left.
    pub(crate) fn delay(
        &self,
        from: usize,
        to: usize,
        one_way: Duration,
    ) -> Result<(), TestBinaryError> {
        let link = |dialer: usize, peer: usize| {
            self.links
                .iter()
                .find(|link| link.from == dialer && link.to == peer)
                .ok_or(TestBinaryError::MissingServer)
        };
        let (dialed, accepted) = (link(from, to)?, link(to, from)?);
        let micros = u64::try_from(one_way.as_micros()).unwrap_or(u64::MAX);
        dialed
            .state
            .sent_delay_micros
            .store(micros, Ordering::Relaxed);
        accepted
            .state
            .received_delay_micros
            .store(micros, Ordering::Relaxed);
        info!(from, to, ?one_way, "delayed the peer link");
        Ok(())
    }

    fn set_node_links(&self, node: usize, cut: bool) -> Result<(), TestBinaryError> {
        if node >= self.node_count {
            return Err(TestBinaryError::MissingServer);
        }
        // Held across the flag updates, so two concurrent calls cannot leave
        // a link's flag out of step with the set.
        let mut isolated = self.isolated.lock().unwrap_or_else(PoisonError::into_inner);
        isolated[node] = cut;
        for link in self
            .links
            .iter()
            .filter(|link| link.from == node || link.to == node)
        {
            let link_cut = isolated[link.from] || isolated[link.to];
            let was_cut = link.state.cut.swap(link_cut, Ordering::SeqCst);
            if link_cut && !was_cut {
                link.state.notify.notify_waiters();
            }
        }
        if cut {
            info!(node, "cut every peer link of the node");
        } else {
            info!(node, "healed every peer link of the node");
        }
        Ok(())
    }
}

impl Drop for PeerRelays {
    fn drop(&mut self) {
        drop(self.shutdown.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Accepts on one relay and forwards each connection to `target`. A cut link
/// closes what it accepts, so the dialer fails fast and keeps redialing.
async fn relay(listener: TcpListener, target: SocketAddr, state: Arc<LinkState>) {
    loop {
        let (inbound, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                warn!(%target, %error, "peer relay accept failed");
                tokio::time::sleep(ACCEPT_RETRY_PAUSE).await;
                continue;
            }
        };
        if state.cut.load(Ordering::SeqCst) {
            continue;
        }
        let outbound = match TcpStream::connect(target).await {
            Ok(outbound) => outbound,
            Err(error) => {
                debug!(%target, %error, "peer relay cannot reach the target");
                continue;
            }
        };
        let _ = inbound.set_nodelay(true);
        let _ = outbound.set_nodelay(true);
        tokio::spawn(forward(inbound, outbound, Arc::clone(&state)));
    }
}

/// Copies both ways and counts the frames until both sides close, the link is
/// cut or this connection is dropped. The drop on return closes both sockets.
async fn forward(mut inbound: TcpStream, mut outbound: TcpStream, state: Arc<LinkState>) {
    let cut = state.notify.notified();
    tokio::pin!(cut);
    // Register before reading the flag, so a cut between accept and here is
    // seen either as the flag or as the notification.
    cut.as_mut().enable();
    if state.cut.load(Ordering::SeqCst) {
        return;
    }
    let (mut dialer_read, mut dialer_write) = inbound.split();
    let (mut peer_read, mut peer_write) = outbound.split();
    let copy = async {
        tokio::try_join!(
            copy_counted(
                &mut dialer_read,
                &mut peer_write,
                &state.sent,
                PREAMBLE_LEN,
                state.filter.as_ref(),
                &state.sent_delay_micros,
            ),
            copy_counted(
                &mut peer_read,
                &mut dialer_write,
                &state.received,
                0,
                state.filter.as_ref(),
                &state.received_delay_micros,
            ),
        )
    };
    tokio::select! {
        _ = copy => {}
        () = &mut cut => {}
        () = state.drop_one.notified() => {}
    }
}

/// Copies `reader` to `writer` until the end of `reader`, and counts each
/// frame after the first `skip` bytes. Each byte waits for the delay in
/// `delay_micros` when it was read.
async fn copy_counted<R, W>(
    reader: &mut R,
    writer: &mut W,
    counter: &TrafficCounter,
    skip: usize,
    filter: Option<&PeerFrameFilter>,
    delay_micros: &AtomicU64,
) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (sender, receiver) = mpsc::unbounded_channel();
    let line = DelayLine {
        sender,
        delay_micros,
        budget: Arc::new(Semaphore::new(DELAYED_BYTES_MAX)),
    };
    tokio::try_join!(
        read_counted(reader, line, counter, skip, filter),
        write_delayed(writer, receiver),
    )?;
    Ok(())
}

/// Bytes read from one side of a connection, the time they may reach the
/// other side, without a delay whom to tell once they did, and their share of
/// [`DELAYED_BYTES_MAX`], which returns once they are written.
type DelayedBytes = (
    Instant,
    Vec<u8>,
    Option<oneshot::Sender<()>>,
    OwnedSemaphorePermit,
);

/// Hands what one side of a connection sends to the task that writes it to
/// the other side.
struct DelayLine<'a> {
    sender: mpsc::UnboundedSender<DelayedBytes>,
    delay_micros: &'a AtomicU64,
    /// The bytes that this direction may hold, in permits of one byte.
    budget: Arc<Semaphore>,
}

impl DelayLine<'_> {
    /// The time that bytes read now may reach the other side.
    fn due(&self) -> Instant {
        Instant::now() + Duration::from_micros(self.delay_micros.load(Ordering::Relaxed))
    }

    /// Passes `bytes`, read in one part, on as [`Self::pass_after`] does.
    async fn pass(&self, bytes: Vec<u8>) -> io::Result<()> {
        self.pass_after(bytes, None).await
    }

    /// Passes `bytes` on after the delay at the time of the call, and not
    /// before `read_due`, the latest time due of their parts that were read
    /// before. Without a delay it waits until they are written, so a side
    /// that stops reading holds the other back as a direct connection does.
    /// With one it waits while this direction holds [`DELAYED_BYTES_MAX`]. A
    /// piece larger than that takes the whole budget.
    async fn pass_after(&self, mut bytes: Vec<u8>, read_due: Option<Instant>) -> io::Result<()> {
        // Before the wait for room: a delay change must leave the bytes that
        // were read before it alone.
        let delay = Duration::from_micros(self.delay_micros.load(Ordering::Relaxed));
        let due_now = Instant::now() + delay;
        let due = read_due.map_or(due_now, |read_due| read_due.max(due_now));
        // A frame buffer keeps the allocation of a larger frame that the
        // filter dropped before it, and the queue holds all of it.
        bytes.shrink_to_fit();
        let permits = u32::try_from(bytes.capacity().min(DELAYED_BYTES_MAX)).unwrap_or(u32::MAX);
        let held = Arc::clone(&self.budget)
            .acquire_many_owned(permits)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        let (written, ack) = if delay.is_zero() {
            let (written, ack) = oneshot::channel();
            (Some(written), Some(ack))
        } else {
            (None, None)
        };
        self.sender
            .send((due, bytes, written, held))
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        if let Some(ack) = ack {
            ack.await
                .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        }
        Ok(())
    }
}

/// Writes what the delay line passes on, each piece once it is due and in
/// the order it was read, and closes `writer` after the last one.
async fn write_delayed<W>(
    writer: &mut W,
    mut receiver: mpsc::UnboundedReceiver<DelayedBytes>,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    while let Some((due, bytes, written, held)) = receiver.recv().await {
        // The timer rounds a deadline up to the next millisecond, so bytes
        // that are due already would wait for it.
        if due > Instant::now() {
            sleep_until(due).await;
        }
        writer.write_all(&bytes).await?;
        drop(held);
        if let Some(written) = written {
            let _ = written.send(());
        }
    }
    writer.shutdown().await
}

/// Reads `reader` to its end and passes it to `line`, counting each frame
/// after the first `skip` bytes and leaving out the frames that `filter`
/// drops.
async fn read_counted<R>(
    reader: &mut R,
    line: DelayLine<'_>,
    counter: &TrafficCounter,
    skip: usize,
    filter: Option<&PeerFrameFilter>,
) -> io::Result<()>
where
    R: AsyncRead + Unpin,
{
    if let Some(filter) = filter {
        let mut preamble = [0; PREAMBLE_LEN];
        if skip > 0 {
            let read_due = read_exact_due(reader, &mut preamble[..skip], &line).await?;
            line.pass_after(preamble[..skip].to_vec(), read_due).await?;
        }
        let mut frame = vec![0; HEADER_SIZE];
        loop {
            // A frame passes on whole, once the last of its parts is due.
            let header_due = match read_exact_due(reader, &mut frame[..HEADER_SIZE], &line).await {
                Ok(due) => due,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error),
            };
            let at = std::mem::offset_of!(GenericHeader, size);
            let size =
                u32::from_le_bytes(frame[at..at + 4].try_into().expect("frame header")) as usize;
            if !(HEADER_SIZE..=MAX_RECORD_REPLY_SIZE).contains(&size) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid replica frame size",
                ));
            }
            frame.resize(size, 0);
            let body_due = read_exact_due(reader, &mut frame[HEADER_SIZE..], &line).await?;
            if filter(&frame) {
                counter.record(
                    frame[std::mem::offset_of!(GenericHeader, command)],
                    size as u64,
                );
                line.pass_after(
                    std::mem::replace(&mut frame, vec![0; HEADER_SIZE]),
                    header_due.max(body_due),
                )
                .await?;
            }
        }
    }
    let mut frames = FrameCounter::new(skip);
    let mut buffer = vec![0; COPY_BUFFER_LEN];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        frames.feed(&buffer[..read], counter);
        line.pass(buffer[..read].to_vec()).await?;
    }
}

/// Fills `buffer` from `reader` as `read_exact` does, and returns the latest
/// time that `line` gave a part of it as the part was read. `None` for an
/// empty buffer.
async fn read_exact_due<R>(
    reader: &mut R,
    buffer: &mut [u8],
    line: &DelayLine<'_>,
) -> io::Result<Option<Instant>>
where
    R: AsyncRead + Unpin,
{
    let mut due = None;
    let mut filled = 0;
    while filled < buffer.len() {
        let read = reader.read(&mut buffer[filled..]).await?;
        if read == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        filled += read;
        due = due.max(Some(line.due()));
    }
    Ok(due)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{Semaphore, mpsc};
    use tokio::time::{Instant, timeout};

    use super::{
        DELAYED_BYTES_MAX, DelayLine, FrameCounter, PREAMBLE_LEN, PeerFrameFilter, PeerRelays,
        TrafficCounter, read_counted, write_delayed,
    };
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};

    const PROMPTLY: Duration = Duration::from_secs(5);
    const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    async fn echo_server() -> SocketAddr {
        let listener = TcpListener::bind(SocketAddr::new(LOOPBACK, 0))
            .await
            .expect("bind the echo server");
        let address = listener.local_addr().expect("echo server address");
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.expect("accept an echo client");
                tokio::spawn(async move {
                    let (mut reader, mut writer) = stream.split();
                    let _ = tokio::io::copy(&mut reader, &mut writer).await;
                });
            }
        });
        address
    }

    /// Accepts connections and never reads from them.
    async fn stalled_server() -> SocketAddr {
        let listener = TcpListener::bind(SocketAddr::new(LOOPBACK, 0))
            .await
            .expect("bind the stalled server");
        let address = listener.local_addr().expect("stalled server address");
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept a client");
                tokio::spawn(async move {
                    let _open = stream;
                    std::future::pending::<()>().await;
                });
            }
        });
        address
    }

    async fn connect(relays: &PeerRelays, from: usize, to: usize) -> TcpStream {
        let address = relays.address(from, to).expect("a relay for the pair");
        timeout(PROMPTLY, TcpStream::connect(address))
            .await
            .expect("connect within the timeout")
            .expect("connect through the relay")
    }

    async fn echo_round_trip(stream: &mut TcpStream, payload: &[u8]) {
        stream.write_all(payload).await.expect("write the payload");
        let mut echoed = vec![0; payload.len()];
        timeout(PROMPTLY, stream.read_exact(&mut echoed))
            .await
            .expect("read within the timeout")
            .expect("read the echo");
        assert_eq!(echoed, payload);
    }

    /// Ok(0) is an orderly close, Err a reset: both end the connection.
    async fn ends_promptly(stream: &mut TcpStream) {
        let mut buffer = [0; 16];
        let read = timeout(PROMPTLY, stream.read(&mut buffer))
            .await
            .expect("the connection ends within the timeout");
        assert!(
            matches!(read, Ok(0) | Err(_)),
            "the connection stayed open: {read:?}"
        );
    }

    fn frame(command: Command, size: usize) -> Vec<u8> {
        let mut frame = vec![0u8; size];
        let at = std::mem::offset_of!(GenericHeader, size);
        frame[at..at + 4].copy_from_slice(&u32::try_from(size).unwrap().to_le_bytes());
        frame[std::mem::offset_of!(GenericHeader, command)] = command as u8;
        frame
    }

    #[test]
    fn given_frames_split_across_reads_when_counted_should_count_each_frame() {
        let mut stream = vec![0xAB; PREAMBLE_LEN];
        stream.extend(frame(Command::Commit, HEADER_SIZE + 80));
        stream.extend(frame(Command::CommitReply, HEADER_SIZE + 32));
        stream.extend(frame(Command::Prepare, HEADER_SIZE));
        let counter = TrafficCounter::default();
        let mut frames = FrameCounter::new(PREAMBLE_LEN);

        for chunk in stream.chunks(7) {
            frames.feed(chunk, &counter);
        }

        let traffic = counter.snapshot();
        assert_eq!(traffic.frames, 3);
        assert_eq!(traffic.bytes, (stream.len() - PREAMBLE_LEN) as u64);
        assert_eq!((traffic.commit_frames, traffic.commit_bytes), (1, 336));
        assert_eq!((traffic.reply_frames, traffic.reply_bytes), (1, 288));
    }

    #[tokio::test]
    async fn given_relay_when_client_writes_should_forward_both_ways() {
        let echo = echo_server().await;
        let relays = PeerRelays::bind(LOOPBACK, &[echo, echo], None).expect("bind the relays");
        assert!(relays.address(0, 0).is_none());

        let mut stream = connect(&relays, 0, 1).await;
        echo_round_trip(&mut stream, b"ping").await;
        let mut reverse = connect(&relays, 1, 0).await;
        echo_round_trip(&mut reverse, b"pong").await;
    }

    #[tokio::test]
    async fn given_cut_node_when_links_are_used_should_drop_and_refuse_until_healed() {
        let echo = echo_server().await;
        let relays =
            PeerRelays::bind(LOOPBACK, &[echo, echo, echo], None).expect("bind the relays");

        let mut live = connect(&relays, 0, 1).await;
        echo_round_trip(&mut live, b"before").await;
        let mut untouched = connect(&relays, 0, 2).await;

        relays.cut_node(1).expect("cut node 1");
        relays.cut_node(1).expect("cutting twice is harmless");
        ends_promptly(&mut live).await;
        let mut refused = connect(&relays, 2, 1).await;
        ends_promptly(&mut refused).await;
        echo_round_trip(&mut untouched, b"other link").await;

        relays.heal_node(1).expect("heal node 1");
        let mut healed = connect(&relays, 0, 1).await;
        echo_round_trip(&mut healed, b"after").await;

        assert!(relays.cut_node(3).is_err());
    }

    #[tokio::test]
    async fn given_two_connections_when_one_is_dropped_should_keep_the_other_and_the_link() {
        let echo = echo_server().await;
        let relays = PeerRelays::bind(LOOPBACK, &[echo, echo], None).expect("bind the relays");
        let mut first = connect(&relays, 0, 1).await;
        echo_round_trip(&mut first, b"first").await;
        let mut second = connect(&relays, 0, 1).await;
        echo_round_trip(&mut second, b"second").await;

        relays.drop_connection(0, 1).expect("drop one connection");
        let first_ended = timeout(PROMPTLY, async {
            tokio::select! {
                () = ends_promptly(&mut first) => true,
                () = ends_promptly(&mut second) => false,
            }
        })
        .await
        .expect("one connection ends");
        let survivor = if first_ended { &mut second } else { &mut first };
        echo_round_trip(survivor, b"still up").await;
        let mut redialed = connect(&relays, 0, 1).await;
        echo_round_trip(&mut redialed, b"link up").await;

        assert!(relays.drop_connection(0, 2).is_err());
    }

    #[tokio::test]
    async fn given_a_delayed_link_when_bytes_cross_it_should_hold_only_that_direction_in_order() {
        const ONE_WAY: Duration = Duration::from_millis(300);
        let echo = echo_server().await;
        let relays =
            PeerRelays::bind(LOOPBACK, &[echo, echo, echo], None).expect("bind the relays");
        let mut dialed = connect(&relays, 0, 1).await;
        let mut accepted = connect(&relays, 1, 0).await;
        let mut other = connect(&relays, 0, 2).await;
        relays
            .delay(0, 1, ONE_WAY)
            .expect("delay the link from node 0 to node 1");

        let started = Instant::now();
        for piece in [b"first".as_slice(), b"second", b"third"] {
            dialed.write_all(piece).await.expect("write a piece");
        }
        let mut echoed = [0; 16];
        timeout(PROMPTLY, dialed.read_exact(&mut echoed))
            .await
            .expect("read within the timeout")
            .expect("read the echo");
        assert_eq!(&echoed, b"firstsecondthird");
        assert!(started.elapsed() >= ONE_WAY);

        let started = Instant::now();
        echo_round_trip(&mut accepted, b"from node 1").await;
        assert!(
            started.elapsed() >= ONE_WAY,
            "the echo goes from node 0 to node 1"
        );

        let started = Instant::now();
        echo_round_trip(&mut other, b"another link").await;
        assert!(started.elapsed() < ONE_WAY);

        relays
            .delay(0, 1, Duration::ZERO)
            .expect("remove the delay");
        let started = Instant::now();
        echo_round_trip(&mut dialed, b"prompt again").await;
        assert!(started.elapsed() < ONE_WAY);

        assert!(relays.delay(0, 0, ONE_WAY).is_err());
        assert!(relays.delay(0, 3, ONE_WAY).is_err());
    }

    #[tokio::test]
    async fn given_a_delayed_link_when_the_destination_stops_reading_should_hold_the_sender_back() {
        const ONE_WAY: Duration = Duration::from_millis(10);
        const SENT_LEN: usize = 8 * DELAYED_BYTES_MAX;
        const STALL_WINDOW: Duration = Duration::from_secs(2);
        let stalled = stalled_server().await;
        let relays =
            PeerRelays::bind(LOOPBACK, &[stalled, stalled], None).expect("bind the relays");
        let mut dialed = connect(&relays, 0, 1).await;
        relays
            .delay(0, 1, ONE_WAY)
            .expect("delay the link from node 0 to node 1");

        let sent = timeout(STALL_WINDOW, dialed.write_all(&vec![0; SENT_LEN])).await;

        assert!(
            sent.is_err(),
            "the relay read every byte for a destination that reads none"
        );
    }

    #[tokio::test]
    async fn given_two_isolated_nodes_when_one_is_healed_should_keep_the_other_cut() {
        let echo = echo_server().await;
        let relays =
            PeerRelays::bind(LOOPBACK, &[echo, echo, echo], None).expect("bind the relays");

        relays.cut_node(1).expect("cut node 1");
        relays.cut_node(2).expect("cut node 2");
        relays.heal_node(1).expect("heal node 1");

        for (from, to) in [(1, 2), (2, 1), (0, 2), (2, 0)] {
            let mut refused = connect(&relays, from, to).await;
            ends_promptly(&mut refused).await;
        }
        let mut healed = connect(&relays, 0, 1).await;
        echo_round_trip(&mut healed, b"node 1 is back").await;
        let mut reverse = connect(&relays, 1, 0).await;
        echo_round_trip(&mut reverse, b"both ways").await;

        relays.heal_node(2).expect("heal node 2");
        let mut restored = connect(&relays, 1, 2).await;
        echo_round_trip(&mut restored, b"all healed").await;
    }

    #[tokio::test]
    async fn given_a_large_dropped_frame_when_a_small_frame_follows_should_queue_only_the_small_one()
     {
        const DROPPED_LEN: usize = 1024 * 1024;
        const KEPT_LEN: usize = HEADER_SIZE + 16;
        let mut stream = frame(Command::Prepare, DROPPED_LEN);
        stream.extend(frame(Command::Commit, KEPT_LEN));
        let filter: PeerFrameFilter = Arc::new(|frame| frame.len() < DROPPED_LEN);
        let delay_micros = AtomicU64::new(1_000_000);
        let budget = Arc::new(Semaphore::new(DELAYED_BYTES_MAX));
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let line = DelayLine {
            sender,
            delay_micros: &delay_micros,
            budget: Arc::clone(&budget),
        };

        read_counted(
            &mut stream.as_slice(),
            line,
            &TrafficCounter::default(),
            0,
            Some(&filter),
        )
        .await
        .expect("read the stream");

        let (_, kept, _, _held) = receiver.recv().await.expect("the small frame is queued");
        assert!(receiver.recv().await.is_none());
        assert_eq!(kept.len(), KEPT_LEN);
        assert!(
            kept.capacity() < DROPPED_LEN,
            "the queued frame holds {} bytes",
            kept.capacity()
        );
        assert!(DELAYED_BYTES_MAX - budget.available_permits() >= kept.capacity());
    }

    #[tokio::test]
    async fn given_a_full_delay_queue_when_the_delay_changes_should_keep_the_delay_of_bytes_read_before()
     {
        const READ_DELAY: Duration = Duration::from_millis(10);
        const CHANGED_DELAY: Duration = Duration::from_secs(3600);
        let delay_micros = AtomicU64::new(u64::try_from(READ_DELAY.as_micros()).unwrap());
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let line = DelayLine {
            sender,
            delay_micros: &delay_micros,
            budget: Arc::new(Semaphore::new(DELAYED_BYTES_MAX)),
        };
        line.pass(vec![0; DELAYED_BYTES_MAX])
            .await
            .expect("queue a full budget");
        let read_at = Instant::now();
        let mut waiting = std::pin::pin!(line.pass(vec![1]));
        assert!(
            timeout(READ_DELAY, &mut waiting).await.is_err(),
            "the full queue holds the next piece back"
        );

        delay_micros.store(
            u64::try_from(CHANGED_DELAY.as_micros()).unwrap(),
            Ordering::Relaxed,
        );
        drop(receiver.recv().await.expect("the full budget is queued"));
        waiting.await.expect("pass the next piece");

        let (due, bytes, ..) = receiver.recv().await.expect("the next piece is queued");
        assert_eq!(bytes, [1]);
        assert!(
            due < read_at + PROMPTLY,
            "the piece read before the change waits {:?} more",
            due - read_at
        );
    }

    /// Yields one of `pieces` per read, and drops the delay in
    /// `delay_micros` to zero before the last one.
    struct DelayDroppedBeforeLastPiece<'a> {
        pieces: VecDeque<Vec<u8>>,
        delay_micros: &'a AtomicU64,
    }

    impl AsyncRead for DelayDroppedBeforeLastPiece<'_> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if let Some(piece) = self.pieces.pop_front() {
                if self.pieces.is_empty() {
                    self.delay_micros.store(0, Ordering::Relaxed);
                }
                buffer.put_slice(&piece);
            }
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn given_a_filtered_frame_when_the_delay_drops_before_its_body_is_read_should_keep_the_due_time_of_its_header()
     {
        const HEADER_DELAY: Duration = Duration::from_secs(3600);
        let sent = frame(Command::Commit, HEADER_SIZE + 16);
        let delay_micros = AtomicU64::new(u64::try_from(HEADER_DELAY.as_micros()).unwrap());
        let mut reader = DelayDroppedBeforeLastPiece {
            pieces: VecDeque::from([sent[..HEADER_SIZE].to_vec(), sent[HEADER_SIZE..].to_vec()]),
            delay_micros: &delay_micros,
        };
        let filter: PeerFrameFilter = Arc::new(|_| true);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let line = DelayLine {
            sender,
            delay_micros: &delay_micros,
            budget: Arc::new(Semaphore::new(DELAYED_BYTES_MAX)),
        };
        let counter = TrafficCounter::default();
        let read_at = Instant::now();

        let (read, (due, bytes)) = tokio::join!(
            read_counted(&mut reader, line, &counter, 0, Some(&filter)),
            async {
                let (due, bytes, written, _held) =
                    receiver.recv().await.expect("the frame is queued");
                // Without a delay the reader waits until the frame is written.
                if let Some(written) = written {
                    let _ = written.send(());
                }
                (due, bytes)
            },
        );

        read.expect("read the stream");
        assert_eq!(bytes, sent);
        assert!(
            due >= read_at + HEADER_DELAY,
            "the frame is due {:?} after its header was read",
            due.saturating_duration_since(read_at)
        );
    }

    #[tokio::test]
    async fn given_bytes_already_due_when_written_should_skip_the_timer_and_keep_the_queue_order() {
        const LATER: Duration = Duration::from_millis(50);
        let budget = Arc::new(Semaphore::new(DELAYED_BYTES_MAX));
        let mut written = Vec::new();
        {
            let (sender, receiver) = mpsc::unbounded_channel();
            let held = Arc::clone(&budget).acquire_many_owned(1).await.unwrap();
            sender.send((Instant::now(), vec![1], None, held)).unwrap();
            drop(sender);
            let mut writing = std::pin::pin!(write_delayed(&mut written, receiver));
            assert!(
                matches!(
                    writing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop())),
                    Poll::Ready(Ok(()))
                ),
                "bytes that are due already waited for the timer"
            );
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        let now = Instant::now();
        for (due, byte) in [(now + LATER, 2), (now, 3)] {
            let held = Arc::clone(&budget).acquire_many_owned(1).await.unwrap();
            sender.send((due, vec![byte], None, held)).unwrap();
        }
        drop(sender);

        write_delayed(&mut written, receiver)
            .await
            .expect("write the queue");

        assert_eq!(written, [1, 2, 3]);
    }
}
