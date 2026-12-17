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

//! The two halves of one side of a connection.
//!
//! No function here waits, so the server tasks on compio and the SDK tasks
//! on tokio share the credit rules, the attach rule and the close test.
//! The writer task of a side owns the [`LinkSender`], and the reader task
//! owns the [`LinkReceiver`]. The two halves share only the credit state.

use crate::credit::{CreditFault, Credits, Window};
use crate::name::ConnectionNames;
use crate::reserve::{IPC_SHM_HEADROOM, PoolSegment, ReserveError, ensure_free_space};
use crate::stream::{
    ChunkPublisher, ChunkSample, ChunkSendError, ChunkSubscriber, LimitsError, StreamError,
    StreamLimits, StreamService, send_chunk,
};
use crate::wake::{self, WakeError, WakeLimits};
use iceoryx2::node::Node;
use iceoryx2::port::ReceiveError;
use iceoryx2::port::notifier::{Notifier, NotifierNotifyError};
use iceoryx2::port::update_connections::{ConnectionFailure, UpdateConnections};
use iceoryx2::prelude::PortFactory;
use iceoryx2::service::Service;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use thiserror::Error;

/// Credit window of both directions, in chunks.
pub const IPC_WINDOW_CHUNKS: u32 = 8;

/// Samples of `down` that the client can hold at one time.
pub const IPC_BORROW_CHUNKS: u32 = 4;

/// Deadline of a handshake on both sides. The server also removes a
/// connection whose client did not join inside this time.
pub const IPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// File descriptors that the server side of one link holds while its client
/// is attached.
///
/// iceoryx2 keeps the descriptor of each segment, file and socket of the
/// link open. The server weights the link by this number in its cap on
/// client connections. The test in `tests/link_fds.rs` measures it.
pub const IPC_SERVER_FDS_PER_LINK: NonZeroUsize = NonZeroUsize::new(15).unwrap();

/// Samples of `up` that the server holds at one time. Its reader copies
/// each chunk into a message buffer and then drops the sample.
const UP_BORROW_CHUNKS: u32 = 1;

/// Event id of the one notifier on the wake service of a client.
const CLIENT_WAKE_EVENT_ID: usize = 0;

/// A failure of [`serve`] or [`join`]. Every object that the failed call
/// created is gone.
#[derive(Debug, Error)]
pub enum LinkSetupError {
    /// The pool size of `up` overflows. `up` has the limits of `down` with
    /// the borrow of the server, so a `down` borrow of zero makes a larger
    /// pool.
    #[error("the limits of the up service are invalid: {0}")]
    Limits(#[from] LimitsError),
    /// A chunk service or one of its ports fails.
    #[error(transparent)]
    Stream(#[from] StreamError),
    /// A wake service or its notifier fails.
    #[error(transparent)]
    Wake(#[from] WakeError),
    /// `/dev/shm` has no space for the pool, or the reservation of the pool
    /// fails.
    #[error(transparent)]
    Reserve(#[from] ReserveError),
    /// The subscriber of the client cannot attach to the publisher of the
    /// server.
    #[error("cannot attach to the publisher of the server: {0}")]
    Attach(ConnectionFailure),
    /// The `down` service has no publisher when the client joins. The server
    /// removes a connection that the client does not join inside
    /// [`IPC_CONNECT_TIMEOUT`].
    #[error("the server closed the connection before the client joined it")]
    ServerLeft,
}

/// A fault that breaks the byte stream. The link must close after it.
#[derive(Debug, Error)]
pub enum LinkFault {
    /// The peer reports a count of taken chunks that breaks the credit
    /// rules.
    #[error(transparent)]
    Credit(#[from] CreditFault),
    /// The send of a chunk fails.
    #[error(transparent)]
    Send(#[from] ChunkSendError),
    /// iceoryx2 cannot take a chunk from the inbound port.
    #[error("cannot take a chunk from the port: {0}")]
    Receive(ReceiveError),
    /// The caller sends a data chunk with an empty payload. Only a report
    /// has no payload, and [`LinkSender::report_if_due`] sends it.
    #[error("a data chunk was sent with an empty payload")]
    EmptyChunk,
    /// The caller sends a data chunk while [`LinkSender::may_send`] is
    /// false.
    #[error("a data chunk was sent with no credit")]
    NoCredit,
    /// iceoryx2 cannot deliver the wake event to the peer.
    #[error("cannot wake the peer: {0}")]
    Notify(NotifierNotifyError),
}

/// What [`LinkReceiver::take`] found.
#[derive(Debug)]
pub enum Taken<S: Service> {
    /// A data chunk. Its payload is the next part of the byte stream.
    Chunk(ChunkSample<S>),
    /// The port is empty. Wait for the next wake.
    Empty,
    /// The peer dropped its sender, and every chunk it sent was taken.
    Closed,
}

/// Server side of a connection: creates `up` and `down`. `down` holds the
/// limits of the `down` service.
///
/// The caller reserves the `down` pool with the returned [`PoolSegment`]
/// before the client joins. The reserve lists `/dev/shm`, so a shard runs
/// it on another thread.
///
/// The client must hold the listener of its wake service before it sends
/// the connect request, because this function opens that service.
///
/// The publisher of the client does not exist yet, so the receiver
/// attaches in its first [`LinkReceiver::take`] after the client joined.
/// The chunks of a client that joins, sends and leaves before that take
/// are lost. Such a client gets no reply for them on any transport.
///
/// # Errors
///
/// Returns an error if a service or a port fails, or if `/dev/shm` has no
/// space for the pool. It also returns an error for `up` limits whose pool
/// size overflows. Every object that this call created is gone then.
pub fn serve<S: Service>(
    node: &Node<S>,
    names: &ConnectionNames,
    down: StreamLimits,
) -> Result<(LinkSender<S>, LinkReceiver<S>, PoolSegment), LinkSetupError> {
    let up = up_limits(down)?;
    ensure_free_space(down.pool_bytes() + IPC_SHM_HEADROOM)?;
    let client_wake = WakeLimits::CLIENT.open(node, &names.wake())?;
    let notifier = wake::notifier(&client_wake, CLIENT_WAKE_EVENT_ID)?;
    let inbound = up.create(node, &names.up())?;
    let subscriber = up.subscriber(&inbound)?;
    let publisher = down.publisher(&down.create(node, &names.down())?)?;
    let pool = PoolSegment::of(&publisher, node.config());
    let (sender, receiver) = halves(down.window(), publisher, notifier, inbound, subscriber);
    Ok((sender, receiver, pool))
}

/// Client side of a connection: opens `down` and `up`, and reserves the
/// `up` pool. `shard_wake` and `slot` come from the connect reply.
///
/// The publisher of the server exists before the connect reply, so this
/// call attaches the subscriber to it. The client then reads every chunk
/// of the server, also if the server leaves before the first take.
///
/// # Errors
///
/// Returns an error if a service or a port fails, if the server left
/// already, or if `/dev/shm` has no space for the pool. It also returns an
/// error for `up` limits whose pool size overflows. Every object that this
/// call created is gone then.
pub fn join<S: Service>(
    node: &Node<S>,
    names: &ConnectionNames,
    down: StreamLimits,
    shard_wake: &str,
    slot: usize,
) -> Result<(LinkSender<S>, LinkReceiver<S>), LinkSetupError> {
    join_with(node, names, down, shard_wake, slot, PoolSegment::reserve)
}

/// [`join`] with the reservation as a parameter, so a test can fail it after
/// the server saw the publisher.
fn join_with<S: Service>(
    node: &Node<S>,
    names: &ConnectionNames,
    down: StreamLimits,
    shard_wake: &str,
    slot: usize,
    reserve: impl FnOnce(&PoolSegment) -> Result<u64, ReserveError>,
) -> Result<(LinkSender<S>, LinkReceiver<S>), LinkSetupError> {
    let up = up_limits(down)?;
    ensure_free_space(up.pool_bytes() + IPC_SHM_HEADROOM)?;
    let inbound = down.open(node, &names.down())?;
    let subscriber = down.subscriber(&inbound)?;
    subscriber
        .update_connections()
        .map_err(LinkSetupError::Attach)?;
    if inbound.dynamic_config().number_of_publishers() == 0 {
        return Err(LinkSetupError::ServerLeft);
    }
    // The server sees the publisher at once and then waits only for a wake.
    // So the close guard of the sender exists before any later step can
    // fail, as in `serve`.
    let notifier = wake::notifier(&WakeLimits::SHARD.open(node, shard_wake)?, slot)?;
    let publisher = up.publisher(&up.open(node, &names.up())?)?;
    let pool = PoolSegment::of(&publisher, node.config());
    let (sender, mut receiver) = halves(down.window(), publisher, notifier, inbound, subscriber);
    let _: u64 = reserve(&pool)?;
    receiver.peer_seen = true;
    Ok((sender, receiver))
}

const fn up_limits(down: StreamLimits) -> Result<StreamLimits, LimitsError> {
    StreamLimits::new(down.chunk().get(), down.window().get(), UP_BORROW_CHUNKS)
}

fn halves<S: Service>(
    window: Window,
    publisher: ChunkPublisher<S>,
    notifier: Notifier<S>,
    inbound: StreamService<S>,
    subscriber: ChunkSubscriber<S>,
) -> (LinkSender<S>, LinkReceiver<S>) {
    let credits = Arc::new(Mutex::new(Credits::new(window)));
    (
        LinkSender {
            credits: Arc::clone(&credits),
            publisher,
            notifier: CloseNotify(notifier),
        },
        LinkReceiver {
            credits,
            inbound,
            subscriber,
            peer_seen: false,
        },
    )
}

/// The credit calls hold no invariant across a panic, so a poisoned lock
/// is still valid.
fn lock(credits: &Mutex<Credits>) -> MutexGuard<'_, Credits> {
    credits.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Wakes the peer when it drops, so the peer runs its close test.
#[derive(Debug)]
struct CloseNotify<S: Service>(Notifier<S>);

impl<S: Service> Drop for CloseNotify<S> {
    fn drop(&mut self) {
        // The peer can be gone already. Its liveness test covers that.
        let _: Option<usize> = self.0.notify().ok();
    }
}

/// The outbound half of a side.
///
/// A drop is the close signal of the side. A task that the runtime aborts
/// still runs it, and a hand-made notify at the end of a task does not.
#[derive(Debug)]
pub struct LinkSender<S: Service> {
    credits: Arc<Mutex<Credits>>,
    // The field order is the close order. The publisher leaves first, and
    // the wake of `notifier` then lets the peer find no publisher.
    publisher: ChunkPublisher<S>,
    notifier: CloseNotify<S>,
}

impl<S: Service> LinkSender<S> {
    /// True if the peer has a free slot for one more data chunk.
    #[must_use]
    pub fn may_send(&self) -> bool {
        lock(&self.credits).may_send()
    }

    /// Sends one data chunk of `len` bytes from `segments`. It does not
    /// wake the peer. Call [`Self::notify`] after the last chunk of a pass.
    ///
    /// # Errors
    ///
    /// Returns an error if [`Self::may_send`] is false, if `len` is zero,
    /// or if the send fails.
    pub fn send<'a>(
        &self,
        len: usize,
        segments: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), LinkFault> {
        // An empty chunk is a report, and the peer does not count it.
        if len == 0 {
            return Err(LinkFault::EmptyChunk);
        }
        let header = {
            let mut credits = lock(&self.credits);
            if !credits.may_send() {
                return Err(LinkFault::NoCredit);
            }
            // Before the send: the report for this chunk can arrive first.
            credits.mark_sent();
            credits.stamp()
        };
        Ok(send_chunk(&self.publisher, header, len, segments)?)
    }

    /// Sends a report if one is due. Call it only in a pass that sent no
    /// data chunk, because a data chunk carries the same count.
    ///
    /// # Errors
    ///
    /// Returns an error if the send fails.
    pub fn report_if_due(&self) -> Result<bool, LinkFault> {
        let header = {
            let mut credits = lock(&self.credits);
            if !credits.report_due() {
                return Ok(false);
            }
            credits.stamp()
        };
        send_chunk(&self.publisher, header, 0, [])?;
        Ok(true)
    }

    /// Wakes the reader of the peer. It makes no kernel call while an
    /// earlier wake is unread.
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 cannot deliver the event.
    pub fn notify(&self) -> Result<(), LinkFault> {
        self.notifier
            .0
            .notify()
            .map(|_| ())
            .map_err(LinkFault::Notify)
    }
}

/// The inbound half of a side.
#[derive(Debug)]
pub struct LinkReceiver<S: Service> {
    credits: Arc<Mutex<Credits>>,
    /// Kept for the publisher count of the close test.
    inbound: StreamService<S>,
    subscriber: ChunkSubscriber<S>,
    peer_seen: bool,
}

impl<S: Service> LinkReceiver<S> {
    /// Takes the next data chunk. Reports are applied and not returned.
    ///
    /// A subscriber attaches to the publisher of its peer inside this call,
    /// and it loses the chunks of a publisher that left before that. See
    /// [`serve`] and [`join`] for what that means for each side.
    ///
    /// After each take, wake the writer of this side. A data chunk can make
    /// a report due, and a report, which this call does not return, can
    /// give the writer credit.
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 cannot read the port or the peer broke
    /// the credit rules.
    pub fn take(&mut self) -> Result<Taken<S>, LinkFault> {
        let mut peer_left = false;
        loop {
            if let Some(sample) = self.subscriber.receive().map_err(LinkFault::Receive)? {
                self.peer_seen = true;
                let len = sample.payload().len();
                lock(&self.credits).accept(*sample.user_header(), len)?;
                if len > 0 {
                    return Ok(Taken::Chunk(sample));
                }
            } else if peer_left {
                return Ok(Taken::Closed);
            } else if self.inbound.dynamic_config().number_of_publishers() > 0 {
                self.peer_seen = true;
                return Ok(Taken::Empty);
            } else if self.peer_seen {
                // The publisher count was read before this last look, so a
                // chunk that the peer sent before it left is not missed.
                peer_left = true;
            } else {
                return Ok(Taken::Empty);
            }
        }
    }

    /// True once the peer had its publisher or a chunk of it arrived.
    /// Before that, only the handshake deadline removes the connection.
    #[must_use]
    pub const fn peer_seen(&self) -> bool {
        self.peer_seen
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::chunk::ChunkHeader;
    use crate::config::{ClientService, ServerService, config, node};
    use crate::nodes::remove_prefix_files;
    use crate::wake::WakeListener;
    use iceoryx2::prelude::{FileName, SemanticString};

    const SHARD_WAKE_NAME: &str = "link/shard-wake";
    const SLOT: usize = 17;

    #[test]
    fn given_a_peer_that_floods_reports_with_no_credit_when_taking_should_return_the_fault() {
        let prefix = format!("iggyt_{}_flood_", std::process::id());
        let mut config = config();
        config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
        let down = StreamLimits::new(4096, 4, 4).unwrap();
        let names = ConnectionNames::new(7);
        {
            let server = node::<ServerService>(&config).unwrap();
            let client = node::<ClientService>(&config).unwrap();
            let shard_wake = WakeLimits::SHARD.create(&server, SHARD_WAKE_NAME).unwrap();
            let _shard_listener = WakeListener::new(&shard_wake).unwrap();
            let client_wake = WakeLimits::CLIENT.create(&client, &names.wake()).unwrap();
            let _client_listener = WakeListener::new(&client_wake).unwrap();
            let (_server_tx, mut server_rx, pool) = serve(&server, &names, down).unwrap();
            pool.reserve().unwrap();
            let (client_tx, _client_rx) =
                join(&client, &names, down, SHARD_WAKE_NAME, SLOT).unwrap();

            // The most chunks that the buffer of the server holds. A peer
            // that goes on sends the next ones while the server takes these.
            for _ in 0..down.buffer() {
                send_chunk(&client_tx.publisher, ChunkHeader::default(), 0, []).unwrap();
            }

            let taken = server_rx.take();
            assert!(
                matches!(
                    taken,
                    Err(LinkFault::Credit(CreditFault::NothingReturned {
                        reported: 0
                    }))
                ),
                "{taken:?}"
            );
        }
        remove_prefix_files(&prefix).unwrap();
    }

    #[test]
    fn given_a_join_that_fails_after_the_server_saw_its_publisher_should_wake_the_server() {
        let prefix = format!("iggyt_{}_link_", std::process::id());
        let mut config = config();
        config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
        let down = StreamLimits::new(4096, 4, 4).unwrap();
        let names = ConnectionNames::new(7);
        {
            let server = node::<ServerService>(&config).unwrap();
            let client = node::<ClientService>(&config).unwrap();
            let shard_wake = WakeLimits::SHARD.create(&server, SHARD_WAKE_NAME).unwrap();
            let shard_listener = WakeListener::new(&shard_wake).unwrap();
            let client_wake = WakeLimits::CLIENT.create(&client, &names.wake()).unwrap();
            let _client_listener = WakeListener::new(&client_wake).unwrap();
            let (_server_tx, mut server_rx, pool) = serve(&server, &names, down).unwrap();
            pool.reserve().unwrap();

            let joined = join_with(&client, &names, down, SHARD_WAKE_NAME, SLOT, |_| {
                assert!(matches!(server_rx.take(), Ok(Taken::Empty)));
                assert!(
                    server_rx.peer_seen(),
                    "the server did not see the publisher"
                );
                Err(ReserveError::NoSpace { free: 0, needed: 1 })
            });

            assert!(matches!(
                joined,
                Err(LinkSetupError::Reserve(ReserveError::NoSpace { .. }))
            ));
            let mut woken = Vec::new();
            shard_listener.drain(|id| woken.push(id)).unwrap();
            assert_eq!(woken, [SLOT], "the failed join did not wake the server");
            assert!(matches!(server_rx.take(), Ok(Taken::Closed)));
        }
        remove_prefix_files(&prefix).unwrap();
    }
}
