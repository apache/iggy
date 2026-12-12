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

//! TCP relays in front of the client listeners of a cluster, which another
//! cluster's geo link dials, so a test can cut the link and restore it.
//!
//! Each relay listens on an address of its own that is known before either
//! cluster starts, and forwards to the client TCP listener of one node once
//! the harness aims it at that node. A cut relay drops its live connections and
//! closes new ones, so the link sees the connection end at once.
//!
//! A link to a cluster of several nodes learns the nodes' own addresses
//! from the cluster and dials those, past the relays. A cut covers a link to
//! a cluster of one node, which the link keeps reaching at the address it
//! dialled.
//!
//! A relay can also hold every byte for a one-way delay before it passes it
//! on, so a test sees the link behave as it does across regions.

use std::net::{IpAddr, SocketAddr, TcpListener as StdTcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info, warn};

use crate::harness::error::TestBinaryError;

const ACCEPT_RETRY_PAUSE: Duration = Duration::from_millis(50);
const RELAY_CHUNK: usize = 64 * 1024;

/// One relay per node of the cluster that a link dials.
pub struct LinkRelay {
    addresses: Vec<SocketAddr>,
    state: Arc<RelayState>,
    /// Dropping it ends the relay thread.
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct RelayState {
    cut: AtomicBool,
    /// Wakes every live connection when the relays are cut.
    cut_now: Notify,
    /// The client listener that each relay forwards to, by relay.
    targets: Mutex<Vec<Option<SocketAddr>>>,
    /// How long each byte waits in either direction, in microseconds.
    delay_micros: AtomicU64,
}

impl RelayState {
    fn delay(&self) -> Duration {
        Duration::from_micros(self.delay_micros.load(Ordering::Relaxed))
    }
}

impl LinkRelay {
    /// Binds `nodes` relays on `loopback`, each with no target yet.
    ///
    /// # Errors
    /// A relay cannot bind, or its thread cannot start.
    pub(crate) fn bind(loopback: IpAddr, nodes: usize) -> Result<Self, TestBinaryError> {
        let mut listeners = Vec::with_capacity(nodes);
        let mut addresses = Vec::with_capacity(nodes);
        for _ in 0..nodes {
            let listener =
                StdTcpListener::bind(SocketAddr::new(loopback, 0)).map_err(TestBinaryError::Io)?;
            listener
                .set_nonblocking(true)
                .map_err(TestBinaryError::Io)?;
            addresses.push(listener.local_addr().map_err(TestBinaryError::Io)?);
            listeners.push(listener);
        }
        let state = Arc::new(RelayState {
            targets: Mutex::new(vec![None; nodes]),
            ..RelayState::default()
        });
        let (shutdown, shutdown_rx) = oneshot::channel();
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(TestBinaryError::Io)?;
        let relay_state = Arc::clone(&state);
        // A runtime of its own: a test's runtime may block for seconds on a
        // restart, and the link must be relayed meanwhile.
        let thread = thread::Builder::new()
            .name("link-relays".to_owned())
            .spawn(move || {
                runtime.block_on(async move {
                    for (index, listener) in listeners.into_iter().enumerate() {
                        match TcpListener::from_std(listener) {
                            Ok(listener) => {
                                tokio::spawn(relay(listener, index, Arc::clone(&relay_state)));
                            }
                            Err(error) => warn!(%error, "link relay listener lost"),
                        }
                    }
                    let _ = shutdown_rx.await;
                });
            })
            .map_err(TestBinaryError::Io)?;
        Ok(Self {
            addresses,
            state,
            shutdown: Some(shutdown),
            thread: Some(thread),
        })
    }

    /// The address of each relay, which the link dials as its seeds.
    #[must_use]
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// Forward relay `i` to `targets[i]`, the client listener of a node. A
    /// relay without a target closes what it accepts.
    pub(crate) fn aim(&self, targets: &[Option<SocketAddr>]) {
        let mut aimed = self
            .state
            .targets
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (slot, target) in aimed.iter_mut().zip(targets) {
            *slot = *target;
        }
    }

    /// Drop every live connection of the link and close new ones.
    pub fn cut(&self) {
        if !self.state.cut.swap(true, Ordering::SeqCst) {
            self.state.cut_now.notify_waiters();
            info!(relays = ?self.addresses, "cut the geo link");
        }
    }

    /// Let the link connect again.
    pub fn restore(&self) {
        if self.state.cut.swap(false, Ordering::SeqCst) {
            info!(relays = ?self.addresses, "restored the geo link");
        }
    }

    /// Whether the relay is blocking connections.
    #[must_use]
    pub fn is_cut(&self) -> bool {
        self.state.cut.load(Ordering::SeqCst)
    }

    /// Hold what crosses the relays for `one_way` in each direction, which
    /// makes a round trip of twice that. It applies to live connections
    /// from the next byte on.
    pub fn delay(&self, one_way: Duration) {
        let micros = u64::try_from(one_way.as_micros()).unwrap_or(u64::MAX);
        self.state.delay_micros.store(micros, Ordering::Relaxed);
        info!(relays = ?self.addresses, ?one_way, "delayed the geo link");
    }
}

impl Drop for LinkRelay {
    fn drop(&mut self) {
        drop(self.shutdown.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Accepts on relay `index` and forwards each connection to its target.
async fn relay(listener: TcpListener, index: usize, state: Arc<RelayState>) {
    loop {
        let inbound = match listener.accept().await {
            Ok((inbound, _)) => inbound,
            Err(error) => {
                warn!(%error, "link relay accept failed");
                tokio::time::sleep(ACCEPT_RETRY_PAUSE).await;
                continue;
            }
        };
        if state.cut.load(Ordering::SeqCst) {
            continue;
        }
        let target = state
            .targets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(index)
            .copied()
            .flatten();
        let Some(target) = target else {
            continue;
        };
        let outbound = match TcpStream::connect(target).await {
            Ok(outbound) => outbound,
            Err(error) => {
                debug!(%target, %error, "link relay cannot reach its target");
                continue;
            }
        };
        let _ = inbound.set_nodelay(true);
        let _ = outbound.set_nodelay(true);
        tokio::spawn(forward(inbound, outbound, Arc::clone(&state)));
    }
}

/// Copies both ways until either side closes or the relays are cut. The
/// drop on return closes both sockets.
async fn forward(inbound: TcpStream, outbound: TcpStream, state: Arc<RelayState>) {
    let cut = state.cut_now.notified();
    tokio::pin!(cut);
    // Register before reading the flag, so a cut between the accept and
    // here is seen either as the flag or as the notification.
    cut.as_mut().enable();
    if state.cut.load(Ordering::SeqCst) {
        return;
    }
    let (inbound_read, inbound_write) = inbound.into_split();
    let (outbound_read, outbound_write) = outbound.into_split();
    let both_ways = async {
        tokio::join!(
            pipe(inbound_read, outbound_write, &state),
            pipe(outbound_read, inbound_write, &state),
        );
    };
    tokio::select! {
        () = both_ways => {}
        () = &mut cut => {}
    }
}

/// Copies one way until `from` ends, holding each chunk for the delay of
/// the relays. The reads go on while a chunk waits, so the delay adds
/// latency and leaves the bandwidth alone.
async fn pipe(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, state: &RelayState) {
    let (sender, mut receiver) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    let read = async move {
        let mut buffer = vec![0; RELAY_CHUNK];
        while let Ok(read) = from.read(&mut buffer).await {
            if read == 0 {
                return;
            }
            let due = Instant::now() + state.delay();
            if sender.send((due, buffer[..read].to_vec())).is_err() {
                return;
            }
        }
    };
    let write = async move {
        while let Some((due, bytes)) = receiver.recv().await {
            sleep_until(due).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
        let _ = to.shutdown().await;
    };
    tokio::join!(read, write);
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use tokio::time::timeout;

    use super::*;

    const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
    const PROMPTLY: Duration = Duration::from_secs(5);

    async fn echo_server() -> SocketAddr {
        let listener = TcpListener::bind(SocketAddr::new(LOOPBACK, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let (mut read, mut write) = stream.split();
                    let _ = tokio::io::copy(&mut read, &mut write).await;
                });
            }
        });
        address
    }

    /// Whether a connection through `relay` echoes a round trip.
    async fn echoes(relay: SocketAddr) -> bool {
        let Ok(mut stream) = TcpStream::connect(relay).await else {
            return false;
        };
        if stream.write_all(b"ping").await.is_err() {
            return false;
        }
        let mut reply = [0; 4];
        matches!(
            timeout(PROMPTLY, stream.read_exact(&mut reply)).await,
            Ok(Ok(_))
        ) && &reply == b"ping"
    }

    #[tokio::test]
    async fn given_an_aimed_relay_when_cut_and_restored_should_forward_only_while_up() {
        let target = echo_server().await;
        let relay = LinkRelay::bind(LOOPBACK, 1).unwrap();
        let address = relay.addresses()[0];
        assert!(
            !echoes(address).await,
            "a relay without a target forwards nothing"
        );

        relay.aim(&[Some(target)]);
        assert!(echoes(address).await);

        let mut live = TcpStream::connect(address).await.unwrap();
        live.write_all(b"ping").await.unwrap();
        let mut reply = [0; 4];
        live.read_exact(&mut reply).await.unwrap();
        relay.cut();
        let mut rest = Vec::new();
        let ended = timeout(PROMPTLY, live.read_to_end(&mut rest)).await;
        assert!(ended.is_ok(), "a cut closes the live connection");
        assert!(!echoes(address).await);

        relay.restore();
        assert!(echoes(address).await);
    }

    #[tokio::test]
    async fn given_a_delayed_relay_when_a_round_trip_crosses_it_should_take_twice_the_delay() {
        const ONE_WAY: Duration = Duration::from_millis(40);
        let target = echo_server().await;
        let relay = LinkRelay::bind(LOOPBACK, 1).unwrap();
        relay.aim(&[Some(target)]);
        let mut live = TcpStream::connect(relay.addresses()[0]).await.unwrap();
        relay.delay(ONE_WAY);

        let started = Instant::now();
        live.write_all(b"ping").await.unwrap();
        let mut reply = [0; 4];
        timeout(PROMPTLY, live.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply, b"ping");
        assert!(started.elapsed() >= 2 * ONE_WAY);
    }
}
