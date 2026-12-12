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

//! Shards have no blocking pool. Only these workers call the OS name service.
//! The pool outlives the temporary join executor and never caches a completed answer.

use async_channel::{Receiver, Sender, TrySendError};
use compio::net::TcpStream;
use futures::channel::oneshot;
use futures::executor::block_on;
use futures::lock::Mutex;
use futures::stream::{self, StreamExt};
use iggy_common::{AdvertisedAddress, ReplicaEndpoint};
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

// Allow the system resolver to retry a lost query across reconnect sweeps.
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
const WORKERS: usize = 4;
const QUEUE_SIZE: usize = 32;
const MAX_WAITERS_PER_HOST: usize = 256;
const MAX_PARALLEL_DIALS: usize = 2;
static RESOLVER: OnceLock<Resolver> = OnceLock::new();

type Reply = oneshot::Sender<io::Result<Vec<IpAddr>>>;
type Pending = Arc<Mutex<HashMap<String, Vec<(Instant, Reply)>>>>;

struct Resolver {
    jobs: Sender<String>,
    pending: Pending,
}

/// Closes the queue on server exit. A system lookup may outlive its requester.
#[must_use]
#[non_exhaustive]
pub struct ResolverGuard;

/// Start once after process environment setup, before the first join.
///
/// # Errors
/// Returns the worker startup error or an error on duplicate initialization.
pub fn start() -> io::Result<ResolverGuard> {
    let (resolver, jobs) = Resolver::channel();
    for index in 0..WORKERS {
        let pending = Arc::clone(&resolver.pending);
        let jobs = jobs.clone();
        let _worker = std::thread::Builder::new()
            .name(format!("replica-dns-{index}"))
            .spawn(move || {
                while let Ok(host) = jobs.recv_blocking() {
                    if jobs.is_closed() {
                        break;
                    }
                    Resolver::run(&host, &pending, lookup);
                }
            })?;
    }
    RESOLVER.set(resolver).map_err(|_| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "replica resolver already running",
        )
    })?;
    Ok(ResolverGuard)
}

impl Drop for ResolverGuard {
    fn drop(&mut self) {
        if let Some(resolver) = RESOLVER.get() {
            let _: bool = resolver.jobs.close();
            block_on(resolver.pending.lock()).clear();
        }
    }
}

/// Select one IP for a client that cannot bound the time spent on each address.
///
/// Multiple answers require a TCP connection to select a reachable peer. The
/// client keeps the original host for TLS and sends the request only once.
///
/// # Errors
/// Returns the lookup error or the final connection error.
pub async fn resolve_peer(host: &str, port: u16, connect_timeout: Duration) -> io::Result<IpAddr> {
    let addresses = resolve(host, LOOKUP_TIMEOUT).await?;
    if let [ip] = addresses.as_slice() {
        return Ok(*ip);
    }
    let stream = connect_addresses(addresses, port, connect_timeout, || true).await?;
    Ok(stream.peer_addr()?.ip())
}

async fn resolve(host: &str, budget: Duration) -> io::Result<Vec<IpAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![ip]);
    }
    let resolver = RESOLVER.get().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            "replica resolver is not running",
        )
    })?;
    resolver.resolve(host, budget).await
}

pub(crate) async fn connect(
    endpoint: &ReplicaEndpoint,
    timeout: Duration,
    connect_timeout: Duration,
    current: impl Fn() -> bool,
) -> io::Result<TcpStream> {
    let name = match endpoint.host() {
        AdvertisedAddress::Ip(ip) => {
            return connect_one(SocketAddr::new(*ip, endpoint.port()), connect_timeout).await;
        }
        AdvertisedAddress::Hostname(name) => name,
    };
    let started = Instant::now();
    let addresses = resolve(name, timeout).await?;
    let remaining = timeout
        .checked_sub(started.elapsed())
        .ok_or(io::ErrorKind::TimedOut)?;
    connect_addresses(
        addresses,
        endpoint.port(),
        remaining.min(connect_timeout),
        current,
    )
    .await
}

async fn connect_addresses(
    addresses: Vec<IpAddr>,
    port: u16,
    budget: Duration,
    current: impl Fn() -> bool,
) -> io::Result<TcpStream> {
    race_addresses(addresses, port, budget, current, TcpStream::connect).await
}

async fn race_addresses<T, F: Future<Output = io::Result<T>>>(
    mut addresses: Vec<IpAddr>,
    port: u16,
    budget: Duration,
    current: impl Fn() -> bool,
    dial: impl Fn(SocketAddr) -> F,
) -> io::Result<T> {
    // A black-holed family must not occupy both slots.
    if let Some(first) = addresses.first()
        && let Some(other) = addresses
            .iter()
            .position(|ip| ip.is_ipv4() != first.is_ipv4())
    {
        addresses.swap(1, other);
    }
    let untried = &Cell::new(addresses.len());
    let waves = addresses.len().div_ceil(MAX_PARALLEL_DIALS);
    let dial = &dial;
    let current = &current;
    let attempts = stream::iter(addresses)
        .map(|ip| async move {
            untried.set(untried.get() - 1);
            if !current() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let attempt = dial(SocketAddr::new(ip, port));
            if untried.get() < MAX_PARALLEL_DIALS {
                return attempt.await;
            }
            let slice = budget / u32::try_from(waves).unwrap_or(u32::MAX);
            // A fast refusal can drain the queue while this dial is pending.
            // Only cancel it if another address still needs the slot.
            futures::pin_mut!(attempt);
            match compio::time::timeout(slice, &mut attempt).await {
                Ok(result) => result,
                Err(_) if untried.get() == 0 => attempt.await,
                Err(_) => Err(io::ErrorKind::TimedOut.into()),
            }
        })
        .buffer_unordered(MAX_PARALLEL_DIALS);
    compio::time::timeout(budget, async {
        futures::pin_mut!(attempts);
        let mut last = io::ErrorKind::AddrNotAvailable.into();
        while let Some(result) = attempts.next().await {
            match result {
                Ok(stream) => return Ok(stream),
                Err(error) => last = error,
            }
        }
        Err(last)
    })
    .await
    .map_err(|_| io::ErrorKind::TimedOut)?
}

async fn connect_one(address: SocketAddr, budget: Duration) -> io::Result<TcpStream> {
    compio::time::timeout(budget, TcpStream::connect(address))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
}

impl Resolver {
    fn channel() -> (Self, Receiver<String>) {
        let (jobs, receiver) = async_channel::bounded(QUEUE_SIZE);
        (
            Self {
                jobs,
                pending: Pending::default(),
            },
            receiver,
        )
    }

    async fn submit(
        &self,
        host: &str,
        deadline: Instant,
    ) -> io::Result<oneshot::Receiver<io::Result<Vec<IpAddr>>>> {
        let (reply, receiver) = oneshot::channel();
        let mut pending = self.pending.lock().await;
        if let Some(waiters) = pending.get_mut(host) {
            if waiters.len() >= MAX_WAITERS_PER_HOST {
                waiters.retain(|(_, waiter)| !waiter.is_canceled());
                if waiters.len() >= MAX_WAITERS_PER_HOST {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
            }
            waiters.push((deadline, reply));
        } else {
            // Publish under the lock so a fast worker cannot lose a reply.
            self.jobs
                .try_send(host.to_owned())
                .map_err(|error| match error {
                    TrySendError::Full(_) => io::ErrorKind::WouldBlock,
                    TrySendError::Closed(_) => io::ErrorKind::NotConnected,
                })?;
            drop(pending.insert(host.to_owned(), vec![(deadline, reply)]));
        }
        drop(pending);
        Ok(receiver)
    }

    async fn resolve(&self, host: &str, budget: Duration) -> io::Result<Vec<IpAddr>> {
        let deadline = Instant::now() + budget;
        compio::time::timeout(budget, async {
            let receiver = self.submit(host, deadline).await?;
            receiver.await.map_err(|_| io::ErrorKind::Interrupted)?
        })
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
    }

    fn run(host: &str, pending: &Pending, lookup: impl FnOnce(&str) -> io::Result<Vec<IpAddr>>) {
        let mut queued = block_on(pending.lock());
        let Some(waiters) = queued.get(host) else {
            return;
        };
        let now = Instant::now();
        let result = if waiters
            .iter()
            .any(|(deadline, reply)| *deadline > now && !reply.is_canceled())
        {
            drop(queued);
            let result = lookup(host);
            queued = block_on(pending.lock());
            result
        } else {
            Err(io::ErrorKind::TimedOut.into())
        };
        let replies = queued.remove(host).unwrap_or_default();
        drop(queued);
        for (deadline, waiter) in replies {
            if waiter.is_canceled() {
                continue;
            }
            if Instant::now() >= deadline {
                drop(waiter.send(Err(io::ErrorKind::TimedOut.into())));
                continue;
            }
            drop(
                waiter.send(
                    result
                        .as_ref()
                        .cloned()
                        .map_err(|error| io::Error::new(error.kind(), error.to_string())),
                ),
            );
        }
    }
}

fn lookup(host: &str) -> io::Result<Vec<IpAddr>> {
    unique_addresses((host, 0).to_socket_addrs()?)
}

fn unique_addresses(answers: impl Iterator<Item = SocketAddr>) -> io::Result<Vec<IpAddr>> {
    let mut seen = HashSet::new();
    let addresses = answers
        .map(|answer| answer.ip().to_canonical())
        .filter(|ip| !ip.is_unspecified() && seen.insert(*ip))
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err(io::ErrorKind::AddrNotAvailable.into());
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IggyMessageBus, connector, replica::listener};
    use server_common::executor::create_shard_executor;
    use std::rc::Rc;
    use std::sync::mpsc;

    const WATCHDOG: Duration = Duration::from_secs(5);

    #[test]
    fn mapped_and_native_answers_share_one_dial_slot_in_resolver_order() {
        let answers = [
            "[::ffff:192.0.2.1]:0",
            "192.0.2.1:0",
            "192.0.2.2:0",
            "192.0.2.1:0",
        ]
        .map(|address| address.parse::<SocketAddr>().unwrap());
        let unique = unique_addresses(answers.into_iter()).unwrap();
        assert_eq!(unique, [answers[1].ip(), answers[2].ip()]);
        let single = unique_addresses(answers.into_iter().take(2)).unwrap();
        assert_eq!(single, [answers[1].ip()]);
    }

    #[test]
    fn stalled_lookup_allows_shard_progress_and_coalesces_only_outstanding_requests() {
        let (resolver, jobs) = Resolver::channel();
        let pending = Arc::clone(&resolver.pending);
        let (started, ready) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        let initial: IpAddr = "192.0.2.1".parse().unwrap();
        let moved: IpAddr = "192.0.2.2".parse().unwrap();
        let worker = std::thread::spawn(move || {
            Resolver::run(&jobs.recv_blocking().unwrap(), &pending, |_| {
                started.send(()).unwrap();
                stalled
                    .recv_timeout(WATCHDOG)
                    .expect("shard stalled on DNS");
                Ok(vec![initial])
            });
            Resolver::run(&jobs.recv_blocking().unwrap(), &pending, |_| {
                Ok(vec![moved])
            });
        });
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let first = resolver
                .submit("voter", Instant::now() + WATCHDOG)
                .await
                .unwrap();
            ready.await.unwrap();
            let timeout = resolver.resolve("voter", Duration::from_millis(10)).await;
            assert_eq!(timeout.unwrap_err().kind(), io::ErrorKind::TimedOut);
            let coalesced = resolver
                .submit("voter", Instant::now() + WATCHDOG)
                .await
                .unwrap();
            assert!(resolver.jobs.is_empty());
            release.send(()).unwrap();
            assert_eq!(first.await.unwrap().unwrap(), [initial]);
            assert_eq!(coalesced.await.unwrap().unwrap(), [initial]);
            assert_eq!(resolver.resolve("voter", WATCHDOG).await.unwrap(), [moved]);
        });
        worker.join().unwrap();
    }

    #[test]
    fn pending_dns_allows_startup_healthy_dials_and_shutdown_without_installing_a_retired_peer() {
        let (resolver, jobs) = Resolver::channel();
        let pending = Arc::clone(&resolver.pending);
        assert!(RESOLVER.set(resolver).is_ok());
        let _guard = ResolverGuard;
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let (_listener, addr) = listener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let slow = ReplicaEndpoint::new("retired.example", addr.port()).unwrap();
            let stalled = ReplicaEndpoint::new("stalled.example", addr.port()).unwrap();
            let delayed = ReplicaEndpoint::new("delayed.example", addr.port()).unwrap();
            let peers = vec![
                (1, slow),
                (2, addr.try_into().unwrap()),
                (3, stalled),
                (4, delayed),
            ];
            let bus = Rc::new(IggyMessageBus::new(0));
            let (dialed, installs) = async_channel::bounded(8);
            let delegate = Rc::new(move |_, link: crate::ReplicaLinkId, _| {
                dialed.try_send(link.replica).unwrap();
            });

            compio::time::timeout(WATCHDOG, async {
                let period = Duration::from_millis(40);
                connector::start(&bus, 0, peers, delegate, period).await;
                let mut lookups = HashSet::new();
                for _ in 0..3 {
                    assert!(lookups.insert(jobs.recv().await.unwrap()));
                }
                for _ in 0..3 {
                    assert_eq!(installs.recv().await.unwrap(), 2);
                }
                assert!(jobs.is_empty());
                let waiters = pending.lock().await["delayed.example"].len();
                assert_eq!(waiters, 1, "repeated a pending dial");
                bus.set_placement_directory(Vec::new(), 1 << 1);
                for name in ["retired.example", "delayed.example"] {
                    assert!(lookups.remove(name));
                    Resolver::run(name, &pending, |_| Ok(vec![addr.ip()]));
                }
                loop {
                    let peer = installs.recv().await.unwrap();
                    if peer == 4 {
                        break;
                    }
                    assert_eq!(peer, 2, "delegated a retired link");
                }
                assert_eq!(bus.shutdown(WATCHDOG).await.background_clean, 1);
                while let Ok(peer) = installs.try_recv() {
                    assert_ne!(peer, 1, "delegated a retired link");
                }
            })
            .await
            .expect("DNS held up the connector or shutdown");
        });
    }

    #[compio::test]
    async fn pending_lock_should_wait_until_the_lookup_deadline_and_release_without_retry() {
        let (resolver, jobs) = Resolver::channel();
        let held = resolver.pending.lock().await;
        let result = resolver.resolve("voter", Duration::from_millis(10)).await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        let next = resolver.resolve("voter", WATCHDOG);
        futures::pin_mut!(next);
        assert!(futures::poll!(&mut next).is_pending());
        assert!(jobs.is_empty());
        drop(held);
        assert!(futures::poll!(&mut next).is_pending());
        let ip: IpAddr = "192.0.2.1".parse().unwrap();
        Resolver::run(&jobs.try_recv().unwrap(), &resolver.pending, |_| {
            Ok(vec![ip])
        });
        assert_eq!(next.await.unwrap(), [ip]);
    }

    #[compio::test]
    async fn full_waiter_list_should_reuse_canceled_slots_without_another_lookup() {
        let (resolver, jobs) = Resolver::channel();
        let deadline = Instant::now() + WATCHDOG;
        let mut waiters = Vec::new();
        for _ in 0..MAX_WAITERS_PER_HOST {
            waiters.push(resolver.submit("voter", deadline).await.unwrap());
        }
        let error = resolver.submit("voter", deadline).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        drop(waiters.pop());
        let replacement = resolver.submit("voter", deadline).await.unwrap();
        assert_eq!(jobs.len(), 1);
        let ip: IpAddr = "192.0.2.1".parse().unwrap();
        Resolver::run(&jobs.try_recv().unwrap(), &resolver.pending, |_| {
            Ok(vec![ip])
        });
        assert_eq!(replacement.await.unwrap().unwrap(), [ip]);
    }

    #[compio::test]
    async fn stalled_ipv6_dials_should_race_ipv4_under_the_same_deadline() {
        let addresses =
            ["2001:db8::1", "2001:db8::2", "192.0.2.1"].map(|host| host.parse::<IpAddr>().unwrap());
        let started = Cell::new(0);
        let dial = |addr: SocketAddr| {
            started.set(started.get() + 1);
            async move {
                if addr.is_ipv6() {
                    futures::future::pending().await
                } else {
                    Ok(addr.ip())
                }
            }
        };
        let selection = race_addresses(addresses.to_vec(), 9090, WATCHDOG, || true, dial);
        futures::pin_mut!(selection);
        assert_eq!(
            futures::poll!(selection).map(Result::unwrap),
            std::task::Poll::Ready(addresses[2])
        );
        assert_eq!(started.get(), MAX_PARALLEL_DIALS);
    }

    #[compio::test]
    async fn stalled_first_pair_should_leave_time_for_a_third_address() {
        let answers =
            ["192.0.2.1", "192.0.2.2", "192.0.2.3"].map(|host| host.parse::<IpAddr>().unwrap());
        let dial = |addr: SocketAddr| async move {
            if addr.ip() == answers[2] {
                Ok(addr.ip())
            } else {
                futures::future::pending().await
            }
        };
        let selected = race_addresses(
            answers.to_vec(),
            9090,
            Duration::from_millis(200),
            || true,
            dial,
        )
        .await
        .expect("reach the third answer before the shared deadline");
        assert_eq!(selected, answers[2]);
    }

    #[compio::test]
    async fn fast_refusals_should_leave_the_active_dial_its_full_deadline() {
        let answers =
            ["192.0.2.1", "192.0.2.2", "192.0.2.3"].map(|host| host.parse::<IpAddr>().unwrap());
        let budget = Duration::from_millis(400);
        let dial = |addr: SocketAddr| async move {
            if addr.ip() != answers[0] {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            compio::time::sleep(budget * 3 / 4).await;
            Ok(addr.ip())
        };
        let selected = race_addresses(answers.to_vec(), 9090, budget, || true, dial)
            .await
            .expect("the last active dial still has time to connect");
        assert_eq!(selected, answers[0]);
    }

    #[compio::test]
    async fn unreachable_first_address_leaves_time_for_the_next_peer_address() {
        let (_listener, addr) = listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let candidates = vec!["::1".parse().unwrap(), addr.ip()];
        let stream = connect_addresses(candidates, addr.port(), WATCHDOG, || true)
            .await
            .unwrap();
        assert_eq!(stream.peer_addr().unwrap(), addr);
    }

    #[compio::test]
    async fn queued_lookup_keeps_the_later_waiters_deadline() {
        let (resolver, jobs) = Resolver::channel();
        let mut expired = resolver.submit("voter", Instant::now()).await.unwrap();
        let mut live = resolver
            .submit("voter", Instant::now() + WATCHDOG)
            .await
            .unwrap();
        let ip: IpAddr = "192.0.2.1".parse().unwrap();
        Resolver::run(&jobs.try_recv().unwrap(), &resolver.pending, |_| {
            Ok(vec![ip])
        });
        assert!(jobs.is_empty());
        assert_eq!(
            expired.try_recv().unwrap().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(live.try_recv().unwrap().unwrap().unwrap(), [ip]);
    }

    #[compio::test]
    async fn full_queue_rejects_work_and_expired_jobs_skip_the_system_resolver() {
        let (resolver, jobs) = Resolver::channel();
        let deadline = Instant::now();
        for index in 0..QUEUE_SIZE {
            drop(
                resolver
                    .submit(&format!("voter-{index}"), deadline)
                    .await
                    .unwrap(),
            );
        }
        let error = resolver.submit("extra", deadline).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        while let Ok(job) = jobs.try_recv() {
            Resolver::run(&job, &resolver.pending, |_| panic!("expired lookup"));
        }
        assert!(resolver.pending.lock().await.is_empty());
    }
}
