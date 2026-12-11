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

use async_channel::{Receiver, Sender};
use compio::net::TcpStream;
use futures::channel::oneshot;
use iggy_common::{AdvertisedAddress, ReplicaEndpoint};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

// Allow the system resolver to retry a lost query across reconnect sweeps.
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
const WORKERS: usize = 4;
const QUEUE_SIZE: usize = 32;
const MAX_WAITERS_PER_HOST: usize = 256;
static RESOLVER: OnceLock<Resolver> = OnceLock::new();

type Reply = oneshot::Sender<io::Result<Vec<IpAddr>>>;
type Pending = Arc<Mutex<HashMap<String, Vec<(Instant, Reply)>>>>;

struct Resolver {
    jobs: Sender<Job>,
    pending: Pending,
}

struct Job {
    host: String,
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
                while let Ok(job) = jobs.recv_blocking() {
                    if jobs.is_closed() {
                        break;
                    }
                    job.run(&pending, lookup);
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
            resolver
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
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
    let started = Instant::now();
    let mut last = io::ErrorKind::AddrNotAvailable.into();
    let mut remaining = u32::try_from(addresses.len()).unwrap_or(u32::MAX);
    for ip in addresses {
        if !current() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let available = budget
            .checked_sub(started.elapsed())
            .ok_or(io::ErrorKind::TimedOut)?;
        // A black-holed first AAAA record must leave time for IPv4.
        match connect_one(SocketAddr::new(ip, port), available / remaining).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = error,
        }
        remaining -= 1;
    }
    Err(last)
}

async fn connect_one(address: SocketAddr, budget: Duration) -> io::Result<TcpStream> {
    compio::time::timeout(budget, TcpStream::connect(address))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
}

impl Resolver {
    fn channel() -> (Self, Receiver<Job>) {
        let (jobs, receiver) = async_channel::bounded(QUEUE_SIZE);
        (
            Self {
                jobs,
                pending: Pending::default(),
            },
            receiver,
        )
    }

    fn submit(
        &self,
        host: &str,
        deadline: Instant,
    ) -> io::Result<oneshot::Receiver<io::Result<Vec<IpAddr>>>> {
        let (reply, receiver) = oneshot::channel();
        let mut pending = self
            .pending
            .try_lock()
            .map_err(|_| io::ErrorKind::WouldBlock)?;
        if let Some(waiters) = pending.get_mut(host) {
            waiters.retain(|(_, waiter)| !waiter.is_canceled());
            if waiters.len() >= MAX_WAITERS_PER_HOST {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            waiters.push((deadline, reply));
        } else {
            // Publish under the lock so a fast worker cannot lose a reply.
            self.jobs
                .try_send(Job {
                    host: host.to_owned(),
                })
                .map_err(|_| io::ErrorKind::WouldBlock)?;
            drop(pending.insert(host.to_owned(), vec![(deadline, reply)]));
        }
        drop(pending);
        Ok(receiver)
    }

    async fn resolve(&self, host: &str, budget: Duration) -> io::Result<Vec<IpAddr>> {
        let receiver = self.submit(host, Instant::now() + budget)?;
        compio::time::timeout(budget, receiver)
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?
            .map_err(|_| io::ErrorKind::Interrupted)?
    }
}

impl Job {
    fn run(self, pending: &Pending, lookup: impl FnOnce(&str) -> io::Result<Vec<IpAddr>>) {
        let mut queued = pending.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(waiters) = queued.get(&self.host) else {
            return;
        };
        let now = Instant::now();
        let result = if waiters
            .iter()
            .any(|(deadline, reply)| *deadline > now && !reply.is_canceled())
        {
            drop(queued);
            let result = lookup(&self.host);
            queued = pending.lock().unwrap_or_else(PoisonError::into_inner);
            result
        } else {
            Err(io::ErrorKind::TimedOut.into())
        };
        let replies = queued.remove(&self.host).unwrap_or_default();
        drop(queued);
        for (deadline, waiter) in replies {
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
    let addresses = (host, 0)
        .to_socket_addrs()?
        .map(|address| address.ip().to_canonical())
        .filter(|ip| !ip.is_unspecified())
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
    fn stalled_lookup_allows_shard_progress_and_coalesces_only_outstanding_requests() {
        let (resolver, jobs) = Resolver::channel();
        let pending = Arc::clone(&resolver.pending);
        let (started, ready) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        let initial: IpAddr = "192.0.2.1".parse().unwrap();
        let moved: IpAddr = "192.0.2.2".parse().unwrap();
        let worker = std::thread::spawn(move || {
            jobs.recv_blocking().unwrap().run(&pending, |_| {
                started.send(()).unwrap();
                stalled
                    .recv_timeout(WATCHDOG)
                    .expect("shard stalled on DNS");
                Ok(vec![initial])
            });
            jobs.recv_blocking()
                .unwrap()
                .run(&pending, |_| Ok(vec![moved]));
        });
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let first = resolver.submit("voter", Instant::now() + WATCHDOG).unwrap();
            ready.await.unwrap();
            let timeout = resolver.resolve("voter", Duration::from_millis(10)).await;
            assert_eq!(timeout.unwrap_err().kind(), io::ErrorKind::TimedOut);
            let coalesced = resolver.submit("voter", Instant::now() + WATCHDOG).unwrap();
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
                let mut lookups = HashMap::new();
                for _ in 0..3 {
                    let job = jobs.recv().await.unwrap();
                    assert!(lookups.insert(job.host.clone(), job).is_none());
                }
                for _ in 0..3 {
                    assert_eq!(installs.recv().await.unwrap(), 2);
                }
                assert!(jobs.is_empty());
                let waiters = pending.lock().unwrap()["delayed.example"].len();
                assert_eq!(waiters, 1, "repeated a pending dial");
                bus.set_placement_directory(Vec::new(), 1 << 1);
                for name in ["retired.example", "delayed.example"] {
                    lookups
                        .remove(name)
                        .unwrap()
                        .run(&pending, |_| Ok(vec![addr.ip()]));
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

    #[test]
    fn queued_lookup_keeps_the_later_waiters_deadline() {
        let (resolver, jobs) = Resolver::channel();
        let mut expired = resolver.submit("voter", Instant::now()).unwrap();
        let mut live = resolver.submit("voter", Instant::now() + WATCHDOG).unwrap();
        let ip: IpAddr = "192.0.2.1".parse().unwrap();
        jobs.try_recv()
            .unwrap()
            .run(&resolver.pending, |_| Ok(vec![ip]));
        assert!(jobs.is_empty());
        assert_eq!(
            expired.try_recv().unwrap().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(live.try_recv().unwrap().unwrap().unwrap(), [ip]);
    }

    #[test]
    fn full_queue_rejects_work_and_expired_jobs_skip_the_system_resolver() {
        let (resolver, jobs) = Resolver::channel();
        let deadline = Instant::now();
        for index in 0..QUEUE_SIZE {
            drop(
                resolver
                    .submit(&format!("voter-{index}"), deadline)
                    .unwrap(),
            );
        }
        let error = resolver.submit("extra", deadline).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        while let Ok(job) = jobs.try_recv() {
            job.run(&resolver.pending, |_| panic!("expired lookup"));
        }
        assert!(resolver.pending.lock().unwrap().is_empty());
    }
}
