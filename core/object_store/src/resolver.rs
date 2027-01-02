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

//! Host name lookups for the HTTP clients of a shard.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::Shared;
use futures::stream::{self, Stream};
use http::Uri;

/// How long a lookup answer is reused before the next lookup.
const CACHE_TTL: Duration = Duration::from_secs(30);

/// The name of the threads that run the lookups.
const LOOKUP_THREAD: &str = "iggy-dns-lookup";

/// Resolves host names for a `cyper` client on a shard.
///
/// A shard never blocks on a lookup: each one runs on a thread of its own,
/// and the shard awaits the answer. Requests that need the same host meanwhile
/// wait for the same lookup, and one that gives up does not end it for the
/// others. An answer is reused for 30 seconds, so most requests start without a
/// lookup. An address literal needs no lookup.
///
/// Give each client its own resolver with
/// `cyper::ClientBuilder::custom_resolver`.
#[derive(Debug, Default)]
pub struct ShardResolver {
    /// The latest lookup of each host, whether it still runs or not.
    lookups: RefCell<HashMap<String, Lookup>>,
}

/// Gives every clone the same answer once the thread has it.
type Lookup = Shared<oneshot::Receiver<Answer>>;

#[derive(Debug, Clone)]
struct Answer {
    found_at: Instant,
    addresses: Result<Vec<IpAddr>, Arc<io::Error>>,
}

impl cyper::resolve::Resolve for ShardResolver {
    type Err = io::Error;

    async fn resolve(&self, uri: &Uri) -> Result<impl Stream<Item = IpAddr> + '_, Self::Err> {
        let host = uri
            .host()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "the URI has no host"))?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(address) = host.parse::<IpAddr>() {
            return Ok(stream::iter(vec![address]));
        }
        let answer = self
            .lookup(host)?
            .await
            .map_err(|_| io::Error::other("the lookup thread stopped without an answer"))?;
        answer
            .addresses
            .map(stream::iter)
            .map_err(|error| io::Error::new(error.kind(), error))
    }
}

impl ShardResolver {
    /// The latest lookup of `host` while it runs or its answer can be reused,
    /// or a new one.
    fn lookup(&self, host: &str) -> io::Result<Lookup> {
        let mut lookups = self.lookups.borrow_mut();
        if let Some(latest) = lookups.get(host)
            && latest
                .clone()
                .now_or_never()
                .is_none_or(|answer| answer.is_ok_and(|answer| answer.is_reusable()))
        {
            return Ok(latest.clone());
        }
        let lookup = start_lookup(host.to_owned())?;
        let _: Option<Lookup> = lookups.insert(host.to_owned(), lookup.clone());
        Ok(lookup)
    }
}

impl Answer {
    fn is_reusable(&self) -> bool {
        self.addresses.is_ok() && self.found_at.elapsed() < CACHE_TTL
    }
}

/// Look up the addresses of `host` with the system resolver, on a thread of its
/// own.
fn start_lookup(host: String) -> io::Result<Lookup> {
    let (sender, receiver) = oneshot::channel();
    // The thread ends on its own once the lookup returns, so nothing joins it.
    drop(
        std::thread::Builder::new()
            .name(LOOKUP_THREAD.to_owned())
            .spawn(move || {
                let addresses = system_lookup(&host).map_err(Arc::new);
                // A receiver that is gone stopped waiting for the answer.
                let _: Option<()> = sender
                    .send(Answer {
                        found_at: Instant::now(),
                        addresses,
                    })
                    .ok();
            })?,
    );
    Ok(receiver.shared())
}

fn system_lookup(host: &str) -> io::Result<Vec<IpAddr>> {
    let mut found: Vec<IpAddr> = Vec::new();
    for address in (host, 0).to_socket_addrs()? {
        if !found.contains(&address.ip()) {
            found.push(address.ip());
        }
    }
    if found.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{host} resolves to no address"),
        ));
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use cyper::resolve::Resolve;
    use futures::{StreamExt, poll};

    use super::*;

    fn resolved(resolver: &ShardResolver, uri: &str) -> io::Result<Vec<IpAddr>> {
        let uri: Uri = uri.parse().unwrap();
        crate::contract::shard_runtime()
            .block_on(async { Ok(resolver.resolve(&uri).await?.collect::<Vec<_>>().await) })
    }

    fn remember(resolver: &ShardResolver, host: &str, answer: oneshot::Receiver<Answer>) {
        let _: Option<Lookup> = resolver
            .lookups
            .borrow_mut()
            .insert(host.to_owned(), answer.shared());
    }

    #[test]
    fn given_address_literal_when_resolving_should_return_it_without_a_lookup() {
        let resolver = ShardResolver::default();

        let v4 = resolved(&resolver, "http://127.0.0.1:4566/bucket").unwrap();
        let v6 = resolved(&resolver, "http://[::1]:4566/bucket").unwrap();

        assert_eq!(v4, ["127.0.0.1".parse::<IpAddr>().unwrap()]);
        assert_eq!(v6, ["::1".parse::<IpAddr>().unwrap()]);
        assert!(resolver.lookups.borrow().is_empty());
    }

    /// The shard runtime of the tests has no blocking pool, so a lookup that
    /// used one would fail here.
    #[test]
    fn given_host_name_when_resolving_on_a_shard_runtime_should_answer_and_cache_it() {
        let resolver = ShardResolver::default();

        let addresses = resolved(&resolver, "http://localhost:4566/").unwrap();

        assert!(addresses.iter().all(IpAddr::is_loopback), "{addresses:?}");
        let first = resolver.lookups.borrow()["localhost"].clone();
        assert_eq!(resolved(&resolver, "http://localhost/").unwrap(), addresses);
        assert!(resolver.lookup("localhost").unwrap().ptr_eq(&first));
    }

    #[test]
    fn given_unknown_host_when_resolving_should_fail_and_look_it_up_again() {
        let resolver = ShardResolver::default();

        let result = resolved(&resolver, "http://iggy-no-such-host.invalid/");

        assert!(result.is_err());
        let failed = resolver.lookups.borrow()["iggy-no-such-host.invalid"].clone();
        let next = resolver.lookup("iggy-no-such-host.invalid").unwrap();
        assert!(!next.ptr_eq(&failed));
    }

    #[test]
    fn given_running_lookup_when_one_request_gives_up_should_answer_the_others() {
        let resolver = ShardResolver::default();
        let (sender, receiver) = oneshot::channel();
        remember(&resolver, "idp.invalid", receiver);
        let uri: Uri = "http://idp.invalid/".parse().unwrap();
        let address: IpAddr = "192.0.2.1".parse().unwrap();

        crate::contract::shard_runtime().block_on(async {
            let mut waiting = pin!(resolver.resolve(&uri));
            assert!(poll!(waiting.as_mut()).is_pending());
            {
                let mut gives_up = pin!(resolver.resolve(&uri));
                assert!(poll!(gives_up.as_mut()).is_pending());
            }
            sender
                .send(Answer {
                    found_at: Instant::now(),
                    addresses: Ok(vec![address]),
                })
                .unwrap();
            // A lookup of its own would fail, because the name is reserved.
            let addresses: Vec<IpAddr> = waiting.await.unwrap().collect().await;
            assert_eq!(addresses, [address]);
        });
    }

    #[test]
    fn given_old_answer_when_resolving_should_look_the_host_up_again() {
        let resolver = ShardResolver::default();
        let (sender, receiver) = oneshot::channel();
        sender
            .send(Answer {
                found_at: Instant::now().checked_sub(CACHE_TTL).unwrap(),
                addresses: Ok(vec!["192.0.2.1".parse().unwrap()]),
            })
            .unwrap();
        remember(&resolver, "localhost", receiver);

        let addresses = resolved(&resolver, "http://localhost/").unwrap();

        assert!(addresses.iter().all(IpAddr::is_loopback), "{addresses:?}");
    }
}
