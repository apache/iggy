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

//! DNS and TCP address selection for the shard-0 HTTP client.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::{LocalBoxFuture, Shared, WeakShared};
use futures::{FutureExt, Stream};
use iggy_common::{AdvertisedAddress, ReplicaEndpoint};

/// Expire failed lookups in time for the next forwarding attempt.
pub(super) const FORWARD_RETRY_INTERVAL: Duration = Duration::from_millis(50);

// Cyper dials answers serially without a per-address timeout.
const ADDRESS_SELECTION_TIMEOUT: Duration = Duration::from_secs(2);

type Selection = LocalBoxFuture<'static, Result<IpAddr, Rc<io::Error>>>;
enum Pending {
    Active(WeakShared<Selection>),
    Failed(Instant, Rc<io::Error>),
}

#[derive(Clone, Default)]
pub(super) struct PeerResolver {
    pending: Rc<RefCell<HashMap<ReplicaEndpoint, Pending>>>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum DispatchError {
    #[error("peer selection failed: {0}")]
    Selection(#[from] io::Error),
    #[error("peer request failed: {0}")]
    Request(#[from] cyper::Error),
}

tokio::task_local! {
    static SELECTED: Option<(ReplicaEndpoint, IpAddr)>;
}

impl PeerResolver {
    pub(super) fn client(
        &self,
        tls: Arc<rustls::ClientConfig>,
    ) -> Result<cyper::Client, cyper::Error> {
        cyper::Client::builder()
            .custom_resolver(self.clone())
            // Only the local roster may choose where to send the bearer.
            .redirect(cyper::redirect::Policy::none())
            .use_rustls(tls)
            .build()
    }

    // Let Cyper take a pooled connection first. In that scope the resolver
    // refuses a fresh dial. Only a connect failure proves no bytes were sent,
    // so only then can we select an address and sign the request again.
    pub(super) async fn dispatch<T>(
        &self,
        target: &ReplicaEndpoint,
        lookup_deadline: Instant,
        send: impl AsyncFn() -> Result<T, cyper::Error>,
    ) -> Result<T, DispatchError> {
        if target.socket().is_some() {
            return Ok(send().await?);
        }
        match SELECTED.scope(None, send()).await {
            Err(cyper::Error::HyperClient(error)) if error.is_connect() => {}
            result => return Ok(result?),
        }
        let ip = compio::time::timeout_at(lookup_deadline, self.address(target))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        Ok(SELECTED.scope(Some((target.clone(), ip)), send()).await?)
    }

    async fn address(&self, target: &ReplicaEndpoint) -> io::Result<IpAddr> {
        let host = match target.host() {
            AdvertisedAddress::Ip(ip) => return Ok(*ip),
            AdvertisedAddress::Hostname(host) => host,
        };
        let selection = self.share(target, || {
            let host = host.clone();
            let port = target.port();
            async move {
                message_bus::resolver::resolve_peer(&host, port, ADDRESS_SELECTION_TIMEOUT).await
            }
        });
        selection
            .await
            .map_err(|error| io::Error::new(error.kind(), error.to_string()))
    }

    // Only waiters own the work. A burst of retries shares a failure for one
    // retry interval, but a completed address is never cached.
    pub(super) fn share<F: Future<Output = io::Result<IpAddr>> + 'static>(
        &self,
        target: &ReplicaEndpoint,
        start: impl FnOnce() -> F,
    ) -> Shared<Selection> {
        let mut pending = self.pending.borrow_mut();
        let now = Instant::now();
        match pending.get(target) {
            Some(Pending::Active(entry))
                if let Some(active) = entry.upgrade()
                    && active.peek().is_none() =>
            {
                return active;
            }
            Some(Pending::Failed(until, error)) if now < *until => {
                return futures::future::ready(Err(Rc::clone(error)))
                    .boxed_local()
                    .shared();
            }
            _ => {}
        }
        pending.retain(|_, entry| match entry {
            Pending::Active(active) => active.upgrade().is_some(),
            Pending::Failed(until, _) => now < *until,
        });
        let selections = Rc::clone(&self.pending);
        let key = target.clone();
        let selection = start()
            .map(move |result| {
                result.map_err(|error| {
                    let error = Rc::new(error);
                    let until = Instant::now() + FORWARD_RETRY_INTERVAL;
                    drop(
                        selections
                            .borrow_mut()
                            .insert(key, Pending::Failed(until, Rc::clone(&error))),
                    );
                    error
                })
            })
            .boxed_local()
            .shared();
        if let Some(entry) = selection.downgrade() {
            drop(pending.insert(target.clone(), Pending::Active(entry)));
        }
        selection
    }
}

impl cyper::resolve::Resolve for PeerResolver {
    type Err = io::Error;

    async fn resolve(
        &self,
        uri: &axum::http::Uri,
    ) -> Result<impl Stream<Item = IpAddr> + '_, Self::Err> {
        let host = uri.host().ok_or(io::ErrorKind::InvalidInput)?;
        let port = uri.port_u16().unwrap_or_else(|| match uri.scheme_str() {
            Some("https") => 443,
            _ => 80,
        });
        let selected = SELECTED.try_with(|selection| {
            let (peer, ip) = selection.as_ref()?;
            let AdvertisedAddress::Hostname(name) = peer.host() else {
                return None;
            };
            (name == host && peer.port() == port).then_some(*ip)
        });
        let ip = match selected {
            Ok(Some(ip)) => ip,
            Ok(None) => return Err(io::ErrorKind::NotConnected.into()),
            Err(_) => {
                let target = ReplicaEndpoint::new(host, port).map_err(io::Error::other)?;
                self.address(&target).await?
            }
        };
        Ok(futures::stream::iter([ip]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[compio::test]
    async fn lookup_failure_is_shared_only_until_the_next_retry() {
        let resolver = PeerResolver::default();
        let target = ReplicaEndpoint::new("peer.example", 9090).unwrap();
        let first = resolver.share(&target, || async { Err(io::ErrorKind::NotFound.into()) });
        assert_eq!(first.await.unwrap_err().kind(), io::ErrorKind::NotFound);
        let retry = || async { Ok(IpAddr::from([127, 0, 0, 1])) };
        assert_eq!(
            resolver.share(&target, retry).await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        compio::time::sleep(FORWARD_RETRY_INTERVAL).await;
        assert!(resolver.share(&target, retry).await.is_ok());
    }
}
