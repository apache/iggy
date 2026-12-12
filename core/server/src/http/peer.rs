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
use std::time::{Duration, Instant};

use futures::future::{LocalBoxFuture, Shared, WeakShared};
use futures::{FutureExt, Stream};
use iggy_common::{AdvertisedAddress, ReplicaEndpoint};

// Cyper dials answers serially without a per-address timeout.
const ADDRESS_SELECTION_TIMEOUT: Duration = Duration::from_secs(2);

type Selection = LocalBoxFuture<'static, Result<IpAddr, Rc<io::Error>>>;
type Pending = HashMap<ReplicaEndpoint, WeakShared<Selection>>;

#[derive(Clone, Default)]
pub(super) struct PeerResolver {
    pending: Rc<RefCell<Pending>>,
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

    // Only the waiters own the work. The last cancellation drops it, and
    // later connections never reuse a completed selection.
    pub(super) fn share<F: Future<Output = io::Result<IpAddr>> + 'static>(
        &self,
        target: &ReplicaEndpoint,
        start: impl FnOnce() -> F,
    ) -> Shared<Selection> {
        let mut pending = self.pending.borrow_mut();
        if let Some(active) = pending.get(target).and_then(WeakShared::upgrade)
            && active.peek().is_none()
        {
            return active;
        }
        pending.retain(|_, entry| entry.upgrade().is_some());
        let selection = start()
            .map(|result| result.map_err(Rc::new))
            .boxed_local()
            .shared();
        if let Some(entry) = selection.downgrade() {
            drop(pending.insert(target.clone(), entry));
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
