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

use crate::error::SettingsError;
use iggy_common::Credentials;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Well under the 1.2 x 5 s after which a default server stops renewing the
/// session of a silent connection.
const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
const DEFAULT_RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(10);
const DEFAULT_MAX_IN_FLIGHT: usize = 64;

/// How one shard reaches a peer cluster.
#[derive(Clone)]
pub struct PeerLinkSettings {
    /// Seed addresses of the client TCP listeners of the peer cluster. The
    /// link learns the other nodes from the first one it reaches.
    ///
    /// Socket addresses and not host names: the runtime resolves a name on a
    /// blocking pool, which a shard does not have.
    pub addresses: Vec<SocketAddr>,
    /// The addresses of the host names the peer cluster lists its nodes
    /// under, for a peer that advertises names and not IP addresses, and of
    /// the names of the seeds. The link cannot resolve a name itself, for
    /// the reason above, and skips a node whose name is not here. A name
    /// with several addresses has an entry for each, and a listed node is
    /// dialled at the first. `localhost` needs no entry.
    pub host_addresses: Vec<(String, IpAddr)>,
    /// `None` connects in plain TCP.
    pub tls: Option<PeerTlsSettings>,
    pub(crate) credentials: Credentials,
    /// Covers the TCP connect, the TLS handshake and the session handshake.
    pub connect_timeout: Duration,
    /// Covers one call from the wait for a free request slot to the reply. A
    /// fetch adds its `wait` on top.
    pub request_timeout: Duration,
    /// An open connection that sent nothing for this long sends a ping, so
    /// the peer keeps the session.
    pub keepalive_interval: Duration,
    /// The pause after the first failed connect to a node. It doubles for
    /// each failure in a row.
    pub reconnect_backoff: Duration,
    pub(crate) reconnect_backoff_max: Duration,
    /// Requests that wait for a reply on one connection. Callers past this
    /// wait for a slot until their timeout.
    pub max_in_flight: usize,
}

/// TLS towards the peer cluster.
#[derive(Debug, Clone, Default)]
pub struct PeerTlsSettings {
    /// PEM file of the certificate authorities to trust. `None` trusts the
    /// public web roots.
    pub ca_file: Option<PathBuf>,
    /// Name to verify the peer certificate against. `None` verifies each
    /// node against the host name it has in
    /// [`PeerLinkSettings::host_addresses`], and against its IP address
    /// when no name there has that address.
    pub domain: Option<String>,
}

impl PeerLinkSettings {
    /// Starts with these seed addresses and credentials, default timeouts and plain TCP.
    #[must_use]
    pub const fn new(addresses: Vec<SocketAddr>, credentials: Credentials) -> Self {
        Self {
            addresses,
            host_addresses: Vec::new(),
            tls: None,
            credentials,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            keepalive_interval: DEFAULT_KEEPALIVE_INTERVAL,
            reconnect_backoff: DEFAULT_RECONNECT_BACKOFF,
            reconnect_backoff_max: DEFAULT_RECONNECT_BACKOFF_MAX,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
        }
    }

    /// The address of a node as the peer cluster lists it.
    pub(crate) fn host_address(&self, host: &str) -> Option<IpAddr> {
        if let Ok(address) = host.parse() {
            return Some(address);
        }
        self.host_addresses
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(host))
            .map(|(_, address)| *address)
            .or_else(|| {
                host.eq_ignore_ascii_case("localhost")
                    .then_some(IpAddr::V4(Ipv4Addr::LOCALHOST))
            })
    }

    /// The host name that `address` has in [`Self::host_addresses`], the
    /// first one when several share it.
    pub(crate) fn host_name(&self, address: IpAddr) -> Option<&str> {
        self.host_addresses
            .iter()
            .find(|(_, listed)| *listed == address)
            .map(|(name, _)| name.as_str())
    }

    pub(crate) fn validate(&self) -> Result<(), SettingsError> {
        if self.addresses.is_empty() {
            return Err(SettingsError::NoAddresses);
        }
        if self.max_in_flight == 0 {
            return Err(SettingsError::ZeroLimit("max_in_flight"));
        }
        let timers = [
            ("connect_timeout", self.connect_timeout),
            ("request_timeout", self.request_timeout),
            ("keepalive_interval", self.keepalive_interval),
            ("reconnect_backoff", self.reconnect_backoff),
        ];
        if let Some((name, _)) = timers.iter().find(|(_, timer)| timer.is_zero()) {
            return Err(SettingsError::ZeroLimit(name));
        }
        if self.reconnect_backoff_max < self.reconnect_backoff {
            return Err(SettingsError::BackoffRange);
        }
        Ok(())
    }
}
