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

//! What the server does with the links of the `[geo]` peers: the checks
//! before the shards start, the resolution of the peers' host names, and the
//! registry of links that each shard gets, see [`shard::peer_links`].
//!
//! A shard cannot resolve a host name: the runtime resolves on a blocking
//! pool, which a shard does not have. The node resolves the names of every
//! link on a thread of its own, `iggy-geo-link-dns`, and publishes the socket
//! addresses to the shards. The thread's first round runs before the shards
//! start, and the boot waits for it up to [`BOOT_RESOLVE_WAIT`], so a host
//! name that resolves is dialled from the first use and a resolver that
//! hangs holds up the boot by that much at most. After that the thread
//! resolves every [`RESOLVE_INTERVAL`], every [`UNRESOLVED_INTERVAL`] while
//! a name has no address, and at once when a link asks for a name that the
//! peer lists a node under. A name that fails to resolve keeps the addresses
//! it had.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::mpsc::sync_channel;
use std::time::Duration;

use configs::geo::GeoConfig;
use configs::geo_link::{GeoPeerLinkConfig, GeoPeerLinkCredentials, LINK_PARTITIONS_PER_READ_MAX};
use iggy_binary_protocol::MAX_PARTITIONS_PER_REQUEST;
use iggy_common::{Credentials, IggyByteSize};
use partitions::LinkHoldCap;
use peer_link::PeerTlsSettings;
use rustls::RootCertStore;
use rustls::pki_types::ServerName;
use secrecy::SecretString;
use shard::geo_link_positions::LinkPositions;
use shard::link_holds::LinkHoldSettings;
use shard::link_pulls::LinkPullSettings;
use shard::peer_links::{
    LinkAddresses, LinkDial, LinkState, PeerLinkEntry, PeerLinks, ResolverWake,
    SharedLinkAddresses, SharedLinkStatus,
};
use shard::peers::PeerStores;
use tracing::{info, warn};

use crate::server_error::ServerError;
use crate::shell::ServerShard;

/// How long the boot waits for the first round of the resolver.
pub const BOOT_RESOLVE_WAIT: Duration = Duration::from_secs(2);

/// The pause between two rounds of the resolver while every name resolves.
pub const RESOLVE_INTERVAL: Duration = Duration::from_secs(30);

/// The pause between two rounds while a name has no address.
pub const UNRESOLVED_INTERVAL: Duration = Duration::from_secs(2);

/// The links of the node's geo peers, for every shard. Each peer of the
/// configuration has an entry, also one without link settings, so that a
/// shard reports the state of every peer. The links that only a recovery
/// dials come after them.
#[derive(Clone, Default)]
pub struct NodeLinks {
    peers: Vec<NodeLink>,
    /// What the node serves of the positions of the logs of `geo_link`
    /// topics, which every shard reads and the round shard writes, see
    /// `IggyShard::geo_round_shard`.
    positions: LinkPositions,
}

#[derive(Clone)]
struct NodeLink {
    origin: String,
    dial: Option<LinkDial>,
    addresses: SharedLinkAddresses,
    status: SharedLinkStatus,
    accepted_successor: Option<u128>,
    recovery_only: bool,
}

/// One seed address of a link, as `link.addresses` names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seed {
    Address(SocketAddr),
    Host { name: String, port: u16 },
}

/// A seed that is not `host:port`. [`GeoPeerLinkConfig::fault`] refuses one
/// before the boot gets here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedError(pub String);

impl Display for SeedError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} is not host:port", self.0)
    }
}

impl std::error::Error for SeedError {}

impl FromStr for Seed {
    type Err = SeedError;

    fn from_str(seed: &str) -> Result<Self, Self::Err> {
        let invalid = || SeedError(seed.to_owned());
        let (host, port) = seed.rsplit_once(':').ok_or_else(invalid)?;
        let port = port.parse::<u16>().map_err(|_| invalid())?;
        if let Some(bracketed) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
            let address = bracketed.parse::<IpAddr>().map_err(|_| invalid())?;
            return Ok(Self::Address(SocketAddr::new(address, port)));
        }
        if host.is_empty() {
            return Err(invalid());
        }
        Ok(host.parse::<IpAddr>().map_or_else(
            |_| Self::Host {
                name: host.to_owned(),
                port,
            },
            |address| Self::Address(SocketAddr::new(address, port)),
        ))
    }
}

/// How the link of `link` dials and signs in, `None` for a peer without
/// link settings. A free function because neither type is this crate's.
#[must_use]
pub fn link_dial(link: &GeoPeerLinkConfig) -> Option<LinkDial> {
    if !link.is_configured() {
        return None;
    }
    let credentials = match link.credentials()? {
        GeoPeerLinkCredentials::Token(token) => {
            Credentials::PersonalAccessToken(SecretString::from(token.to_owned()))
        }
        GeoPeerLinkCredentials::Password { username, password } => Credentials::UsernamePassword(
            username.to_owned(),
            SecretString::from(password.to_owned()),
        ),
    };
    let tls = link.tls.enabled.then(|| PeerTlsSettings {
        ca_file: (!link.tls.ca_file.is_empty()).then(|| PathBuf::from(&link.tls.ca_file)),
        domain: (!link.tls.domain.is_empty()).then(|| link.tls.domain.clone()),
    });
    Some(LinkDial {
        tls,
        credentials,
        connect_timeout: link.connect_timeout.get_duration(),
        request_timeout: link.request_timeout.get_duration(),
    })
}

const _: () = assert!(LINK_PARTITIONS_PER_READ_MAX == MAX_PARTITIONS_PER_REQUEST);

/// How the shards pull the linked shadow topics: the `link_*` keys of
/// `[geo]`, which `Validatable::validate` bounded, and its
/// `manifest_poll_interval` for the manifests that a catch-up from a peer's
/// bucket reads, over the defaults of the rest.
#[must_use]
pub fn pull_settings(config: &GeoConfig) -> LinkPullSettings {
    let defaults = LinkPullSettings::new(config.origin.clone());
    let bytes = |size: IggyByteSize| u32::try_from(size.as_bytes_u64()).unwrap_or(u32::MAX);
    LinkPullSettings {
        read_wait: config.link_read_wait.get_duration(),
        partitions_per_read: config.link_partitions_per_read as usize,
        reads_in_flight: config.link_reads_in_flight as usize,
        read_bytes: bytes(config.link_read_bytes),
        partition_read_bytes: bytes(config.link_partition_read_bytes),
        position_interval: config.link_position_interval.get_duration(),
        manifest_interval: config.manifest_poll_interval.get_duration(),
        ..defaults
    }
}

/// Which peers hold the retention of this cluster's `geo_link` topics: every
/// peer of `[geo]`, with a link or not, up to the `link_hold_*` cap.
#[must_use]
pub fn hold_settings(config: &GeoConfig) -> LinkHoldSettings {
    let max_bytes = config.link_hold_max_size.as_bytes_u64();
    LinkHoldSettings {
        peers: config
            .peers
            .iter()
            .map(|peer| peer.origin.clone())
            .collect(),
        cap: LinkHoldCap {
            max_age: Some(config.link_hold_max_age),
            max_bytes: (max_bytes > 0).then_some(max_bytes),
        },
    }
}

/// Boot-time checks of the links, after `Validatable::validate`: a CA file
/// that cannot be read or a domain that is no server name refuses the boot,
/// because only a change of this node's settings repairs either. Nothing
/// here reaches a peer.
///
/// # Errors
/// [`ServerError::GeoPeer`] names the peer and the setting.
pub fn preflight(config: &GeoConfig) -> Result<(), ServerError> {
    let links = config
        .link_peers()
        .map(|(_, peer)| (&peer.origin, &peer.link))
        .chain(
            config
                .active_recover_links()
                .iter()
                .map(|entry| (&entry.origin, &entry.link)),
        );
    for (origin, link) in links {
        let refuse = |reason: String| ServerError::GeoPeer {
            origin: origin.clone(),
            reason,
        };
        let tls = &link.tls;
        if !tls.enabled {
            continue;
        }
        if !tls.domain.is_empty() && ServerName::try_from(tls.domain.as_str()).is_err() {
            return Err(refuse(format!(
                "link.tls.domain {:?} is no server name",
                tls.domain
            )));
        }
        if !tls.ca_file.is_empty() {
            let _: RootCertStore =
                message_bus::transports::tls::load_ca_pem(PathBuf::from(&tls.ca_file).as_path())
                    .map_err(|error| {
                        refuse(format!(
                            "link.tls.ca_file {:?} cannot be read: {error}",
                            tls.ca_file
                        ))
                    })?;
        }
    }
    Ok(())
}

/// The links of every peer of `config`, then those that only its recovery
/// dials, with the addresses of their seeds resolved as far as
/// [`BOOT_RESOLVE_WAIT`] allows. Starts the resolver thread when a peer has
/// a link.
///
/// # Errors
/// [`ServerError::GeoLinkResolver`] when the resolver thread cannot start.
pub fn node_links(config: &GeoConfig) -> Result<NodeLinks, ServerError> {
    let wake = ResolverWake::default();
    let mut resolved = Vec::new();
    let peers = config
        .peers
        .iter()
        .map(|peer| (&peer.origin, &peer.link, false))
        .chain(
            config
                .active_recover_links()
                .iter()
                .map(|entry| (&entry.origin, &entry.link, true)),
        )
        .map(|(origin, link, recovery_only)| {
            let dial = link_dial(link);
            let seeds: Vec<Seed> = link
                .addresses
                .iter()
                .filter_map(|seed| seed.parse().ok())
                .collect();
            let addresses = SharedLinkAddresses::new(
                LinkAddresses {
                    seeds: literal_seeds(&seeds),
                    hosts: Vec::new(),
                },
                wake.clone(),
            );
            let status = if dial.is_some() {
                resolved.push(ResolvedPeer {
                    origin: origin.clone(),
                    seeds,
                    addresses: addresses.clone(),
                    names: BTreeMap::new(),
                });
                SharedLinkStatus::configured()
            } else {
                SharedLinkStatus::default()
            };
            NodeLink {
                origin: origin.clone(),
                dial,
                addresses,
                status,
                accepted_successor: link.accepted_successor_uid(),
                recovery_only,
            }
        })
        .collect();
    if !resolved.is_empty() {
        start_resolver(resolved, wake)?;
    }
    Ok(NodeLinks {
        peers,
        positions: LinkPositions::default(),
    })
}

impl NodeLinks {
    /// What the node serves of the positions of the logs of `geo_link`
    /// topics.
    #[must_use]
    pub const fn positions(&self) -> &LinkPositions {
        &self.positions
    }

    /// The entries of a shard's [`PeerLinks`], each with the identity
    /// checks of the peer's store when `stores` holds one. Recovery-only
    /// links belong on shard 0 alone, which runs origin recovery.
    pub(crate) fn entries<B>(
        &self,
        stores: &PeerStores<B>,
        include_recovery_only: bool,
    ) -> Vec<PeerLinkEntry> {
        self.peers
            .iter()
            .filter(|peer| include_recovery_only || !peer.recovery_only)
            .map(|peer| PeerLinkEntry {
                origin: peer.origin.clone(),
                dial: peer.dial.clone(),
                addresses: peer.addresses.clone(),
                status: peer.status.clone(),
                store_status: stores
                    .get(&peer.origin)
                    .map(|store| store.shared_status().clone()),
                accepted_successor: peer.accepted_successor,
                recovery_only: peer.recovery_only,
            })
            .collect()
    }
}

/// Give `shard` its links to the geo peers and build each regular one whose
/// addresses are resolved, before the shard serves. Shard 0 also takes any
/// recovery-only links and exports the first state of every link.
pub fn start(shard: &Rc<ServerShard>, links: &NodeLinks) {
    if links.peers.is_empty() {
        return;
    }
    // The stores come first, see `geo_peers::start`.
    let entries = links.entries(&shard.peer_stores(), shard.id == 0);
    if entries.is_empty() {
        return;
    }
    shard.set_peer_links(PeerLinks::new(entries, shard.metrics().clone()));
    shard.peer_links().build();
    if shard.id != 0 {
        return;
    }
    for peer in &links.peers {
        let state = peer.status.get().state;
        shard
            .metrics()
            .set_geo_link_state(&peer.origin, state.label());
        if state == LinkState::NotConfigured {
            continue;
        }
        if peer.recovery_only {
            info!(
                origin = peer.origin,
                "geo peer link configured for the origin recovery only; the recovery asks the \
                 peer about its shadows of the lost cluster, and nothing is pulled from it"
            );
            continue;
        }
        info!(
            origin = peer.origin,
            "geo peer link configured; this node pulls the peer's geo_link topics once the \
             cluster it reaches proves to be the peer"
        );
    }
}

/// The seeds that are socket addresses already.
fn literal_seeds(seeds: &[Seed]) -> Vec<SocketAddr> {
    seeds
        .iter()
        .filter_map(|seed| match seed {
            Seed::Address(address) => Some(*address),
            Seed::Host { .. } => None,
        })
        .collect()
}

/// One peer as the resolver keeps it.
struct ResolvedPeer {
    origin: String,
    seeds: Vec<Seed>,
    addresses: SharedLinkAddresses,
    /// The addresses of each host name as its last successful resolution
    /// found them.
    names: BTreeMap<String, Vec<IpAddr>>,
}

impl ResolvedPeer {
    /// Resolve the host names of the seeds and the ones the shards asked
    /// for with `resolve`, and publish the addresses. Returns whether a name
    /// has no address.
    fn round(&mut self, resolve: impl Fn(&str) -> io::Result<Vec<IpAddr>>) -> bool {
        let mut wanted: BTreeSet<String> = self
            .seeds
            .iter()
            .filter_map(|seed| match seed {
                Seed::Host { name, .. } => Some(name.clone()),
                Seed::Address(_) => None,
            })
            .collect();
        wanted.extend(self.addresses.wanted_hosts());
        let mut unresolved = false;
        for name in wanted {
            match resolve(&name) {
                Ok(found) if !found.is_empty() => {
                    let _: Option<Vec<IpAddr>> = self.names.insert(name, found);
                }
                Ok(_) => unresolved |= !self.names.contains_key(&name),
                Err(error) => {
                    if !self.names.contains_key(&name) {
                        unresolved = true;
                        warn!(
                            origin = self.origin,
                            host = name,
                            %error,
                            "cannot resolve a host name of a geo peer's link"
                        );
                    }
                }
            }
        }
        if self.addresses.publish(self.link_addresses()) {
            info!(
                origin = self.origin,
                "resolved new addresses of a geo peer's link"
            );
        }
        unresolved
    }

    /// The addresses of the seeds in the order of the settings, then the
    /// address of each host name.
    fn link_addresses(&self) -> LinkAddresses {
        let mut seeds = Vec::new();
        for seed in &self.seeds {
            match seed {
                Seed::Address(address) => seeds.push(*address),
                Seed::Host { name, port } => seeds.extend(
                    self.names
                        .get(name)
                        .into_iter()
                        .flatten()
                        .map(|address| SocketAddr::new(*address, *port)),
                ),
            }
        }
        let mut unique = BTreeSet::new();
        seeds.retain(|address| unique.insert(*address));
        // Every address of a name, so that the link verifies each node it
        // dials under a name against that name, not against its IP.
        let hosts = self
            .names
            .iter()
            .flat_map(|(name, found)| found.iter().map(|address| (name.clone(), *address)))
            .collect();
        LinkAddresses { seeds, hosts }
    }
}

/// The addresses of `host`, through the resolver of the operating system.
fn resolve_host(host: &str) -> io::Result<Vec<IpAddr>> {
    Ok((host, 0)
        .to_socket_addrs()?
        .map(|address| address.ip())
        .collect())
}

/// Start the resolver thread, and wait for its first round up to
/// [`BOOT_RESOLVE_WAIT`].
fn start_resolver(mut peers: Vec<ResolvedPeer>, wake: ResolverWake) -> Result<(), ServerError> {
    let (first_round, first_round_done) = sync_channel(1);
    drop(
        std::thread::Builder::new()
            .name("iggy-geo-link-dns".to_owned())
            .spawn(move || {
                let mut first_round = Some(first_round);
                loop {
                    peers.retain(|peer| !peer.addresses.is_retired());
                    if peers.is_empty() {
                        if let Some(done) = first_round.take() {
                            let _: Option<()> = done.send(()).ok();
                        }
                        return;
                    }
                    let mut unresolved = false;
                    for peer in &mut peers {
                        unresolved |= peer.round(resolve_host);
                    }
                    if let Some(done) = first_round.take() {
                        let _: Option<()> = done.send(()).ok();
                    }
                    wake.wait(if unresolved {
                        UNRESOLVED_INTERVAL
                    } else {
                        RESOLVE_INTERVAL
                    });
                }
            })
            .map_err(|source| ServerError::GeoLinkResolver { source })?,
    );
    if first_round_done.recv_timeout(BOOT_RESOLVE_WAIT).is_err() {
        warn!(
            "the host names of the geo peers' links did not resolve within {BOOT_RESOLVE_WAIT:?}; \
             their links wait for them"
        );
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests {
    use super::*;
    use configs::geo::{GeoPeerConfig, GeoRecoverLinkConfig};
    use configs::geo_link::GeoPeerLinkTlsConfig;
    use iggy_common::IggyDuration;
    use secrecy::ExposeSecret;
    use std::cell::RefCell;
    use std::net::Ipv4Addr;

    #[test]
    fn given_link_keys_when_building_the_pull_settings_should_take_them_over_the_defaults() {
        let config = GeoConfig {
            origin: "dc-a".to_owned(),
            link_read_wait: IggyDuration::new_from_secs(2),
            link_read_bytes: IggyByteSize::from(8 << 20),
            link_partition_read_bytes: IggyByteSize::from(512 << 10),
            link_partitions_per_read: 64,
            link_reads_in_flight: 8,
            link_position_interval: IggyDuration::new(Duration::from_millis(500)),
            manifest_poll_interval: IggyDuration::new_from_secs(3),
            ..GeoConfig::default()
        };
        let defaults = LinkPullSettings::new("dc-a".to_owned());

        let settings = pull_settings(&config);

        assert_eq!(settings.own_origin, "dc-a");
        assert_eq!(settings.read_wait, Duration::from_secs(2));
        assert_eq!(settings.read_bytes, 8 << 20);
        assert_eq!(settings.partition_read_bytes, 512 << 10);
        assert_eq!(settings.partitions_per_read, 64);
        assert_eq!(settings.reads_in_flight, 8);
        assert_eq!(settings.position_interval, Duration::from_millis(500));
        assert_eq!(settings.manifest_interval, Duration::from_secs(3));
        assert_eq!(settings.scan_interval, defaults.scan_interval);
        assert_eq!(settings.read_count, defaults.read_count);
        assert_eq!(settings.tick, defaults.tick);

        let unset = pull_settings(&GeoConfig::default());
        assert_eq!(unset.read_wait, defaults.read_wait);
        assert_eq!(unset.read_bytes, defaults.read_bytes);
        assert_eq!(unset.partition_read_bytes, defaults.partition_read_bytes);
        assert_eq!(unset.partitions_per_read, defaults.partitions_per_read);
        assert_eq!(unset.reads_in_flight, defaults.reads_in_flight);
        assert_eq!(unset.position_interval, defaults.position_interval);
    }

    fn link(addresses: &[&str]) -> GeoPeerLinkConfig {
        GeoPeerLinkConfig {
            addresses: addresses
                .iter()
                .map(|address| (*address).to_owned())
                .collect(),
            username: "link".to_owned(),
            password: "secret".to_owned(),
            ..GeoPeerLinkConfig::default()
        }
    }

    fn geo_peer(origin: &str, link: GeoPeerLinkConfig) -> GeoPeerConfig {
        GeoPeerConfig {
            origin: origin.to_owned(),
            link,
            ..GeoPeerConfig::default()
        }
    }

    fn ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    fn peer(seeds: &[&str]) -> ResolvedPeer {
        ResolvedPeer {
            origin: "dc-b".to_owned(),
            seeds: seeds.iter().map(|seed| seed.parse().unwrap()).collect(),
            addresses: SharedLinkAddresses::new(LinkAddresses::default(), ResolverWake::default()),
            names: BTreeMap::new(),
        }
    }

    #[test]
    fn given_seeds_of_each_form_when_parsed_should_keep_addresses_and_names_apart() {
        assert_eq!(
            "10.0.0.1:8090".parse(),
            Ok(Seed::Address(SocketAddr::new(ip(1), 8090)))
        );
        assert_eq!(
            "[::1]:8090".parse(),
            Ok(Seed::Address("[::1]:8090".parse().unwrap()))
        );
        assert_eq!(
            "dc-b-1.example.com:8090".parse(),
            Ok(Seed::Host {
                name: "dc-b-1.example.com".to_owned(),
                port: 8090
            })
        );
        assert!("dc-b".parse::<Seed>().is_err());
        assert!(":8090".parse::<Seed>().is_err());
        assert!("[not-an-ip]:8090".parse::<Seed>().is_err());
    }

    #[test]
    fn given_a_link_with_a_password_when_mapped_should_dial_with_its_settings() {
        let mut config = link(&["10.0.0.1:8090"]);
        config.connect_timeout = IggyDuration::new(Duration::from_secs(3));
        config.request_timeout = IggyDuration::new(Duration::from_secs(12));

        let dial = link_dial(&config).expect("a link");

        let Credentials::UsernamePassword(username, password) = &dial.credentials else {
            panic!("not a password: {:?}", dial.credentials);
        };
        assert_eq!(username, "link");
        assert_eq!(password.expose_secret(), "secret");
        assert!(dial.tls.is_none());
        assert_eq!(dial.connect_timeout, Duration::from_secs(3));
        assert_eq!(dial.request_timeout, Duration::from_secs(12));
    }

    #[test]
    fn given_a_token_and_tls_when_mapped_should_dial_with_the_token_and_the_tls_settings() {
        let mut config = link(&["10.0.0.1:8090"]);
        config.token = "token".to_owned();
        config.tls = GeoPeerLinkTlsConfig {
            enabled: true,
            ca_file: "/etc/iggy/ca.pem".to_owned(),
            domain: String::new(),
        };

        let dial = link_dial(&config).expect("a link");

        let Credentials::PersonalAccessToken(token) = &dial.credentials else {
            panic!("not a token: {:?}", dial.credentials);
        };
        assert_eq!(token.expose_secret(), "token");
        let tls = dial.tls.expect("tls");
        assert_eq!(tls.ca_file, Some(PathBuf::from("/etc/iggy/ca.pem")));
        assert_eq!(tls.domain, None);
    }

    #[test]
    fn given_no_addresses_when_mapped_should_dial_nothing() {
        assert!(link_dial(&GeoPeerLinkConfig::default()).is_none());
    }

    #[test]
    fn given_a_domain_that_is_no_server_name_or_a_missing_ca_file_when_checked_should_refuse() {
        let config = |tls: GeoPeerLinkTlsConfig| GeoConfig {
            peers: vec![geo_peer(
                "dc-b",
                GeoPeerLinkConfig {
                    tls,
                    ..link(&["10.0.0.1:8090"])
                },
            )],
            ..GeoConfig::default()
        };
        let bad_domain = config(GeoPeerLinkTlsConfig {
            enabled: true,
            ca_file: String::new(),
            domain: "not a name".to_owned(),
        });
        let missing_ca = config(GeoPeerLinkTlsConfig {
            enabled: true,
            ca_file: "/nonexistent/iggy-link-ca.pem".to_owned(),
            domain: String::new(),
        });
        let fine = config(GeoPeerLinkTlsConfig {
            enabled: true,
            ca_file: String::new(),
            domain: "dc-b.example.com".to_owned(),
        });

        assert!(matches!(
            preflight(&bad_domain),
            Err(ServerError::GeoPeer { origin, .. }) if origin == "dc-b"
        ));
        assert!(matches!(
            preflight(&missing_ca),
            Err(ServerError::GeoPeer { origin, .. }) if origin == "dc-b"
        ));
        assert!(preflight(&fine).is_ok());
    }

    #[test]
    fn given_named_seeds_when_resolved_should_publish_every_address_with_its_port_and_name() {
        let mut peer = peer(&["10.0.0.9:8090", "dc-b-1:8091"]);

        let unresolved = peer.round(|_| Ok(vec![ip(1), ip(2)]));

        assert!(!unresolved);
        let (version, addresses) = peer.addresses.read();
        assert_eq!(version, 1);
        assert_eq!(
            addresses.seeds,
            vec![
                SocketAddr::new(ip(9), 8090),
                SocketAddr::new(ip(1), 8091),
                SocketAddr::new(ip(2), 8091),
            ]
        );
        assert_eq!(
            addresses.hosts,
            vec![("dc-b-1".to_owned(), ip(1)), ("dc-b-1".to_owned(), ip(2))]
        );
    }

    #[test]
    fn given_a_name_that_stops_resolving_when_resolved_again_should_keep_its_addresses() {
        let mut peer = peer(&["dc-b-1:8090"]);
        assert!(!peer.round(|_| Ok(vec![ip(1)])));

        let unresolved = peer.round(|_| Err(io::Error::other("no answer")));

        assert!(!unresolved);
        assert_eq!(
            peer.addresses.read(),
            (
                1,
                LinkAddresses {
                    seeds: vec![SocketAddr::new(ip(1), 8090)],
                    hosts: vec![("dc-b-1".to_owned(), ip(1))],
                }
            )
        );
    }

    #[test]
    fn given_a_name_that_never_resolved_when_resolved_should_ask_for_another_round_soon() {
        let mut peer = peer(&["dc-b-1:8090"]);

        assert!(peer.round(|_| Err(io::Error::other("no answer"))));
        assert_eq!(peer.addresses.read().1.seeds, Vec::<SocketAddr>::new());
    }

    #[test]
    fn given_hosts_that_a_link_asked_for_when_resolved_should_publish_their_addresses() {
        let mut peer = peer(&["10.0.0.9:8090"]);
        peer.addresses.want_hosts(&["dc-b-2".to_owned()]);
        let asked = RefCell::new(Vec::new());

        peer.round(|name| {
            asked.borrow_mut().push(name.to_owned());
            Ok(vec![ip(2)])
        });

        assert_eq!(asked.into_inner(), vec!["dc-b-2".to_owned()]);
        let (_, addresses) = peer.addresses.read();
        assert_eq!(addresses.seeds, vec![SocketAddr::new(ip(9), 8090)]);
        assert_eq!(addresses.hosts, vec![("dc-b-2".to_owned(), ip(2))]);
    }

    #[test]
    fn given_peers_with_and_without_links_when_built_should_keep_an_entry_for_each() {
        let config = GeoConfig {
            peers: vec![
                geo_peer(
                    "dc-b",
                    GeoPeerLinkConfig {
                        accept_successor_uid: "0000000000000000000000000000c0c0".to_owned(),
                        ..link(&["10.0.0.1:8090"])
                    },
                ),
                geo_peer("dc-c", GeoPeerLinkConfig::default()),
            ],
            ..GeoConfig::default()
        };

        let links = node_links(&config).expect("links");

        let entries = links.entries(&PeerStores::<()>::default(), true);
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| entry.store_status.is_none()));
        assert!(entries[0].dial.is_some());
        assert_eq!(entries[0].accepted_successor, Some(0xc0c0));
        assert_eq!(entries[1].accepted_successor, None);
        assert_eq!(entries[0].status.get().state, LinkState::Connecting);
        assert_eq!(
            entries[0].addresses.read().1.seeds,
            vec![SocketAddr::new(ip(1), 8090)]
        );
        assert!(entries[1].dial.is_none());
        assert_eq!(entries[1].status.get().state, LinkState::NotConfigured);
    }

    #[test]
    fn given_a_recover_link_when_built_should_add_a_recovery_only_entry_while_a_recovery_is_configured()
     {
        let recovering = GeoConfig {
            origin: "dc-a".to_owned(),
            recover_cluster_uid: "0000000000000000000000000000000a".to_owned(),
            peers: vec![geo_peer("dc-b", link(&["10.0.0.1:8090"]))],
            recover_links: vec![GeoRecoverLinkConfig {
                origin: "dc-q".to_owned(),
                link: link(&["10.0.0.2:8090"]),
            }],
            ..GeoConfig::default()
        };
        let not_recovering = GeoConfig {
            recover_cluster_uid: String::new(),
            ..recovering.clone()
        };

        let recovered = node_links(&recovering).expect("links");
        let entries = recovered.entries(&PeerStores::<()>::default(), true);
        let worker_entries = recovered.entries(&PeerStores::<()>::default(), false);
        let idle = node_links(&not_recovering)
            .expect("links")
            .entries(&PeerStores::<()>::default(), true);

        let roles = |built: &[PeerLinkEntry]| -> Vec<(String, bool)> {
            built
                .iter()
                .map(|entry| (entry.origin.clone(), entry.recovery_only))
                .collect()
        };
        assert_eq!(
            roles(&entries),
            [("dc-b".to_owned(), false), ("dc-q".to_owned(), true)]
        );
        assert_eq!(
            roles(&worker_entries),
            [("dc-b".to_owned(), false)],
            "non-zero shards omit recovery-only links"
        );
        assert!(entries[1].dial.is_some());
        assert_eq!(
            entries[1].addresses.read().1.seeds,
            vec![SocketAddr::new(ip(2), 8090)]
        );
        assert_eq!(roles(&idle), [("dc-b".to_owned(), false)]);
    }
}
