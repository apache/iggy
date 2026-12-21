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

//! On-disk schema of the link to a peer cluster, the `[geo.peers.link]`
//! table: how this cluster dials the peer to pull its `geo_link` topics.
//!
//! The link is a client of the peer: it connects to the TCP listeners that
//! the peer's nodes serve clients on, logs in as a user of the peer, and
//! reads with the commands every client has. The table is optional. Without
//! addresses the peer has no link, and this cluster pulls nothing from it.
//!
//! How the link pulls, the same for every peer, is set by the `link_*` keys
//! of `[geo]`, see [`GeoLinkPullFault`].

use super::geo::{GeoConfig, parse_cluster_uid};
use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::{IggyDuration, MAX_DEFERRED_POLL_WAIT_US, MIN_DEFERRED_POLL_MAX_BYTES};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::fmt::{self, Debug, Display, Formatter};
use std::time::Duration;

/// The most seed addresses of one link. A cluster names all of its nodes
/// once the link reaches one of them, so a few seeds are enough.
pub const MAX_LINK_ADDRESSES: usize = 32;

/// The shortest `request_timeout`. A pull waits on the peer for new
/// messages, and its wait has to fit inside the timeout of its request.
pub const LINK_REQUEST_TIMEOUT_MIN: Duration = Duration::from_secs(1);

/// The most partitions that one read of the link names: the most that a
/// `FetchMessages` request carries.
pub const LINK_PARTITIONS_PER_READ_MAX: u32 = 1000;

/// The most reads of one partition that the link keeps at the origin at once.
///
/// Each one waits there as a deferred poll of the link's session, which the
/// origin's `sharding.deferred_poll_max_pending_per_session` bounds as well.
pub const LINK_READS_IN_FLIGHT_MAX: u32 = 32;

/// How this cluster dials one peer cluster.
#[serde_as]
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoPeerLinkConfig {
    /// Where the link first connects: the client TCP listener of some of the
    /// peer's nodes, each as `host:port`. The link learns the other nodes
    /// from the peer. Empty, the default, means that the peer has no link.
    #[serde(default)]
    pub addresses: Vec<String>,
    /// TLS of the connections to the peer.
    #[serde(default)]
    pub tls: GeoPeerLinkTlsConfig,
    /// The user of the peer cluster that the link logs in as, with
    /// `password`. It needs the permission to read the peer's geo topics and
    /// to manage them, which the link's consumer group on each of them takes.
    #[serde(default)]
    pub username: String,
    /// The password of `username`.
    // skip_serializing keeps credentials out of the runtime
    // `current_config.toml`, as for the keys of the peer's store.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub password: String,
    /// A personal access token of a user of the peer cluster, in place of
    /// `username` and `password`. When both are set, the link logs in with
    /// the token.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub token: String,
    /// How long the link waits for a connection to one address, the TLS
    /// handshake included, before it tries the next.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_connect_timeout")]
    #[config_env(leaf)]
    pub connect_timeout: IggyDuration,
    /// How long the link waits for the answer to one request before it
    /// drops the connection. A pull waits on the peer for new messages for
    /// less than this.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_request_timeout")]
    #[config_env(leaf)]
    pub request_timeout: IggyDuration,
    /// The `cluster_uid` of a cluster that recovered the peer, as 32
    /// lowercase hex digits, which the link may follow as the successor of
    /// the peer's cluster. Empty, the default, follows no successor unless
    /// this cluster reads the peer's store, where the recovery record proves
    /// one. A cluster restored from a copy of the peer's store names the
    /// peer's cluster as its predecessor too, and only the operator can tell
    /// the two apart for a peer that this cluster only dials.
    #[serde(default)]
    pub accept_successor_uid: String,
}

/// TLS of the connections of one link.
#[derive(Debug, Default, Deserialize, Serialize, Clone, PartialEq, Eq, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoPeerLinkTlsConfig {
    /// Whether the link wraps every connection in TLS. The peer's TCP
    /// listeners take either TLS or plain connections, never both.
    #[serde(default)]
    pub enabled: bool,
    /// A PEM file of the certificate authorities that sign the certificates
    /// of the peer's nodes. Empty verifies against the public authorities
    /// that the server is built with.
    #[serde(default)]
    pub ca_file: String,
    /// The name that the certificate of every node of the peer must carry.
    /// Empty verifies each node against the host the link dialled.
    #[serde(default)]
    pub domain: String,
}

/// What the link logs in to the peer with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GeoPeerLinkCredentials<'a> {
    /// A personal access token.
    Token(&'a str),
    /// A user and its password.
    Password {
        /// The user to log in as.
        username: &'a str,
        /// The password of that user.
        password: &'a str,
    },
}

/// Why the link of a peer can never work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GeoPeerLinkFault {
    /// A key of the link is set while `addresses` is empty.
    SettingWithoutAddresses {
        /// The key that is set.
        key: &'static str,
    },
    /// `addresses` holds more than [`MAX_LINK_ADDRESSES`] entries.
    TooManyAddresses {
        /// How many entries it holds.
        count: usize,
    },
    /// `addresses[index]` is not `host:port`.
    Address {
        /// The position of the address in `addresses`.
        index: usize,
        /// The address as configured.
        address: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// `addresses[index]` repeats an earlier address.
    DuplicateAddress {
        /// The position of the repeat in `addresses`.
        index: usize,
        /// The repeated address.
        address: String,
    },
    /// Neither a token nor a user with a password.
    NoCredentials,
    /// One of `username` and `password` without the other.
    HalfOfThePassword {
        /// The key that is empty.
        missing: &'static str,
        /// The key that is set.
        set: &'static str,
    },
    /// A key of `tls` is set while `tls.enabled` is false.
    TlsSettingWithoutTls {
        /// The key that is set.
        key: &'static str,
    },
    /// A timeout of the link is zero.
    ZeroTimeout {
        /// The timeout's key.
        key: &'static str,
    },
    /// `request_timeout` is shorter than [`LINK_REQUEST_TIMEOUT_MIN`].
    RequestTimeoutTooShort,
    /// `accept_successor_uid` is not 32 lowercase hex digits.
    SuccessorUid {
        /// The configured value.
        uid: String,
    },
}

impl Default for GeoPeerLinkConfig {
    fn default() -> Self {
        Self {
            addresses: Vec::new(),
            tls: GeoPeerLinkTlsConfig::default(),
            username: String::new(),
            password: String::new(),
            token: String::new(),
            connect_timeout: default_connect_timeout(),
            request_timeout: default_request_timeout(),
            accept_successor_uid: String::new(),
        }
    }
}

impl GeoPeerLinkConfig {
    /// Whether the peer has a link: it names an address to dial.
    #[must_use]
    pub const fn is_configured(&self) -> bool {
        !self.addresses.is_empty()
    }

    /// The `cluster_uid` that [`Self::accept_successor_uid`] names, `None`
    /// when it is empty or not 32 lowercase hex digits.
    #[must_use]
    pub fn accepted_successor_uid(&self) -> Option<u128> {
        parse_cluster_uid(&self.accept_successor_uid)
    }

    /// What the link logs in with: the token when one is set, or else the
    /// user and its password. `None` without either, which
    /// [`Self::fault`] refuses for a link with addresses.
    #[must_use]
    pub fn credentials(&self) -> Option<GeoPeerLinkCredentials<'_>> {
        if !self.token.is_empty() {
            Some(GeoPeerLinkCredentials::Token(&self.token))
        } else if !self.username.is_empty() && !self.password.is_empty() {
            Some(GeoPeerLinkCredentials::Password {
                username: &self.username,
                password: &self.password,
            })
        } else {
            None
        }
    }

    /// Why this link can never work, or `None`. A table without addresses
    /// is no link, so every other key of it must be unset.
    #[must_use]
    pub fn fault(&self) -> Option<GeoPeerLinkFault> {
        if !self.is_configured() {
            return self
                .first_set_key()
                .map(|key| GeoPeerLinkFault::SettingWithoutAddresses { key });
        }
        if self.addresses.len() > MAX_LINK_ADDRESSES {
            return Some(GeoPeerLinkFault::TooManyAddresses {
                count: self.addresses.len(),
            });
        }
        for (index, address) in self.addresses.iter().enumerate() {
            if let Err(reason) = check_link_address(address) {
                return Some(GeoPeerLinkFault::Address {
                    index,
                    address: address.clone(),
                    reason,
                });
            }
            if self.addresses[..index].contains(address) {
                return Some(GeoPeerLinkFault::DuplicateAddress {
                    index,
                    address: address.clone(),
                });
            }
        }
        match (self.username.is_empty(), self.password.is_empty()) {
            (true, false) => {
                return Some(GeoPeerLinkFault::HalfOfThePassword {
                    missing: "username",
                    set: "password",
                });
            }
            (false, true) => {
                return Some(GeoPeerLinkFault::HalfOfThePassword {
                    missing: "password",
                    set: "username",
                });
            }
            (true, true) if self.token.is_empty() => return Some(GeoPeerLinkFault::NoCredentials),
            (true, true) | (false, false) => {}
        }
        if !self.tls.enabled
            && let Some(key) = self.tls.first_set_key()
        {
            return Some(GeoPeerLinkFault::TlsSettingWithoutTls { key });
        }
        if self.connect_timeout.is_zero() {
            return Some(GeoPeerLinkFault::ZeroTimeout {
                key: "connect_timeout",
            });
        }
        if self.request_timeout.is_zero() {
            return Some(GeoPeerLinkFault::ZeroTimeout {
                key: "request_timeout",
            });
        }
        if self.request_timeout.get_duration() < LINK_REQUEST_TIMEOUT_MIN {
            return Some(GeoPeerLinkFault::RequestTimeoutTooShort);
        }
        if !self.accept_successor_uid.is_empty() && self.accepted_successor_uid().is_none() {
            return Some(GeoPeerLinkFault::SuccessorUid {
                uid: self.accept_successor_uid.clone(),
            });
        }
        None
    }

    /// The first key that says how to dial or log in, of a table that names
    /// no address. The timeouts have defaults, so they are not asked.
    const fn first_set_key(&self) -> Option<&'static str> {
        if !self.username.is_empty() {
            Some("username")
        } else if !self.password.is_empty() {
            Some("password")
        } else if !self.token.is_empty() {
            Some("token")
        } else if !self.accept_successor_uid.is_empty() {
            Some("accept_successor_uid")
        } else if self.tls.enabled {
            Some("tls.enabled")
        } else {
            self.tls.first_set_key()
        }
    }

    /// What the printed configuration shows for the credentials.
    const fn shown_credentials(&self) -> &'static str {
        if self.token.is_empty() && self.password.is_empty() {
            "none"
        } else {
            "[redacted]"
        }
    }
}

impl GeoPeerLinkTlsConfig {
    const fn first_set_key(&self) -> Option<&'static str> {
        if !self.ca_file.is_empty() {
            Some("tls.ca_file")
        } else if !self.domain.is_empty() {
            Some("tls.domain")
        } else {
            None
        }
    }
}

/// Why `address` is not the `host:port` of a TCP listener: a host name or
/// an IPv4 address, or an IPv6 address in brackets, then `:` and a port from
/// 1 to 65535.
///
/// # Errors
/// The reason, as a phrase that follows the address.
pub fn check_link_address(address: &str) -> Result<(), &'static str> {
    let Some((host, port)) = address.rsplit_once(':') else {
        return Err("must be host:port");
    };
    if host.is_empty() {
        return Err("names no host");
    }
    if host.contains(char::is_whitespace) {
        return Err("holds a space in its host");
    }
    let bracketed = host.starts_with('[') && host.ends_with(']');
    if host.contains(':') && !bracketed {
        return Err("must put an IPv6 address in brackets, as [::1]:8090");
    }
    if bracketed && host.len() == 2 {
        return Err("names no host");
    }
    match port.parse::<u16>() {
        Ok(0) | Err(_) => Err("must end with a port from 1 to 65535"),
        Ok(_) => Ok(()),
    }
}

/// Prints what [`Display`] prints, so credentials never show.
impl Debug for GeoPeerLinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

/// Prints whether credentials are set, never their values.
impl Display for GeoPeerLinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{{ addresses: {:?}, tls: {}, username: {}, credentials: {}, connect_timeout: {}, \
             request_timeout: {}, accept_successor_uid: {} }}",
            self.addresses,
            self.tls,
            self.username,
            self.shown_credentials(),
            self.connect_timeout,
            self.request_timeout,
            self.accept_successor_uid,
        )
    }
}

impl Display for GeoPeerLinkTlsConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{{ enabled: {}, ca_file: {}, domain: {} }}",
            self.enabled, self.ca_file, self.domain
        )
    }
}

impl Display for GeoPeerLinkFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::SettingWithoutAddresses { key } => write!(
                f,
                "link.{key} is set, and link.addresses names no node of the peer to dial"
            ),
            Self::TooManyAddresses { count } => write!(
                f,
                "link.addresses holds {count} entries, more than {MAX_LINK_ADDRESSES}"
            ),
            Self::Address {
                index,
                address,
                reason,
            } => write!(f, "link.addresses[{index}] {address:?} {reason}"),
            Self::DuplicateAddress { index, address } => write!(
                f,
                "link.addresses[{index}] {address:?} repeats an earlier address"
            ),
            Self::NoCredentials => f.write_str(
                "link needs credentials of the peer cluster: token, or username and password",
            ),
            Self::HalfOfThePassword { missing, set } => {
                write!(f, "link.{missing} must be set with link.{set}")
            }
            Self::TlsSettingWithoutTls { key } => {
                write!(f, "link.{key} needs link.tls.enabled = true")
            }
            Self::ZeroTimeout { key } => write!(f, "link.{key} must be longer than zero"),
            Self::RequestTimeoutTooShort => write!(
                f,
                "link.request_timeout must be at least {}",
                IggyDuration::new(LINK_REQUEST_TIMEOUT_MIN)
            ),
            Self::SuccessorUid { uid } => write!(
                f,
                "link.accept_successor_uid {uid:?} must be 32 lowercase hex digits"
            ),
        }
    }
}

impl std::error::Error for GeoPeerLinkFault {}

/// Why the `link_*` keys of `[geo]` can never make a read of the link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GeoLinkPullFault {
    /// An interval of the link is zero.
    ZeroInterval {
        /// The interval's key.
        key: &'static str,
    },
    /// `link_read_wait` is past the longest wait that a read can ask for.
    ReadWaitTooLong,
    /// A byte limit cannot hold a single message.
    ReadBytesTooSmall {
        /// The limit's key.
        key: &'static str,
    },
    /// A byte limit does not fit in a read, which carries it in 32 bits.
    ReadBytesTooLarge {
        /// The limit's key.
        key: &'static str,
    },
    /// `link_partition_read_bytes` is above `link_read_bytes`.
    PartitionReadBytesAboveReadBytes,
    /// `link_partitions_per_read` is outside 1 to [`LINK_PARTITIONS_PER_READ_MAX`].
    PartitionsPerRead {
        /// The configured count.
        count: u32,
    },
    /// `link_reads_in_flight` is outside 1 to [`LINK_READS_IN_FLIGHT_MAX`].
    ReadsInFlight {
        /// The configured count.
        count: u32,
    },
}

impl Display for GeoLinkPullFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroInterval { key } => write!(f, "{key} must be longer than zero"),
            Self::ReadWaitTooLong => write!(
                f,
                "link_read_wait must be at most {}",
                IggyDuration::new(Duration::from_micros(MAX_DEFERRED_POLL_WAIT_US))
            ),
            Self::ReadBytesTooSmall { key } => write!(
                f,
                "{key} must be at least {MIN_DEFERRED_POLL_MAX_BYTES} bytes, which hold one \
                 message"
            ),
            Self::ReadBytesTooLarge { key } => {
                write!(f, "{key} must be at most {} bytes", u32::MAX)
            }
            Self::PartitionReadBytesAboveReadBytes => {
                f.write_str("link_partition_read_bytes must be at most link_read_bytes")
            }
            Self::PartitionsPerRead { count } => write!(
                f,
                "link_partitions_per_read is {count}, and must be from 1 to \
                 {LINK_PARTITIONS_PER_READ_MAX}"
            ),
            Self::ReadsInFlight { count } => write!(
                f,
                "link_reads_in_flight is {count}, and must be from 1 to \
                 {LINK_READS_IN_FLIGHT_MAX}"
            ),
        }
    }
}

impl std::error::Error for GeoLinkPullFault {}

impl GeoConfig {
    /// Why the `link_*` keys can never make a read of the link, or `None`.
    #[must_use]
    pub fn link_pull_fault(&self) -> Option<GeoLinkPullFault> {
        for (key, interval) in [
            ("link_read_wait", self.link_read_wait),
            ("link_position_interval", self.link_position_interval),
        ] {
            if interval.is_zero() {
                return Some(GeoLinkPullFault::ZeroInterval { key });
            }
        }
        if self.link_read_wait.get_duration() > Duration::from_micros(MAX_DEFERRED_POLL_WAIT_US) {
            return Some(GeoLinkPullFault::ReadWaitTooLong);
        }
        for (key, bytes) in [
            ("link_read_bytes", self.link_read_bytes.as_bytes_u64()),
            (
                "link_partition_read_bytes",
                self.link_partition_read_bytes.as_bytes_u64(),
            ),
        ] {
            if bytes < MIN_DEFERRED_POLL_MAX_BYTES as u64 {
                return Some(GeoLinkPullFault::ReadBytesTooSmall { key });
            }
            if bytes > u64::from(u32::MAX) {
                return Some(GeoLinkPullFault::ReadBytesTooLarge { key });
            }
        }
        if self.link_partition_read_bytes > self.link_read_bytes {
            return Some(GeoLinkPullFault::PartitionReadBytesAboveReadBytes);
        }
        if !(1..=LINK_PARTITIONS_PER_READ_MAX).contains(&self.link_partitions_per_read) {
            return Some(GeoLinkPullFault::PartitionsPerRead {
                count: self.link_partitions_per_read,
            });
        }
        if !(1..=LINK_READS_IN_FLIGHT_MAX).contains(&self.link_reads_in_flight) {
            return Some(GeoLinkPullFault::ReadsInFlight {
                count: self.link_reads_in_flight,
            });
        }
        None
    }
}

/// Five seconds: a node that does not answer within them is down or behind
/// a partition, and the link tries the next address.
const fn default_connect_timeout() -> IggyDuration {
    IggyDuration::new_from_secs(5)
}

/// Thirty seconds: room for a pull that waits a few seconds on the peer for
/// new messages, and short enough to notice a connection that died silently.
const fn default_request_timeout() -> IggyDuration {
    IggyDuration::new_from_secs(30)
}

#[cfg(test)]
mod tests {
    use iggy_common::{IggyByteSize, Validatable};

    use super::*;

    fn link() -> GeoPeerLinkConfig {
        GeoPeerLinkConfig {
            addresses: vec!["dc-b-1.example.com:8090".to_owned()],
            username: "link".to_owned(),
            password: "secret-password".to_owned(),
            ..GeoPeerLinkConfig::default()
        }
    }

    #[test]
    fn given_an_empty_table_when_checked_should_be_no_link_and_no_fault() {
        let link = GeoPeerLinkConfig::default();

        assert!(!link.is_configured());
        assert_eq!(link.fault(), None);
        assert_eq!(link.connect_timeout.get_duration(), Duration::from_secs(5));
        assert_eq!(link.request_timeout.get_duration(), Duration::from_secs(30));
    }

    #[test]
    fn given_settings_without_addresses_when_checked_should_name_the_first_one() {
        let without = |change: fn(&mut GeoPeerLinkConfig)| {
            let mut link = GeoPeerLinkConfig::default();
            change(&mut link);
            link.fault()
        };
        for (fault, key) in [
            (
                without(|link| link.username = "link".to_owned()),
                "username",
            ),
            (without(|link| link.password = "p".to_owned()), "password"),
            (without(|link| link.token = "t".to_owned()), "token"),
            (
                without(|link| link.accept_successor_uid = "0".repeat(32)),
                "accept_successor_uid",
            ),
            (without(|link| link.tls.enabled = true), "tls.enabled"),
            (
                without(|link| link.tls.ca_file = "/etc/ca.pem".to_owned()),
                "tls.ca_file",
            ),
            (
                without(|link| link.tls.domain = "dc-b".to_owned()),
                "tls.domain",
            ),
        ] {
            assert_eq!(
                fault,
                Some(GeoPeerLinkFault::SettingWithoutAddresses { key })
            );
        }
    }

    #[test]
    fn given_an_accepted_successor_uid_when_checked_should_take_only_32_lowercase_hex_digits() {
        let uid = "0123456789abcdef0011223344556677";
        let with_uid = |accept_successor_uid: &str| GeoPeerLinkConfig {
            accept_successor_uid: accept_successor_uid.to_owned(),
            ..link()
        };

        assert_eq!(link().accepted_successor_uid(), None);
        assert_eq!(with_uid(uid).fault(), None);
        assert_eq!(
            with_uid(uid).accepted_successor_uid(),
            Some(0x0123_4567_89ab_cdef_0011_2233_4455_6677)
        );
        assert!(format!("{}", with_uid(uid)).contains(uid));
        for refused in [
            "0123456789ABCDEF0011223344556677",
            "0123456789abcdef001122334455667",
            "0x23456789abcdef0011223344556677",
            " 123456789abcdef0011223344556677",
        ] {
            assert_eq!(
                with_uid(refused).fault(),
                Some(GeoPeerLinkFault::SuccessorUid {
                    uid: refused.to_owned()
                }),
                "{refused}"
            );
        }
    }

    #[test]
    fn given_addresses_when_checked_should_take_only_host_and_port() {
        for address in [
            "dc-b-1.example.com:8090",
            "10.0.0.7:8090",
            "[::1]:8090",
            "[2001:db8::7]:65535",
            "localhost:1",
        ] {
            assert_eq!(check_link_address(address), Ok(()), "{address}");
        }
        for address in [
            "",
            "dc-b-1.example.com",
            ":8090",
            "dc-b-1:0",
            "dc-b-1:65536",
            "dc-b-1:port",
            "::1:8090",
            "[]:8090",
            "dc b:8090",
            "tcp://dc-b-1:8090/",
        ] {
            assert!(check_link_address(address).is_err(), "{address}");
        }

        let mut bad = link();
        bad.addresses.push("dc-b-2".to_owned());
        assert_eq!(
            bad.fault(),
            Some(GeoPeerLinkFault::Address {
                index: 1,
                address: "dc-b-2".to_owned(),
                reason: "must be host:port",
            })
        );
        let mut twice = link();
        twice.addresses.push(twice.addresses[0].clone());
        assert_eq!(
            twice.fault(),
            Some(GeoPeerLinkFault::DuplicateAddress {
                index: 1,
                address: "dc-b-1.example.com:8090".to_owned(),
            })
        );
        let mut many = link();
        many.addresses = (0..=MAX_LINK_ADDRESSES)
            .map(|node| format!("dc-b-{node}:8090"))
            .collect();
        assert_eq!(
            many.fault(),
            Some(GeoPeerLinkFault::TooManyAddresses {
                count: MAX_LINK_ADDRESSES + 1
            })
        );
    }

    #[test]
    fn given_credentials_when_checked_should_need_a_token_or_a_whole_password_and_prefer_the_token()
    {
        assert_eq!(link().fault(), None);
        assert!(matches!(
            link().credentials(),
            Some(GeoPeerLinkCredentials::Password {
                username: "link",
                password: "secret-password"
            })
        ));

        let token = GeoPeerLinkConfig {
            username: String::new(),
            password: String::new(),
            token: "secret-token".to_owned(),
            ..link()
        };
        assert_eq!(token.fault(), None);
        assert!(matches!(
            token.credentials(),
            Some(GeoPeerLinkCredentials::Token("secret-token"))
        ));

        let both = GeoPeerLinkConfig {
            token: "secret-token".to_owned(),
            ..link()
        };
        assert_eq!(both.fault(), None);
        assert!(matches!(
            both.credentials(),
            Some(GeoPeerLinkCredentials::Token("secret-token"))
        ));

        let none = GeoPeerLinkConfig {
            username: String::new(),
            password: String::new(),
            ..link()
        };
        assert_eq!(none.fault(), Some(GeoPeerLinkFault::NoCredentials));
        assert!(none.credentials().is_none());

        let no_password = GeoPeerLinkConfig {
            password: String::new(),
            token: "secret-token".to_owned(),
            ..link()
        };
        assert_eq!(
            no_password.fault(),
            Some(GeoPeerLinkFault::HalfOfThePassword {
                missing: "password",
                set: "username"
            })
        );
        let no_username = GeoPeerLinkConfig {
            username: String::new(),
            ..link()
        };
        assert_eq!(
            no_username.fault(),
            Some(GeoPeerLinkFault::HalfOfThePassword {
                missing: "username",
                set: "password"
            })
        );
    }

    #[test]
    fn given_tls_keys_and_timeouts_when_checked_should_refuse_what_cannot_apply() {
        let mut tls = link();
        tls.tls = GeoPeerLinkTlsConfig {
            enabled: true,
            ca_file: "/etc/iggy/dc-b-ca.pem".to_owned(),
            domain: "dc-b.example.com".to_owned(),
        };
        assert_eq!(tls.fault(), None);
        tls.tls.enabled = false;
        assert_eq!(
            tls.fault(),
            Some(GeoPeerLinkFault::TlsSettingWithoutTls { key: "tls.ca_file" })
        );
        tls.tls.ca_file.clear();
        assert_eq!(
            tls.fault(),
            Some(GeoPeerLinkFault::TlsSettingWithoutTls { key: "tls.domain" })
        );

        let mut timeouts = link();
        timeouts.connect_timeout = IggyDuration::new(Duration::ZERO);
        assert_eq!(
            timeouts.fault(),
            Some(GeoPeerLinkFault::ZeroTimeout {
                key: "connect_timeout"
            })
        );
        timeouts.connect_timeout = IggyDuration::new(Duration::from_millis(200));
        timeouts.request_timeout = IggyDuration::new(Duration::ZERO);
        assert_eq!(
            timeouts.fault(),
            Some(GeoPeerLinkFault::ZeroTimeout {
                key: "request_timeout"
            })
        );
        timeouts.request_timeout = IggyDuration::new(Duration::from_millis(999));
        assert_eq!(
            timeouts.fault(),
            Some(GeoPeerLinkFault::RequestTimeoutTooShort)
        );
        timeouts.request_timeout = IggyDuration::new(LINK_REQUEST_TIMEOUT_MIN);
        assert_eq!(timeouts.fault(), None);
    }

    #[test]
    fn given_a_link_with_credentials_when_printed_or_serialized_should_never_show_them() {
        let link = GeoPeerLinkConfig {
            token: "secret-token".to_owned(),
            ..link()
        };

        for shown in [format!("{link}"), format!("{link:?}")] {
            assert!(shown.contains("credentials: [redacted]"), "{shown}");
            assert!(shown.contains("username: link"), "{shown}");
            assert!(!shown.contains("secret-password"), "{shown}");
            assert!(!shown.contains("secret-token"), "{shown}");
        }
        let written = serde_json::to_string(&link).expect("a link serializes");
        assert!(written.contains("dc-b-1.example.com:8090"), "{written}");
        assert!(!written.contains("secret"), "{written}");
        assert!(!written.contains("password"), "{written}");
        assert!(!written.contains("token"), "{written}");
        assert!(
            format!("{}", GeoPeerLinkConfig::default()).contains("credentials: none"),
            "an empty table shows no credentials"
        );
    }

    #[test]
    fn given_each_fault_when_printed_should_name_its_key() {
        for (fault, text) in [
            (
                GeoPeerLinkFault::SettingWithoutAddresses { key: "token" },
                "link.token is set, and link.addresses names no node of the peer to dial",
            ),
            (
                GeoPeerLinkFault::Address {
                    index: 2,
                    address: "dc-b".to_owned(),
                    reason: "must be host:port",
                },
                "link.addresses[2] \"dc-b\" must be host:port",
            ),
            (
                GeoPeerLinkFault::NoCredentials,
                "link needs credentials of the peer cluster: token, or username and password",
            ),
            (
                GeoPeerLinkFault::RequestTimeoutTooShort,
                "link.request_timeout must be at least 1s",
            ),
        ] {
            assert_eq!(fault.to_string(), text);
        }
    }

    #[test]
    fn given_no_link_keys_when_loading_should_pull_with_the_defaults() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();

        assert_eq!(config.link_read_wait.get_duration(), Duration::from_secs(5));
        assert_eq!(config.link_read_bytes.as_bytes_u64(), 16 << 20);
        assert_eq!(config.link_partition_read_bytes.as_bytes_u64(), 1 << 20);
        assert_eq!(config.link_partitions_per_read, 32);
        assert_eq!(config.link_reads_in_flight, 4);
        assert_eq!(
            config.link_position_interval.get_duration(),
            Duration::from_secs(1)
        );
        assert_eq!(config.link_pull_fault(), None);
    }

    #[test]
    fn given_link_keys_when_loading_should_take_them() {
        let config: GeoConfig = serde_json::from_str(
            r#"{"origin":"dc-a","link_read_wait":"2 s","link_read_bytes":"32 MiB","link_partition_read_bytes":"4 MiB","link_partitions_per_read":8,"link_reads_in_flight":2,"link_position_interval":"250 ms"}"#,
        )
        .unwrap();

        assert_eq!(config.link_read_wait.get_duration(), Duration::from_secs(2));
        assert_eq!(config.link_read_bytes.as_bytes_u64(), 32 << 20);
        assert_eq!(config.link_partition_read_bytes.as_bytes_u64(), 4 << 20);
        assert_eq!(config.link_partitions_per_read, 8);
        assert_eq!(config.link_reads_in_flight, 2);
        assert_eq!(
            config.link_position_interval.get_duration(),
            Duration::from_millis(250)
        );
        assert_eq!(config.link_pull_fault(), None);
    }

    #[test]
    fn given_link_keys_that_make_no_read_when_checked_should_name_the_fault() {
        let with = |change: fn(&mut GeoConfig)| {
            let mut config = GeoConfig::default();
            change(&mut config);
            config.link_pull_fault()
        };
        for (fault, expected) in [
            (
                with(|config| config.link_read_wait = IggyDuration::new(Duration::ZERO)),
                GeoLinkPullFault::ZeroInterval {
                    key: "link_read_wait",
                },
            ),
            (
                with(|config| config.link_position_interval = IggyDuration::new(Duration::ZERO)),
                GeoLinkPullFault::ZeroInterval {
                    key: "link_position_interval",
                },
            ),
            (
                with(|config| config.link_read_wait = IggyDuration::new_from_secs(601)),
                GeoLinkPullFault::ReadWaitTooLong,
            ),
            (
                with(|config| config.link_read_bytes = IggyByteSize::from(1)),
                GeoLinkPullFault::ReadBytesTooSmall {
                    key: "link_read_bytes",
                },
            ),
            (
                with(|config| config.link_partition_read_bytes = IggyByteSize::from(1)),
                GeoLinkPullFault::ReadBytesTooSmall {
                    key: "link_partition_read_bytes",
                },
            ),
            (
                with(|config| config.link_read_bytes = IggyByteSize::from(1 << 32)),
                GeoLinkPullFault::ReadBytesTooLarge {
                    key: "link_read_bytes",
                },
            ),
            (
                with(|config| config.link_partition_read_bytes = IggyByteSize::from(32 << 20)),
                GeoLinkPullFault::PartitionReadBytesAboveReadBytes,
            ),
            (
                with(|config| config.link_partitions_per_read = 0),
                GeoLinkPullFault::PartitionsPerRead { count: 0 },
            ),
            (
                with(|config| config.link_partitions_per_read = 1001),
                GeoLinkPullFault::PartitionsPerRead { count: 1001 },
            ),
            (
                with(|config| config.link_reads_in_flight = 0),
                GeoLinkPullFault::ReadsInFlight { count: 0 },
            ),
            (
                with(|config| config.link_reads_in_flight = 33),
                GeoLinkPullFault::ReadsInFlight { count: 33 },
            ),
        ] {
            assert_eq!(fault.as_ref(), Some(&expected));
        }
        for config in [
            GeoConfig {
                link_partitions_per_read: 0,
                ..GeoConfig::default()
            },
            GeoConfig {
                link_reads_in_flight: 0,
                ..GeoConfig::default()
            },
        ] {
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn given_reads_in_flight_fault_when_displayed_should_name_the_bounds() {
        assert_eq!(
            GeoLinkPullFault::ReadsInFlight { count: 33 }.to_string(),
            "link_reads_in_flight is 33, and must be from 1 to 32"
        );
    }

    #[test]
    fn given_reads_in_flight_at_the_bounds_when_checked_should_have_no_fault() {
        for count in [1, LINK_READS_IN_FLIGHT_MAX] {
            let config = GeoConfig {
                link_reads_in_flight: count,
                ..GeoConfig::default()
            };
            assert_eq!(config.link_pull_fault(), None);
        }
    }
}
