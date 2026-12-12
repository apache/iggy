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

//! Stable peer identities. Name resolution belongs to the transport.

use std::fmt;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::str::FromStr;

/// DNS caps a full name at 255 octets on the wire, which leaves 253
/// characters of presentation text (RFC 1035).
pub const MAX_HOSTNAME_LEN: usize = 253;

/// Per-label limit from RFC 1035.
const MAX_HOSTNAME_LABEL_LEN: usize = 63;

/// A validated node host for client and replica traffic.
///
/// Hostnames follow RFC 1123: ASCII letters, digits and hyphens in labels of
/// 1-63 characters that do not start or end with a hyphen, at most
/// `MAX_HOSTNAME_LEN` characters total, no port and no trailing dot. Names
/// consisting solely of digits and dots are rejected as malformed IPv4 rather
/// than accepted as hostnames, so `10.0.0.256` fails loudly instead of being
/// handed to DNS. Hostnames normalize to lowercase and IPs to their canonical
/// form ([`IpAddr::to_canonical`]), so textual variants of one address
/// (`Broker.Example.COM`, `2001:DB8::1`, `[2001:db8::1]`, `::ffff:10.0.0.1`)
/// compare equal.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AdvertisedAddress {
    /// A literal IP address, in canonical form.
    Ip(IpAddr),
    /// A DNS hostname, in lowercase.
    Hostname(String),
}

impl AdvertisedAddress {
    /// Render `host:port` for a URL or endpoint listing, bracketing IPv6
    /// hosts (`[::1]:8080`) so the port separator stays unambiguous.
    #[must_use]
    pub fn authority(&self, port: u16) -> String {
        match self {
            Self::Ip(ip) => SocketAddr::new(*ip, port).to_string(),
            Self::Hostname(hostname) => format!("{hostname}:{port}"),
        }
    }

    /// Canonicalize first, so the v4-mapped spellings of one address
    /// (`::ffff:10.0.0.1`, `::ffff:0.0.0.0`) are the same value as their v4
    /// form for both the comparison and the wildcard refusal.
    const fn from_ip(ip: IpAddr) -> Result<Self, AdvertisedAddressError> {
        let ip = ip.to_canonical();
        if ip.is_unspecified() {
            return Err(AdvertisedAddressError::Unspecified);
        }
        Ok(Self::Ip(ip))
    }
}

impl FromStr for AdvertisedAddress {
    type Err = AdvertisedAddressError;

    fn from_str(address: &str) -> Result<Self, Self::Err> {
        if address.is_empty() {
            return Err(AdvertisedAddressError::Empty);
        }
        if let Ok(ip) = address.parse::<IpAddr>() {
            return Self::from_ip(ip);
        }
        // URL-style bracketed IPv6 (`[2001:db8::1]`) is unambiguous; accept
        // it and store the inner address.
        if let Some(inner) = address
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
            && let Ok(ip) = inner.parse::<Ipv6Addr>()
        {
            return Self::from_ip(IpAddr::V6(ip));
        }
        if let Some((host, port)) = address.rsplit_once(':') {
            // `host:port` and `[v6]:port` are the common misconfigurations;
            // anything else with a colon can only be a broken IPv6 literal,
            // since ':' never appears in a hostname.
            let bracketed_host = host.starts_with('[') && host.ends_with(']');
            if !port.is_empty()
                && port.bytes().all(|byte| byte.is_ascii_digit())
                && (bracketed_host || !host.contains(':'))
            {
                return Err(AdvertisedAddressError::PortNotAllowed);
            }
            return Err(AdvertisedAddressError::MalformedIpv6);
        }
        if address.len() > MAX_HOSTNAME_LEN {
            return Err(AdvertisedAddressError::HostnameTooLong {
                length: address.len(),
            });
        }
        let mut all_labels_numeric = true;
        for label in address.split('.') {
            if label.is_empty() {
                return Err(AdvertisedAddressError::EmptyLabel);
            }
            if label.len() > MAX_HOSTNAME_LABEL_LEN {
                return Err(AdvertisedAddressError::LabelTooLong {
                    label: label.to_owned(),
                });
            }
            if label.starts_with('-') || label.ends_with('-') {
                return Err(AdvertisedAddressError::LabelHyphen {
                    label: label.to_owned(),
                });
            }
            if let Some(character) = label
                .chars()
                .find(|character| !character.is_ascii_alphanumeric() && *character != '-')
            {
                return Err(AdvertisedAddressError::InvalidCharacter { character });
            }
            all_labels_numeric &= label.bytes().all(|byte| byte.is_ascii_digit());
        }
        if all_labels_numeric {
            return Err(AdvertisedAddressError::MalformedIpv4);
        }
        // DNS resolution is case-insensitive; normalizing here makes equality
        // (and thus endpoint-conflict detection) case-insensitive too.
        Ok(Self::Hostname(address.to_ascii_lowercase()))
    }
}

impl fmt::Display for AdvertisedAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(ip) => write!(formatter, "{ip}"),
            Self::Hostname(hostname) => write!(formatter, "{hostname}"),
        }
    }
}

/// Why a string is not a valid [`AdvertisedAddress`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdvertisedAddressError {
    /// The string is empty.
    Empty,
    /// The address is the unspecified address (`0.0.0.0` or `::`).
    Unspecified,
    /// The string carries a port.
    PortNotAllowed,
    /// Only digits and dots, but not a valid IPv4 address.
    MalformedIpv4,
    /// Contains `:`, but is not a valid IPv6 address.
    MalformedIpv6,
    /// The hostname is longer than 253 characters.
    HostnameTooLong {
        /// Length of the hostname in characters.
        length: usize,
    },
    /// The hostname has an empty label: a leading, trailing or doubled dot.
    EmptyLabel,
    /// A label of the hostname is longer than 63 characters.
    LabelTooLong {
        /// The label that is too long.
        label: String,
    },
    /// A label of the hostname starts or ends with a hyphen.
    LabelHyphen {
        /// The label with the hyphen.
        label: String,
    },
    /// The hostname has a character other than an ASCII letter, a digit, `-`
    /// or `.`.
    InvalidCharacter {
        /// The character that is not allowed.
        character: char,
    },
}

impl fmt::Display for AdvertisedAddressError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(formatter, "address cannot be empty"),
            Self::Unspecified => write!(
                formatter,
                "address is the unspecified address, which tells a client which interfaces this \
                 node accepts on rather than where to reach it; declare a routable address"
            ),
            Self::PortNotAllowed => write!(
                formatter,
                "address must not include a port; each transport's port comes from its own \
                 listener address in single-node mode and from cluster.nodes.ports in a cluster"
            ),
            Self::MalformedIpv4 => write!(
                formatter,
                "address consists only of digits and dots but is not a valid IPv4 address"
            ),
            Self::MalformedIpv6 => write!(
                formatter,
                "address contains ':' but is not a valid IPv6 address, and ':' cannot appear in a hostname"
            ),
            Self::HostnameTooLong { length } => write!(
                formatter,
                "hostname is {length} characters long; the limit is {MAX_HOSTNAME_LEN}"
            ),
            Self::EmptyLabel => write!(
                formatter,
                "hostname contains an empty label (leading, trailing, or doubled dot)"
            ),
            Self::LabelTooLong { label } => write!(
                formatter,
                "hostname label '{label}' exceeds {MAX_HOSTNAME_LABEL_LEN} characters"
            ),
            Self::LabelHyphen { label } => write!(
                formatter,
                "hostname label '{label}' cannot start or end with a hyphen"
            ),
            Self::InvalidCharacter { character } => write!(
                formatter,
                "character '{character}' is not allowed in a hostname (allowed: ASCII letters, digits, '-', '.')"
            ),
        }
    }
}

impl std::error::Error for AdvertisedAddressError {}

/// An unresolved replica or internal HTTP destination. Equality is independent of DNS.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReplicaEndpoint {
    host: AdvertisedAddress,
    port: u16,
}

/// Invalid replica address or transport port.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ReplicaEndpointError {
    /// The host fails address validation.
    #[error(transparent)]
    Address(#[from] AdvertisedAddressError),
    /// The port is missing, invalid or zero.
    #[error("expected host:port or [IPv6]:port with a nonzero port")]
    InvalidPort,
    /// TLS or URL parsing could interpret this name differently.
    #[error("hostname '{0}' has a numeric final label that URL parsers can interpret as IPv4")]
    NumericSuffix(String),
    /// The URL parser would refuse or rewrite the hostname.
    #[error("hostname '{0}' is not a valid URL domain")]
    InvalidDomain(String),
}

impl AdvertisedAddress {
    /// Replica names must also round-trip through TLS and HTTP URL parsing.
    ///
    /// # Errors
    /// Rejects invalid hosts and names with ambiguous numeric suffixes.
    pub fn replica_host(text: &str) -> Result<Self, ReplicaEndpointError> {
        let host = text.parse::<Self>()?;
        if let Self::Hostname(name) = &host {
            let last = name.rsplit('.').next().unwrap_or_default();
            if last.bytes().all(|byte| byte.is_ascii_digit())
                || last
                    .strip_prefix("0x")
                    .is_some_and(|hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
            {
                return Err(ReplicaEndpointError::NumericSuffix(text.to_owned()));
            }
            if !matches!(url::Host::parse(name), Ok(url::Host::Domain(domain)) if domain == *name) {
                return Err(ReplicaEndpointError::InvalidDomain(text.to_owned()));
            }
        }
        Ok(host)
    }
}

impl ReplicaEndpoint {
    /// Validate a bare host and a separately configured port.
    ///
    /// # Errors
    /// Rejects invalid replica hosts and port zero.
    pub fn new(host: &str, port: u16) -> Result<Self, ReplicaEndpointError> {
        if port == 0 {
            return Err(ReplicaEndpointError::InvalidPort);
        }
        Ok(Self {
            host: AdvertisedAddress::replica_host(host)?,
            port,
        })
    }

    /// Name used for dialing and certificate verification.
    #[must_use]
    pub const fn host(&self) -> &AdvertisedAddress {
        &self.host
    }

    /// Nonzero transport port.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Direct dial target when the endpoint is a literal IP.
    #[must_use]
    pub const fn socket(&self) -> Option<SocketAddr> {
        match self.host {
            AdvertisedAddress::Ip(ip) => Some(SocketAddr::new(ip, self.port)),
            AdvertisedAddress::Hostname(_) => None,
        }
    }
}

impl TryFrom<SocketAddr> for ReplicaEndpoint {
    type Error = ReplicaEndpointError;

    fn try_from(address: SocketAddr) -> Result<Self, Self::Error> {
        if address.port() == 0 {
            return Err(ReplicaEndpointError::InvalidPort);
        }
        Ok(Self {
            host: AdvertisedAddress::from_ip(address.ip())?,
            port: address.port(),
        })
    }
}

impl FromStr for ReplicaEndpoint {
    type Err = ReplicaEndpointError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if let Ok(socket) = text.parse::<SocketAddr>() {
            return socket.try_into();
        }
        let (host, port) = text
            .rsplit_once(':')
            .ok_or(ReplicaEndpointError::InvalidPort)?;
        if host.contains(':') || !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(ReplicaEndpointError::InvalidPort);
        }
        Self::new(
            host,
            port.parse()
                .map_err(|_| ReplicaEndpointError::InvalidPort)?,
        )
    }
}

impl fmt::Display for ReplicaEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.socket() {
            Some(socket) => socket.fmt(formatter),
            None => write!(formatter, "{}:{}", self.host, self.port),
        }
    }
}
