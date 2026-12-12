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

//! Replica endpoint encoding shared by the join protocol and durable directories.

use iggy_common::{AdvertisedAddress, MAX_HOSTNAME_LEN, ReplicaEndpoint};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use thiserror::Error;

const IPV4: u8 = 4;
const IPV6: u8 = 6;
const DNS: u8 = 0;
/// Family, length, DNS name and port.
pub const MAX_ENDPOINT_LEN: usize = 1 + 1 + MAX_HOSTNAME_LEN + 2;

/// A malformed endpoint in a join or storage record.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum EndpointError {
    /// Unknown address tag.
    #[error("unknown endpoint address family {0}")]
    Family(u8),
    /// Nonzero IPv4 padding.
    #[error("invalid IPv4 padding")]
    Padding,
    /// The record ends before the complete endpoint.
    #[error("truncated replica endpoint")]
    Truncated,
    /// An invalid host or port.
    #[error("invalid replica endpoint")]
    Invalid,
}

/// IPs retain the join v1 layout. DNS labels are already validated and bounded.
pub fn encode_endpoint(bytes: &mut Vec<u8>, endpoint: &ReplicaEndpoint) {
    match endpoint.host() {
        AdvertisedAddress::Ip(IpAddr::V4(ip)) => {
            bytes.push(IPV4);
            bytes.extend_from_slice(&ip.octets());
            bytes.extend_from_slice(&[0; 12]);
        }
        AdvertisedAddress::Ip(IpAddr::V6(ip)) => {
            bytes.push(IPV6);
            bytes.extend_from_slice(&ip.octets());
        }
        AdvertisedAddress::Hostname(name) => {
            bytes.push(DNS);
            bytes.push(u8::try_from(name.len()).unwrap_or(u8::MAX));
            bytes.extend_from_slice(name.as_bytes());
        }
    }
    bytes.extend_from_slice(&endpoint.port().to_le_bytes());
}

/// Consume one endpoint, leaving subsequent fields in the input.
///
/// # Errors
/// Rejects truncated data, invalid hosts, ports and padding.
pub fn decode_endpoint(bytes: &mut &[u8]) -> Result<ReplicaEndpoint, EndpointError> {
    let family = bytes
        .split_off_first()
        .copied()
        .ok_or(EndpointError::Truncated)?;
    if family == DNS {
        let length = *bytes.split_off_first().ok_or(EndpointError::Truncated)?;
        let name = bytes
            .split_off(..usize::from(length))
            .ok_or(EndpointError::Truncated)?;
        let name = std::str::from_utf8(name).map_err(|_| EndpointError::Invalid)?;
        return ReplicaEndpoint::new(name, u16::from_le_bytes(take(bytes)?))
            .ok()
            .filter(|endpoint| endpoint.socket().is_none())
            .ok_or(EndpointError::Invalid);
    }
    let ip = match family {
        IPV4 => {
            let ip = Ipv4Addr::from(take::<4>(bytes)?);
            if take::<12>(bytes)? != [0; 12] {
                return Err(EndpointError::Padding);
            }
            IpAddr::V4(ip)
        }
        IPV6 => IpAddr::V6(Ipv6Addr::from(take::<16>(bytes)?)),
        _ => return Err(EndpointError::Family(family)),
    };
    SocketAddr::new(ip, u16::from_le_bytes(take(bytes)?))
        .try_into()
        .map_err(|_| EndpointError::Invalid)
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], EndpointError> {
    let (value, rest) = bytes.split_first_chunk().ok_or(EndpointError::Truncated)?;
    *bytes = rest;
    Ok(*value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longest_dns_endpoint_round_trips_and_every_truncation_fails() {
        let host = format!("{0}.{0}.{0}.{1}", "a".repeat(63), "d".repeat(61));
        let endpoint = ReplicaEndpoint::new(&host, u16::MAX).unwrap();
        let mut bytes = Vec::new();
        encode_endpoint(&mut bytes, &endpoint);
        assert_eq!(bytes.len(), MAX_ENDPOINT_LEN);
        for len in 0..bytes.len() {
            assert_eq!(
                decode_endpoint(&mut &bytes[..len]),
                Err(EndpointError::Truncated)
            );
        }
        assert_eq!(decode_endpoint(&mut bytes.as_slice()), Ok(endpoint));
        for invalid in [
            b"\x00\x00\x01\x00".as_slice(),
            b"\x00\x03a.b\x00\x00",
            b"\x00\x071.2.3.4\x01\x00",
            b"\x00\x01\xff\x01\x00",
        ] {
            assert_eq!(
                decode_endpoint(&mut &invalid[..]),
                Err(EndpointError::Invalid)
            );
        }
    }
}
