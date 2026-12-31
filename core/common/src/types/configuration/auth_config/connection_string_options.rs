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

use crate::{IggyError, NonZeroIggyDuration};

/// The transport options of a connection string, the part after `?`.
pub trait ConnectionStringOptions {
    /// Retry limit of the transport: request retries for HTTP, reconnection
    /// retries for the others. `None` means no limit.
    fn retries(&self) -> Option<u32>;

    /// Interval between the heartbeats that the client sends to the server.
    fn heartbeat_interval(&self) -> NonZeroIggyDuration;

    /// Parses `key=value` pairs joined by `&`. A key that is not set keeps its
    /// default.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidConnectionString` for an unknown key, a pair without
    /// exactly one `=`, or a value that does not parse.
    fn parse_options(options: &str) -> Result<Self, IggyError>
    where
        Self: Sized;

    /// Whether the server address can name several nodes of a cluster, separated by commas.
    /// The client signs in on the first one that answers. The default is `true`.
    #[must_use]
    fn accepts_node_list() -> bool
    where
        Self: Sized,
    {
        true
    }
}

/// The `client_rack` option of a TCP, QUIC or WebSocket connection string,
/// which names a rack only when it is not blank. The server refuses a blank
/// `rack` on a `cluster.nodes` entry, so a rack of only spaces could never
/// match a node. Neither side trims a rack, so it matches only a node rack
/// spelled the same.
pub(in crate::types::configuration) fn parse_client_rack(value: &str) -> Result<String, IggyError> {
    if value.trim().is_empty() {
        return Err(IggyError::InvalidConnectionString);
    }
    Ok(value.to_owned())
}

/// Checks the `client_rack` of a TCP, QUIC or WebSocket client config.
///
/// Only `None` means a client without a rack, so a blank rack is a mistake:
/// the server refuses a blank node rack, so a rack of only spaces matches no
/// node.
///
/// # Errors
///
/// [`IggyError::InvalidConfiguration`] for a blank rack.
pub fn validate_client_rack(client_rack: Option<&str>) -> Result<(), IggyError> {
    if client_rack.is_some_and(|rack| rack.trim().is_empty()) {
        return Err(IggyError::InvalidConfiguration);
    }
    Ok(())
}
