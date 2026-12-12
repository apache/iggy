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

use crate::{IggyDuration, NonZeroIggyDuration};

/// Reconnection settings of the QUIC client.
#[derive(Debug, Clone)]
pub struct QuicClientReconnectionConfig {
    /// Whether to retry failed bootstrap passes and maintain replica links.
    /// The first bootstrap pass still tries every known endpoint when disabled.
    pub enabled: bool,
    /// Retry passes after the initial bootstrap pass, and consecutive background
    /// dial attempts per replica. `None` permits unlimited retries; `Some(0)`
    /// permits only the initial bootstrap pass. The limit covers one reconnect
    /// burst: while the client is signed in, each `IggyClient` heartbeat
    /// restarts the replica links that used it up, with a fresh budget. A
    /// transport client without `IggyClient` has no heartbeat, so only
    /// `connect()` restarts them.
    pub max_retries: Option<u32>,
    /// Full-jitter exponential backoff base, capped at 10 seconds.
    pub interval: NonZeroIggyDuration,
    /// Stable connection duration that resets the retry count and backoff.
    pub reestablish_after: IggyDuration,
}

impl QuicClientReconnectionConfig {
    /// Settings with every field given.
    #[must_use]
    pub const fn new(
        enabled: bool,
        max_retries: Option<u32>,
        interval: NonZeroIggyDuration,
        reestablish_after: IggyDuration,
    ) -> Self {
        Self {
            enabled,
            max_retries,
            interval,
            reestablish_after,
        }
    }
}

impl Default for QuicClientReconnectionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_retries: None,
            interval: NonZeroIggyDuration::ONE_SECOND,
            reestablish_after: IggyDuration::new_from_secs(5),
        }
    }
}
