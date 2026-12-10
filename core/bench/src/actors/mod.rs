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

use std::time::Duration;

use bench_report::actor_kind::ActorKind;
use iggy::prelude::IggyError;

pub mod consumer;
#[cfg(test)]
pub mod fakes;
pub mod producer;
pub mod producing_consumer;

#[derive(Debug, Clone)]
pub struct BatchMetrics {
    pub messages: u32,
    pub user_data_bytes: u64,
    pub total_bytes: u64,
    pub latency: Duration,
}

pub trait BenchmarkInit: Send + Sync {
    async fn setup(&mut self) -> Result<(), IggyError>;

    /// Returns once the client that `setup` signed in uses the shared memory link for its
    /// connection to the server on its host, when the run asked for the link, and keeps the monitor of the link for
    /// [`Self::ensure_uses_ipc`]. A client that reads in the background starts its reads at
    /// the end of this call, after the wait. `actor` and `actor_id` name the client in the log.
    async fn wait_until_uses_ipc(
        &mut self,
        actor: ActorKind,
        actor_id: u32,
    ) -> Result<(), IggyError>;

    /// Fails when a connection of the client used TCP after the wait, when the run asked for the
    /// link. Without the link it returns at once. An actor asks after each measured batch and
    /// out of its latency, so that a run stops before it reports TCP as shared memory. `actor`
    /// and `actor_id` name the client in the log.
    async fn ensure_uses_ipc(&self, actor: ActorKind, actor_id: u32) -> Result<(), IggyError>;
}

pub trait ApiLabel {
    const API_LABEL: &'static str;
}
