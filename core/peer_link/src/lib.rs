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

//! The client one Iggy cluster uses to reach a peer Iggy cluster.
//!
//! A [`PeerLink`] speaks the client binary protocol over TCP or TLS, on the
//! `compio` runtime of the shard that owns it. It signs in once, follows the
//! primary of each partition, and reads batches with [`PeerLink::fetch`] into
//! buffers that a partition can append without a copy.

#![expect(
    clippy::future_not_send,
    reason = "a link and its futures stay on the shard thread that owns the connection"
)]

mod assemble;
mod connection;
mod error;
mod fetch;
mod link;
mod routes;
mod session;
#[cfg(test)]
mod session_tests;
mod settings;
mod transport;
mod wire;

#[cfg(any(test, feature = "testing"))]
#[expect(
    clippy::shadow_unrelated,
    reason = "the scripted peer reuses names at each protocol step"
)]
pub mod testing;
#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "tests repeat node fixtures and discard setup replies"
)]
mod tests;

pub use assemble::{AssembleError, BatchAssembler};
pub use error::{LinkError, SettingsError};
pub use fetch::{
    FetchRequest, FetchStart, FetchTarget, FetchedBatch, FetchedPartition, ServedPartition,
};
pub use link::{PartitionTarget, PeerLink, PeerNode, ReplySource, TargetGeneration};
pub use routes::{PartitionKey, PartitionRoute};
pub use session::PeerSession;
pub use settings::{PeerLinkSettings, PeerTlsSettings};
