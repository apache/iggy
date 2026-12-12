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

//! Integration test support for Iggy.
//!
//! The harness starts real `iggy-server`, MCP and connectors runtime
//! processes, connects clients to them and checks their state on disk. The
//! tests of this crate use it, and apache/iggy-connectors uses it through a
//! git dependency.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    clippy::unwrap_used,
    unused_results,
    reason = "the harness is test code: it stops at the first broken assumption, discards the results that it does not check, reuses names for each step and holds guards until its last check"
)]
#![expect(
    clippy::future_not_send,
    reason = "the geo bucket reads borrow the compio `FsStore`, which holds `Rc` and `RefCell`, and run only on a compio runtime of their own thread, in `on_compio` or the unit test; the public client helpers borrow an `impl Trait` client without a `Sync` bound and take a `ready` closure without a `Send` bound, so their futures are `Send` when the caller's client is `Sync` and its closure is `Send`"
)]

/// Runs the prebuilt `iggy-bench` binary against a test server.
pub mod bench_utils;
pub mod harness;

pub use harness_derive::iggy_harness;

#[doc(hidden)]
pub mod __macro_support {
    pub use crate::harness::{
        ClientConfig, McpClient, McpConfig, TestHarness, TestServerConfig, TlsConfig,
    };
    pub use iggy::prelude::ClientWrapper;
    pub use iggy_common::TransportProtocol;
}
