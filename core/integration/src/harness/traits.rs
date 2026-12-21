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

use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use std::net::SocketAddr;
use std::sync::Arc;

/// Common lifecycle for all test binaries.
pub trait TestBinary: Send {
    /// The settings of one process of this binary.
    type Config: Default + Clone;

    /// A handle that is not started yet. It puts its logs and data in the
    /// directory of `context`.
    fn with_config(config: Self::Config, context: Arc<TestContext>) -> Self;

    /// Starts the process. It does not wait until the process is ready.
    ///
    /// # Errors
    ///
    /// When the binary is not found, a log file cannot be created or the
    /// process cannot start.
    fn start(&mut self) -> Result<(), TestBinaryError>;

    /// Stops the process and waits for it to exit. It does nothing when no
    /// process runs.
    ///
    /// # Errors
    ///
    /// When the process cannot be stopped. The handles of this crate always
    /// return `Ok`: they kill a process that does not exit in time.
    fn stop(&mut self) -> Result<(), TestBinaryError>;

    /// Whether a started process is still alive.
    fn is_running(&self) -> bool;

    /// Panics with the captured logs when a started process has died. It does
    /// nothing when no process was started.
    fn assert_running(&self);

    /// The OS process id, `None` when no process was started.
    fn pid(&self) -> Option<u32>;
}

/// Marks a binary that can be restarted while preserving state.
pub trait Restartable: TestBinary {
    /// Stops the process and starts it again on the same data.
    ///
    /// # Errors
    ///
    /// When the stop or the start fails, as in [`TestBinary::stop`] and
    /// [`TestBinary::start`].
    fn restart(&mut self) -> Result<(), TestBinaryError>;
}

/// Marks a binary that depends on iggy-server (needs its address to connect).
pub trait IggyServerDependent: TestBinary {
    /// Sets the address of the iggy-server that the next start connects to.
    fn set_iggy_address(&mut self, addr: SocketAddr);

    /// Wait until the dependent service is ready to accept requests.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::HealthCheckFailed`] when the service does not answer
    /// in time, and [`TestBinaryError::ProcessCrashed`] when an implementation
    /// sees that its process died.
    fn wait_ready(
        &mut self,
    ) -> impl std::future::Future<Output = Result<(), TestBinaryError>> + Send;
}
