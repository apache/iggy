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

use std::io;
use std::path::PathBuf;

/// The error of every fallible step of the harness: process start and stop,
/// client setup, fixtures and file access.
#[derive(Debug)]
pub enum TestBinaryError {
    /// An I/O error without a more specific variant.
    Io(io::Error),
    /// A binary was not found or did not start.
    ProcessSpawn {
        /// The binary name, such as `iggy-server`.
        binary: String,
        /// The error of the lookup or the start.
        source: io::Error,
    },
    /// A started process exited while the harness waited for it to be ready.
    ProcessCrashed {
        /// The binary name, such as `iggy-server`.
        binary: String,
        /// The exit code, `None` when a signal ended the process or the code
        /// is unknown.
        exit_code: Option<i32>,
        /// The captured stdout of the process.
        stdout: String,
        /// The captured stderr of the process.
        stderr: String,
    },
    /// A server did not write its config dump with the bound ports in time.
    StartupTimeout {
        /// The binary name, such as `iggy-server`.
        binary: String,
        /// The wait, in seconds.
        timeout_secs: u64,
    },
    /// A dependent service did not answer its health probe in time.
    HealthCheckFailed {
        /// The binary name, such as `iggy-mcp`.
        binary: String,
        /// The probed URL.
        address: String,
        /// The probes sent before the harness gave up.
        retries: u32,
    },
    /// A config file could not be loaded. The harness of this crate does not
    /// return it.
    ConfigLoad {
        /// The config file.
        path: PathBuf,
        /// What went wrong.
        message: String,
    },
    /// A step that has no variant of its own failed, or the harness is not in
    /// the state that a call needs.
    InvalidState {
        /// What went wrong.
        message: String,
    },
    /// An SDK client could not be built from its config.
    ClientCreation {
        /// The transport, such as `TCP`.
        transport: String,
        /// The server address.
        address: String,
        /// The error text of the SDK.
        source: String,
    },
    /// An SDK client could not connect, or its login after connect failed.
    ClientConnection {
        /// The transport, such as `TCP`.
        transport: String,
        /// The server address.
        address: String,
        /// The error text of the SDK.
        source: String,
    },
    /// A file or directory could not be created, read or written.
    FileSystemError {
        /// The file or directory.
        path: PathBuf,
        /// The I/O error.
        source: io::Error,
    },
    /// The harness has no server, or none at the requested index.
    MissingServer,
    /// The harness has no MCP server.
    MissingMcp,
    /// The process that a call needs was not started.
    NotStarted,
    /// [`crate::harness::TestHarness`] was started twice.
    AlreadyStarted,
    /// The seed function returned this error text.
    SeedFailed(String),
    /// A fixture that did not start, such as Floci or a fixture of
    /// apache/iggy-connectors.
    FixtureSetup {
        /// The fixture, such as `Floci`.
        fixture_type: String,
        /// What went wrong.
        message: String,
    },
}

impl std::fmt::Display for TestBinaryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "IO error: {e}"),
            Self::ProcessSpawn { binary, source } => {
                write!(f, "Failed to spawn {binary}: {source}")
            }
            Self::ProcessCrashed {
                binary,
                exit_code,
                stdout,
                stderr,
            } => {
                write!(
                    f,
                    "{binary} crashed with exit code {exit_code:?}\n=== STDOUT ===\n{stdout}\n=== STDERR ===\n{stderr}"
                )
            }
            Self::StartupTimeout {
                binary,
                timeout_secs,
            } => {
                write!(f, "{binary} failed to start within {timeout_secs} seconds")
            }
            Self::HealthCheckFailed {
                binary,
                address,
                retries,
            } => {
                write!(
                    f,
                    "Health check failed for {binary} at {address} after {retries} retries"
                )
            }
            Self::ConfigLoad { path, message } => {
                write!(
                    f,
                    "Failed to load config from \"{}\": {message}",
                    path.display()
                )
            }
            Self::InvalidState { message } => {
                write!(f, "Invalid state: {message}")
            }
            Self::ClientCreation {
                transport,
                address,
                source,
            } => {
                write!(
                    f,
                    "Failed to create {transport} client for {address}: {source}"
                )
            }
            Self::ClientConnection {
                transport,
                address,
                source,
            } => {
                write!(
                    f,
                    "Failed to connect {transport} client to {address}: {source}"
                )
            }
            Self::FileSystemError { path, source } => {
                write!(f, "Filesystem error for \"{}\": {source}", path.display())
            }
            Self::MissingServer => {
                write!(f, "Server not configured in harness")
            }
            Self::MissingMcp => {
                write!(f, "MCP server not configured in harness")
            }
            Self::NotStarted => {
                write!(f, "Harness not started")
            }
            Self::AlreadyStarted => {
                write!(f, "Harness already started")
            }
            Self::SeedFailed(msg) => {
                write!(f, "Seed function failed: {msg}")
            }
            Self::FixtureSetup {
                fixture_type,
                message,
            } => {
                write!(f, "Fixture setup failed for {fixture_type}: {message}")
            }
        }
    }
}

impl std::error::Error for TestBinaryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(source)
            | Self::ProcessSpawn { source, .. }
            | Self::FileSystemError { source, .. } => Some(source),
            Self::ProcessCrashed { .. }
            | Self::StartupTimeout { .. }
            | Self::HealthCheckFailed { .. }
            | Self::ConfigLoad { .. }
            | Self::InvalidState { .. }
            | Self::ClientCreation { .. }
            | Self::ClientConnection { .. }
            | Self::MissingServer
            | Self::MissingMcp
            | Self::NotStarted
            | Self::AlreadyStarted
            | Self::SeedFailed(_)
            | Self::FixtureSetup { .. } => None,
        }
    }
}

impl From<io::Error> for TestBinaryError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
