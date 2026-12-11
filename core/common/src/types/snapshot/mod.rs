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

use std::{fmt, str::FromStr};

use crate::error::IggyError;

use serde::{Deserialize, Serialize};

/// The bytes of a system snapshot archive, compressed as the request asked.
#[derive(Debug, Serialize, Deserialize)]
pub struct Snapshot(pub Vec<u8>);

impl Snapshot {
    /// A snapshot that holds the archive bytes `data`.
    #[must_use]
    pub const fn new(data: Vec<u8>) -> Self {
        Self(data)
    }
}

/// Enum representing the different types of system snapshots that can be taken.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum SystemSnapshotType {
    /// Overview of the filesystem.
    FilesystemOverview,
    /// List of currently running processes.
    ProcessList,
    /// Resource usage statistics of the system.
    ResourceUsage,
    /// Test snapshot type for development purposes.
    Test,
    /// Server logs
    ServerLogs,
    /// Server configuration
    ServerConfig,
    /// Everything
    All,
}

/// Enum representing the various compression methods available for snapshots.
#[derive(Debug, Default, Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
pub enum SnapshotCompression {
    /// Store the file as is
    Stored,
    /// Compress the file using Deflate
    #[default]
    Deflated,
    /// Compress the file using BZIP2
    Bzip2,
    /// Compress the file using `ZStandard`
    Zstd,
    /// Compress the file using LZMA
    Lzma,
    /// Compress the file using XZ
    Xz,
}

impl SystemSnapshotType {
    /// The type's code on the wire, 100 for [`Self::All`].
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::FilesystemOverview => 1,
            Self::ProcessList => 2,
            Self::ResourceUsage => 3,
            Self::Test => 4,
            Self::ServerLogs => 5,
            Self::ServerConfig => 6,
            Self::All => 100,
        }
    }

    /// The type with the wire code `code`.
    ///
    /// # Errors
    ///
    /// `InvalidCommand` for a code that names no type.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::FilesystemOverview),
            2 => Ok(Self::ProcessList),
            3 => Ok(Self::ResourceUsage),
            4 => Ok(Self::Test),
            5 => Ok(Self::ServerLogs),
            6 => Ok(Self::ServerConfig),
            100 => Ok(Self::All),
            _ => Err(IggyError::InvalidCommand),
        }
    }

    /// The types that [`Self::All`] stands for. [`Self::Test`] is not one
    /// of them.
    #[must_use]
    pub fn all_snapshot_types() -> Vec<Self> {
        vec![
            Self::FilesystemOverview,
            Self::ProcessList,
            Self::ResourceUsage,
            Self::ServerLogs,
            Self::ServerConfig,
        ]
    }

    /// The same code as [`Self::as_code`].
    #[must_use]
    pub const fn code(&self) -> u8 {
        self.as_code()
    }
}

impl fmt::Display for SystemSnapshotType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FilesystemOverview => write!(f, "filesystem_overview"),
            Self::ProcessList => write!(f, "process_list"),
            Self::ResourceUsage => write!(f, "resource_usage"),
            Self::Test => write!(f, "test"),
            Self::ServerLogs => write!(f, "server_logs"),
            Self::ServerConfig => write!(f, "server_config"),
            Self::All => write!(f, "all"),
        }
    }
}

impl FromStr for SystemSnapshotType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "filesystem_overview" => Ok(Self::FilesystemOverview),
            "process_list" => Ok(Self::ProcessList),
            "resource_usage" => Ok(Self::ResourceUsage),
            "test" => Ok(Self::Test),
            "server_logs" => Ok(Self::ServerLogs),
            "server_config" => Ok(Self::ServerConfig),
            "all" => Ok(Self::All),
            _ => Err(format!("Invalid snapshot type: {s}")),
        }
    }
}

impl SnapshotCompression {
    /// The method's code on the wire, from 1 for [`Self::Stored`] to 6 for
    /// [`Self::Xz`].
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::Stored => 1,
            Self::Deflated => 2,
            Self::Bzip2 => 3,
            Self::Zstd => 4,
            Self::Lzma => 5,
            Self::Xz => 6,
        }
    }

    /// The method with the wire code `code`.
    ///
    /// # Errors
    ///
    /// `InvalidCommand` for a code other than 1 to 6.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::Stored),
            2 => Ok(Self::Deflated),
            3 => Ok(Self::Bzip2),
            4 => Ok(Self::Zstd),
            5 => Ok(Self::Lzma),
            6 => Ok(Self::Xz),
            _ => Err(IggyError::InvalidCommand),
        }
    }
}

impl FromStr for SnapshotCompression {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "stored" => Ok(Self::Stored),
            "deflated" => Ok(Self::Deflated),
            "bzip2" => Ok(Self::Bzip2),
            "zstd" => Ok(Self::Zstd),
            "lzma" => Ok(Self::Lzma),
            "xz" => Ok(Self::Xz),
            _ => Err(format!("Invalid compression type: {s}")),
        }
    }
}

impl fmt::Display for SnapshotCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stored => write!(f, "stored"),
            Self::Deflated => write!(f, "deflated"),
            Self::Bzip2 => write!(f, "bzip2"),
            Self::Zstd => write!(f, "zstd"),
            Self::Lzma => write!(f, "lzma"),
            Self::Xz => write!(f, "xz"),
        }
    }
}
