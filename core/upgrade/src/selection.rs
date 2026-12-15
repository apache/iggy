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

use crate::ids::DiskIncarnation;
use iggy_common::calculate_checksum;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The file in a data directory that binds the disk to its cluster and node.
pub const STORAGE_IDENTITY_FILE: &str = "storage.identity";
const IDENTITY_MAGIC: u32 = 0x5349_444E;
const IDENTITY_VERSION: u16 = 1;
const IDENTITY_LENGTH: usize = 47;
const IDENTITY_CHECKSUM_OFFSET: usize = IDENTITY_LENGTH - 8;

/// The identity a disk recorded when its node first booted on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RootIdentity {
    /// The cluster id the node derives from its cluster name.
    pub cluster: u128,
    /// The node id.
    pub node: u8,
    /// The storage incarnation of the disk.
    pub disk: DiskIncarnation,
}

/// A selection that cannot be applied, so every process stays stopped.
#[derive(Debug, thiserror::Error)]
pub enum SelectionError {
    /// A file operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// The data directory holds no storage identity.
    #[error("{0} holds no storage identity")]
    MissingIdentity(PathBuf),
    /// The storage identity does not verify.
    #[error("the storage identity {0} does not verify")]
    CorruptIdentity(PathBuf),
}

/// The storage identity of the disk in `data_directory`, checksum verified.
///
/// # Errors
/// Returns [`SelectionError::MissingIdentity`] when the disk never booted and
/// [`SelectionError::CorruptIdentity`] when the file does not verify.
pub fn read_root_identity(data_directory: &Path) -> Result<RootIdentity, SelectionError> {
    let path = data_directory.join(STORAGE_IDENTITY_FILE);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(SelectionError::MissingIdentity(
                data_directory.to_path_buf(),
            ));
        }
        Err(source) => return Err(SelectionError::Io { path, source }),
    };
    decode_identity(&bytes).ok_or(SelectionError::CorruptIdentity(path))
}

fn decode_identity(bytes: &[u8]) -> Option<RootIdentity> {
    let bytes: &[u8; IDENTITY_LENGTH] = bytes.try_into().ok()?;
    let (body, checksum) = bytes.split_at(IDENTITY_CHECKSUM_OFFSET);
    if body.get(0..4)? != IDENTITY_MAGIC.to_le_bytes()
        || body.get(4..6)? != IDENTITY_VERSION.to_le_bytes()
        || checksum != calculate_checksum(body).to_le_bytes()
    {
        return None;
    }
    let cluster = u128::from_le_bytes(body.get(6..22)?.try_into().ok()?);
    let node = *body.get(22)?;
    let disk = u128::from_le_bytes(body.get(23..39)?.try_into().ok()?);
    (disk != 0).then_some(RootIdentity {
        cluster,
        node,
        disk: DiskIncarnation(disk),
    })
}
