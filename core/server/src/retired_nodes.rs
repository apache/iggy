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

use crate::storage_identity::publish_file;
use compio::io::AsyncReadAtExt;
use iggy_common::calculate_checksum;
use server_common::fatal::NoteDescriptorExhaustion;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use thiserror::Error;

pub const RETIRED_NODES_FILE: &str = "retired.nodes";
const RETIRED_NODES_TEMPORARY_FILE: &str = "retired.nodes.tmp";
/// "RTND".
const MAGIC: u32 = 0x5254_4E44;
const VERSION: u16 = 1;
/// Magic, version, node bitmask and checksum.
const ENCODED_LEN: usize = 4 + 2 + 4 + 8;
const CHECKSUM_OFFSET: usize = ENCODED_LEN - 8;

#[derive(Debug, Error)]
pub enum RetiredNodesError {
    #[error("cannot read or write the retired voters at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "the retired voters at {path} do not verify. Boot is refused, as this node could \
         accept a voter whose old disk it retired. Restore the file from a backup of this node"
    )]
    Corrupt { path: PathBuf },
}

/// The voters this node retired as lost, a node bitmask, zero when none were.
///
/// # Errors
/// A present file that does not verify refuses boot.
pub async fn load(directory: &Path) -> Result<u32, RetiredNodesError> {
    let path = directory.join(RETIRED_NODES_FILE);
    let io_error = |source| RetiredNodesError::Io {
        path: path.clone(),
        source,
    };
    let file = match compio::fs::File::open(&path)
        .await
        .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(io_error(error)),
    };
    let length = file.metadata().await.map_err(io_error)?.len();
    if length != ENCODED_LEN as u64 {
        return Err(RetiredNodesError::Corrupt { path });
    }
    let (result, bytes) = file.read_exact_at(vec![0; ENCODED_LEN], 0).await.into();
    result.map_err(io_error)?;
    decode(&bytes).ok_or(RetiredNodesError::Corrupt { path })
}

/// Durably replace the voters this node retired as lost with `nodes`.
///
/// # Errors
/// An I/O error while publishing the file. The previous file then stands.
pub async fn record(directory: &Path, nodes: u32) -> Result<(), RetiredNodesError> {
    publish_file(
        directory,
        RETIRED_NODES_FILE,
        RETIRED_NODES_TEMPORARY_FILE,
        encode(nodes).to_vec(),
    )
    .await
    .map_err(|source| RetiredNodesError::Io {
        path: directory.join(RETIRED_NODES_FILE),
        source,
    })
}

fn encode(nodes: u32) -> [u8; ENCODED_LEN] {
    let mut bytes = [0; ENCODED_LEN];
    bytes[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    bytes[4..6].copy_from_slice(&VERSION.to_le_bytes());
    bytes[6..10].copy_from_slice(&nodes.to_le_bytes());
    let checksum = calculate_checksum(&bytes[..CHECKSUM_OFFSET]);
    bytes[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn decode(bytes: &[u8]) -> Option<u32> {
    let bytes: &[u8; ENCODED_LEN] = bytes.try_into().ok()?;
    if bytes[0..4] != MAGIC.to_le_bytes()
        || bytes[4..6] != VERSION.to_le_bytes()
        || bytes[CHECKSUM_OFFSET..] != calculate_checksum(&bytes[..CHECKSUM_OFFSET]).to_le_bytes()
    {
        return None;
    }
    Some(u32::from_le_bytes(bytes[6..10].try_into().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[compio::test]
    async fn given_no_file_when_loading_should_retire_nothing() {
        let directory = tempdir().expect("temporary directory");

        assert_eq!(load(directory.path()).await.expect("readable"), 0);
    }

    #[compio::test]
    async fn given_a_recorded_set_when_replaced_and_loaded_should_return_the_last_one() {
        let directory = tempdir().expect("temporary directory");

        record(directory.path(), 1 << 2).await.expect("recorded");
        record(directory.path(), (1 << 2) | (1 << 4))
            .await
            .expect("replaced");

        assert_eq!(
            load(directory.path()).await.expect("readable"),
            (1 << 2) | (1 << 4)
        );
        assert!(!directory.path().join(RETIRED_NODES_TEMPORARY_FILE).exists());
    }

    #[compio::test]
    async fn given_a_damaged_file_when_loading_should_refuse_boot() {
        let directory = tempdir().expect("temporary directory");
        record(directory.path(), 1 << 2).await.expect("recorded");
        let path = directory.path().join(RETIRED_NODES_FILE);
        let mut bytes = std::fs::read(&path).expect("written");
        bytes[6] ^= 1;
        std::fs::write(&path, bytes).expect("damaged");

        assert!(matches!(
            load(directory.path()).await,
            Err(RetiredNodesError::Corrupt { .. })
        ));
    }
}
