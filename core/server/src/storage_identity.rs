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

use compio::fs::OpenOptions;
use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
use iggy_common::{StorageIncarnation, calculate_checksum};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::run_blocking;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use thiserror::Error;

pub(crate) const STORAGE_IDENTITY_FILE: &str = "storage.identity";
const STORAGE_IDENTITY_TEMPORARY_FILE: &str = "storage.identity.tmp";
/// "SIDN".
const MAGIC: u32 = 0x5349_444E;
const VERSION: u16 = 1;
/// Magic, version, cluster, node id, storage incarnation and checksum.
const ENCODED_LEN: usize = 4 + 2 + 16 + 1 + 16 + 8;
const CHECKSUM_OFFSET: usize = ENCODED_LEN - 8;

/// The durable identity of this node's disk, minted once and never rewritten.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StorageIdentity {
    pub cluster: u128,
    pub node_id: u8,
    pub storage_incarnation: StorageIncarnation,
}

/// The identity of this node's disk, and whether this boot minted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoadedIdentity {
    pub identity: StorageIdentity,
    pub minted: bool,
}

/// Why the storage identity of this disk cannot be read, checked or minted.
/// Each error refuses boot, and a present file is never replaced.
#[derive(Debug, Error)]
pub enum StorageIdentityError {
    /// Opening, reading or publishing the identity file, or locking the data
    /// directory before a mint, failed.
    #[error("cannot read or write the storage identity at {path}: {source}")]
    Io {
        /// The identity file, or the data directory when its lock failed.
        path: PathBuf,
        /// What the operating system reported.
        #[source]
        source: std::io::Error,
    },
    /// The file has the wrong length, magic, version or checksum, or holds
    /// no bound storage incarnation.
    #[error(
        "the storage identity at {path} does not verify. Boot is refused and no new identity is minted for this disk"
    )]
    Corrupt {
        /// The identity file, kept as it is.
        path: PathBuf,
    },
    /// The identity was minted for another cluster.
    #[error(
        "the storage identity at {path} belongs to cluster {found:032x}, this node is configured for cluster {expected:032x}"
    )]
    ClusterMismatch {
        /// The identity file.
        path: PathBuf,
        /// The cluster ID that this node derives from `cluster.name`.
        expected: u128,
        /// The cluster ID in the file.
        found: u128,
    },
    /// The identity was minted for another node ID.
    #[error(
        "the storage identity at {path} belongs to node {found}, this node is configured as node {expected}"
    )]
    NodeMismatch {
        /// The identity file.
        path: PathBuf,
        /// The node ID that this node runs as.
        expected: u8,
        /// The node ID in the file.
        found: u8,
    },
}

impl StorageIdentity {
    fn to_bytes(self) -> [u8; ENCODED_LEN] {
        let mut bytes = [0; ENCODED_LEN];
        bytes[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        bytes[4..6].copy_from_slice(&VERSION.to_le_bytes());
        bytes[6..22].copy_from_slice(&self.cluster.to_le_bytes());
        bytes[22] = self.node_id;
        bytes[23..39].copy_from_slice(&u128::from(self.storage_incarnation).to_le_bytes());
        let checksum = calculate_checksum(&bytes[..CHECKSUM_OFFSET]);
        bytes[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let bytes: &[u8; ENCODED_LEN] = bytes.try_into().ok()?;
        let field = |start: usize, end: usize| &bytes[start..end];
        if field(0, 4) != MAGIC.to_le_bytes()
            || field(4, 6) != VERSION.to_le_bytes()
            || field(CHECKSUM_OFFSET, ENCODED_LEN)
                != calculate_checksum(&bytes[..CHECKSUM_OFFSET]).to_le_bytes()
        {
            return None;
        }
        let storage_incarnation =
            StorageIncarnation::from(u128::from_le_bytes(field(23, 39).try_into().ok()?));
        if !storage_incarnation.is_bound() {
            return None;
        }
        Some(Self {
            cluster: u128::from_le_bytes(field(6, 22).try_into().ok()?),
            node_id: bytes[22],
            storage_incarnation,
        })
    }
}

/// Encode the storage identity in the format published by the server.
#[must_use]
pub fn encode(
    cluster: u128,
    node_id: u8,
    storage_incarnation: StorageIncarnation,
) -> [u8; ENCODED_LEN] {
    StorageIdentity {
        cluster,
        node_id,
        storage_incarnation,
    }
    .to_bytes()
}

/// Read the storage identity in `directory`, `None` when none was minted.
///
/// # Errors
/// A present file that does not verify, or that names another cluster or
/// node, refuses boot. It is never replaced.
pub(crate) async fn load(
    directory: &Path,
    cluster: u128,
    node_id: u8,
) -> Result<Option<StorageIdentity>, StorageIdentityError> {
    let path = directory.join(STORAGE_IDENTITY_FILE);
    let io_error = |source| StorageIdentityError::Io {
        path: path.clone(),
        source,
    };
    let file = match compio::fs::File::open(&path)
        .await
        .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(error)),
    };
    // A file of another length cannot hold an identity, so it is not read.
    let length = file.metadata().await.map_err(io_error)?.len();
    if length != ENCODED_LEN as u64 {
        return Err(StorageIdentityError::Corrupt { path });
    }
    let (result, bytes) = file.read_exact_at(vec![0; ENCODED_LEN], 0).await.into();
    result.map_err(io_error)?;
    let Some(identity) = StorageIdentity::decode(&bytes) else {
        return Err(StorageIdentityError::Corrupt { path });
    };
    if identity.cluster != cluster {
        return Err(StorageIdentityError::ClusterMismatch {
            path,
            expected: cluster,
            found: identity.cluster,
        });
    }
    if identity.node_id != node_id {
        return Err(StorageIdentityError::NodeMismatch {
            path,
            expected: node_id,
            found: identity.node_id,
        });
    }
    Ok(Some(identity))
}

/// The storage identity in `directory`, minted when none exists. Of two boots
/// that race for the mint, only the one that published the identity minted it.
///
/// # Errors
/// The refusals of [`load`], or an I/O error while publishing a new identity.
pub(crate) async fn load_or_mint(
    directory: &Path,
    cluster: u128,
    node_id: u8,
) -> Result<LoadedIdentity, StorageIdentityError> {
    let loaded = |identity| LoadedIdentity {
        identity,
        minted: false,
    };
    if let Some(identity) = load(directory, cluster, node_id).await? {
        return Ok(loaded(identity));
    }
    let lock_directory = directory.to_owned();
    let _publication_lock = run_blocking("iggy-storage-identity", move || {
        let lock = std::fs::File::open(lock_directory)?;
        lock.lock()?;
        Ok(lock)
    })
    .await
    .map_err(|source| StorageIdentityError::Io {
        path: directory.to_owned(),
        source,
    })?;
    if let Some(identity) = load(directory, cluster, node_id).await? {
        return Ok(loaded(identity));
    }
    let identity = StorageIdentity {
        cluster,
        node_id,
        storage_incarnation: StorageIncarnation::from(rand::random::<u128>() | 1),
    };
    let bytes = identity.to_bytes().to_vec();
    publish_file(
        directory,
        STORAGE_IDENTITY_FILE,
        STORAGE_IDENTITY_TEMPORARY_FILE,
        bytes,
    )
    .await
    .map_err(|source| StorageIdentityError::Io {
        path: directory.join(STORAGE_IDENTITY_FILE),
        source,
    })?;
    Ok(LoadedIdentity {
        identity,
        minted: true,
    })
}

/// Write `bytes` as `name` in `directory` through a synced temporary file, a
/// rename and a directory sync, so a crash leaves the old file or the whole new one.
pub(crate) async fn publish_file(
    directory: &Path,
    name: &str,
    temporary_name: &str,
    bytes: Vec<u8>,
) -> std::io::Result<()> {
    let temporary = directory.join(temporary_name);
    let prepared = async {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .await
            .note_descriptor_exhaustion(|| format!("opening {}", temporary.display()))?;
        file.write_all_at(bytes, 0).await.0?;
        file.sync_all().await?;
        compio::fs::rename(&temporary, directory.join(name)).await
    }
    .await;
    if let Err(error) = prepared {
        // The failed publish is the error to return. The next publish
        // truncates a temporary file left behind.
        let _: Option<()> = compio::fs::remove_file(&temporary).await.ok();
        return Err(error);
    }
    compio::fs::File::open(directory)
        .await
        .note_descriptor_exhaustion(|| format!("opening directory {}", directory.display()))?
        .sync_all()
        .await
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    const CLUSTER: u128 = 0x00C0_FFEE;
    const NODE: u8 = 2;

    #[compio::test]
    async fn given_no_identity_when_two_boots_mint_at_once_should_publish_one_and_never_mint_again()
    {
        let directory = tempdir().expect("temporary directory");
        assert_eq!(
            load(directory.path(), CLUSTER, NODE)
                .await
                .expect("readable"),
            None
        );
        let mint = || load_or_mint(directory.path(), CLUSTER, NODE);
        let (first, second) = futures::join!(mint(), mint());
        let (first, second) = (first.expect("first boot"), second.expect("second boot"));
        let minted = first.identity;
        assert!(minted.storage_incarnation.is_bound());
        assert_eq!(second.identity, minted);
        assert_ne!(
            first.minted, second.minted,
            "only the boot that created the identity minted it"
        );
        assert_eq!(
            mint().await.expect("reloaded"),
            LoadedIdentity {
                identity: minted,
                minted: false,
            },
            "an identity is never minted twice"
        );
        assert_eq!(
            load(directory.path(), CLUSTER, NODE)
                .await
                .expect("identity file"),
            Some(minted)
        );
        let temporary = directory.path().join(STORAGE_IDENTITY_TEMPORARY_FILE);
        assert!(!temporary.exists());
    }

    #[compio::test]
    async fn given_an_identity_of_another_cluster_or_node_when_booting_should_refuse() {
        let directory = tempdir().expect("temporary directory");
        let mint = |cluster, node| load_or_mint(directory.path(), cluster, node);
        mint(CLUSTER, NODE).await.expect("minted");
        assert!(matches!(
            mint(CLUSTER + 1, NODE).await,
            Err(StorageIdentityError::ClusterMismatch { found: CLUSTER, .. })
        ));
        assert!(matches!(
            mint(CLUSTER, NODE + 1).await,
            Err(StorageIdentityError::NodeMismatch { found: NODE, .. })
        ));
    }

    #[compio::test]
    async fn given_a_corrupt_identity_when_booting_should_refuse_and_never_mint_over_it() {
        let directory = tempdir().expect("temporary directory");
        let minted = load_or_mint(directory.path(), CLUSTER, NODE)
            .await
            .expect("minted")
            .identity;
        let path = directory.path().join(STORAGE_IDENTITY_FILE);
        let intact = std::fs::read(&path).expect("identity bytes");
        let mut corruptions = Vec::new();
        for offset in [0, 4, 6, 22, 23, CHECKSUM_OFFSET] {
            let mut bytes = intact.clone();
            bytes[offset] ^= 0x40;
            corruptions.push(bytes);
        }
        corruptions.push(intact[..ENCODED_LEN - 1].to_vec());
        corruptions.push([intact.as_slice(), &[0]].concat());
        let unbound = StorageIdentity {
            storage_incarnation: StorageIncarnation::UNBOUND,
            ..minted
        }
        .to_bytes();
        corruptions.push(unbound.to_vec());

        for (case, bytes) in corruptions.into_iter().enumerate() {
            std::fs::write(&path, &bytes).expect("write corruption");
            assert!(
                matches!(
                    load_or_mint(directory.path(), CLUSTER, NODE).await,
                    Err(StorageIdentityError::Corrupt { .. })
                ),
                "case {case}"
            );
            assert_eq!(
                std::fs::read(&path).expect("still there"),
                bytes,
                "case {case} must leave the file as it was"
            );
        }
    }

    #[compio::test]
    async fn given_a_crash_at_each_publish_boundary_when_booting_should_resolve_one_identity() {
        // Before the rename only the temporary file exists: no identity was
        // published, so nothing can depend on it and the next boot mints.
        let torn = tempdir().expect("temporary directory");
        std::fs::write(torn.path().join(STORAGE_IDENTITY_TEMPORARY_FILE), [7; 9])
            .expect("torn temporary file");
        assert_eq!(
            load(torn.path(), CLUSTER, NODE).await.expect("readable"),
            None
        );
        let minted = load_or_mint(torn.path(), CLUSTER, NODE)
            .await
            .expect("minted over a torn temporary file")
            .identity;
        assert_eq!(
            load(torn.path(), CLUSTER, NODE).await.expect("readable"),
            Some(minted)
        );

        // After the rename the published file is whole, whether or not the
        // directory sync ran.
        let published = tempdir().expect("temporary directory");
        let whole = StorageIdentity {
            cluster: CLUSTER,
            node_id: NODE,
            storage_incarnation: StorageIncarnation::from(41),
        };
        std::fs::write(
            published.path().join(STORAGE_IDENTITY_FILE),
            whole.to_bytes(),
        )
        .expect("published identity");
        std::fs::write(
            published.path().join(STORAGE_IDENTITY_TEMPORARY_FILE),
            [1; 3],
        )
        .expect("stale temporary file");
        assert_eq!(
            load_or_mint(published.path(), CLUSTER, NODE)
                .await
                .expect("loads"),
            LoadedIdentity {
                identity: whole,
                minted: false,
            }
        );
    }
}
