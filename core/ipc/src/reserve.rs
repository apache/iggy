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

//! Reservation of the chunk pool of a publisher.
//!
//! iceoryx2 sets the size of a data segment and never writes or reserves
//! its pages. On a full `/dev/shm`, the first write into a new page then
//! stops the process with `SIGBUS`. Each side therefore reserves the pool
//! of its publisher at connect time, and a failure there is an error that
//! the caller can answer with a fallback to TCP.

use crate::stream::ChunkPublisher;
use iceoryx2::config::internal::suffix;
use iceoryx2::prelude::Config;
use iceoryx2::service::Service;
use nix::errno::Errno;
use nix::fcntl::{FallocateFlags, fallocate};
use nix::libc::off_t;
use nix::sys::statvfs::statvfs;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::PathBuf;
use thiserror::Error;

/// Directory of POSIX shared memory objects on Linux.
pub(crate) const SHM_DIR: &str = "/dev/shm";

/// Free space that a setup needs beyond its pool.
///
/// It covers the small objects that iceoryx2 writes at creation: segment
/// headers, allocator tables, dynamic configuration and connection queues.
/// One connection with its wake services measured below 100 KiB.
pub const IPC_SHM_HEADROOM: u64 = 1024 * 1024;

/// A failure to make room for a pool in `/dev/shm`. The caller can answer
/// it with a fallback to TCP.
#[derive(Debug, Error)]
pub enum ReserveError {
    /// `statvfs` of `/dev/shm` fails.
    #[error("cannot read the free space of {SHM_DIR}: {0}")]
    FreeSpace(Errno),
    /// `/dev/shm` has less free space than the setup needs.
    #[error("{SHM_DIR} has {free} free bytes, and the setup needs {needed}")]
    NoSpace {
        /// Bytes that an unprivileged process can still use.
        free: u64,
        /// Bytes that the setup needs.
        needed: u64,
    },
    /// The entries of `/dev/shm` cannot be read.
    #[error("cannot list {SHM_DIR}: {0}")]
    List(io::Error),
    /// No file in `/dev/shm` matches the data segment of the publisher with
    /// this id.
    #[error("{SHM_DIR} holds no data segment of publisher {0}")]
    SegmentNotFound(u128),
    /// More than one file in `/dev/shm` matches the data segment of the
    /// publisher with this id.
    #[error("{SHM_DIR} holds more than one data segment of publisher {0}")]
    SegmentNotUnique(u128),
    /// The data segment does not open for writing, or its size cannot be
    /// read.
    #[error("cannot open the data segment {path}: {source}")]
    Open {
        /// Path of the data segment.
        path: PathBuf,
        /// Error of the open or of the size read.
        source: io::Error,
    },
    /// The file system cannot reserve the pages of the data segment.
    #[error("cannot reserve {size} bytes for the data segment {path}: {source}")]
    Reserve {
        /// Path of the data segment.
        path: PathBuf,
        /// Size of the data segment, in bytes.
        size: u64,
        /// Error of `fallocate`, or `EFBIG` for a size above the largest
        /// `off_t` of the target.
        source: Errno,
    },
}

impl ReserveError {
    /// Whether a later attempt can pass. Other processes can free space in
    /// `/dev/shm` or memory before it.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::NoSpace { .. } => true,
            // Only a full file system, a lack of memory or a signal passes
            // with time. Any other error, for example a file system without
            // `fallocate`, stays.
            Self::Reserve { source, .. } => {
                matches!(source, Errno::ENOSPC | Errno::ENOMEM | Errno::EINTR)
            }
            // The shared memory directory or the name of the data segment is
            // not what this build expects, or another process put a file with
            // a matching name there. A later attempt can find the same.
            Self::FreeSpace(_)
            | Self::List(_)
            | Self::SegmentNotFound(_)
            | Self::SegmentNotUnique(_)
            | Self::Open { .. } => false,
        }
    }
}

/// Makes sure that `/dev/shm` has `needed` free bytes before a setup. A
/// file system with no size limit passes.
///
/// The test is not exact, because another process can fill the file system
/// after it. [`PoolSegment::reserve`] is the step that cannot be overtaken.
///
/// # Errors
///
/// Returns an error if the free space is below `needed` or unreadable.
pub fn ensure_free_space(needed: u64) -> Result<(), ReserveError> {
    let stats = statvfs(SHM_DIR).map_err(ReserveError::FreeSpace)?;
    #[cfg_attr(
        target_pointer_width = "64",
        expect(
            clippy::useless_conversion,
            reason = "the values are 32 bits wide on a 32 bit target"
        )
    )]
    let (blocks, blocks_available, fragment_size) = (
        u64::from(stats.blocks()),
        u64::from(stats.blocks_available()),
        u64::from(stats.fragment_size()),
    );
    check_free_space(blocks, blocks_available, fragment_size, needed)
}

/// The free space test on the counts of `statvfs`.
///
/// A tmpfs mounted with `size=0` has no size limit, and it reports zero
/// blocks in total. Zero available blocks alone do not show it, because a
/// full file system reports them too.
const fn check_free_space(
    blocks: u64,
    blocks_available: u64,
    fragment_size: u64,
    needed: u64,
) -> Result<(), ReserveError> {
    if blocks == 0 {
        return Ok(());
    }
    let free = blocks_available.saturating_mul(fragment_size);
    if free < needed {
        return Err(ReserveError::NoSpace { free, needed });
    }
    Ok(())
}

/// The data segment of one publisher, by the name of its file. It holds no
/// port, so another thread than the one of the publisher can reserve it.
///
/// The file name of a data segment is not public API of iceoryx2. It
/// starts with the prefix of the configuration, holds a hash of an
/// internal type name, and ends with the decimal id of the publisher and
/// the data segment suffix. [`PoolSegment::reserve`] matches the start and
/// the end, and refuses a second match.
#[derive(Debug)]
pub struct PoolSegment {
    publisher: u128,
    prefix: String,
    end: String,
}

impl PoolSegment {
    /// The data segment of `publisher`, whose node has `config`.
    #[must_use]
    pub fn of<S: Service>(publisher: &ChunkPublisher<S>, config: &Config) -> Self {
        let id = publisher.id().value();
        Self {
            publisher: id,
            prefix: config.global.prefix.to_string(),
            end: format!("_{id}{}", suffix::DATA_SEGMENT),
        }
    }

    /// Reserves every page of the segment and returns its size. It lists
    /// `/dev/shm`, so a shard must not run it on its own thread.
    ///
    /// # Errors
    ///
    /// Returns an error if the segment is not found or not unique, or if the
    /// file system has no space for it. The caller must drop the publisher
    /// then.
    pub fn reserve(&self) -> Result<u64, ReserveError> {
        // The segment of the publisher always matches, and no other user can
        // remove it from the sticky `/dev/shm`. So a second match is a file
        // that another process put there, and the real segment is not known.
        let mut matches = std::fs::read_dir(SHM_DIR)
            .map_err(ReserveError::List)?
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(&self.prefix) && name.ends_with(&self.end))
            })
            .map(|entry| entry.path());
        let path = matches
            .next()
            .ok_or(ReserveError::SegmentNotFound(self.publisher))?;
        if matches.next().is_some() {
            return Err(ReserveError::SegmentNotUnique(self.publisher));
        }

        let open = |source| ReserveError::Open {
            path: path.clone(),
            source,
        };
        let file: File = OpenOptions::new().write(true).open(&path).map_err(open)?;
        let size = file.metadata().map_err(open)?.len();
        let length = off_t::try_from(size).map_err(|_| ReserveError::Reserve {
            path: path.clone(),
            size,
            source: Errno::EFBIG,
        })?;
        fallocate(&file, FallocateFlags::empty(), 0, length).map_err(|source| {
            ReserveError::Reserve {
                path: path.clone(),
                size,
                source,
            }
        })?;
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FRAGMENT_SIZE: u64 = 4096;
    const BLOCKS: u64 = 16;
    const NEEDED: u64 = 2 * FRAGMENT_SIZE;

    #[test]
    fn free_space_test_passes_without_a_size_limit_and_refuses_too_few_free_bytes() {
        assert!(check_free_space(0, 0, FRAGMENT_SIZE, NEEDED).is_ok());
        assert!(check_free_space(BLOCKS, 2, FRAGMENT_SIZE, NEEDED).is_ok());
        for blocks_available in [1, 0] {
            match check_free_space(BLOCKS, blocks_available, FRAGMENT_SIZE, NEEDED) {
                Err(ReserveError::NoSpace { free, needed }) => {
                    assert_eq!((free, needed), (blocks_available * FRAGMENT_SIZE, NEEDED));
                }
                other => panic!("{blocks_available} available blocks: {other:?}"),
            }
        }
    }

    #[test]
    fn only_a_lack_of_space_or_memory_or_a_signal_is_transient() {
        let path = PathBuf::from(SHM_DIR).join("segment");
        let reserve = |source| ReserveError::Reserve {
            path: path.clone(),
            size: 1,
            source,
        };
        let transient = [
            ReserveError::NoSpace { free: 0, needed: 1 },
            reserve(Errno::ENOSPC),
            reserve(Errno::ENOMEM),
            reserve(Errno::EINTR),
        ];
        let lasting = [
            ReserveError::FreeSpace(Errno::EACCES),
            ReserveError::List(io::Error::from(io::ErrorKind::PermissionDenied)),
            ReserveError::SegmentNotFound(1),
            ReserveError::SegmentNotUnique(1),
            ReserveError::Open {
                path: path.clone(),
                source: io::Error::from(io::ErrorKind::NotFound),
            },
            reserve(Errno::EOPNOTSUPP),
            reserve(Errno::EFBIG),
        ];

        for error in transient {
            assert!(error.is_transient(), "{error:?}");
        }
        for error in lasting {
            assert!(!error.is_transient(), "{error:?}");
        }
    }
}
