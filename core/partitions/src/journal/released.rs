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

use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::io;
use std::path::Path;

use compio::buf::{IntoInner, IoBuf};
use compio::io::AsyncReadAtExt;
use journal::Journal;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::disk_io::DataFile;
use server_common::iobuf::{IOV_MAX, Owned};

use super::{EvictedHeader, JournalBuffer, PREPARE_HEADER_SIZE};
use crate::log::SegmentedLog;
use crate::rewrite_share::RewriteShare;
use crate::{WalFile, WalStorage};

/// The released bodies that one serve reads back, with the log file of each
/// segment that holds one. It owns what it reads, so a task that runs beside
/// the pump can read the bodies while the log changes.
#[derive(Debug)]
pub struct ReleasedRead {
    storage: WalStorage,
    released: Vec<EvictedHeader>,
    /// The log file of each segment by its start offset, `None` when the
    /// segment left the log.
    files: Vec<(u64, Option<String>)>,
}

thread_local! {
    static DIRECT_REPAIR_BYTES: Cell<u64> = const { Cell::new(0) };
}

impl ReleasedRead {
    /// Logical bytes read from local segments for repair on this shard since the last sample.
    #[must_use]
    pub fn take_direct_bytes() -> u64 {
        DIRECT_REPAIR_BYTES.take()
    }

    /// A read of `released`, with the log file that `log` names now for
    /// each segment that holds one of them.
    #[must_use]
    pub fn new<J: Debug + Journal>(
        log: &SegmentedLog<J>,
        released: Vec<EvictedHeader>,
        storage: impl Into<WalStorage>,
    ) -> Self {
        let mut files: Vec<(u64, Option<String>)> = Vec::new();
        for evicted in &released {
            let segment = evicted.body.segment_start;
            if files.iter().all(|(start, _)| *start != segment) {
                files.push((segment, log.messages_path(segment)));
            }
        }
        Self {
            storage: storage.into(),
            released,
            files,
        }
    }

    /// Reads the bodies back in op order. Bodies that lie back to back in one
    /// file come back in one read.
    ///
    /// The read stops at the first body that it cannot serve: the segment
    /// left the log, the read failed, or the bytes there are not the released
    /// body, such as a torn or corrupt batch or another batch at the same
    /// position. Such bytes are never returned.
    pub async fn read(self) -> ReleasedBodies {
        let mut bodies = ReleasedBodies {
            read: VecDeque::with_capacity(self.released.len()),
            failed: None,
        };
        if let Err(error) = self.read_runs(&mut bodies.read).await {
            bodies.failed = self
                .released
                .get(bodies.read.len())
                .map(|evicted| (*evicted, error));
        }
        bodies
    }

    async fn read_runs(
        &self,
        read: &mut VecDeque<(EvictedHeader, JournalBuffer)>,
    ) -> io::Result<()> {
        let mut file: Option<(u64, WalFile)> = None;
        let runs = self
            .released
            .chunk_by(EvictedHeader::followed_by)
            .flat_map(|run| run.chunks(IOV_MAX));
        for run in runs {
            let Some(first) = run.first() else {
                continue;
            };
            let segment = first.body.segment_start;
            let file = match &mut file {
                Some((start, file)) if *start == segment => file,
                slot => {
                    let path = self
                        .files
                        .iter()
                        .find(|(start, _)| *start == segment)
                        .and_then(|(_, path)| path.as_deref())
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::NotFound, "the segment left the log")
                        })?;
                    let opened = self
                        .storage
                        .open_data(Path::new(path), OpenMode::Read)
                        .await?;
                    &slot.insert((segment, opened)).1
                }
            };
            let Some(file) = Self::buffered(file) else {
                Self::read_range(file, first.body.position, run, read).await?;
                continue;
            };
            // A vectored file read in compio fills only the initialized bytes of
            // each buffer, so the bodies start zeroed.
            let buffers: Vec<_> = run
                .iter()
                .map(|evicted| {
                    let size = evicted.header.size as usize;
                    let mut prepare = Owned::<4096>::zeroed(size);
                    prepare.as_mut_slice()[..PREPARE_HEADER_SIZE]
                        .copy_from_slice(bytemuck::bytes_of(&evicted.header));
                    prepare.slice(PREPARE_HEADER_SIZE..size)
                })
                .collect();
            let compio::BufResult(result, buffers) = file
                .read_vectored_exact_at(buffers, first.body.position)
                .await;
            for (evicted, body) in run.iter().zip(buffers) {
                match evicted.verified(body.into_inner(), None).await {
                    Ok(prepare) => read.push_back((*evicted, prepare)),
                    // Only the released body itself passes the checks, and a
                    // failed read leaves zeros where it stopped, so after a failed
                    // read the first body that fails is where the read stopped.
                    Err(error) => return Err(result.err().unwrap_or(error)),
                }
            }
        }
        Ok(())
    }

    const fn buffered(file: &WalFile) -> Option<&compio::fs::File> {
        #[cfg(feature = "simulator")]
        let WalFile::Disk(file) = file else {
            return None;
        };
        match file {
            DataFile::Buffered(file) => Some(file),
            DataFile::Direct(_) => None,
        }
    }

    async fn read_range(
        file: &WalFile,
        position: u64,
        run: &[EvictedHeader],
        read: &mut VecDeque<(EvictedHeader, JournalBuffer)>,
    ) -> io::Result<()> {
        let length = run.iter().map(EvictedHeader::body_len).sum();
        let extent = match file.read_range(position, length).await {
            Ok(bytes) => bytes,
            // A torn final body must not evict earlier, complete ops.
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof && run.len() > 1 => {
                let available = file.length().await?.saturating_sub(position);
                let prefix = usize::try_from(available).unwrap_or(usize::MAX).min(length);
                file.read_range(position, prefix).await?
            }
            Err(error) => return Err(error),
        };
        let mut bytes = extent.as_slice();
        // A simulated disk has no compio reactor for the direct reader's yields.
        #[cfg(feature = "simulator")]
        let mut share = matches!(file, WalFile::Disk(_)).then(RewriteShare::unpaced);
        #[cfg(not(feature = "simulator"))]
        let mut share = Some(RewriteShare::unpaced());
        if file.is_direct() {
            DIRECT_REPAIR_BYTES.set(DIRECT_REPAIR_BYTES.get().saturating_add(bytes.len() as u64));
        }
        for evicted in run {
            let (body, rest) = bytes
                .split_at_checked(evicted.body_len())
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            let mut prepare = Owned::with_capacity(evicted.header.size as usize);
            prepare.extend_from_slice(bytemuck::bytes_of(&evicted.header));
            if let Some(share) = &mut share {
                share.took(PREPARE_HEADER_SIZE);
                share
                    .copy_in_strides(body, |piece| prepare.extend_from_slice(piece))
                    .await;
            } else {
                prepare.extend_from_slice(body);
            }
            read.push_back((*evicted, evicted.verified(prepare, share.as_mut()).await?));
            bytes = rest;
        }
        Ok(())
    }
}

/// The bodies that a [`ReleasedRead`] brought back, in op order.
#[derive(Debug)]
pub struct ReleasedBodies {
    read: VecDeque<(EvictedHeader, JournalBuffer)>,
    /// The body that the read could not serve, and why. The read stopped
    /// there.
    failed: Option<(EvictedHeader, io::Error)>,
}

impl ReleasedBodies {
    /// The body read back for `evicted`. Callers take ops in ascending order,
    /// so the bodies of lower ops are dropped.
    pub fn take(&mut self, evicted: &EvictedHeader) -> Option<JournalBuffer> {
        while self
            .read
            .front()
            .is_some_and(|(front, _)| front.header.op < evicted.header.op)
        {
            let _: Option<(EvictedHeader, JournalBuffer)> = self.read.pop_front();
        }
        if !self
            .read
            .front()
            .is_some_and(|(front, _)| front.same_prepare(evicted))
        {
            return None;
        }
        self.read.pop_front().map(|(_, body)| body)
    }

    /// Why the read could not serve `evicted`, if it stopped there.
    pub fn take_failure(&mut self, evicted: &EvictedHeader) -> Option<io::Error> {
        self.failed
            .take_if(|(failed, _)| failed.same_prepare(evicted))
            .map(|(_, error)| error)
    }
}
