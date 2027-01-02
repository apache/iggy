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

//! Filesystem checks for direct I/O on the partition data volume.

use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use compio::fs::{self, File, OpenOptions};
use linux_raw_sys::general::{self, AT_EMPTY_PATH, STATX_DIOALIGN};
use nix::libc;
use nix::sys::statfs::fstatfs;

use super::{BLOCK_SIZE, DirectFile};
use crate::iobuf::Owned;

pub(super) async fn open(
    path: &Path,
    mut options: OpenOptions,
    flags: i32,
) -> io::Result<DirectFile> {
    let file = options
        .custom_flags(libc::O_DIRECT | flags)
        .open(path)
        .await?;
    check_alignment(&file).map_err(|error| failure(path, "statx(STATX_DIOALIGN)", &error))?;
    Ok(DirectFile(file))
}

pub(super) async fn probe(streams: &Path) -> io::Result<()> {
    const PATTERN: [u8; BLOCK_SIZE] = [0xa5; BLOCK_SIZE];
    let mut directory = std::path::absolute(streams)
        .map_err(|error| failure(streams, "resolve streams path", &error))?;
    loop {
        match fs::metadata(&directory).await {
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound && directory.pop() => {}
            Err(error) => return Err(failure(&directory, "locate streams directory", &error)),
        }
    }

    // The unnamed file disappears on close, even on cancellation or failure.
    let mut options = OpenOptions::new();
    let _: &mut OpenOptions = options.read(true).write(true);
    let mut file = open(&directory, options, libc::O_TMPFILE)
        .await
        .map_err(|error| failure(&directory, "open probe", &error))?;
    let block = fstatfs(&file.0)
        .map_err(|error| failure(&directory, "statfs", &error.into()))?
        .block_size();
    if !usize::try_from(block).is_ok_and(compatible) {
        return Err(failure(
            &directory,
            "statfs",
            &io::Error::new(
                io::ErrorKind::Unsupported,
                format!("filesystem block size {block} is incompatible with {BLOCK_SIZE}-byte I/O"),
            ),
        ));
    }

    file.write_aligned(0, Owned::copy_from_slice(&PATTERN))
        .await
        .map_err(|error| failure(&directory, "write probe", &error))?;
    let read = file
        .read_aligned(0, BLOCK_SIZE)
        .await
        .map_err(|error| failure(&directory, "read probe", &error))?;
    if read.as_slice() != PATTERN {
        return Err(failure(
            &directory,
            "read probe",
            &io::Error::new(
                io::ErrorKind::InvalidData,
                "direct read did not return the written block",
            ),
        ));
    }
    let cached = cached_pages(&file.0).map_err(|error| {
        let step = if error.raw_os_error() == Some(libc::ENOSYS) {
            "cachestat (requires Linux 6.5 or a backport)"
        } else {
            "cachestat"
        };
        failure(&directory, step, &error)
    })?;
    if cached != 0 {
        return Err(failure(
            &directory,
            "cachestat",
            &io::Error::new(
                io::ErrorKind::Unsupported,
                format!("direct I/O left {cached} cached pages"),
            ),
        ));
    }
    Ok(())
}

fn failure(path: &Path, step: &str, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!(
            "partition.disk_io = \"direct\" at {}, {step} failed: {error}",
            path.display()
        ),
    )
}

const fn compatible(alignment: usize) -> bool {
    alignment != 0 && BLOCK_SIZE.is_multiple_of(alignment)
}

#[expect(
    unsafe_code,
    reason = "statx on an open descriptor uses the Linux syscall ABI"
)]
fn check_alignment(file: &File) -> io::Result<()> {
    // SAFETY: statx contains only integers. AT_EMPTY_PATH targets this live
    // descriptor, and the kernel writes into the full, zeroed statx structure.
    let stats = unsafe {
        let mut stats = std::mem::zeroed::<general::statx>();
        if libc::syscall(
            libc::c_long::from(general::__NR_statx),
            file.as_raw_fd(),
            c"".as_ptr(),
            AT_EMPTY_PATH,
            STATX_DIOALIGN,
            &raw mut stats,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        stats
    };
    if stats.stx_mask & STATX_DIOALIGN == 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "missing direct I/O alignment",
        ));
    }
    let memory = stats.stx_dio_mem_align as usize;
    let offset = stats.stx_dio_offset_align as usize;
    if !compatible(memory) || !compatible(offset) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "memory alignment {memory} and offset alignment {offset} are incompatible with {BLOCK_SIZE}-byte I/O"
            ),
        ));
    }
    Ok(())
}

#[expect(unsafe_code, reason = "cachestat has no wrapper in nix")]
pub(super) fn cached_pages(file: &File) -> io::Result<u64> {
    let range = general::cachestat_range { off: 0, len: 0 };
    // SAFETY: a zero length covers the entire file. Both structures have
    // the kernel ABI and remain live for the synchronous call.
    unsafe {
        let mut stats = std::mem::zeroed::<general::cachestat>();
        if libc::syscall(
            libc::c_long::from(general::__NR_cachestat),
            file.as_raw_fd(),
            &raw const range,
            &raw mut stats,
            0_u32,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(stats.nr_cache)
    }
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::time::Duration;

    use nix::fcntl::{FcntlArg, fcntl};
    use tempfile::tempdir;

    use super::*;
    use crate::disk_io::{DataFile, DiskIo, direct_test_supported};
    use crate::iobuf::MessageAllocator;

    #[compio::test]
    async fn given_a_pending_block_read_when_cancelled_should_recover_the_slot_after_io() {
        let directory = tempdir().unwrap();
        if !direct_test_supported(directory.path()).await {
            return;
        }
        let mut options = OpenOptions::new();
        let _: &mut OpenOptions = options.read(true).write(true).create_new(true);
        let mut file = DirectFile::open(&directory.path().join("cancel.log"), options)
            .await
            .unwrap();
        file.write_aligned(0, Owned::zeroed(BLOCK_SIZE))
            .await
            .unwrap();
        let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
        let block = allocator.checkout();
        let base = block.as_slice().as_ptr();
        {
            let mut read = std::pin::pin!(file.read_block(0, block));
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert!(allocator.try_checkout().is_none());
        }
        assert!(allocator.try_checkout().is_none());
        let recycled = compio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(slot) = allocator.try_checkout() {
                    break slot;
                }
                crate::yield_to_reactor().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(recycled.as_slice().as_ptr(), base);
        assert_eq!(recycled.as_slice(), &[] as &[u8]);
        assert!(allocator.try_checkout().is_none());
    }

    #[compio::test]
    async fn given_an_unaligned_end_when_reading_should_expose_only_the_logical_range() {
        let directory = tempdir().unwrap();
        if !direct_test_supported(directory.path()).await {
            return;
        }
        let path = directory.path().join("tail.log");
        let mut options = OpenOptions::new();
        let _: &mut OpenOptions = options.read(true).write(true).create_new(true);
        let mut file = DirectFile::open(&path, options).await.unwrap();
        let source: Vec<u8> = (0..BLOCK_SIZE * 2)
            .map(|pos| pos.to_le_bytes()[0])
            .collect();
        file.write_aligned(0, Owned::copy_from_slice(&source))
            .await
            .unwrap();
        let end = BLOCK_SIZE + 17;
        file.truncate(end as u64).await.unwrap();
        let short = file
            .check_read(0, source.len(), BLOCK_SIZE)
            .await
            .unwrap_err();
        assert_eq!(short.kind(), io::ErrorKind::Other);
        let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
        let mut block = allocator.checkout();
        block.extend_from_slice(b"stale");
        let base = block.as_slice().as_ptr();
        let filled = file.read_block(0, block).await.unwrap();
        assert_eq!(filled.as_slice().as_ptr(), base);
        assert_eq!(filled.as_slice(), &source[..BLOCK_SIZE]);
        drop(filled);
        let eof = file
            .read_block(BLOCK_SIZE as u64, allocator.try_checkout().unwrap())
            .await;
        assert_eq!(eof.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        let invalid = [(0, 0), (0, BLOCK_SIZE - 1), (1, BLOCK_SIZE)];
        for (offset, capacity) in invalid {
            let result = file
                .read_block(offset, Owned::with_capacity(capacity))
                .await;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
        assert_eq!(allocator.try_checkout().unwrap().as_slice().as_ptr(), base);
        let file = DataFile::Direct(file);
        for (offset, capacity) in invalid {
            let buffers = vec![
                Owned::with_capacity(BLOCK_SIZE),
                Owned::with_capacity(capacity),
            ];
            let result = file.read_vectored_at(offset, buffers).await;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
        let buffers = (0..3).map(|_| Owned::with_capacity(BLOCK_SIZE)).collect();
        let (read, buffers) = file.read_vectored_at(0, buffers).await.unwrap();
        assert_eq!(read, end);
        assert_eq!(buffers[0].as_slice(), &source[..BLOCK_SIZE]);
        assert_eq!(buffers[1].as_slice(), &source[BLOCK_SIZE..end]);
        assert_eq!(buffers[2].as_slice(), b"");
        let (read_at_eof, buffers) = file
            .read_vectored_at(source.len() as u64, buffers)
            .await
            .unwrap();
        assert_eq!(read_at_eof, 0);
        assert!(buffers.iter().all(|buffer| buffer.as_slice().is_empty()));
        for offset in (0..=2).chain(BLOCK_SIZE - 2..=end + 1) {
            for length in 0..=end.saturating_sub(offset) + 1 {
                let result = file.read_range(offset as u64, length).await;
                if length == 0 || offset + length <= end {
                    assert_eq!(result.unwrap().as_slice(), &source[offset..offset + length]);
                } else {
                    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
                }
            }
        }
        assert_eq!(file.cached_pages().unwrap(), 0);
    }

    #[compio::test]
    async fn given_missing_streams_directory_when_probing_should_check_its_existing_parent() {
        let parent = tempdir().unwrap();
        let streams = parent.path().join("node/streams");
        let result = DiskIo::Direct.probe(&streams).await;
        assert_eq!(std::fs::read_dir(parent.path()).unwrap().count(), 0);
        if let Err(error) = result {
            assert!(error.to_string().contains("partition.disk_io"));
            assert!(
                error
                    .to_string()
                    .contains(&parent.path().display().to_string())
            );
            assert!(
                env::var("IGGY_REQUIRE_DIRECT_IO").as_deref() != Ok("1"),
                "direct I/O required: {error}"
            );
            eprintln!("skipped direct I/O test: {error}");
            return;
        }

        let path = parent.path().join("segment.log");
        let mut options = OpenOptions::new();
        let _: &mut OpenOptions = options.read(true).write(true).create_new(true);
        let mut file = DirectFile::open(&path, options).await.unwrap();
        let flags = fcntl(&file.0, FcntlArg::F_GETFL).unwrap();
        assert_ne!(flags & libc::O_DIRECT, 0);
        let block = [0x73; BLOCK_SIZE];
        file.write_aligned(0, Owned::copy_from_slice(&block))
            .await
            .unwrap();
        file.sync().await.unwrap();
        let bytes = file.read_aligned(0, BLOCK_SIZE * 2).await.unwrap();
        assert_eq!(bytes.as_slice(), block);
        assert_eq!(file.length().await.unwrap(), BLOCK_SIZE as u64);
        assert_eq!(
            file.read_aligned(BLOCK_SIZE as u64, BLOCK_SIZE)
                .await
                .unwrap()
                .as_slice(),
            &[] as &[u8]
        );
        assert_eq!(cached_pages(&file.0).unwrap(), 0);
        assert_eq!(
            file.read_aligned(1, BLOCK_SIZE).await.err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            file.write_aligned(0, Owned::zeroed(BLOCK_SIZE - 1))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[compio::test]
    async fn given_non_directory_when_probing_should_fail_only_in_direct_mode() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("file");
        std::fs::write(&path, b"preserve").unwrap();
        DiskIo::Buffered.probe(&path).await.unwrap();
        let error = DiskIo::Direct.probe(&path).await.unwrap_err();
        assert!(error.to_string().contains("open probe"));
        assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
    }
}
