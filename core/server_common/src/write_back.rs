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

use compio::fs::File;
use std::ops::Range;

#[cfg(target_os = "linux")]
pub use linux::{drop_cached, evict_all, read_ahead, start_write_back};

/// Most bytes of one write-back. A longer one holds a core for too long.
pub const WRITE_BACK_BYTES_MAX: u64 = 1024 * 1024;

/// Only Linux can start the write-back of a range, so this does nothing.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub const fn start_write_back(_file: &File, _range: Range<u64>) -> bool {
    false
}

/// Only Linux can drop the cached pages of a range, so this does nothing.
#[cfg(not(target_os = "linux"))]
pub const fn drop_cached(_file: &File, _range: Range<u64>) {}

/// Only Linux can read a range ahead, so this does nothing.
#[cfg(not(target_os = "linux"))]
pub const fn read_ahead(_file: &File, _range: Range<u64>) {}

#[cfg(target_os = "linux")]
mod linux {
    use super::{File, Range, WRITE_BACK_BYTES_MAX};
    use compio::driver::{OpCode, OpEntry, SharedFd, ToSharedFd};
    use io_uring::{opcode, squeue, types::Fd};
    use nix::libc;
    use std::cell::Cell;
    use std::os::fd::{AsFd, AsRawFd};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    /// A shard rests this many times as long as its last write-back took. On a
    /// fast disk that is next to nothing. A saturated disk makes the call wait,
    /// and the rest leaves that disk to the kernel.
    const REST_FACTOR: u32 = 50;
    const REST_MAX: Duration = Duration::from_secs(1);

    /// Bytes of one read-ahead hint. The kernel reads a longer one only up to
    /// the readahead window of the device, 128 KiB by default.
    const READ_AHEAD_STEP: u64 = 128 * 1024;

    /// One write-back at a time in the whole process. Each holds a handle of
    /// the file system journal, and every journal commit waits for all of
    /// them. With one per shard, the other writers waited for the journal
    /// twice as often and up to 100 ms.
    static RUNNING: AtomicBool = AtomicBool::new(false);

    thread_local! {
        /// When this shard may start its next write-back.
        static REST_UNTIL: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    /// Starts writing the dirty pages of `range` to the device and returns
    /// before they are written.
    ///
    /// A hint, not a barrier: it makes nothing durable, and a failed write
    /// still fails the next sync of the file. Returns `false` if another one
    /// runs or the shard rests.
    pub fn start_write_back(file: &File, range: Range<u64>) -> bool {
        debug_assert!(range.end - range.start <= WRITE_BACK_BYTES_MAX);
        let Ok(length) = u32::try_from(range.end - range.start) else {
            return false;
        };
        // Retries from other shards mostly find the slot taken, and a load
        // leaves its cache line shared.
        if REST_UNTIL.get().is_some_and(|end| Instant::now() < end)
            || RUNNING.load(Ordering::Relaxed)
            || RUNNING
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
        {
            return false;
        }
        let running = Running;
        let operation = FileOperation::new(file.to_shared_fd(), |fd| {
            opcode::SyncFileRange::new(fd, length)
                .offset(range.start)
                .flags(libc::SYNC_FILE_RANGE_WRITE)
                .build()
        });
        compio::runtime::spawn(async move {
            let started = Instant::now();
            // A failed write shows at the next sync, so only the time counts.
            let _: Option<usize> = compio::runtime::submit(operation).await.0.ok();
            let rest = (started.elapsed() * REST_FACTOR).min(REST_MAX);
            REST_UNTIL.set(Some(Instant::now() + rest));
            drop(running);
        })
        .detach();
        true
    }

    /// Drops the cached pages of `range` that are clean, without waiting for it.
    ///
    /// For a file that no one reads again soon. Deleting a file frees all its
    /// pages at once, for about 10 ms per 100 MiB on the core of the shard.
    pub fn drop_cached(file: &File, range: Range<u64>) {
        let Ok(length) = libc::off_t::try_from(range.end - range.start) else {
            return;
        };
        let operation = eviction(file, range.start, length);
        compio::runtime::spawn(async move {
            // A hint that fails leaves the pages cached, and nothing depends on it.
            let _: Option<usize> = compio::runtime::submit(operation).await.0.ok();
        })
        .detach();
    }

    /// A handoff to direct I/O must wait for eviction before it checks residency.
    pub async fn evict_all(file: &File) -> std::io::Result<()> {
        compio::runtime::submit(eviction(file, 0, 0))
            .await
            .0
            .map(drop)
    }

    fn eviction(file: &File, start: u64, length: libc::off_t) -> FileOperation {
        FileOperation::new(file.to_shared_fd(), |fd| {
            opcode::Fadvise::new(fd, length, libc::POSIX_FADV_DONTNEED)
                .offset(start)
                .build()
        })
    }

    /// Starts reading `range` into the page cache, without waiting for it.
    ///
    /// For a file read soon whose pages may have left the cache. The hints go
    /// in order, so the start of the range comes first.
    pub fn read_ahead(file: &File, range: Range<u64>) {
        let file = file.to_shared_fd();
        compio::runtime::spawn(async move {
            let mut start = range.start;
            while start < range.end {
                let end = range.end.min(start.saturating_add(READ_AHEAD_STEP));
                let Ok(length) = libc::off_t::try_from(end - start) else {
                    return;
                };
                let operation = FileOperation::new(file.clone(), |fd| {
                    opcode::Fadvise::new(fd, length, libc::POSIX_FADV_WILLNEED)
                        .offset(start)
                        .build()
                });
                // A hint that fails only sends a later read to the disk.
                let _: Option<usize> = compio::runtime::submit(operation).await.0.ok();
                start = end;
            }
        })
        .detach();
    }

    /// Ends the write-back also when the runtime drops the task.
    struct Running;

    impl Drop for Running {
        fn drop(&mut self) {
            RUNNING.store(false, Ordering::Release);
        }
    }

    /// An operation on an open file that reads or writes no memory.
    struct FileOperation {
        _file: SharedFd<std::fs::File>,
        entry: squeue::Entry,
    }

    impl FileOperation {
        fn new(file: SharedFd<std::fs::File>, entry: impl FnOnce(Fd) -> squeue::Entry) -> Self {
            let entry = entry(Fd(file.as_fd().as_raw_fd()));
            Self { _file: file, entry }
        }
    }

    // SAFETY: the entry points to no memory, and `_file` keeps the descriptor
    // open until the operation completes.
    #[expect(
        unsafe_code,
        reason = "the entry points to no memory, and `_file` keeps the descriptor open until \
                  the operation completes"
    )]
    unsafe impl OpCode for FileOperation {
        type Control = ();

        fn create_entry(&mut self, (): &mut Self::Control) -> OpEntry {
            self.entry.clone().into()
        }
    }

    #[cfg(test)]
    #[expect(
        unused_results,
        reason = "test code stops at the first broken assumption"
    )]
    mod tests {
        use super::*;
        use crate::executor::create_shard_executor;
        use compio::fs::OpenOptions;
        use compio::io::AsyncWriteAtExt;
        use serial_test::serial;

        async fn written_file(directory: &tempfile::TempDir) -> File {
            let path = directory.path().join("log");
            let mut file = File::create(&path).await.unwrap();
            file.write_all_at(vec![7; 1024 * 1024], 0).await.0.unwrap();
            file
        }

        async fn wait_until_free() {
            while RUNNING.load(Ordering::Acquire) {
                compio::runtime::time::sleep(Duration::from_millis(1)).await;
            }
            REST_UNTIL.set(None);
        }

        #[test]
        #[serial(write_back)]
        fn given_a_write_back_in_flight_when_starting_another_should_refuse_until_it_ends() {
            let directory = tempfile::tempdir().unwrap();
            create_shard_executor().unwrap().block_on(async {
                let file = written_file(&directory).await;
                assert!(start_write_back(&file, 0..512 * 1024));
                assert!(!start_write_back(&file, 512 * 1024..1024 * 1024));

                wait_until_free().await;
                assert!(start_write_back(&file, 512 * 1024..1024 * 1024));
                wait_until_free().await;
            });
        }

        #[test]
        #[serial(write_back)]
        fn given_a_resting_shard_when_starting_should_refuse() {
            let directory = tempfile::tempdir().unwrap();
            create_shard_executor().unwrap().block_on(async {
                let file = written_file(&directory).await;
                REST_UNTIL.set(Some(Instant::now() + REST_MAX));
                assert!(!start_write_back(&file, 0..4096));

                REST_UNTIL.set(Some(Instant::now()));
                assert!(start_write_back(&file, 0..4096));
                wait_until_free().await;
            });
        }

        #[test]
        #[serial(write_back)]
        fn given_a_write_back_when_it_ends_should_rest_the_shard() {
            let directory = tempfile::tempdir().unwrap();
            create_shard_executor().unwrap().block_on(async {
                let file = written_file(&directory).await;
                REST_UNTIL.set(None);
                assert!(start_write_back(&file, 0..4096));
                while RUNNING.load(Ordering::Acquire) {
                    compio::runtime::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(REST_UNTIL.get().is_some());
                REST_UNTIL.set(None);
            });
        }

        #[test]
        fn given_a_dropped_range_when_reading_it_ahead_should_cache_all_of_it() {
            const LENGTH: usize = 16 * 1024 * 1024;
            let directory = tempfile::tempdir().unwrap();
            create_shard_executor().unwrap().block_on(async {
                // Readable too, for the map that counts the cached pages.
                let mut file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(directory.path().join("log"))
                    .await
                    .unwrap();
                file.write_all_at(vec![7; LENGTH], 0).await.0.unwrap();
                file.sync_all().await.unwrap();
                drop_cached(&file, 0..LENGTH as u64);
                if !cached_pages_reach(&file, LENGTH, 0).await {
                    eprintln!("skipped: the temporary directory keeps dropped pages");
                    return;
                }

                read_ahead(&file, 0..LENGTH as u64);
                let pages = LENGTH.div_ceil(page_size());
                assert!(
                    cached_pages_reach(&file, LENGTH, pages).await,
                    "the read-ahead left pages out"
                );
            });
        }

        #[test]
        #[serial(write_back)]
        fn given_a_dropped_runtime_when_starting_on_the_next_one_should_not_count_it_as_running() {
            let directory = tempfile::tempdir().unwrap();
            create_shard_executor().unwrap().block_on(async {
                let file = written_file(&directory).await;
                assert!(start_write_back(&file, 0..4096));
            });
            assert!(!RUNNING.load(Ordering::Acquire));
            REST_UNTIL.set(None);
        }

        /// Whether the cached pages of `file` below `length` reach `pages`
        /// within 10 s.
        async fn cached_pages_reach(file: &File, length: usize, pages: usize) -> bool {
            let waiting = Instant::now();
            while cached_pages(file, length) != pages {
                if waiting.elapsed() > Duration::from_secs(10) {
                    return false;
                }
                compio::runtime::time::sleep(Duration::from_millis(5)).await;
            }
            true
        }

        #[expect(
            unsafe_code,
            reason = "a read-only map of an open file, unmapped before return, and `cached` \
                      holds a byte for each of its pages"
        )]
        fn cached_pages(file: &File, length: usize) -> usize {
            let mut cached = vec![0_u8; length.div_ceil(page_size())];
            // SAFETY: a read-only map of an open file, unmapped before return,
            // and `cached` holds a byte for each of its pages.
            unsafe {
                let address = libc::mmap(
                    std::ptr::null_mut(),
                    length,
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                );
                assert_ne!(address, libc::MAP_FAILED);
                assert_eq!(libc::mincore(address, length, cached.as_mut_ptr()), 0);
                libc::munmap(address, length);
            }
            cached.iter().filter(|page| **page & 1 == 1).count()
        }

        #[expect(unsafe_code, reason = "`sysconf` only reads a constant of the system")]
        fn page_size() -> usize {
            // SAFETY: reads a constant of the system.
            usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap()
        }
    }
}
