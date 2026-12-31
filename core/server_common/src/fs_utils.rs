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

//! File system work for shard threads: segment preallocation, directory
//! walks and removal, truncation, and blocking calls moved off the shard.

use compio::fs;
use futures::channel::oneshot;
use futures::lock::Mutex;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use tracing::warn;

use crate::fatal::NoteDescriptorExhaustion;

#[cfg(target_os = "linux")]
use crate::{DISK_USAGE, DiskUsage};
#[cfg(target_os = "linux")]
use nix::errno::Errno;
#[cfg(target_os = "linux")]
use nix::fcntl::{FallocateFlags, fallocate};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(not(target_os = "linux"))]
static PREALLOCATION_UNAVAILABLE: std::sync::Once = std::sync::Once::new();

/// The unit of `st_blocks`, whatever the filesystem's block size.
#[cfg(target_os = "linux")]
const FILE_BLOCK_BYTES: u64 = 512;

/// One entry that [`walk_dir`] found.
#[derive(Debug, Clone)]
pub struct DirEntry {
    /// The full path of the entry.
    pub path: PathBuf,
    /// Whether the entry is a directory. A symlink counts as a file.
    pub is_dir: bool,
    /// The file name of a file, or the full path of a directory. `None` if it
    /// is not valid UTF-8.
    pub name: Option<String>,
}

impl DirEntry {
    const fn file(path: PathBuf, name: Option<String>) -> Self {
        Self {
            path,
            is_dir: false,
            name,
        }
    }

    const fn dir(path: PathBuf, name: Option<String>) -> Self {
        Self {
            path,
            is_dir: true,
            name,
        }
    }
}

/// Reserve segment space without changing its contents or logical length.
/// Unsupported or failed reservations fall back to buffered allocation.
///
/// Returns how much of the file the reservation covers: `len` once the file's
/// blocks reach it, otherwise 0. It charges [`DISK_USAGE`] with the blocks the
/// reservation adds, so callers charge only the part of each write past the
/// returned length. Writes below it take no new space, and charging them would
/// count their blocks twice.
#[cfg(target_os = "linux")]
pub async fn preallocate_file(file: &fs::File, file_path: &Path, len: u64) -> u64 {
    let Ok(reserved_len) = i64::try_from(len) else {
        warn!(
            target: "iggy.partitions.storage",
            file = %file_path.display(),
            preallocate_len = len,
            "file preallocation size is unsupported, using buffered allocation"
        );
        return 0;
    };

    let reservation = async {
        let descriptor = std::os::fd::AsFd::as_fd(file)
            .try_clone_to_owned()
            .note_descriptor_exhaustion(|| {
                "duplicating a file descriptor to preallocate".to_owned()
            })?;
        run_blocking("iggy-file-preallocate", move || {
            reserve(&std::fs::File::from(descriptor), reserved_len, &DISK_USAGE)
        })
        .await
    };
    match reservation.await {
        Ok(reserved) => reserved,
        Err(error) => {
            warn!(
                target: "iggy.partitions.storage",
                file = %file_path.display(),
                preallocate_len = len,
                %error,
                "file preallocation failed, using buffered allocation"
            );
            0
        }
    }
}

/// Reserves `len` bytes and returns how much of the file the reservation
/// covers. It charges `usage` with the expected growth before `fallocate`
/// runs, so that charge stays when the call fails, and then adds any blocks
/// beyond it that the file gained. Recovery reserves segments that already own
/// their blocks again, which allocates nothing and must not be counted as disk
/// usage.
///
/// [`preallocate_file`] passes [`DISK_USAGE`]. Tests pass a `DiskUsage` of
/// their own instead: tests running in parallel all charge the global one, so
/// its counter would not show what a single test charged.
#[cfg(target_os = "linux")]
fn reserve(file: &std::fs::File, len: i64, usage: &DiskUsage) -> io::Result<u64> {
    let allocated = || {
        file.metadata()
            .ok()
            .map(|metadata| metadata.blocks() * FILE_BLOCK_BYTES)
    };
    let before = allocated();

    // A reservation is a whole segment, 1 GiB by default, the largest single
    // allocation Iggy makes. Charged once `fallocate` returned, it would leave
    // the estimate a whole segment below the volume until the charge lands, so
    // the expected growth is charged first. Segments own a prefix of their
    // range, so what they own already is all `fallocate` skips. If it fails or
    // is unsupported, the estimate stays up to one segment above the volume
    // until the next sample.
    let expected = len.unsigned_abs().saturating_sub(before.unwrap_or(0));
    let charge = usage.charge(expected);

    fallocate(file, FallocateFlags::FALLOC_FL_KEEP_SIZE, 0, len).map_err(io::Error::from)?;
    drop(charge);

    // Filesystem metadata, such as extent tree blocks, can grow it further.
    // Those blocks are allocated already, so their charge settles at once.
    let after = allocated();
    if let (Some(before), Some(after)) = (before, after) {
        drop(usage.charge(after.saturating_sub(before).saturating_sub(expected)));
    }
    Ok(reserved_bytes(len.unsigned_abs(), after))
}

/// The blocks decide, not `fallocate`: `OpenZFS` reports success without
/// allocating anything. Unknown blocks count as no reservation, so the writes
/// are charged and the estimate errs towards a fuller disk.
#[cfg(target_os = "linux")]
fn reserved_bytes(requested_bytes: u64, allocated_bytes: Option<u64>) -> u64 {
    if allocated_bytes.is_some_and(|allocated_bytes| allocated_bytes >= requested_bytes) {
        requested_bytes
    } else {
        0
    }
}

/// Reserve segment space when supported, without changing its logical length.
/// No platform but Linux supports it here, so this charges nothing and returns
/// 0, and callers charge every write.
#[cfg(not(target_os = "linux"))]
pub async fn preallocate_file(_file: &fs::File, file_path: &Path, _len: u64) -> u64 {
    PREALLOCATION_UNAVAILABLE.call_once(|| {
        warn!(
            target: "iggy.partitions.storage",
            file = %file_path.display(),
            "file preallocation is unavailable on this platform, using buffered allocation"
        );
    });
    0
}

/// Whether reserving `len` bytes with [`preallocate_file`] allocates them on
/// the volume holding `directory`.
///
/// Some filesystems refuse `fallocate`, and
/// `OpenZFS` reports success without allocating anything while still counting a
/// block per file for its dnode, so only blocks that cover `len` count. It
/// probes with a file of its own in `directory` and removes it.
///
/// Test support: tests call it to skip where reservations allocate nothing.
/// Its file calls block, so it must not run on a shard thread.
///
/// # Errors
/// Returns an error if the probe file cannot be created, inspected or removed,
/// or if `fallocate` fails for a reason other than lacking support.
#[cfg(target_os = "linux")]
pub fn supports_preallocation(directory: &Path, len: u64) -> io::Result<bool> {
    // Probes running at once in one directory each need a name of their own.
    static PROBES: AtomicU64 = AtomicU64::new(0);
    let path = directory.join(format!(
        ".preallocation-probe-{}-{}",
        std::process::id(),
        PROBES.fetch_add(1, Ordering::Relaxed)
    ));
    let probe = std::fs::File::create_new(&path)?;
    let allocates = i64::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "probe length exceeds i64"))
        .and_then(|reserved_len| {
            match fallocate(&probe, FallocateFlags::FALLOC_FL_KEEP_SIZE, 0, reserved_len) {
                Ok(()) => Ok(probe.metadata()?.blocks() * FILE_BLOCK_BYTES >= len),
                Err(Errno::EOPNOTSUPP | Errno::ENOSYS) => Ok(false),
                Err(error) => Err(io::Error::from(error)),
            }
        });
    drop(probe);
    std::fs::remove_file(&path)?;
    allocates
}

/// Off Linux [`preallocate_file`] reserves nothing, so this is always false.
///
/// # Errors
/// Never fails. It returns a `Result` to match the Linux probe.
#[cfg(not(target_os = "linux"))]
pub const fn supports_preallocation(_directory: &Path, _len: u64) -> io::Result<bool> {
    Ok(false)
}

/// Asynchronously walks a directory tree iteratively (without recursion).
///
/// Returns all entries with directories listed after their contents to enable
/// safe deletion (contents before containers).
/// Symlinks are treated as files and not followed.
///
/// # Errors
/// Returns an error if `root` is not a directory, if a directory or an entry
/// cannot be read, or if the worker thread cannot start.
pub async fn walk_dir(root: impl AsRef<Path>) -> io::Result<Vec<DirEntry>> {
    let root = root.as_ref().to_path_buf();
    run_blocking("iggy-directory-walk", move || walk_dir_blocking(&root)).await
}

fn walk_dir_blocking(root: &Path) -> io::Result<Vec<DirEntry>> {
    let metadata = std::fs::metadata(root)?;
    if !metadata.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a directory",
        ));
    }

    let mut files = Vec::new();
    let mut directories = Vec::new();
    let mut stack = vec![root.to_path_buf()];

    while let Some(current_dir) = stack.pop() {
        directories.push(DirEntry::dir(
            current_dir.clone(),
            current_dir.to_str().map(std::string::ToString::to_string),
        ));

        for entry in std::fs::read_dir(&current_dir)? {
            let entry = entry?;
            let entry_path = entry.path();
            let file_type = entry.file_type()?;

            if file_type.is_dir() {
                stack.push(entry_path);
            } else {
                files.push(DirEntry::file(
                    entry_path,
                    entry.file_name().into_string().ok(),
                ));
            }
        }
    }

    directories.reverse();
    files.extend(directories);
    Ok(files)
}

/// Removes a directory and all its contents.
/// This is the equivalent of `tokio::fs::remove_dir_all` for compio.
/// Uses `walk_dir` to traverse the directory tree without recursion.
///
/// # Errors
/// Returns the first error of [`walk_dir`] or of a removal. The entries
/// removed before it stay removed.
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    for entry in walk_dir(path).await? {
        if entry.is_dir {
            fs::remove_dir(&entry.path).await?;
        } else {
            fs::remove_file(&entry.path).await?;
        }
    }
    Ok(())
}

/// Truncate the open inode without requiring `IORING_OP_FTRUNCATE` support.
///
/// # Errors
/// Returns descriptor duplication or filesystem errors.
pub async fn truncate_file(file: &fs::File, length: u64) -> io::Result<()> {
    let descriptor = std::os::fd::AsFd::as_fd(file)
        .try_clone_to_owned()
        .note_descriptor_exhaustion(|| "duplicating a file descriptor to truncate".to_owned())?;
    run_blocking("iggy-file-truncate", move || {
        std::fs::File::from(descriptor).set_len(length)
    })
    .await
}

/// Run filesystem work unsupported by `io_uring` with one concurrent operation per shard.
/// The operation owns its state and continues to completion if the caller is dropped.
///
/// # Errors
/// Returns thread creation, operation, or interrupted-worker errors.
#[expect(
    clippy::significant_drop_tightening,
    reason = "the worker owns the permit until the filesystem operation ends, even on cancellation"
)]
pub async fn run_blocking<T: Send + 'static>(
    name: &'static str,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    type Job = Box<dyn FnOnce() + Send>;
    thread_local! {
        static WORKER: Arc<Mutex<Option<mpsc::Sender<Job>>>> = Arc::default();
    }
    let mut permit = WORKER.with(Arc::clone).lock_owned().await;
    let worker = if let Some(worker) = permit.as_ref() {
        worker.clone()
    } else {
        let (worker, jobs) = mpsc::channel::<Job>();
        drop(
            std::thread::Builder::new()
                .name("iggy-fs".into())
                .spawn(move || {
                    for job in jobs {
                        // A panicking job closes its reply channel; the worker can
                        // still service later filesystem operations.
                        drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
                    }
                })?,
        );
        *permit = Some(worker.clone());
        worker
    };
    let (sender, receiver) = oneshot::channel();
    worker
        .send(Box::new(move || {
            let result = operation();
            drop(permit);
            drop(sender.send(result));
        }))
        .map_err(|_| io::Error::other(format!("{name} stopped")))?;
    receiver
        .await
        .map_err(|_| io::Error::other(format!("{name} stopped")))?
}

#[cfg(test)]
#[cfg_attr(
    target_os = "linux",
    expect(
        unused_results,
        reason = "test code stops at the first broken assumption"
    )
)]
mod tests {
    use super::*;
    use crate::executor::create_shard_executor;
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::FileExt;

    #[compio::test]
    async fn given_repeated_blocking_calls_when_one_is_cancelled_should_reuse_the_worker_in_order()
    {
        let (started, wait_started) = oneshot::channel();
        let (release, wait_release) = mpsc::channel();
        let mut first = Box::pin(run_blocking("first", move || {
            started.send(std::thread::current().id()).unwrap();
            wait_release.recv().unwrap();
            Ok(())
        }));
        let futures::future::Either::Left((Ok(thread), _)) =
            futures::future::select(wait_started, first.as_mut()).await
        else {
            panic!("the first operation must wait for release");
        };
        drop(first);
        let mut next = Box::pin(run_blocking("next", || Ok(std::thread::current().id())));
        assert!(futures::poll!(next.as_mut()).is_pending());
        release.send(()).unwrap();
        assert_eq!(next.await.unwrap(), thread);
    }

    #[test]
    fn given_nested_directory_with_symlink_when_removing_should_preserve_external_target() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("partition");
        let child = root.join("nested");
        let target = directory.path().join("external");
        std::fs::create_dir_all(&child).unwrap();
        std::fs::write(child.join("segment.log"), b"messages").unwrap();
        std::fs::write(&target, b"keep").unwrap();
        std::os::unix::fs::symlink(&target, root.join("link")).unwrap();
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let entries = walk_dir(&root).await.unwrap();
            assert_eq!(entries.last().unwrap().path, root);
            remove_dir_all(&root).await.unwrap();
        });
        assert!(!root.exists());
        assert_eq!(std::fs::read(&target).unwrap(), b"keep");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_segment_contents_when_preallocating_without_pool_should_preserve_bytes_and_length() {
        const RESERVATION_BYTES: u64 = 1024 * 1024;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.log");
        std::fs::write(&path, b"messages").unwrap();
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .await
                .unwrap();
            preallocate_file(&file, &path, RESERVATION_BYTES).await;
            assert_eq!(
                file.metadata().await.unwrap().len(),
                b"messages".len() as u64
            );
        });
        assert_eq!(std::fs::read(&path).unwrap(), b"messages");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_fresh_file_when_preallocating_should_charge_its_new_blocks_once() {
        const RESERVATION_BYTES: u64 = 1024 * 1024;
        const BODY_BYTES: usize = 64 * 1024;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.log");
        if !supports_preallocation(directory.path(), BODY_BYTES as u64).unwrap() {
            eprintln!("skipped: fallocate allocates no blocks in the temporary directory");
            return;
        }
        let usage = DiskUsage::new();
        let allocated = || std::fs::metadata(&path).unwrap().blocks() * FILE_BLOCK_BYTES;
        let len = i64::try_from(RESERVATION_BYTES).unwrap();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .unwrap();

        let reserved = reserve(&file, len, &usage).unwrap();
        assert_eq!(reserved, RESERVATION_BYTES);
        let fresh = usage.charged_bytes();
        assert_eq!(
            fresh,
            RESERVATION_BYTES.max(allocated()),
            "a fresh reservation must be charged in full, plus any metadata blocks"
        );

        reserve(&file, len, &usage).unwrap();
        assert_eq!(
            usage.charged_bytes(),
            fresh,
            "reserving blocks the file already owns must charge nothing"
        );

        // Not `fs::write`: it truncates, and truncating frees the reservation.
        file.write_all_at(&vec![7u8; BODY_BYTES], 0).unwrap();
        assert_eq!(
            allocated(),
            fresh,
            "writing into the reservation must allocate nothing, which is why \
             the write sites charge only what lands past it"
        );
        reserve(&file, len, &usage).unwrap();
        assert_eq!(
            usage.charged_bytes(),
            fresh,
            "reserving a partly written segment again must charge nothing"
        );
        assert_eq!(
            file.metadata().unwrap().len(),
            BODY_BYTES as u64,
            "reserving must not change the length"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_blocks_short_of_the_reservation_when_reading_what_it_covers_should_report_nothing() {
        const REQUESTED_BYTES: u64 = 1024;

        assert_eq!(
            reserved_bytes(REQUESTED_BYTES, Some(REQUESTED_BYTES)),
            REQUESTED_BYTES
        );
        assert_eq!(
            reserved_bytes(REQUESTED_BYTES, Some(REQUESTED_BYTES + FILE_BLOCK_BYTES)),
            REQUESTED_BYTES
        );
        assert_eq!(
            reserved_bytes(REQUESTED_BYTES, Some(REQUESTED_BYTES - FILE_BLOCK_BYTES)),
            0
        );
        assert_eq!(reserved_bytes(REQUESTED_BYTES, Some(0)), 0);
        assert_eq!(reserved_bytes(REQUESTED_BYTES, None), 0);
    }

    /// The reservation is charged before `fallocate` runs, so the estimate
    /// never trails the volume by a segment while it lands. The cost shows
    /// when `fallocate` fails: the charge stays, and the estimate reads a whole
    /// segment above the volume until the next sample corrects it.
    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_reservation_that_fails_when_preallocating_should_stay_charged_until_the_next_sample()
    {
        const RESERVATION_BYTES: u64 = 1024 * 1024;
        let usage = DiskUsage::new();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("segment.log");
        std::fs::File::create(&path).unwrap();
        // Read-only, so `fallocate` fails with EBADF whatever the filesystem.
        let file = std::fs::File::open(&path).unwrap();

        let reservation = reserve(&file, i64::try_from(RESERVATION_BYTES).unwrap(), &usage);

        assert!(
            reservation.is_err(),
            "a failed reservation must not report covering anything"
        );
        assert_eq!(
            file.metadata().unwrap().blocks(),
            0,
            "the failed reservation must allocate nothing"
        );
        assert_eq!(
            usage.charged_bytes(),
            RESERVATION_BYTES,
            "the segment charged up front stays charged after the failure"
        );

        // The volume never held the reservation, so the next sample drops it.
        let sample = 100 * RESERVATION_BYTES;
        usage.rebase(|| Some(((), sample)));
        assert_eq!(
            usage.used_bytes(),
            Some(sample),
            "the next sample must remove the charge of a failed reservation"
        );
    }
}
