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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards results it does not check and reuses names for each step"
)]

use super::*;
use compio::fs::File;
use compio::io::AsyncWriteAtExt;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, Placement};
use std::cell::RefCell;
use std::rc::Rc;
use tempfile::tempdir;

use crate::durable_storage::StorageEntry;
use crate::partition_journal::segments::SegmentCursor;
use crate::test_process::in_own_process;

#[cfg(target_os = "linux")]
use server_common::fs_utils::supports_preallocation;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;

mod aged_segments;
mod frontier_slots;
mod linked_gaps;
mod owned_segments;
mod placed_segments;
mod references;
mod reopen;
mod roll_segment_rewinds;
mod segment_durability;

async fn write_segment(
    partition: &Path,
    generation: u64,
    start_offset: u64,
    prepare: &Message<PrepareHeader>,
) -> SegmentReference {
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..];
    let path = partition.join(format!("{start_offset:020}.log"));
    let mut file = DiskStorage.open(&path, OpenMode::Create).await.unwrap();
    DurableFile::write(&mut file, 0, body.to_vec())
        .await
        .unwrap();
    DurableFile::sync(&file).await.unwrap();
    DiskStorage.sync_directory(partition).await.unwrap();
    SegmentReference {
        generation,
        start_offset,
        position: 0,
        length: body.len() as u64,
    }
}

fn segment_starts(journal: &PartitionPrepareJournal) -> Vec<u64> {
    let mut starts: Vec<_> = journal
        .written_segment_references(0)
        .map(|(_, reference)| reference.start_offset)
        .collect();
    starts.dedup();
    starts
}

fn published_frontier(directory: &Path) -> Vec<u8> {
    let bytes = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
    bytes
        .chunks(PARTITION_WAL_BLOCK_SIZE)
        .filter_map(|slot| {
            JournalState::decode(slot)
                .ok()
                .map(|(_, sequence)| (sequence, slot))
        })
        .max_by_key(|(sequence, _)| *sequence)
        .map(|(_, slot)| slot.to_vec())
        .unwrap()
}

/// A failure that is not `NotFound`, so no caller may read it as a
/// missing file.
const INJECTED_FAULT: io::ErrorKind = io::ErrorKind::PermissionDenied;

/// Disk storage with injected faults. Its unlinks survive a power loss
/// only once their directory has been synced, and every open or unlink of
/// the path it was told to fail returns [`INJECTED_FAULT`]. It records the
/// directories it syncs, and the aligned writes and the syncs of its files
/// in the order they completed.
#[derive(Clone, Default)]
struct FaultyStorage {
    volatile_unlinks: Rc<RefCell<BTreeMap<PathBuf, Vec<u8>>>>,
    failing_path: Rc<RefCell<Option<PathBuf>>>,
    synced_directories: Rc<RefCell<Vec<PathBuf>>>,
    file_steps: Rc<RefCell<Vec<(PathBuf, FileStep)>>>,
    body_writes: Option<Rc<RefCell<Vec<BodyWrite>>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileStep {
    AlignedWrite,
    Sync,
}

impl FaultyStorage {
    /// Also records the charge held during each body write. Sampling
    /// re-bases the process-wide [`DISK_USAGE`], which every other test
    /// thread charges, so only a test alone in its process may use it.
    fn sampling_body_writes() -> Self {
        Self {
            body_writes: Some(Rc::default()),
            ..Self::default()
        }
    }

    fn lose_power(&self) {
        for (path, bytes) in std::mem::take(&mut *self.volatile_unlinks.borrow_mut()) {
            std::fs::write(path, bytes).unwrap();
        }
    }

    fn fail(&self, path: PathBuf) {
        *self.failing_path.borrow_mut() = Some(path);
    }

    fn injected_fault(&self, path: &Path) -> io::Result<()> {
        if self.failing_path.borrow().as_deref() == Some(path) {
            return Err(INJECTED_FAULT.into());
        }
        Ok(())
    }
}

impl DurableStorage for FaultyStorage {
    type File = SampledFile;

    fn writer_identity(&self, path: &Path) -> io::Result<Option<PathBuf>> {
        DiskStorage.writer_identity(path)
    }

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        self.injected_fault(path)?;
        Ok(SampledFile {
            file: DiskStorage.open(path, mode).await?,
            path: path.to_path_buf(),
            file_steps: Rc::clone(&self.file_steps),
            body_writes: self.body_writes.clone(),
        })
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        DiskStorage.create_directories(path).await
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        DiskStorage.sync_directory(path).await?;
        self.synced_directories
            .borrow_mut()
            .push(path.to_path_buf());
        self.volatile_unlinks
            .borrow_mut()
            .retain(|unlinked, _| unlinked.parent() != Some(path));
        Ok(())
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage.rename(source, target).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.injected_fault(path)?;
        let bytes = std::fs::read(path);
        DiskStorage.remove_file(path).await?;
        if let Ok(bytes) = bytes {
            self.volatile_unlinks
                .borrow_mut()
                .insert(path.to_path_buf(), bytes);
        }
        Ok(())
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage.hard_link(source, target).await
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        DiskStorage.exists(path).await
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        DiskStorage.entries(path).await
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        DiskStorage.remove_tree(path).await
    }
}

/// A body write and the bytes [`DISK_USAGE`] held charged while it ran.
#[derive(Debug, PartialEq, Eq)]
struct BodyWrite {
    path: PathBuf,
    offset: u64,
    charged: u64,
}

/// A disk file of [`FaultyStorage`]. When a body write starts it samples
/// the volume as empty, so the estimate then holds exactly the bytes that
/// are charged and not yet settled. A write charged too little lets the
/// volume fill past its limit, and one charged too much refuses appends
/// early.
struct SampledFile {
    file: File,
    path: PathBuf,
    file_steps: Rc<RefCell<Vec<(PathBuf, FileStep)>>>,
    body_writes: Option<Rc<RefCell<Vec<BodyWrite>>>>,
}

impl SampledFile {
    fn record_step(&self, step: FileStep) {
        self.file_steps.borrow_mut().push((self.path.clone(), step));
    }

    fn record_body_write(&self, offset: u64) {
        let Some(body_writes) = &self.body_writes else {
            return;
        };
        DISK_USAGE.rebase(|| Some(((), 0)));
        body_writes.borrow_mut().push(BodyWrite {
            path: self.path.clone(),
            offset,
            charged: DISK_USAGE.used_bytes().unwrap(),
        });
    }
}

impl DurableFile for SampledFile {
    async fn preallocate(&self, path: &Path, length: u64) -> u64 {
        self.file.preallocate(path, length).await
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.file.read(offset, length).await
    }

    async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        self.file.write(offset, bytes).await
    }

    async fn write_frozen(&mut self, offset: u64, bytes: Frozen<4096>) -> io::Result<()> {
        self.record_body_write(offset);
        self.file.write_frozen(offset, bytes).await
    }

    async fn write_frozen_vectored(
        &mut self,
        offset: u64,
        buffers: Vec<Frozen<4096>>,
    ) -> io::Result<()> {
        self.record_body_write(offset);
        self.file.write_frozen_vectored(offset, buffers).await
    }

    async fn write_aligned(&mut self, offset: u64, bytes: Owned<4096>) -> io::Result<()> {
        self.file.write_aligned(offset, bytes).await?;
        self.record_step(FileStep::AlignedWrite);
        Ok(())
    }

    async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<4096>> {
        self.file.read_aligned(offset, length).await
    }

    async fn read_aligned_tail(
        &self,
        offset: u64,
        bytes: Owned<4096>,
        start: usize,
    ) -> io::Result<Owned<4096>> {
        self.file.read_aligned_tail(offset, bytes, start).await
    }

    async fn length(&self) -> io::Result<u64> {
        self.file.length().await
    }

    async fn truncate(&self, length: u64) -> io::Result<()> {
        self.file.truncate(length).await
    }

    async fn sync(&self) -> io::Result<()> {
        self.file.sync().await?;
        self.record_step(FileStep::Sync);
        Ok(())
    }
}

#[compio::test]
async fn given_an_installed_checkpoint_body_outside_its_segment_when_writing_it_should_hold_its_bytes_charged()
 {
    const BODY_BYTES: usize = 4096;
    if !in_own_process(
        "partition_journal::tests::given_an_installed_checkpoint_body_outside_its_segment_when_writing_it_should_hold_its_bytes_charged",
    ) {
        return;
    }
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = FaultyStorage::sampling_body_writes();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let checkpoint = segment_prepare(7, 0, 5, BODY_BYTES);

    journal
        .reset_with_segment_checkpoint(
            7,
            Some(checkpoint.header().checksum),
            Some(checkpoint.clone().into_frozen()),
            SegmentPosition {
                start_offset: 6,
                length: 0,
                next_offset: 6,
                first_timestamp: 0,
            },
            (4 * BODY_BYTES) as u64,
            None,
            SegmentBodies::Whole,
        )
        .await
        .unwrap();

    assert_eq!(
        *storage.body_writes.as_deref().unwrap().borrow(),
        [BodyWrite {
            path: directory.join("segment-1-5.log"),
            offset: 0,
            charged: BODY_BYTES as u64,
        }]
    );
}

#[compio::test]
async fn given_inline_bodies_when_enabling_segment_storage_should_hold_each_moved_body_charged() {
    const BODY_BYTES: usize = 4096;
    if !in_own_process(
        "partition_journal::tests::given_inline_bodies_when_enabling_segment_storage_should_hold_each_moved_body_charged",
    ) {
        return;
    }
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let storage = FaultyStorage::sampling_body_writes();
    let mut journal =
        PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
            .await
            .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();

    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();

    let segment = partition.path().join("00000000000000000000.log");
    assert_eq!(
        *storage.body_writes.as_deref().unwrap().borrow(),
        [
            BodyWrite {
                path: segment.clone(),
                offset: 0,
                charged: BODY_BYTES as u64,
            },
            BodyWrite {
                path: segment,
                offset: BODY_BYTES as u64,
                charged: BODY_BYTES as u64,
            },
        ]
    );
}

fn segment_names(partition: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(partition)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "log" || extension == "index")
        })
        .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
        .collect();
    names.sort();
    names
}

fn segment_prepare(
    op: u64,
    parent: u128,
    offset: u64,
    body_length: usize,
) -> Message<PrepareHeader> {
    timed_segment_prepare(op, parent, offset, body_length, 0)
}

fn timed_segment_prepare(
    op: u64,
    parent: u128,
    offset: u64,
    body_length: usize,
    base_timestamp: u64,
) -> Message<PrepareHeader> {
    let template = sized_prepare(op, parent, size_of::<PrepareHeader>() + body_length);
    let mut bytes = Owned::copy_from_slice(template.as_slice());
    let body = &mut bytes.as_mut_slice()[size_of::<PrepareHeader>()..];
    let mut batch = BatchHeader::new(42, 0, body_length as u64, 1);
    batch.base_offset = offset;
    batch.base_timestamp = base_timestamp;
    batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    batch.encode_into(body);
    let checksum = XxHash3_64::oneshot(body);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.checksum_body = u128::from(checksum);
    header.checksum = header.identity_checksum();
    Message::try_from(bytes).unwrap()
}

fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    sized_prepare(op, parent, size_of::<PrepareHeader>() + 16)
}

fn sized_prepare(op: u64, parent: u128, length: usize) -> Message<PrepareHeader> {
    let mut buffer = Owned::<4096>::zeroed(length);
    buffer.as_mut_slice()[size_of::<PrepareHeader>()..].fill(u8::try_from(op).unwrap());
    let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
    let length = buffer.as_slice().len();
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.command = Command::Prepare;
    header.operation = Operation::SendMessages;
    header.group = 42;
    header.op = op;
    header.parent = parent;
    header.size = u32::try_from(length).unwrap();
    header.checksum_body = u128::from(checksum_body);
    header.checksum = header.identity_checksum();
    Message::try_from(buffer).unwrap()
}

/// Disk storage whose unlinks survive a power loss only once their
/// directory has been synced.
#[derive(Clone, Default)]
struct UnlinkLosingStorage {
    volatile_unlinks: Rc<RefCell<BTreeMap<PathBuf, Vec<u8>>>>,
    fail_directory_sync: Rc<RefCell<Option<PathBuf>>>,
}

impl UnlinkLosingStorage {
    fn lose_power(&self) {
        for (path, bytes) in std::mem::take(&mut *self.volatile_unlinks.borrow_mut()) {
            std::fs::write(path, bytes).unwrap();
        }
    }

    fn fail_next_directory_sync(&self, path: &Path) {
        *self.fail_directory_sync.borrow_mut() = Some(path.to_path_buf());
    }
}

impl DurableStorage for UnlinkLosingStorage {
    type File = <DiskStorage as DurableStorage>::File;

    fn writer_identity(&self, path: &Path) -> io::Result<Option<PathBuf>> {
        DiskStorage.writer_identity(path)
    }

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        DiskStorage.open(path, mode).await
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        DiskStorage.create_directories(path).await
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        let fail = {
            let mut target = self.fail_directory_sync.borrow_mut();
            if target.as_deref() == Some(path) {
                target.take();
                true
            } else {
                false
            }
        };
        if fail {
            return Err(io::Error::other("simulated crash before directory sync"));
        }
        DiskStorage.sync_directory(path).await?;
        self.volatile_unlinks
            .borrow_mut()
            .retain(|unlinked, _| unlinked.parent() != Some(path));
        Ok(())
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage.rename(source, target).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        let bytes = std::fs::read(path);
        DiskStorage.remove_file(path).await?;
        if let Ok(bytes) = bytes {
            self.volatile_unlinks
                .borrow_mut()
                .insert(path.to_path_buf(), bytes);
        }
        Ok(())
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage.hard_link(source, target).await
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        DiskStorage.exists(path).await
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        DiskStorage.entries(path).await
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        DiskStorage.remove_tree(path).await
    }
}
