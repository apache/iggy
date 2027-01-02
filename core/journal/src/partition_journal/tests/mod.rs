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
use iggy_binary_protocol::batch::{BATCH_MESSAGE_HEADER_SIZE, BatchHeader};
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, Placement};
use iggy_binary_protocol::{Operation, prepare_body_checksum};
use server_common::disk_io::DataFile;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::IggyNamespace;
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
mod direct;
mod frontier_slots;
mod linked_gaps;
mod owned_segments;
mod placed_segments;
mod references;
mod reopen;
mod roll_segment_rewinds;
mod segment_durability;

// Exercise the real-file recovery suites with the same mode as the server.
fn test_storage() -> DiskStorage {
    std::env::var("IGGY_PARTITION_DISK_IO").map_or_else(
        |_| DiskStorage::default(),
        |value| DiskStorage::new(value.parse().unwrap()),
    )
}

async fn open_test_wal(directory: &Path) -> io::Result<PartitionPrepareJournal> {
    PartitionPrepareJournal::open_with_storage(directory, 42, 7, test_storage()).await
}

async fn write_segment(
    partition: &Path,
    generation: u64,
    start_offset: u64,
    prepare: &Message<PrepareHeader>,
) -> SegmentReference {
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..];
    let path = partition.join(format!("{start_offset:020}.log"));
    let mut file = DiskStorage::default()
        .open(&path, OpenMode::Create)
        .await
        .unwrap();
    DurableFile::write(&mut file, 0, body.to_vec())
        .await
        .unwrap();
    DurableFile::sync(&file).await.unwrap();
    DiskStorage::default()
        .sync_directory(partition)
        .await
        .unwrap();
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
/// only once their directory has been synced, and it can inject
/// [`INJECTED_FAULT`] on open and unlink (`fail`), open only (`fail_open`),
/// or the next directory sync (`fail_next_directory_sync`). It records the
/// directories it syncs, and the aligned writes and the syncs of its files
/// in the order they completed.
#[derive(Clone, Default)]
struct FaultyStorage {
    volatile_unlinks: Rc<RefCell<BTreeMap<PathBuf, Vec<u8>>>>,
    failing_path: Rc<RefCell<Option<PathBuf>>>,
    failing_open_path: Rc<RefCell<Option<PathBuf>>>,
    fail_directory_sync: Rc<RefCell<Option<PathBuf>>>,
    synced_directories: Rc<RefCell<Vec<PathBuf>>>,
    file_steps: Rc<RefCell<Vec<(PathBuf, FileStep)>>>,
    body_writes: Option<Rc<RefCell<Vec<BodyWrite>>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileStep {
    Write(usize),
    AlignedWrite,
    Sync,
}

impl FaultyStorage {
    fn sampled_file(&self, path: &Path, file: DataFile) -> SampledFile {
        SampledFile {
            file,
            path: path.to_path_buf(),
            file_steps: Rc::clone(&self.file_steps),
            body_writes: self.body_writes.clone(),
        }
    }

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

    fn fail_open(&self, path: PathBuf) {
        *self.failing_open_path.borrow_mut() = Some(path);
    }

    fn fail_next_directory_sync(&self, path: &Path) {
        *self.fail_directory_sync.borrow_mut() = Some(path.to_path_buf());
    }

    fn injected_fault(&self, path: &Path) -> io::Result<()> {
        if self.failing_path.borrow().as_deref() == Some(path) {
            return Err(INJECTED_FAULT.into());
        }
        Ok(())
    }

    fn check_open(&self, path: &Path) -> io::Result<()> {
        self.injected_fault(path)?;
        if self.failing_open_path.borrow().as_deref() == Some(path) {
            return Err(INJECTED_FAULT.into());
        }
        Ok(())
    }

    fn take_directory_sync_fault(&self, path: &Path) -> bool {
        self.fail_directory_sync
            .borrow_mut()
            .take_if(|target| target.as_path() == path)
            .is_some()
    }
}

impl DurableStorage for FaultyStorage {
    type File = SampledFile;

    fn writer_identity(&self, path: &Path) -> io::Result<Option<PathBuf>> {
        DiskStorage::default().writer_identity(path)
    }

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        self.check_open(path)?;
        Ok(self.sampled_file(path, test_storage().open(path, mode).await?))
    }

    async fn open_data(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        self.check_open(path)?;
        Ok(self.sampled_file(path, test_storage().open_data(path, mode).await?))
    }

    async fn create_directories(&self, path: &Path) -> io::Result<()> {
        DiskStorage::default().create_directories(path).await
    }

    async fn sync_directory(&self, path: &Path) -> io::Result<()> {
        if self.take_directory_sync_fault(path) {
            return Err(io::Error::new(
                INJECTED_FAULT,
                "simulated crash before directory sync",
            ));
        }
        DiskStorage::default().sync_directory(path).await?;
        self.synced_directories
            .borrow_mut()
            .push(path.to_path_buf());
        self.volatile_unlinks
            .borrow_mut()
            .retain(|unlinked, _| unlinked.parent() != Some(path));
        Ok(())
    }

    async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage::default().rename(source, target).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.injected_fault(path)?;
        let bytes = std::fs::read(path);
        DiskStorage::default().remove_file(path).await?;
        if let Ok(bytes) = bytes {
            self.volatile_unlinks
                .borrow_mut()
                .insert(path.to_path_buf(), bytes);
        }
        Ok(())
    }

    async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
        DiskStorage::default().hard_link(source, target).await
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        DiskStorage::default().exists(path).await
    }

    async fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        DiskStorage::default().same_file(left, right).await
    }

    async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
        DiskStorage::default().entries(path).await
    }

    async fn remove_tree(&self, path: &Path) -> io::Result<()> {
        DiskStorage::default().remove_tree(path).await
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
    file: DataFile,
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
    fn is_direct(&self) -> bool {
        self.file.is_direct()
    }

    fn cached_pages(&self) -> io::Result<u64> {
        self.file.cached_pages()
    }

    async fn preallocate(&self, path: &Path, length: u64) -> u64 {
        self.file.preallocate(path, length).await
    }

    async fn read(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.file.read(offset, length).await
    }

    async fn write(&mut self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        let length = bytes.len();
        self.file.write(offset, bytes).await?;
        self.record_step(FileStep::Write(length));
        Ok(())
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
        assert!(
            bytes.backing_capacity() <= bytes.as_slice().len().max(REWRITE_EXTENT_BYTES),
            "retained {} bytes for a {} byte write to {}",
            bytes.backing_capacity(),
            bytes.as_slice().len(),
            self.path.display()
        );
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
        self.file.truncate(length).await?;
        if self.is_direct() {
            self.record_step(FileStep::Sync);
        }
        Ok(())
    }

    async fn truncate_sealed(&self, length: u64) -> io::Result<()> {
        self.file.truncate_sealed(length).await?;
        self.record_step(FileStep::Sync);
        Ok(())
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
    const BODY_BYTES: usize = REWRITE_EXTENT_BYTES;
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

fn roll_segment_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.group = 42;
        header.op = op;
        header.parent = parent;
        header.client = 0;
        header.request = op;
        header.session = 1;
        header.retry_capacity = 0;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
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
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            id: u128::from(op),
            ..IggyMessageHeader::default()
        },
        payload: vec![
            u8::try_from(op).unwrap();
            body_length
                .checked_sub(ONE_MESSAGE_OVERHEAD)
                .expect("the body holds a batch of one message")
        ]
        .into(),
        user_headers: None,
    });
    let mut batch = SendMessagesOwned::from_messages(IggyNamespace::new(0, 0, 42), &messages)
        .expect("a batch of one message");
    batch.header.base_offset = offset;
    batch.header.base_timestamp = base_timestamp;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    batch.header.encode_into(body);
    body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    seal_prepare(bytes.as_mut_slice());
    Message::try_from(bytes).unwrap()
}

/// The body bytes of a batch of one message, besides its payload.
const ONE_MESSAGE_OVERHEAD: usize = BATCH_HEADER_SIZE + BATCH_MESSAGE_HEADER_SIZE;

fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    sized_prepare(op, parent, size_of::<PrepareHeader>() + 16)
}

fn sized_prepare(op: u64, parent: u128, length: usize) -> Message<PrepareHeader> {
    let mut buffer = Owned::<4096>::zeroed(length);
    buffer.as_mut_slice()[size_of::<PrepareHeader>()..].fill(u8::try_from(op).unwrap());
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
    seal_prepare(buffer.as_mut_slice());
    Message::try_from(buffer).unwrap()
}

/// Seal the prepare `frame` as its primary does: the body checksum, then the
/// identity that covers it.
fn seal_prepare(frame: &mut [u8]) {
    let header_bytes = ..size_of::<PrepareHeader>();
    let header = *bytemuck::checked::from_bytes::<PrepareHeader>(&frame[header_bytes]);
    let checksum_body = prepare_body_checksum(header.operation, header.client, frame, header.size);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut frame[header_bytes]);
    header.checksum_body = checksum_body;
    header.checksum = header.identity_checksum();
}
