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

#[cfg(target_os = "linux")]
use server_common::fs_utils::supports_preallocation;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;

mod aged_segments;
mod frontier_slots;
mod owned_segments;
mod placed_segments;
mod references;
mod reopen;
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
