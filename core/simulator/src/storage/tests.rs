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
    clippy::let_underscore_untyped,
    reason = "the simulator is test code and stops at the first broken assumption"
)]

use super::{
    Crash, DurableFile, DurableStorage, FaultMode, OpenMode, SimStorage, StorageOperation,
    StoragePhase, TearUnit,
};
use crate::packet::PacketSimulatorOptions;
use consensus::MetadataHandle;
use futures::{executor::block_on, poll};
use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use iggy_binary_protocol::{Command, Operation, PrepareHeader};
use journal::partition_journal::{
    PARTITION_WAL_BLOCK_SIZE, SegmentPosition, SegmentReference, record_length,
};
use journal::{DurableAppend, PartitionPrepareJournal};
use partitions::{FileSyncBarrier, PartitionPersistence, PersistenceMetrics, install_backup};
use server_common::disk_io::DiskIo;
use server_common::send_messages::{
    BATCH_MESSAGE_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::IggyNamespace;
use server_common::{
    Message,
    iobuf::{IOV_MAX, Owned},
};
use std::cell::Cell;
use std::collections::BTreeSet;
use std::io;
use std::ops::RangeInclusive;
use std::path::Path;
use std::rc::Rc;
use twox_hash::XxHash3_64;

mod barriers;
mod checkpoints;
mod controls;
mod direct;
mod metadata_wal;
mod owned_segments;
mod recovery;
mod sealed_segments;
mod transfer;
mod wal_faults;

const DIRECTORY: &str = "/partition";
const WAL: &str = "/partition/wal";
const OWNED_BATCH_BYTES: usize = 12 * 1024;
const MATERIALIZED_FILES: &[&str] = &[
    "/partition/0.log",
    "/partition/0.index",
    "/partition/offsets/consumers/1",
    "/partition/offsets/groups/9",
    "/partition/superblock.a",
];

#[derive(Clone, Copy, Debug)]
enum Mutation {
    Append,
    CertifyView,
    Checkpoint,
    /// A checkpoint whose rewrite runs while the outgoing generation still
    /// holds a buffered record. A torn publication leaves the older slot naming
    /// that generation, so recovery walks its tail and must not read an
    /// unsynced record there as damage.
    CheckpointBufferedTail,
    Truncate,
    Reset,
}

async fn storage_for_partition() -> SimStorage {
    let storage = SimStorage::default();
    storage
        .create_directories(Path::new(DIRECTORY))
        .await
        .unwrap();
    storage.sync_directory(Path::new("/")).await.unwrap();
    storage.clear_trace();
    storage
}

async fn queued_batch(count: u64) -> (SimStorage, Rc<PartitionPersistence<SimStorage>>) {
    let storage = storage_for_partition().await;
    let (persistence, _) =
        PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    let mut parent = 0;
    for op in 1..=count {
        let prepare = prepare(op, parent);
        parent = prepare.header().checksum;
        persistence.append(prepare.into_frozen(), true).unwrap();
    }
    storage.clear_trace();
    (storage, persistence)
}

async fn baseline() -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    let mut parent = 0;
    for op in 1..=3 {
        let prepare = prepare(op, parent);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    replace(&storage, Path::new("/partition/state"), b"old")
        .await
        .unwrap();
    for path in MATERIALIZED_FILES {
        let path = Path::new(path);
        storage
            .create_directories(path.parent().unwrap())
            .await
            .unwrap();
        replace(&storage, path, b"old").await.unwrap();
    }
    storage
        .sync_directory(Path::new("/partition/offsets"))
        .await
        .unwrap();
    storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
    (storage, journal)
}

async fn owned_segment_baseline(
    buffered: bool,
) -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            (2 * OWNED_BATCH_BYTES) as u64,
            None,
        )
        .await
        .unwrap();
    let first = owned_prepare(1, 0, 0);
    let second = owned_prepare(2, first.header().checksum, 1);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.append_buffered(second.into_frozen()).await.unwrap();
    if !buffered {
        journal.sync().await.unwrap();
    }
    (storage, journal)
}

pub(super) fn owned_prepare(op: u64, parent: u128, offset: u64) -> Message<PrepareHeader> {
    stamped_owned_prepare(op, parent, offset, 0)
}

fn stamped_owned_prepare(
    op: u64,
    parent: u128,
    offset: u64,
    timestamp: u64,
) -> Message<PrepareHeader> {
    sized_owned_prepare(op, parent, offset, timestamp, OWNED_BATCH_BYTES)
}

fn sized_owned_prepare(
    op: u64,
    parent: u128,
    offset: u64,
    timestamp: u64,
    length: usize,
) -> Message<PrepareHeader> {
    let payload =
        vec![u8::try_from(op).unwrap(); length - BATCH_HEADER_SIZE - BATCH_MESSAGE_HEADER_SIZE];
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            id: u128::from(op),
            payload_length: u32::try_from(payload.len()).unwrap(),
            ..Default::default()
        },
        payload: payload.into(),
        user_headers: None,
    });
    let namespace = IggyNamespace::new(0, 0, 42);
    assert_eq!(namespace.inner(), 42);
    let mut batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
    batch.header.base_offset = offset;
    batch.header.base_timestamp = timestamp;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let mut body = vec![0; BATCH_HEADER_SIZE + batch.blob.len()];
    batch.header.encode_into(&mut body[..BATCH_HEADER_SIZE]);
    body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    assert_eq!(body.len(), length);
    prepare_with_payload(op, parent, &body).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            // As an older build sealed it, so the batch checksum alone must
            // refuse any damage.
            header.checksum_body = 0;
            header.checksum = header.identity_checksum();
        },
    )
}

async fn replace(storage: &SimStorage, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = storage.open(&temporary, OpenMode::Create).await?;
    file.write(0, bytes.to_vec()).await?;
    file.sync().await?;
    if file.read(0, bytes.len()).await? != bytes {
        return Err(io::Error::other(
            "materialized state differs from the intended checkpoint",
        ));
    }
    storage.rename(&temporary, path).await?;
    storage.sync_directory(path.parent().unwrap()).await
}

fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    prepare_with_payload(op, parent, &vec![u8::try_from(op).unwrap(); 12 * 1024])
}

fn prepare_with_payload(op: u64, parent: u128, payload: &[u8]) -> Message<PrepareHeader> {
    let mut buffer = Owned::<4096>::zeroed(size_of::<PrepareHeader>() + payload.len());
    buffer.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(payload);
    let length = buffer.as_slice().len();
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.command = Command::Prepare;
    header.operation = Operation::SendMessages;
    header.group = 42;
    header.op = op;
    header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
    header.session = 1;
    header.request = op;
    header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
    header.parent = parent;
    header.size = u32::try_from(length).unwrap();
    header.checksum_body = u128::from(XxHash3_64::oneshot(payload));
    header.checksum = header.identity_checksum();
    Message::try_from(buffer).unwrap()
}
