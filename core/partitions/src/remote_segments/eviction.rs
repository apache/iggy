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

use std::ops::Range;

use iggy_object_store::{
    IndexWalk, ObjectMeta, ObjectRange, ObjectStoreError, verify_indexed_ranges,
};
use server_common::disk_io::{DataFile, DiskIo};

use super::{RemoteSegments, SegmentIndexCheck, SegmentVerification};
use crate::io::ReadWindow;
use crate::segment_chain::{HASH_STEP_LEN, SegmentHasher, SegmentRecord};
use crate::state_transfer::ChunkHasher;

impl RemoteSegments {
    pub(super) async fn check_ranges(
        &self,
        verification: SegmentVerification<'_>,
        (log_key, log): (&str, &ObjectMeta),
        index: (&str, &ObjectMeta),
        record: &SegmentRecord,
        read: impl AsyncFn(&str, Range<u64>) -> Result<ObjectRange, ObjectStoreError>,
    ) -> Result<(), ObjectStoreError> {
        let check = SegmentIndexCheck::from(record);
        if let SegmentVerification::Eviction(Some((path, disk_io))) = verification
            && log.crc32c == Some(record.crc32c)
        {
            let _window = self.local_eviction_reads.acquire(HASH_STEP_LEN).await;
            if let Some(result) =
                Box::pin(check_local_log(path, disk_io, record, index, &check, &read)).await
            {
                result?;
                // An archived object can answer HEAD while its body is unreadable.
                let sample = read(log_key, 0..1).await?;
                if sample.etag != log.etag || sample.size != log.size || sample.bytes.len() != 1 {
                    return Err(ObjectStoreError::Contended {
                        key: log_key.to_owned(),
                    });
                }
                return Ok(());
            }
        }
        verify_indexed_ranges((log_key, log), index, &check, record.crc32c, read).await
    }
}

/// Check the remote index against the same local bytes we hash. A missing or
/// damaged local copy leaves the caller to verify the remote log directly.
async fn check_local_log(
    path: &str,
    disk_io: DiskIo,
    record: &SegmentRecord,
    (key, index): (&str, &ObjectMeta),
    check: &SegmentIndexCheck,
    read: impl AsyncFn(&str, Range<u64>) -> Result<ObjectRange, ObjectStoreError>,
) -> Option<Result<(), ObjectStoreError>> {
    let file = DataFile::open(path, disk_io).await.ok()?;
    let mut walk = match IndexWalk::new(key, index.size, index.crc32c, check, record.size) {
        Ok(walk) => walk,
        Err(error) => return Some(Err(error)),
    };
    let mut window = ReadWindow::default();
    let mut hasher = SegmentHasher::default();
    let mut position = 0;
    let mut verified = Ok(());
    while position < record.size {
        let len = usize::try_from(record.size - position)
            .unwrap_or(usize::MAX)
            .min(HASH_STEP_LEN);
        window.read(&file, position, len).await.ok()?;
        let bytes = window.as_slice();
        hasher.update(bytes);
        if verified.is_ok() {
            verified = walk
                .accept(position, bytes, async |range| {
                    let object = read(key, range).await?;
                    if object.etag != index.etag || object.size != index.size {
                        return Err(ObjectStoreError::Contended {
                            key: key.to_owned(),
                        });
                    }
                    Ok(object.bytes)
                })
                .await;
        }
        position += len as u64;
    }
    let computed = hasher.finalize();
    if (computed.blake3, computed.crc32c) != (record.hash, record.crc32c) {
        return None;
    }
    Some(verified.and_then(|()| walk.finish()))
}
