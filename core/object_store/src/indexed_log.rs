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

//! Check a sparse index against batch boundaries in its sealed log.

use std::ops::Range;

use bytes::Bytes;

use crate::{IndexedLogCheck, ObjectMeta, ObjectRange, ObjectStoreError};

const READ_CHUNK: usize = 1024 * 1024;

/// Walk a versioned log from byte zero until every index entry names a batch.
///
/// A provider checksum lets the walk skip large batch payloads. Without one,
/// compare the entire body's CRC32C to the sealed record.
///
/// # Errors
/// If either version changes, a read fails, or the index cannot serve the log.
pub async fn verify_indexed_ranges(
    (log_key, log): (&str, &ObjectMeta),
    (index_key, index): (&str, &ObjectMeta),
    check: &dyn IndexedLogCheck,
    recorded_crc32c: u32,
    read: impl AsyncFn(&str, Range<u64>) -> Result<ObjectRange, ObjectStoreError>,
) -> Result<(), ObjectStoreError> {
    for (key, meta) in [(log_key, log), (index_key, index)] {
        if meta.etag.is_empty() {
            return Err(ObjectStoreError::Malformed(format!(
                "{key:?}: missing object version"
            )));
        }
    }
    let mut walk = IndexWalk::new(index_key, index.size, index.crc32c, check, log.size)?;
    let checked_read = async |key: &str, meta: &ObjectMeta, range: Range<u64>| {
        let len = range.end - range.start;
        let object = read(key, range).await?;
        if object.etag != meta.etag || object.size != meta.size {
            return Err(ObjectStoreError::Contended {
                key: key.to_owned(),
            });
        }
        if object.bytes.len() as u64 != len {
            return Err(ObjectStoreError::Malformed(format!(
                "{key:?}: unexpected range length"
            )));
        }
        Ok(object.bytes)
    };
    let mut offset = 0_u64;
    let mut checksum = 0;
    while offset < log.size {
        let end = offset.saturating_add(READ_CHUNK as u64).min(log.size);
        let bytes = checked_read(log_key, log, offset..end).await?;
        walk.accept(offset, &bytes, async |range| {
            checked_read(index_key, index, range).await
        })
        .await?;
        if log.crc32c.is_some() {
            if walk.consumed_all_entries() {
                break;
            }
            offset = end.max(walk.batch_position);
        } else {
            checksum = crc32c::crc32c_append(checksum, &bytes);
            offset = end;
        }
    }
    if log.crc32c.unwrap_or(checksum) != recorded_crc32c {
        return Err(ObjectStoreError::Malformed(format!(
            "{log_key:?}: log differs from its record"
        )));
    }
    walk.finish()
}

/// Tracks the next batch boundary and index entry across read windows.
pub struct IndexWalk<'a> {
    key: &'a str,
    index_size: u64,
    index_crc32c: Option<u32>,
    check: &'a dyn IndexedLogCheck,
    log_size: u64,
    batch_position: u64,
    entries: Bytes,
    next_entry: usize,
    read_through: u64,
    checksum: u32,
    previous: Vec<u8>,
    tail: Vec<u8>,
    split_header: Vec<u8>,
}

impl<'a> IndexWalk<'a> {
    /// Start a walk over one fixed version of each object.
    ///
    /// # Errors
    /// If the index cannot consist of whole entries within the log.
    pub fn new(
        key: &'a str,
        index_size: u64,
        index_crc32c: Option<u32>,
        check: &'a dyn IndexedLogCheck,
        log_size: u64,
    ) -> Result<Self, ObjectStoreError> {
        let entry_len = check.entry_len();
        if !(1..=READ_CHUNK).contains(&entry_len)
            || !(1..=READ_CHUNK).contains(&check.header_len())
            || log_size < check.header_len() as u64
            || index_size == 0
            || !index_size.is_multiple_of(entry_len as u64)
            || index_size > check.index_read_bound(log_size)
        {
            return Err(invalid_pair(key));
        }
        Ok(Self {
            key,
            index_size,
            index_crc32c,
            check,
            log_size,
            batch_position: 0,
            entries: Bytes::new(),
            next_entry: 0,
            read_through: 0,
            checksum: 0,
            previous: Vec::new(),
            tail: Vec::new(),
            split_header: Vec::new(),
        })
    }

    const fn consumed_all_entries(&self) -> bool {
        self.read_through == self.index_size && self.next_entry == self.entries.len()
    }

    /// # Errors
    /// If the walk has not consumed every index entry.
    pub fn finish(&self) -> Result<(), ObjectStoreError> {
        if self.consumed_all_entries() {
            Ok(())
        } else {
            Err(invalid_pair(self.key))
        }
    }

    /// Check entries reachable from this log window, fetching index chunks on demand.
    ///
    /// # Errors
    /// If an index read fails or the entries do not describe the log.
    pub async fn accept(
        &mut self,
        offset: u64,
        log: &[u8],
        read_index: impl AsyncFn(Range<u64>) -> Result<Bytes, ObjectStoreError>,
    ) -> Result<(), ObjectStoreError> {
        let entry_len = self.check.entry_len();
        let header_len = self.check.header_len();
        let through = offset + log.len() as u64;
        loop {
            if self.next_entry == self.entries.len() {
                if self.read_through == self.index_size {
                    return Ok(());
                }
                let chunk = (READ_CHUNK / entry_len * entry_len) as u64;
                let end = self.read_through.saturating_add(chunk).min(self.index_size);
                self.entries = read_index(self.read_through..end).await?;
                if self.entries.len() as u64 != end - self.read_through {
                    return Err(invalid_pair(self.key));
                }
                self.checksum = crc32c::crc32c_append(self.checksum, &self.entries);
                if end == self.index_size
                    && self.index_crc32c.is_some_and(|crc| crc != self.checksum)
                {
                    return Err(invalid_pair(self.key));
                }
                self.read_through = end;
                self.next_entry = 0;
            }
            let entry = &self.entries[self.next_entry..self.next_entry + entry_len];
            let previous = (!self.previous.is_empty()).then_some(self.previous.as_slice());
            if previous == Some(entry) {
                self.next_entry += entry_len;
                continue;
            }
            let position = self
                .check
                .position(previous, entry)
                .ok_or_else(|| index_mismatch(self.key))?;
            // Walk from the preceding batch boundary. A header-sized slice
            // inside a payload cannot establish the position of a batch.
            if position < self.batch_position || position > self.log_size - header_len as u64 {
                return Err(index_mismatch(self.key));
            }
            // The pending entry is within the last possible header start,
            // and the next batch boundary is at or before that entry.
            let end = self.batch_position + header_len as u64;
            if end > through {
                break;
            }
            let header_end = end
                .checked_sub(offset)
                .and_then(|len| usize::try_from(len).ok())
                .filter(|len| *len != 0)
                .ok_or_else(|| invalid_pair(self.key))?;
            let header = if self.batch_position < offset {
                // The preceding checksum chunk ended inside this header.
                let start = usize::try_from(offset - self.batch_position)
                    .ok()
                    .and_then(|len| self.tail.len().checked_sub(len))
                    .ok_or_else(|| invalid_pair(self.key))?;
                self.split_header.clear();
                self.split_header.extend_from_slice(&self.tail[start..]);
                self.split_header.extend_from_slice(&log[..header_end]);
                &self.split_header
            } else {
                &log[header_end - header_len..header_end]
            };
            let indexed = self.batch_position == position;
            let valid_len =
                |len: &u64| (header_len as u64..=self.log_size - self.batch_position).contains(len);
            let len = self
                .check
                .batch_len(header, indexed.then_some(entry))
                .filter(valid_len)
                .ok_or_else(|| {
                    if indexed
                        && self
                            .check
                            .batch_len(header, None)
                            .is_some_and(|len| valid_len(&len))
                    {
                        index_mismatch(self.key)
                    } else {
                        invalid_pair(self.key)
                    }
                })?;
            if indexed {
                self.previous.clear();
                self.previous.extend_from_slice(entry);
                self.next_entry += entry_len;
            }
            self.batch_position += len;
        }
        self.tail.clear();
        self.tail
            .extend_from_slice(&log[log.len().saturating_sub(header_len - 1)..]);
        Ok(())
    }
}

fn invalid_pair(key: &str) -> ObjectStoreError {
    ObjectStoreError::Malformed(format!("{key:?}: index does not describe its log"))
}

fn index_mismatch(key: &str) -> ObjectStoreError {
    ObjectStoreError::IndexMismatch {
        key: key.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::shard_runtime;
    use crate::{MemoryStore, ObjectStore, PutBody, PutOptions};
    use std::cell::RefCell;

    /// A header encodes its batch length; an index entry encodes its byte position.
    struct Positions;

    impl IndexedLogCheck for Positions {
        fn entry_len(&self) -> usize {
            size_of::<u64>()
        }

        fn header_len(&self) -> usize {
            size_of::<u64>()
        }

        fn position(&self, _previous: Option<&[u8]>, entry: &[u8]) -> Option<u64> {
            Some(u64::from_le_bytes(entry.try_into().ok()?))
        }

        fn batch_len(&self, header: &[u8], _entry: Option<&[u8]>) -> Option<u64> {
            Some(u64::from_le_bytes(header.try_into().ok()?))
        }
    }

    #[test]
    fn given_a_large_batch_when_walking_ranges_should_only_skip_with_a_provider_checksum() {
        shard_runtime().block_on(async {
            let store = MemoryStore::new();
            let chunk = READ_CHUNK as u64;
            let header = size_of::<u64>();
            // One second header is split by a chunk, the other follows a skipped payload.
            for boundary in [READ_CHUNK - 3, 2 * READ_CHUNK + 11] {
                let second = boundary as u64;
                let mut body = vec![0; boundary + header];
                body[..header].copy_from_slice(&second.to_le_bytes());
                body[boundary..].copy_from_slice(&(header as u64).to_le_bytes());
                let _log_put = store
                    .put("log", PutBody::from_bytes(body), &PutOptions::default())
                    .await
                    .unwrap();
                let log = store.head("log").await.unwrap();
                let checksum = log.crc32c.unwrap();
                for pos in [second, second - 1] {
                    let index_bytes: Vec<_> =
                        [0, pos].into_iter().flat_map(u64::to_le_bytes).collect();
                    let _index_put = store
                        .put(
                            "index",
                            PutBody::from_bytes(index_bytes),
                            &PutOptions::default(),
                        )
                        .await
                        .unwrap();
                    let index = store.head("index").await.unwrap();
                    for provider_crc in [Some(checksum), None] {
                        let mut meta = log.clone();
                        meta.crc32c = provider_crc;
                        let reads = RefCell::new(Vec::new());
                        let result = verify_indexed_ranges(
                            ("log", &meta),
                            ("index", &index),
                            &Positions,
                            checksum,
                            async |key, range| {
                                reads.borrow_mut().push((key.to_owned(), range.clone()));
                                store.get_range(key, range).await
                            },
                        )
                        .await;
                        let mut expected =
                            vec![("log".to_owned(), 0..chunk), ("index".to_owned(), 0..16)];
                        if pos == second {
                            if second < chunk {
                                expected.push(("log".to_owned(), chunk..meta.size));
                            } else if provider_crc.is_some() {
                                expected.push(("log".to_owned(), second..meta.size));
                            } else {
                                expected.push(("log".to_owned(), chunk..2 * chunk));
                                expected.push(("log".to_owned(), 2 * chunk..meta.size));
                            }
                            result.unwrap();
                        } else {
                            assert!(matches!(
                                result,
                                Err(ObjectStoreError::IndexMismatch { key }) if key == "index"
                            ));
                        }
                        assert_eq!(reads.into_inner(), expected);
                    }
                }
            }
        });
    }

    #[test]
    fn given_either_object_without_a_version_should_refuse_before_the_first_read() {
        shard_runtime().block_on(async {
            let store = MemoryStore::new();
            let _put = store
                .put(
                    "object",
                    PutBody::from_bytes(vec![0; 8]),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
            let known = store.head("object").await.unwrap();
            let mut unknown = known.clone();
            unknown.etag.clear();
            for (log, index) in [(&unknown, &known), (&known, &unknown)] {
                let result = verify_indexed_ranges(
                    ("log", log),
                    ("index", index),
                    &Positions,
                    0,
                    async |_, _| panic!("unversioned pair started a GET"),
                )
                .await;
                assert!(matches!(result, Err(ObjectStoreError::Malformed(_))));
            }
        });
    }

    #[test]
    fn given_a_failed_or_short_index_read_when_verifying_should_report_the_read_error() {
        shard_runtime().block_on(async {
            let store = MemoryStore::new();
            let header = size_of::<u64>();
            let _log_put = store
                .put(
                    "log",
                    PutBody::from_bytes((header as u64).to_le_bytes().to_vec()),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
            let _index_put = store
                .put(
                    "index",
                    PutBody::from_bytes(vec![0; header]),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
            let log = store.head("log").await.unwrap();
            let index = store.head("index").await.unwrap();
            for short_read in [true, false] {
                let result = verify_indexed_ranges(
                    ("log", &log),
                    ("index", &index),
                    &Positions,
                    log.crc32c.unwrap(),
                    async |key, range| {
                        if key == "index" && !short_read {
                            return Err(ObjectStoreError::Transport("read interrupted".to_owned()));
                        }
                        let mut object = store.get_range(key, range).await?;
                        if key == "index" {
                            object.bytes.truncate(1);
                        }
                        Ok(object)
                    },
                )
                .await;
                if short_read {
                    assert!(matches!(result, Err(ObjectStoreError::Malformed(_))));
                } else {
                    assert!(matches!(result, Err(ObjectStoreError::Transport(_))));
                }
            }
        });
    }

    #[test]
    fn given_a_second_index_chunk_when_finishing_should_require_its_last_entry() {
        shard_runtime().block_on(async {
            let header = size_of::<u64>() as u64;
            let chunk = READ_CHUNK as u64;
            let size = chunk + header;
            // Repeated identical sparse entries are allowed. The last one
            // is in a second GET and needs a header outside the first window.
            let mut index = vec![0; READ_CHUNK];
            index.extend_from_slice(&chunk.to_le_bytes());
            let index = Bytes::from(index);
            let mut walk = IndexWalk::new("index", size, None, &Positions, size).unwrap();
            let reads = RefCell::new(Vec::new());
            let read = async |range: Range<u64>| {
                reads.borrow_mut().push(range.clone());
                Ok(index.slice(
                    usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap(),
                ))
            };
            walk.accept(0, &chunk.to_le_bytes(), &read).await.unwrap();
            assert_eq!(reads.into_inner(), [0..chunk, chunk..size]);
            assert!(matches!(walk.finish(), Err(ObjectStoreError::Malformed(_))));
            walk.accept(chunk, &header.to_le_bytes(), async |_| {
                panic!("index already fetched")
            })
            .await
            .unwrap();
            walk.finish().unwrap();
        });
    }
}
