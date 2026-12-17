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

use crate::durable_storage::DurableFile;
use server_common::WRITE_BACK_BYTES_MAX;
use std::collections::VecDeque;
use std::ops::Range;

/// Bytes of a WAL kept cached behind its started write-back. A checkpoint
/// copies only the records past the commit, which a pipeline of 32 prepares
/// keeps far below this. A view change copies all records from the checkpoint,
/// so it reads them ahead first, and an open reads the whole file in order.
const CACHED_WAL_BYTES: u64 = 4 * 1024 * 1024;

/// Growth of a file that starts its next write-back. Small enough to hold a
/// core for a fraction of a millisecond, and one I/O on the common cloud disks.
const WRITE_BACK_STEP: u64 = 256 * 1024;

/// How far the write-back of an append-only file was started.
///
/// Without it the kernel writes the dirty pages by itself, for several
/// milliseconds at a time and on any core. A shard pinned to that core waits
/// until it ends.
#[derive(Default)]
pub struct WriteBackCursor(u64);

impl WriteBackCursor {
    /// Start the write-back of the whole steps below `length`, the newest
    /// [`WRITE_BACK_BYTES_MAX`] bytes of them, and return the range started.
    /// The step that still grows stays out, or its last page would be written
    /// twice. When `file` declines, the next append tries again.
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) -> Option<Range<u64>> {
        let end = length / WRITE_BACK_STEP * WRITE_BACK_STEP;
        let start = self.0.max(end.saturating_sub(WRITE_BACK_BYTES_MAX));
        if start < end && file.start_write_back(start..end) {
            self.0 = end;
            Some(start..end)
        } else {
            None
        }
    }

    /// The file was cut to `length`. Call it before the next append, which
    /// can grow the file past the cursor again.
    pub fn truncate(&mut self, length: u64) {
        self.0 = self.0.min(length);
    }

    #[cfg(test)]
    pub const fn started_through(&self) -> u64 {
        self.0
    }
}

/// [`WriteBackCursor`] of a WAL, whose pages also leave the page cache once
/// written back. Removing the file after a checkpoint then has few pages left
/// to free.
///
/// A failed write-back leaves its pages clean, and once dropped they read as
/// what the device holds. The next sync of the file fails, and a publication
/// follows only a sync that succeeded, so such a record is never published. An
/// open reads it as damage past the frontier and drops it and what follows,
/// like a write a crash cut short.
#[derive(Default)]
pub struct WalWriteBack {
    cursor: WriteBackCursor,
    /// Ranges whose write-back started, oldest first, until their pages leave
    /// the cache. Only these leave: dropping a dirty page writes it first,
    /// outside the one write-back at a time.
    written_back: VecDeque<Range<u64>>,
}

impl WalWriteBack {
    /// Returns whether a write-back started.
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) -> bool {
        let started = self.cursor.advance(file, length);
        if let Some(range) = &started {
            self.written_back.push_back(range.clone());
        }
        let cached_from = self.cursor.0.saturating_sub(CACHED_WAL_BYTES);
        if let Some(range) = self
            .written_back
            .pop_front_if(|range| range.end <= cached_from)
        {
            file.drop_cached(range);
        }
        started.is_some()
    }

    #[cfg(test)]
    pub const fn started_through(&self) -> u64 {
        self.cursor.started_through()
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards results it does not check"
)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::future::pending;
    use std::io;

    #[derive(Default)]
    struct HintedFile {
        busy: Cell<bool>,
        dropped: RefCell<Vec<Range<u64>>>,
    }

    impl DurableFile for HintedFile {
        fn start_write_back(&self, _range: Range<u64>) -> bool {
            !self.busy.get()
        }

        fn drop_cached(&self, range: Range<u64>) {
            self.dropped.borrow_mut().push(range);
        }

        fn read(&self, _offset: u64, _length: usize) -> impl Future<Output = io::Result<Vec<u8>>> {
            pending()
        }

        fn write(&mut self, _offset: u64, _bytes: Vec<u8>) -> impl Future<Output = io::Result<()>> {
            pending()
        }

        fn length(&self) -> impl Future<Output = io::Result<u64>> {
            pending()
        }

        fn truncate(&self, _length: u64) -> impl Future<Output = io::Result<()>> {
            pending()
        }

        fn sync(&self) -> impl Future<Output = io::Result<()>> {
            pending()
        }
    }

    #[test]
    fn given_a_growing_file_when_advancing_should_start_each_whole_step_once() {
        let (file, mut cursor) = (HintedFile::default(), WriteBackCursor::default());
        for (length, expected) in [
            (WRITE_BACK_STEP - 1, None),
            (WRITE_BACK_STEP + 1, Some(0..WRITE_BACK_STEP)),
            (2 * WRITE_BACK_STEP - 1, None),
            (
                4 * WRITE_BACK_STEP,
                Some(WRITE_BACK_STEP..4 * WRITE_BACK_STEP),
            ),
        ] {
            assert_eq!(cursor.advance(&file, length), expected, "{length}");
        }
    }

    #[test]
    fn given_a_busy_shard_when_advancing_later_should_start_only_the_newest_bytes() {
        let (file, mut cursor) = (HintedFile::default(), WriteBackCursor::default());
        file.busy.set(true);
        assert_eq!(cursor.advance(&file, WRITE_BACK_STEP), None);

        file.busy.set(false);
        let length = 10 * WRITE_BACK_BYTES_MAX;
        assert_eq!(
            cursor.advance(&file, length),
            Some(length - WRITE_BACK_BYTES_MAX..length)
        );
    }

    #[test]
    fn given_a_truncated_file_that_grew_past_the_cursor_when_advancing_should_start_the_rewritten_bytes()
     {
        let (file, mut cursor) = (HintedFile::default(), WriteBackCursor::default());
        assert_eq!(
            cursor.advance(&file, 3 * WRITE_BACK_STEP),
            Some(0..3 * WRITE_BACK_STEP)
        );

        let truncated = WRITE_BACK_STEP + 1;
        cursor.truncate(truncated);
        assert_eq!(
            cursor.advance(&file, 4 * WRITE_BACK_STEP),
            Some(truncated..4 * WRITE_BACK_STEP)
        );
    }

    #[test]
    fn given_a_growing_wal_when_advancing_should_drop_what_is_written_back_except_the_newest_bytes()
    {
        let (file, mut wal) = (HintedFile::default(), WalWriteBack::default());
        let mut length = 0;
        while length < CACHED_WAL_BYTES + 3 * WRITE_BACK_BYTES_MAX {
            length += WRITE_BACK_STEP;
            wal.advance(&file, length);
        }

        let dropped = file.dropped.take();
        assert_eq!(dropped.first().map(|range| range.start), Some(0));
        assert!(dropped.windows(2).all(|pair| pair[0].end == pair[1].start));
        assert!(
            dropped
                .iter()
                .all(|range| range.end - range.start <= WRITE_BACK_BYTES_MAX)
        );
        assert_eq!(
            dropped.last().map(|range| range.end),
            Some(wal.started_through() - CACHED_WAL_BYTES)
        );
    }

    #[test]
    fn given_bytes_skipped_by_the_write_back_when_the_wal_grows_past_them_should_keep_them_cached()
    {
        let (file, mut wal) = (HintedFile::default(), WalWriteBack::default());
        let skipped = 3 * WRITE_BACK_BYTES_MAX;
        file.busy.set(true);
        assert!(!wal.advance(&file, skipped));

        file.busy.set(false);
        let mut length = skipped + WRITE_BACK_BYTES_MAX;
        assert!(wal.advance(&file, length));
        while length < skipped + CACHED_WAL_BYTES + 3 * WRITE_BACK_BYTES_MAX {
            length += WRITE_BACK_STEP;
            wal.advance(&file, length);
        }

        let dropped = file.dropped.take();
        assert_eq!(dropped.first().map(|range| range.start), Some(skipped));
        assert!(dropped.windows(2).all(|pair| pair[0].end == pair[1].start));
    }
}
