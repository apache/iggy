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

/// Bytes of a WAL kept cached behind its started write-back. Only a checkpoint
/// reads the file again, and only its newest records.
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
    /// [`WRITE_BACK_BYTES_MAX`] bytes of them. The step that still grows stays
    /// out, or its last page would be written twice. When `file` declines, the
    /// next append tries again.
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) {
        // A truncated file ends below the cursor.
        self.0 = self.0.min(length);
        let end = length / WRITE_BACK_STEP * WRITE_BACK_STEP;
        let start = self.0.max(end.saturating_sub(WRITE_BACK_BYTES_MAX));
        if start < end && file.start_write_back(start..end) {
            self.0 = end;
        }
    }

    #[cfg(test)]
    pub const fn started_through(&self) -> u64 {
        self.0
    }
}

/// [`WriteBackCursor`] of a WAL, whose pages also leave the page cache a step
/// at a time once written back. Removing the file after a checkpoint then has
/// few pages left to free.
#[derive(Default)]
pub struct WalWriteBack {
    cursor: WriteBackCursor,
    dropped_through: u64,
}

impl WalWriteBack {
    pub fn advance(&mut self, file: &impl DurableFile, length: u64) {
        self.cursor.advance(file, length);
        let written_back = self.cursor.0.saturating_sub(CACHED_WAL_BYTES);
        // A truncated file ends below it.
        self.dropped_through = self.dropped_through.min(written_back);
        if self.dropped_through < written_back {
            let end = written_back.min(self.dropped_through + WRITE_BACK_BYTES_MAX);
            file.drop_cached(self.dropped_through..end);
            self.dropped_through = end;
        }
    }

    #[cfg(test)]
    pub const fn started_through(&self) -> u64 {
        self.cursor.started_through()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::future::pending;
    use std::io;
    use std::ops::Range;

    #[derive(Default)]
    struct HintedFile {
        busy: Cell<bool>,
        started: RefCell<Option<Range<u64>>>,
        dropped: RefCell<Vec<Range<u64>>>,
    }

    impl HintedFile {
        fn advance(&self, cursor: &mut WriteBackCursor, length: u64) -> Option<Range<u64>> {
            cursor.advance(self, length);
            self.started.take()
        }
    }

    impl DurableFile for HintedFile {
        fn start_write_back(&self, range: Range<u64>) -> bool {
            let free = !self.busy.get();
            if free {
                *self.started.borrow_mut() = Some(range);
            }
            free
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
            assert_eq!(file.advance(&mut cursor, length), expected, "{length}");
        }
    }

    #[test]
    fn given_a_busy_shard_when_advancing_later_should_start_only_the_newest_bytes() {
        let (file, mut cursor) = (HintedFile::default(), WriteBackCursor::default());
        file.busy.set(true);
        assert_eq!(file.advance(&mut cursor, WRITE_BACK_STEP), None);

        file.busy.set(false);
        let length = 10 * WRITE_BACK_BYTES_MAX;
        assert_eq!(
            file.advance(&mut cursor, length),
            Some(length - WRITE_BACK_BYTES_MAX..length)
        );
    }

    #[test]
    fn given_a_truncated_file_when_it_grows_again_should_start_the_rewritten_steps() {
        let (file, mut cursor) = (HintedFile::default(), WriteBackCursor::default());
        assert_eq!(
            file.advance(&mut cursor, 3 * WRITE_BACK_STEP),
            Some(0..3 * WRITE_BACK_STEP)
        );

        let truncated = WRITE_BACK_STEP + 1;
        assert_eq!(file.advance(&mut cursor, truncated), None);
        assert_eq!(
            file.advance(&mut cursor, 2 * WRITE_BACK_STEP),
            Some(truncated..2 * WRITE_BACK_STEP)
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
}
