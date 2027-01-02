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

//! Direct requests use one aligned extent. Retrying a short operation could
//! start the next request at an unaligned file or buffer offset.

use std::io;
use std::path::Path;

use compio::buf::{IntoInner, IoBuf, IoBufMut};
use compio::fs::{File, OpenOptions};
use compio::io::{AsyncReadAt, AsyncReadAtExt, AsyncWriteAt};
use derive_more::{Display, FromStr};
use serde::{Deserialize, Serialize};

use crate::fs_utils::{preallocate_file, truncate_file};
use crate::iobuf::{Frozen, Owned};

mod budget;
pub use budget::{ByteBudget, BytePermit};

#[cfg(target_os = "linux")]
mod linux;

/// Alignment of data-file offsets, lengths and buffers.
pub const BLOCK_SIZE: usize = 4096;

/// Test the actual temporary filesystem used by a direct I/O test.
///
/// # Panics
/// A required direct test must fail if the worker has no suitable filesystem.
#[cfg(any(test, feature = "direct-io-tests"))]
pub async fn direct_test_supported(directory: &Path) -> bool {
    if let Err(error) = DiskIo::Direct.probe(directory).await {
        assert!(
            std::env::var("IGGY_REQUIRE_DIRECT_IO").as_deref() != Ok("1"),
            "direct I/O required: {error}"
        );
        eprintln!("skipped direct I/O test: {error}");
        return false;
    }
    true
}

/// Node-wide I/O mode for segment bodies and partition WAL data. Indexes,
/// frontiers and metadata always use buffered files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize, Display, FromStr)]
#[serde(rename_all = "lowercase")]
pub enum DiskIo {
    /// Use the kernel page cache.
    #[default]
    #[display("buffered")]
    Buffered,
    /// Require direct I/O on every data file.
    #[display("direct")]
    Direct,
}

impl DiskIo {
    /// Evict a synchronized staging file or a file left by buffered recovery.
    ///
    /// # Errors
    /// Direct mode refuses to proceed if the file still has cached pages.
    #[cfg(target_os = "linux")]
    pub async fn drop_cached(self, file: &File) -> io::Result<()> {
        if self == Self::Direct {
            crate::write_back::evict_all(file).await?;
            let remaining = linux::cached_pages(file)?;
            if remaining != 0 {
                return Err(io::Error::other(format!(
                    "{remaining} pages remained cached after eviction"
                )));
            }
        }
        Ok(())
    }

    /// # Errors
    /// Direct mode is unavailable outside Linux.
    #[cfg(not(target_os = "linux"))]
    pub fn drop_cached(self, _file: &File) -> std::future::Ready<io::Result<()>> {
        std::future::ready(match self {
            Self::Direct => Err(io::ErrorKind::Unsupported.into()),
            Self::Buffered => Ok(()),
        })
    }

    /// Test the filesystem of the streams directory on the boot runtime.
    ///
    /// # Errors
    /// Direct mode refuses an unsupported filesystem or a buffered result.
    pub async fn probe(self, streams: &Path) -> io::Result<()> {
        if self == Self::Buffered {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        return linux::probe(streams).await;
        #[cfg(not(target_os = "linux"))]
        unsupported(streams).await
    }
}

/// A data file keeps its I/O mode for the lifetime of the open descriptor.
#[derive(Debug, Clone)]
pub enum DataFile {
    /// Byte-addressed file using the page cache.
    Buffered(File),
    /// Only aligned requests reach this descriptor.
    Direct(DirectFile),
}

impl DataFile {
    /// Count pages cached under any hard link of this inode.
    ///
    /// # Errors
    /// Returns an error if the filesystem cannot report residency.
    pub fn cached_pages(&self) -> io::Result<u64> {
        #[cfg(target_os = "linux")]
        return linux::cached_pages(self.file());
        #[cfg(not(target_os = "linux"))]
        Err(io::ErrorKind::Unsupported.into())
    }

    /// # Errors
    /// Returns an error if the requested read-only handle cannot be opened.
    pub async fn open(path: impl AsRef<Path>, mode: DiskIo) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        let _: &mut OpenOptions = options.read(true);
        Self::open_with(path, options, mode).await
    }

    /// # Errors
    /// Returns the open error without retrying in a different mode.
    pub async fn open_with(
        path: impl AsRef<Path>,
        options: OpenOptions,
        mode: DiskIo,
    ) -> io::Result<Self> {
        match mode {
            DiskIo::Buffered => options.open(path).await.map(Self::Buffered),
            DiskIo::Direct => DirectFile::open(path.as_ref(), options)
                .await
                .map(Self::Direct),
        }
    }

    /// Read exactly the requested bytes without copying out of the aligned extent.
    ///
    /// # Errors
    /// A short final block is allowed only if the logical range is complete.
    pub async fn read_range(&self, offset: u64, length: usize) -> io::Result<Frozen<BLOCK_SIZE>> {
        if length == 0 {
            return Ok(Owned::with_capacity(0).into());
        }
        let (start, skip, extent) = match self {
            Self::Buffered(_) => (offset, 0, length),
            Self::Direct(_) => covering_extent(offset, length)?,
        };
        let end = skip + length;
        let bytes = match self {
            Self::Buffered(_) => self.read_aligned(start, extent).await?,
            Self::Direct(file) => {
                file.read_extent(start, Owned::with_capacity(extent), end)
                    .await?
            }
        };
        if bytes.as_slice().len() < end {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(Frozen::from(bytes).into_slice(skip..end))
    }

    /// # Errors
    /// Returns a read error or `UnexpectedEof` for an incomplete range.
    pub async fn read_vec(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.read_vec_into(offset, length, Vec::with_capacity(length))
            .await
    }

    /// Read `length` bytes at `offset` into `buffer`, reusing its allocation
    /// when it already has enough capacity.
    ///
    /// # Errors
    /// Returns a read error or `UnexpectedEof` for an incomplete range.
    pub async fn read_vec_into(
        &self,
        offset: u64,
        length: usize,
        mut buffer: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        if length == 0 {
            buffer.clear();
            return Ok(buffer);
        }
        match self {
            Self::Buffered(file) => {
                buffer.resize(length, 0);
                let compio::BufResult(result, slice) =
                    file.read_exact_at(buffer.slice(..length), offset).await;
                result?;
                let mut bytes = slice.into_inner();
                bytes.truncate(length);
                Ok(bytes)
            }
            Self::Direct(_) => {
                let bytes = self.read_range(offset, length).await?;
                buffer.clear();
                buffer.extend_from_slice(bytes.as_slice());
                Ok(buffer)
            }
        }
    }

    /// # Errors
    /// Returns alignment or read errors. Direct reads can be short at EOF.
    pub async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<BLOCK_SIZE>> {
        match self {
            Self::Buffered(file) => {
                let compio::BufResult(result, bytes) = file
                    .read_exact_at(Owned::with_capacity(length), offset)
                    .await;
                result?;
                Ok(bytes)
            }
            Self::Direct(file) => file.read_aligned(offset, length).await,
        }
    }

    /// Read up to each buffer's capacity, replacing its contents. A short
    /// read leaves any buffers past the last byte empty.
    ///
    /// # Errors
    /// Rejects misaligned direct buffers and propagates read failures.
    pub async fn read_vectored_at(
        &self,
        offset: u64,
        mut buffers: Vec<Owned<BLOCK_SIZE>>,
    ) -> io::Result<(usize, Vec<Owned<BLOCK_SIZE>>)> {
        for buffer in &mut buffers {
            if matches!(self, Self::Direct(_)) {
                check_read_block(offset, buffer.buf_capacity())?;
            }
            // Compio only updates the lengths of vectors reached by the read.
            buffer.truncate(0);
        }
        let compio::BufResult(result, buffers) =
            self.file().read_vectored_at(buffers, offset).await;
        Ok((result?, buffers))
    }

    /// # Errors
    /// Returns the metadata error if the physical length is unavailable.
    pub async fn length(&self) -> io::Result<u64> {
        Ok(self.file().metadata().await?.len())
    }

    /// # Errors
    /// Propagates truncation and direct-mode barrier errors.
    pub async fn truncate(&self, length: u64) -> io::Result<()> {
        match self {
            Self::Buffered(file) => truncate_file(file, length).await,
            Self::Direct(file) => file.truncate(length).await,
        }
    }

    /// # Errors
    /// Returns any failure of the data and file length barrier.
    pub async fn sync(&self) -> io::Result<()> {
        self.file().sync_data().await
    }

    /// Flush data and all inode metadata.
    ///
    /// # Errors
    /// Returns any synchronization error on the open descriptor.
    pub async fn sync_all(&self) -> io::Result<()> {
        self.file().sync_all().await
    }

    const fn file(&self) -> &File {
        match self {
            Self::Buffered(file) => file,
            Self::Direct(file) => &file.0,
        }
    }
}

impl From<File> for DataFile {
    fn from(file: File) -> Self {
        Self::Buffered(file)
    }
}

impl TryFrom<DataFile> for File {
    type Error = DataFile;

    fn try_from(file: DataFile) -> Result<Self, Self::Error> {
        match file {
            DataFile::Buffered(buffered) => Ok(buffered),
            direct @ DataFile::Direct(_) => Err(direct),
        }
    }
}

/// A direct handle never exposes the underlying file to byte-oriented I/O.
#[derive(Debug, Clone)]
pub struct DirectFile(File);

impl DirectFile {
    /// Open with `O_DIRECT` on a volume checked at boot.
    ///
    /// # Errors
    /// Returns the open error without falling back to buffered I/O.
    pub async fn open(path: &Path, options: OpenOptions) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        return linux::open(path, options, 0).await;
        #[cfg(not(target_os = "linux"))]
        {
            let _: OpenOptions = options;
            unsupported(path).await
        }
    }

    /// The initialized length is the actual byte count, possibly short at EOF.
    ///
    /// # Errors
    /// Returns alignment or read errors without retrying.
    pub async fn read_aligned(&self, offset: u64, length: usize) -> io::Result<Owned<BLOCK_SIZE>> {
        check_extent(offset, length)?;
        self.read_extent(offset, Owned::with_capacity(length), length)
            .await
    }

    /// Fill one full block. A short read at EOF cannot populate the cache.
    ///
    /// # Errors
    /// Rejects empty or misaligned requests, short reads and I/O errors.
    pub async fn read_block(
        &self,
        offset: u64,
        mut block: Owned<BLOCK_SIZE>,
    ) -> io::Result<Frozen<BLOCK_SIZE>> {
        let length = block.buf_capacity();
        check_read_block(offset, length)?;
        block.truncate(0);
        let block = self.read_extent(offset, block, length).await?;
        if block.as_slice().len() != length {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(block.into())
    }

    async fn read_extent(
        &self,
        offset: u64,
        buffer: Owned<BLOCK_SIZE>,
        required: usize,
    ) -> io::Result<Owned<BLOCK_SIZE>> {
        let compio::BufResult(result, bytes) = self.0.read_at(buffer, offset).await;
        self.check_read(offset, required, result?).await?;
        Ok(bytes)
    }

    /// Submit one extent. A successful write still requires a durability barrier.
    ///
    /// # Errors
    /// Returns an error on misalignment, short writes or I/O failure.
    pub async fn write_aligned(&mut self, offset: u64, bytes: Owned<BLOCK_SIZE>) -> io::Result<()> {
        let length = bytes.as_slice().len();
        check_extent(offset, length)?;
        let written = self.0.write_at(bytes, offset).await.0?;
        if written != length {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("short direct write at {offset}, wrote {written} of {length} bytes"),
            ));
        }
        Ok(())
    }

    /// # Errors
    /// Returns the metadata error if the file length cannot be queried.
    pub async fn length(&self) -> io::Result<u64> {
        Ok(self.0.metadata().await?.len())
    }

    /// # Errors
    /// Returns the error of the data and file length barrier.
    pub async fn sync(&self) -> io::Result<()> {
        self.0.sync_data().await
    }

    /// Reserve blocks without moving EOF.
    pub async fn preallocate(&self, path: &Path, length: u64) -> u64 {
        preallocate_file(&self.0, path, length).await
    }

    /// # Errors
    /// Returns an error if the new length cannot be made durable or the
    /// page dirtied by an unaligned truncate cannot be evicted.
    pub async fn truncate(&self, length: u64) -> io::Result<()> {
        self.truncate_and_sync(length).await?;
        DiskIo::Direct.drop_cached(&self.0).await
    }

    /// Trim a segment that will receive no more writes. A pinned clean page
    /// cannot change its durable bytes or force a later write through the cache.
    ///
    /// # Errors
    /// Propagates truncation and durability failures.
    pub async fn truncate_sealed(&self, length: u64) -> io::Result<()> {
        self.truncate_and_sync(length).await?;
        #[cfg(target_os = "linux")]
        if let Err(error) = crate::write_back::evict_all(&self.0).await {
            tracing::warn!(%error, length, "failed to evict a sealed direct segment");
        }
        Ok(())
    }

    async fn truncate_and_sync(&self, length: u64) -> io::Result<()> {
        truncate_file(&self.0, length).await?;
        self.sync().await
    }

    // Recovery may discard an incomplete record at EOF. A short completion
    // before EOF must instead fail the open and leave the record in place.
    async fn check_read(&self, offset: u64, length: usize, read: usize) -> io::Result<()> {
        if read < length && (read as u64) < self.length().await?.saturating_sub(offset) {
            return Err(io::Error::other(format!(
                "short direct read at {offset}, read {read} of {length} bytes before EOF"
            )));
        }
        Ok(())
    }
}

/// Start, leading bytes and length of the blocks covering a logical byte range.
///
/// # Errors
/// Rejects ranges that cannot be represented as a single aligned extent.
pub fn covering_extent(offset: u64, length: usize) -> io::Result<(u64, usize, usize)> {
    let start = offset - offset % BLOCK_SIZE as u64;
    let skip = usize::try_from(offset - start).map_err(|_| io::ErrorKind::InvalidInput)?;
    let extent = skip
        .checked_add(length)
        .and_then(|len| len.checked_next_multiple_of(BLOCK_SIZE))
        .filter(|&len| isize::try_from(len).is_ok() && start.checked_add(len as u64).is_some())
        .ok_or(io::ErrorKind::InvalidInput)?;
    Ok((start, skip, extent))
}

fn check_read_block(offset: u64, capacity: usize) -> io::Result<()> {
    if capacity == 0 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    check_extent(offset, capacity)
}

/// # Errors
/// Reject offsets or lengths that would split a direct I/O block.
pub fn check_extent(offset: u64, length: usize) -> io::Result<()> {
    if !offset.is_multiple_of(BLOCK_SIZE as u64) || !length.is_multiple_of(BLOCK_SIZE) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "direct I/O requires {BLOCK_SIZE}-byte alignment, offset {offset}, length {length}"
            ),
        ));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn unsupported<T>(path: &Path) -> std::future::Ready<io::Result<T>> {
    std::future::ready(Err(io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "partition.disk_io = \"direct\" requires Linux, path {}",
            path.display()
        ),
    )))
}
