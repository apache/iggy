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

//! The chunk service of one direction of a connection.
//!
//! The server creates the service and the client opens it. Both go through
//! [`StreamLimits`], so the two sides always ask iceoryx2 for the same
//! values.

use crate::chunk::ChunkHeader;
use crate::config::{InvalidServiceName, service_name};
use crate::credit::{REPORT_SLOTS, Window, WindowError};
use crate::reserve::IPC_SHM_HEADROOM;
use iceoryx2::node::Node;
use iceoryx2::port::LoanError;
use iceoryx2::port::SendError;
use iceoryx2::port::publisher::{Publisher, PublisherCreateError};
use iceoryx2::port::subscriber::{Subscriber, SubscriberCreateError};
use iceoryx2::prelude::{AllocationStrategy, BackpressureStrategy};
use iceoryx2::sample::Sample;
use iceoryx2::service::Service;
use iceoryx2::service::builder::publish_subscribe::{
    Builder, PublishSubscribeCreateError, PublishSubscribeOpenError,
};
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use std::num::NonZeroUsize;
use thiserror::Error;

/// Samples that a publisher holds on loan at one time. A writer loans,
/// fills and sends one chunk with no await between these calls.
const PUBLISHER_LOANED_CHUNKS: usize = 1;

/// Largest sum of the pool bytes and [`IPC_SHM_HEADROOM`]. iceoryx2 sizes
/// the chunk layout and the segment in `usize` with no overflow test, and
/// a layout must fit an `isize`.
const MAX_POOL_BYTES: u64 = isize::MAX.unsigned_abs() as u64;

/// Port factory of a chunk service. A sample is a byte slice with a
/// [`ChunkHeader`].
pub type StreamService<S> = PortFactory<S, [u8], ChunkHeader>;
/// Sending port of a chunk service. A service admits one.
pub type ChunkPublisher<S> = Publisher<S, [u8], ChunkHeader>;
/// Receiving port of a chunk service. A service admits one.
pub type ChunkSubscriber<S> = Subscriber<S, [u8], ChunkHeader>;
/// A received chunk. It holds a slot of the publisher pool until it drops.
pub type ChunkSample<S> = Sample<S, [u8], ChunkHeader>;

/// A failure to create or open a chunk service, or to create one of its
/// ports.
#[derive(Debug, Error)]
pub enum StreamError {
    /// iceoryx2 refuses the service name.
    #[error(transparent)]
    Name(#[from] InvalidServiceName),
    /// iceoryx2 refuses to create the service. A service with the same name
    /// is such a case.
    #[error("cannot create the chunk service: {0}")]
    Create(PublishSubscribeCreateError),
    /// iceoryx2 refuses to open the service. A missing service or limits
    /// below the requested limits are such cases.
    #[error("cannot open the chunk service: {0}")]
    Open(PublishSubscribeOpenError),
    /// iceoryx2 refuses the publisher port.
    #[error("cannot create the publisher: {0}")]
    Publisher(PublisherCreateError),
    /// iceoryx2 refuses the subscriber port.
    #[error("cannot create the subscriber: {0}")]
    Subscriber(SubscriberCreateError),
}

/// A failure to send one chunk. The link must close after it, because the
/// byte stream has a hole.
#[derive(Debug, Error)]
pub enum ChunkSendError {
    /// The publisher cannot loan a sample for the chunk.
    #[error("cannot loan a chunk of {len} bytes: {source}")]
    Loan {
        /// Payload size of the chunk, in bytes.
        len: usize,
        /// Error of the loan.
        source: LoanError,
    },
    /// The segments do not hold exactly `len` bytes.
    #[error("the segments hold {actual} bytes for a chunk of {len} bytes")]
    Length {
        /// Payload size of the chunk, in bytes.
        len: usize,
        /// Bytes of the segments that the check counted. The count stops at
        /// the first segment past `len`.
        actual: usize,
    },
    /// iceoryx2 cannot send the sample.
    #[error("cannot send the chunk: {0}")]
    Send(SendError),
    /// The subscriber buffer was full, or the subscriber left. Credits keep
    /// the buffer below full, so the link is broken either way.
    #[error("no subscriber took the chunk")]
    NotDelivered,
}

/// Limits that [`StreamLimits::new`] refuses.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum LimitsError {
    /// The chunk size is zero.
    #[error("the chunk size is zero")]
    ZeroChunk,
    /// The window is below [`MIN_WINDOW`](crate::credit::MIN_WINDOW).
    #[error(transparent)]
    Window(WindowError),
    /// A size of the pool overflows its type, or the pool with
    /// [`IPC_SHM_HEADROOM`] does not fit an `isize`. [`StreamLimits`] names
    /// the sizes.
    #[error("the pool size of chunk {chunk}, window {window} and borrow {borrow} overflows")]
    TooLarge {
        /// Largest payload of one chunk, in bytes.
        chunk: usize,
        /// Credit window, in chunks.
        window: u32,
        /// Samples that the subscriber can hold at one time.
        borrow: u32,
    },
}

/// Limits of one chunk service.
///
/// [`StreamLimits::new`] refuses limits whose sizes overflow. So
/// [`StreamLimits::buffer`], [`StreamLimits::pool_chunks`],
/// [`StreamLimits::pool_bytes`] and the sum of the pool bytes and
/// [`IPC_SHM_HEADROOM`] never overflow. That sum also fits an `isize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLimits {
    chunk: NonZeroUsize,
    window: Window,
    borrow: u32,
}

impl StreamLimits {
    /// Limits with chunks of `chunk` bytes, a credit window of `window`
    /// chunks, and `borrow` samples that the subscriber can hold at one time.
    ///
    /// # Errors
    ///
    /// Returns an error for a zero `chunk`, for a `window` below
    /// [`MIN_WINDOW`](crate::credit::MIN_WINDOW), and for limits whose pool
    /// size overflows.
    pub const fn new(chunk: usize, window: u32, borrow: u32) -> Result<Self, LimitsError> {
        let Some(chunk_bytes) = NonZeroUsize::new(chunk) else {
            return Err(LimitsError::ZeroChunk);
        };
        let credit_window = match Window::new(window) {
            Ok(credit_window) => credit_window,
            Err(error) => return Err(LimitsError::Window(error)),
        };
        if checked_pool_bytes_with_headroom(chunk, window, borrow).is_none() {
            return Err(LimitsError::TooLarge {
                chunk,
                window,
                borrow,
            });
        }
        Ok(Self {
            chunk: chunk_bytes,
            window: credit_window,
            borrow,
        })
    }

    /// Largest payload of one chunk, in bytes.
    #[must_use]
    pub const fn chunk(&self) -> NonZeroUsize {
        self.chunk
    }

    /// Credit window, in chunks.
    #[must_use]
    pub const fn window(&self) -> Window {
        self.window
    }

    /// Samples that the subscriber can hold at one time.
    #[must_use]
    pub const fn borrow(&self) -> u32 {
        self.borrow
    }

    /// Slots of the subscriber buffer: one window plus the report slots.
    #[must_use]
    pub const fn buffer(&self) -> usize {
        (self.window.get() + REPORT_SLOTS) as usize
    }

    /// Chunks in the pool of the publisher. iceoryx2 sizes the pool as
    /// buffer plus borrowed plus loaned samples.
    #[must_use]
    pub const fn pool_chunks(&self) -> usize {
        self.buffer() + self.borrow as usize + PUBLISHER_LOANED_CHUNKS
    }

    /// Payload bytes of the pool, without the iceoryx2 headers.
    #[must_use]
    pub const fn pool_bytes(&self) -> u64 {
        self.pool_chunks() as u64 * self.chunk.get() as u64
    }

    /// Creates the service. The target shard of a connection calls this.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is invalid or iceoryx2 refuses the service.
    pub fn create<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<StreamService<S>, StreamError> {
        self.builder(node, name)?
            .create()
            .map_err(StreamError::Create)
    }

    /// Opens the service that the server created.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is invalid, the service does not exist,
    /// or its limits are below the limits of `self`.
    pub fn open<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<StreamService<S>, StreamError> {
        self.builder(node, name)?.open().map_err(StreamError::Open)
    }

    /// Creates the one publisher of the service.
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 refuses the port.
    pub fn publisher<S: Service>(
        &self,
        service: &StreamService<S>,
    ) -> Result<ChunkPublisher<S>, StreamError> {
        service
            .publisher_builder()
            .max_loaned_samples(PUBLISHER_LOANED_CHUNKS)
            .initial_max_slice_len(self.chunk.get())
            // A static pool keeps the memory of a connection fixed.
            .allocation_strategy(AllocationStrategy::Static)
            // The default strategy waits for a free slot without a limit.
            .backpressure_strategy(BackpressureStrategy::DiscardData)
            .create()
            .map_err(StreamError::Publisher)
    }

    /// Creates the one subscriber of the service.
    ///
    /// # Errors
    ///
    /// Returns an error if iceoryx2 refuses the port.
    pub fn subscriber<S: Service>(
        &self,
        service: &StreamService<S>,
    ) -> Result<ChunkSubscriber<S>, StreamError> {
        service
            .subscriber_builder()
            .buffer_size(self.buffer())
            .create()
            .map_err(StreamError::Subscriber)
    }

    fn builder<S: Service>(
        &self,
        node: &Node<S>,
        name: &str,
    ) -> Result<Builder<[u8], ChunkHeader, S>, StreamError> {
        Ok(node
            .service_builder(&service_name(name)?)
            .publish_subscribe::<[u8]>()
            .user_header::<ChunkHeader>()
            .max_publishers(1)
            .max_subscribers(1)
            .max_nodes(2)
            .history_size(0)
            // With safe overflow, a full buffer drops its oldest chunk.
            .enable_safe_overflow(false)
            .subscriber_max_buffer_size(self.buffer())
            .subscriber_max_borrowed_samples(self.borrow as usize))
    }
}

/// Loans a chunk of `len` bytes, copies `segments` into it and sends it.
/// A `len` of zero sends a report.
///
/// # Errors
///
/// Returns an error if the loan or the send fails, if `segments` do not
/// hold exactly `len` bytes, or if no subscriber took the chunk. The link
/// must close after each of them, because the byte stream has a hole.
#[expect(
    unsafe_code,
    reason = "the loop writes `written` bytes from the start of the payload before \
              `assume_init`, and `written` equals the payload length"
)]
pub fn send_chunk<'a, S: Service>(
    publisher: &ChunkPublisher<S>,
    header: ChunkHeader,
    len: usize,
    segments: impl IntoIterator<Item = &'a [u8]>,
) -> Result<(), ChunkSendError> {
    let mut sample = publisher
        .loan_slice_uninit(len)
        .map_err(|source| ChunkSendError::Loan { len, source })?;
    *sample.user_header_mut() = header;

    let payload = sample.payload_mut();
    let mut written = 0;
    for segment in segments {
        let Some(target) = payload.get_mut(written..written + segment.len()) else {
            return Err(ChunkSendError::Length {
                len,
                actual: written + segment.len(),
            });
        };
        let _: &mut [u8] = target.write_copy_of_slice(segment);
        written += segment.len();
    }
    if written != len {
        return Err(ChunkSendError::Length {
            len,
            actual: written,
        });
    }

    // SAFETY: the loop above wrote `written` bytes from the start of the
    // payload, and `written` equals the payload length.
    let sample = unsafe { sample.assume_init() };
    match sample.send().map_err(ChunkSendError::Send)? {
        0 => Err(ChunkSendError::NotDelivered),
        _ => Ok(()),
    }
}

/// Payload bytes of the pool plus [`IPC_SHM_HEADROOM`]. `None` means that a
/// step overflows or that the sum is above [`MAX_POOL_BYTES`]. The steps
/// follow [`StreamLimits::buffer`], [`StreamLimits::pool_chunks`] and
/// [`StreamLimits::pool_bytes`].
const fn checked_pool_bytes_with_headroom(chunk: usize, window: u32, borrow: u32) -> Option<u64> {
    let Some(buffer) = window.checked_add(REPORT_SLOTS) else {
        return None;
    };
    let Some(buffer_and_borrow) = (buffer as usize).checked_add(borrow as usize) else {
        return None;
    };
    let Some(pool_chunks) = buffer_and_borrow.checked_add(PUBLISHER_LOANED_CHUNKS) else {
        return None;
    };
    let Some(pool_bytes) = (pool_chunks as u64).checked_mul(chunk as u64) else {
        return None;
    };
    match pool_bytes.checked_add(IPC_SHM_HEADROOM) {
        Some(total) if total <= MAX_POOL_BYTES => Some(total),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credit::MIN_WINDOW;

    const CHUNK: usize = 4096;
    const WINDOW: u32 = 8;
    const BORROW: u32 = 4;

    #[test]
    fn valid_limits_give_their_sizes() {
        let limits = StreamLimits::new(CHUNK, WINDOW, BORROW).unwrap();

        assert_eq!(limits.chunk().get(), CHUNK);
        assert_eq!(limits.window().get(), WINDOW);
        assert_eq!(limits.borrow(), BORROW);
        // A window of 8 plus 2 report slots, then 4 borrowed and 1 loaned.
        assert_eq!(limits.buffer(), 10);
        assert_eq!(limits.pool_chunks(), 15);
        assert_eq!(limits.pool_bytes(), 15 * 4096);
    }

    #[test]
    fn zero_chunk_is_refused() {
        assert_eq!(
            StreamLimits::new(0, WINDOW, BORROW),
            Err(LimitsError::ZeroChunk)
        );
    }

    #[test]
    fn window_below_the_minimum_is_refused() {
        let window = MIN_WINDOW - 1;

        assert_eq!(
            StreamLimits::new(CHUNK, window, BORROW),
            Err(LimitsError::Window(WindowError { window }))
        );
    }

    #[test]
    fn window_that_overflows_the_buffer_is_refused() {
        assert_eq!(
            StreamLimits::new(CHUNK, u32::MAX, BORROW),
            Err(LimitsError::TooLarge {
                chunk: CHUNK,
                window: u32::MAX,
                borrow: BORROW,
            })
        );
    }

    /// On a 32-bit target the product of two `usize` values fits in a
    /// `u64`, so only a 64-bit target reaches this overflow.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn chunk_that_overflows_the_pool_bytes_is_refused() {
        assert_eq!(
            StreamLimits::new(usize::MAX, WINDOW, BORROW),
            Err(LimitsError::TooLarge {
                chunk: usize::MAX,
                window: WINDOW,
                borrow: BORROW,
            })
        );
    }

    #[test]
    fn largest_pool_fits_an_isize_with_the_headroom() {
        let pool_chunks = StreamLimits::new(1, MIN_WINDOW, 0).unwrap().pool_chunks() as u64;
        let largest = usize::try_from((MAX_POOL_BYTES - IPC_SHM_HEADROOM) / pool_chunks).unwrap();

        let limits = StreamLimits::new(largest, MIN_WINDOW, 0).unwrap();
        assert!(limits.pool_bytes() + IPC_SHM_HEADROOM <= MAX_POOL_BYTES);
        assert_eq!(
            StreamLimits::new(largest + 1, MIN_WINDOW, 0),
            Err(LimitsError::TooLarge {
                chunk: largest + 1,
                window: MIN_WINDOW,
                borrow: 0,
            })
        );
    }
}
