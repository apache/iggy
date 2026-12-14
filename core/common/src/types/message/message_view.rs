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

use super::HeaderValue;
use super::message_boundaries::IggyMessageBoundaries;
use super::message_header::{IGGY_MESSAGE_HEADER_RANGE, IGGY_MESSAGE_HEADER_SIZE};
use crate::IggyByteSize;
use crate::Sizeable;
use crate::error::IggyError;
use crate::utils::checksum;
use crate::wire_conversions::user_headers_from_validated_slice;
use crate::{HeaderKey, IggyMessageHeaderView};
use iggy_binary_protocol::validate_user_headers;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

/// A immutable view of a message.
#[derive(Debug)]
pub struct IggyMessageView<'a> {
    buffer: &'a [u8],
    payload_offset: usize,
    user_headers_offset: usize,
}

impl<'a> IggyMessageView<'a> {
    /// Creates a new immutable message view from a buffer.
    ///
    /// Validates that the buffer is large enough to contain the full message
    /// (header + payload + user headers). All subsequent accessors can use
    /// direct indexing because this constructor guarantees the bounds.
    ///
    /// # Errors
    ///
    /// [`IggyError::CannotReadMessagePayload`] when the buffer is shorter than
    /// the header, or than the message that the header describes.
    pub fn new(buffer: &'a [u8]) -> Result<Self, IggyError> {
        if buffer.len() < IGGY_MESSAGE_HEADER_SIZE {
            return Err(IggyError::CannotReadMessagePayload);
        }
        let header_view = IggyMessageHeaderView::new(&buffer[IGGY_MESSAGE_HEADER_RANGE]);
        let payload_len = header_view.payload_length();
        let user_headers_len = header_view.user_headers_length();
        let total_size = IGGY_MESSAGE_HEADER_SIZE
            .checked_add(payload_len)
            .and_then(|s| s.checked_add(user_headers_len))
            .ok_or(IggyError::CannotReadMessagePayload)?;
        if buffer.len() < total_size {
            return Err(IggyError::CannotReadMessagePayload);
        }
        let payload_offset = IGGY_MESSAGE_HEADER_SIZE;
        let headers_offset = payload_offset
            .checked_add(payload_len)
            .ok_or(IggyError::CannotReadMessagePayload)?;

        Ok(Self {
            buffer,
            payload_offset,
            user_headers_offset: headers_offset,
        })
    }

    /// Returns an immutable header view.
    #[must_use]
    pub fn header(&self) -> IggyMessageHeaderView<'_> {
        IggyMessageHeaderView::new(&self.buffer[0..IGGY_MESSAGE_HEADER_SIZE])
    }

    /// Returns an immutable slice of the user headers.
    #[must_use]
    pub fn user_headers(&self) -> Option<&[u8]> {
        let header_length = self.header().user_headers_length();
        if header_length == 0 {
            return None;
        }
        // Bounds guaranteed by new() which validates total message size
        let end_offset = self.user_headers_offset + header_length;
        Some(&self.buffer[self.user_headers_offset..end_offset])
    }

    /// Return instantiated user headers map
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderKind`] for an unknown kind code, and
    /// [`IggyError::InvalidHeaderKey`] or [`IggyError::InvalidHeaderValue`] for a
    /// field that does not fit its kind. Headers that do not decode at all count
    /// as absent and log a warning.
    pub fn user_headers_map(&self) -> Result<Option<BTreeMap<HeaderKey, HeaderValue>>, IggyError> {
        if let Some(headers) = self.user_headers() {
            if let Err(e) = validate_user_headers(headers) {
                tracing::warn!(
                    "Failed to parse user headers: {e}, header_length={}",
                    self.header().user_headers_length()
                );
                return Ok(None);
            }
            let map = user_headers_from_validated_slice(headers)?;
            Ok(Some(map))
        } else {
            Ok(None)
        }
    }

    /// Returns the size of the entire message.
    #[must_use]
    pub fn size(&self) -> usize {
        let header_view = self.header();
        IGGY_MESSAGE_HEADER_SIZE + header_view.payload_length() + header_view.user_headers_length()
    }

    /// Returns a reference to the payload portion.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        let header_view = self.header();
        let payload_len = header_view.payload_length();
        let end = self.payload_offset + payload_len;
        // Bounds guaranteed by new() which validates total message size
        &self.buffer[self.payload_offset..end]
    }

    /// Calculates the checksum over the message (excluding the checksum field itself).
    /// This should be called only on server side.
    #[must_use]
    pub fn calculate_checksum(&self) -> u64 {
        let checksum_field_size = size_of::<u64>();
        let size = self.size() - checksum_field_size;
        let end = checksum_field_size + size;
        // Bounds guaranteed by new() which validates total message size
        let data = &self.buffer[checksum_field_size..end];
        checksum::calculate_checksum(data)
    }
}

impl Sizeable for IggyMessageView<'_> {
    fn get_size_bytes(&self) -> IggyByteSize {
        IggyByteSize::from(self.buffer.len() as u64)
    }
}

/// Iterator over immutable message views in a buffer.
pub struct IggyMessageViewIterator<'a> {
    buffer: &'a [u8],
    position: usize,
    indexed_last: Option<(usize, NonZeroUsize)>,
}

impl<'a> IggyMessageViewIterator<'a> {
    /// An iterator that decodes the messages of `buffer` one after another.
    #[must_use]
    pub const fn new(buffer: &'a [u8]) -> Self {
        Self {
            buffer,
            position: 0,
            indexed_last: None,
        }
    }

    /// An iterator over a batch whose index entries are known, so `last`
    /// reads the final message without decoding the ones before it.
    #[must_use]
    pub fn new_with_boundaries(
        messages: &'a [u8],
        indexes: &'a [u8],
        base_position: u32,
        count: u32,
    ) -> Self {
        let mut iter = Self::new(messages);
        if let Some(boundaries) =
            IggyMessageBoundaries::new(indexes, messages.len(), base_position, count)
            && boundaries.count() > 0
        {
            iter.indexed_last = boundaries
                .boundaries(boundaries.count() - 1)
                .and_then(|(start, end)| Some((start, NonZeroUsize::new(end)?)));
        }
        iter
    }
}

impl<'a> Iterator for IggyMessageViewIterator<'a> {
    type Item = IggyMessageView<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.position >= self.buffer.len() {
            return None;
        }

        let remaining = &self.buffer[self.position..];
        let view = IggyMessageView::new(remaining).ok()?;
        self.position += view.size();
        Some(view)
    }

    fn last(self) -> Option<Self::Item> {
        if self.position == 0
            && let Some((start, end)) = self.indexed_last
            && let Ok(view) = IggyMessageView::new(&self.buffer[start..end.get()])
        {
            return Some(view);
        }

        let mut last = None;
        for item in self {
            last = Some(item);
        }
        last
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IggyMessage;
    use crate::types::message::message_header::IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE;
    use bytes::Bytes;
    use std::str::FromStr;

    fn build_batch() -> crate::IggyMessagesBatch {
        let messages = vec![
            IggyMessage::builder()
                .payload(Bytes::from_static(b"one"))
                .build()
                .unwrap(),
            IggyMessage::builder()
                .payload(Bytes::from_static(b"two"))
                .build()
                .unwrap(),
            IggyMessage::builder()
                .payload(Bytes::from_static(b"three"))
                .build()
                .unwrap(),
        ];
        crate::IggyMessagesBatch::from(messages)
    }

    #[test]
    fn should_return_tail_for_indexed_last_after_next() {
        let batch = build_batch();
        let mut iter = IggyMessageViewIterator::new_with_boundaries(
            batch.buffer(),
            batch.indexes_slice(),
            batch.indexes().base_position(),
            batch.count(),
        );

        let first = iter.next().unwrap();
        assert_eq!(first.payload(), b"one");

        let last = iter.last().unwrap();
        assert_eq!(last.payload(), b"three");
    }

    #[test]
    fn should_return_last_message_for_raw_last() {
        let batch = build_batch();
        let last = IggyMessageViewIterator::new(batch.buffer()).last().unwrap();
        assert_eq!(last.payload(), b"three");
    }

    #[test]
    fn given_structurally_invalid_user_headers_when_mapped_should_return_none() {
        // A TLV entry claiming a 4-byte key but carrying only 2 bytes.
        let mut headers = Vec::new();
        headers.push(6u8);
        headers.extend_from_slice(&4u32.to_le_bytes());
        headers.extend_from_slice(b"ab");

        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();
        let mut buffer = message.to_bytes().to_vec();
        // Splice the malformed blob in and declare it in the fixed header.
        let len = u32::try_from(headers.len()).unwrap();
        buffer[IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE].copy_from_slice(&len.to_le_bytes());
        buffer.extend_from_slice(&headers);

        let view = IggyMessageView::new(&buffer).unwrap();
        assert!(view.user_headers_map().unwrap().is_none());
    }

    #[test]
    fn given_valid_user_headers_when_mapped_should_recover_every_entry() {
        let user_headers = BTreeMap::from([
            (
                HeaderKey::from_str("content-type").unwrap(),
                HeaderValue::from_str("text/plain").unwrap(),
            ),
            (HeaderKey::from_str("attempt").unwrap(), 3u32.into()),
        ]);
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .user_headers(user_headers.clone())
            .build()
            .unwrap();
        let buffer = message.to_bytes().to_vec();

        let view = IggyMessageView::new(&buffer).unwrap();
        assert_eq!(view.user_headers_map().unwrap().unwrap(), user_headers);
    }

    #[test]
    fn given_empty_payload_when_viewed_should_expose_empty_payload_and_user_headers() {
        let user_headers = BTreeMap::from([(
            HeaderKey::from_str("signal").unwrap(),
            HeaderValue::from_str("wake-up").unwrap(),
        )]);
        let message = IggyMessage::builder()
            .payload(Bytes::new())
            .user_headers(user_headers.clone())
            .build()
            .unwrap();
        let buffer = message.to_bytes().to_vec();

        let view = IggyMessageView::new(&buffer).unwrap();

        assert_eq!(view.payload(), b"");
        assert_eq!(view.header().payload_length(), 0);
        assert_eq!(view.size(), buffer.len());
        assert_eq!(view.user_headers_map().unwrap().unwrap(), user_headers);
    }

    #[test]
    fn given_buffer_shorter_than_its_message_when_viewed_should_fail_to_read_payload() {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();
        let buffer = message.to_bytes().to_vec();

        for length in [IGGY_MESSAGE_HEADER_SIZE - 1, buffer.len() - 1] {
            assert_eq!(
                IggyMessageView::new(&buffer[..length]).unwrap_err(),
                IggyError::CannotReadMessagePayload
            );
        }
    }

    #[test]
    fn given_message_without_user_headers_when_mapped_should_return_none() {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();
        let buffer = message.to_bytes().to_vec();

        let view = IggyMessageView::new(&buffer).unwrap();
        assert!(view.user_headers_map().unwrap().is_none());
    }
}
