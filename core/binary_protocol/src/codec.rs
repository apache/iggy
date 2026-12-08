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

use crate::WireError;
use bytes::{Bytes, BytesMut};

/// Encode a wire type into a caller-owned buffer.
///
/// Buffer-first design: the caller controls allocation. The `to_bytes()`
/// convenience method allocates when needed, but hot paths can reuse
/// buffers via `encode()` directly.
pub trait WireEncode {
    /// Write the encoded representation into `buf`.
    fn encode(&self, buf: &mut BytesMut);

    /// Return the exact encoded size in bytes.
    fn encoded_size(&self) -> usize;

    /// Convenience: allocate a new [`Bytes`] and encode into it.
    ///
    /// Debug builds check that `encode` wrote exactly `encoded_size()` bytes.
    #[must_use]
    fn to_bytes(&self) -> Bytes {
        let size = self.encoded_size();
        let mut buf = BytesMut::with_capacity(size);
        self.encode(&mut buf);
        debug_assert_eq!(
            buf.len(),
            size,
            "encoded_size() must equal the encoded length"
        );
        buf.freeze()
    }
}

/// Decode a wire type from a byte slice.
///
/// Takes `&[u8]` instead of [`Bytes`] to avoid requiring reference-counted
/// ownership at the decode boundary.
pub trait WireDecode: Sized {
    /// Decode from `buf`, consuming exactly the bytes needed.
    /// Returns the decoded value and the number of bytes consumed.
    ///
    /// # Errors
    /// Returns `WireError` if the buffer is too short or contains invalid data.
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError>;

    /// Convenience: decode from the entire buffer, ignoring trailing bytes.
    ///
    /// # Errors
    /// Returns `WireError` if decoding fails.
    fn decode_from(buf: &[u8]) -> Result<Self, WireError> {
        Self::decode(buf).map(|(val, _)| val)
    }
}

/// Helper to read a `u8` from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if `offset` is out of bounds.
#[inline]
pub fn read_u8(buf: &[u8], offset: usize) -> Result<u8, WireError> {
    buf.get(offset)
        .copied()
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 1,
            have: buf.len().saturating_sub(offset),
        })
}

/// Helper to read a `u16` LE from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than 2 bytes remain.
#[allow(clippy::missing_panics_doc)]
#[inline]
pub fn read_u16_le(buf: &[u8], offset: usize) -> Result<u16, WireError> {
    let end = offset
        .checked_add(2)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 2,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 2,
            have: buf.len().saturating_sub(offset),
        })?;
    Ok(u16::from_le_bytes(
        slice.try_into().expect("slice is exactly 2 bytes"),
    ))
}

/// Helper to read a `u32` LE from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than 4 bytes remain.
#[allow(clippy::missing_panics_doc)]
#[inline]
pub fn read_u32_le(buf: &[u8], offset: usize) -> Result<u32, WireError> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 4,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 4,
            have: buf.len().saturating_sub(offset),
        })?;
    Ok(u32::from_le_bytes(
        slice.try_into().expect("slice is exactly 4 bytes"),
    ))
}

/// Helper to read a `u64` LE from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than 8 bytes remain.
#[allow(clippy::missing_panics_doc)]
#[inline]
pub fn read_u64_le(buf: &[u8], offset: usize) -> Result<u64, WireError> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 8,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 8,
            have: buf.len().saturating_sub(offset),
        })?;
    Ok(u64::from_le_bytes(
        slice.try_into().expect("slice is exactly 8 bytes"),
    ))
}

/// Helper to read a UTF-8 string of `len` bytes from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` or `WireError::InvalidUtf8` on failure.
#[inline]
pub fn read_str(buf: &[u8], offset: usize, len: usize) -> Result<String, WireError> {
    let end = offset
        .checked_add(len)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: len,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: len,
            have: buf.len().saturating_sub(offset),
        })?;
    std::str::from_utf8(slice)
        .map(str::to_string)
        .map_err(|_| WireError::InvalidUtf8 { offset })
}

/// Helper to read a `u128` LE from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than 16 bytes remain.
#[allow(clippy::missing_panics_doc)]
#[inline]
pub fn read_u128_le(buf: &[u8], offset: usize) -> Result<u128, WireError> {
    let end = offset
        .checked_add(16)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 16,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 16,
            have: buf.len().saturating_sub(offset),
        })?;
    Ok(u128::from_le_bytes(
        slice.try_into().expect("slice is exactly 16 bytes"),
    ))
}

/// Helper to read an `f32` LE from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than 4 bytes remain.
#[allow(clippy::missing_panics_doc)]
#[inline]
pub fn read_f32_le(buf: &[u8], offset: usize) -> Result<f32, WireError> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 4,
            have: buf.len().saturating_sub(offset),
        })?;
    let slice = buf
        .get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: 4,
            have: buf.len().saturating_sub(offset),
        })?;
    Ok(f32::from_le_bytes(
        slice.try_into().expect("slice is exactly 4 bytes"),
    ))
}

/// Helper to read a byte slice of `len` bytes from `buf` at `offset`.
///
/// # Errors
/// Returns `WireError::UnexpectedEof` if fewer than `len` bytes remain.
#[inline]
pub fn read_bytes(buf: &[u8], offset: usize, len: usize) -> Result<&[u8], WireError> {
    let end = offset
        .checked_add(len)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: len,
            have: buf.len().saturating_sub(offset),
        })?;
    buf.get(offset..end)
        .ok_or_else(|| WireError::UnexpectedEof {
            offset,
            need: len,
            have: buf.len().saturating_sub(offset),
        })
}

/// Capacity to preallocate for `count` elements that still have to be decoded
/// out of `remaining` bytes, each at least `min_element_size` bytes on the
/// wire.
///
/// A count read off the wire is chosen by the peer, and `Vec::with_capacity`
/// reserves for it before a single element has been bounds-checked. A hostile
/// or corrupt frame claiming `u32::MAX` elements therefore aborts the process
/// on allocation failure instead of returning a decode error. The bytes left
/// to decode are the honest ceiling on how many elements can exist.
///
/// A zero `min_element_size` is treated as one byte rather than passing the
/// wire count through: an element that occupies no bytes cannot exist, and
/// trusting the count is the exact hole this function was written to close.
#[must_use]
#[inline]
pub fn bounded_capacity(count: usize, remaining: usize, min_element_size: usize) -> usize {
    count.min(remaining / min_element_size.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_capacity_limits_allocation() {
        assert_eq!(bounded_capacity(1_000_000, 100, 10), 10);
        assert_eq!(bounded_capacity(5, 100, 10), 5);
        assert_eq!(bounded_capacity(10, 100, 10), 10);
        assert_eq!(bounded_capacity(11, 100, 10), 10);
        assert_eq!(bounded_capacity(0, 100, 10), 0);
        assert_eq!(bounded_capacity(100, 0, 10), 0);
    }

    #[test]
    fn bounded_capacity_zero_element_size_still_bounds_by_the_buffer() {
        assert_eq!(bounded_capacity(1_000_000, 100, 0), 100);
    }
}
