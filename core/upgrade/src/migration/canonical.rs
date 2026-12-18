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

//! The canonical encoding of transfer records: little-endian fixed-width
//! integers, explicit lengths and counts, one tag byte for every optional
//! value. A decoder checks every length and count against the bytes left
//! and against its own cap before it allocates.

use crate::ids::Digest;
use crate::migration::records::RecordError;

/// Writes the canonical encoding of one record into a buffer.
#[derive(Debug, Default)]
pub struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    pub const fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    pub fn u8(&mut self, value: u8) {
        self.bytes.push(value);
    }

    pub fn u16(&mut self, value: u16) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u128(&mut self, value: u128) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn bool(&mut self, value: bool) {
        self.u8(u8::from(value));
    }

    pub fn digest(&mut self, digest: &Digest) {
        self.bytes.extend_from_slice(&digest.0);
    }

    /// A count of the elements that follow. Callers bound every collection
    /// by a cap far below `u32::MAX` before they encode it.
    pub fn count(&mut self, count: usize) {
        debug_assert!(
            u32::try_from(count).is_ok(),
            "collection exceeds the schema count limit"
        );
        self.u32(u32::try_from(count).unwrap_or(u32::MAX));
    }

    /// Bytes behind a `u32` length.
    pub fn blob(&mut self, bytes: &[u8]) {
        self.count(bytes.len());
        self.bytes.extend_from_slice(bytes);
    }

    /// A name behind a `u16` length. Names are capped at 255 bytes.
    pub fn name(&mut self, name: &str) {
        debug_assert!(
            u16::try_from(name.len()).is_ok(),
            "name exceeds the schema length limit"
        );
        self.u16(u16::try_from(name.len()).unwrap_or(u16::MAX));
        self.bytes.extend_from_slice(name.as_bytes());
    }

    pub fn option<T>(&mut self, value: Option<&T>, encode: impl FnOnce(&mut Self, &T)) {
        match value {
            None => self.u8(0),
            Some(value) => {
                self.u8(1);
                encode(self, value);
            }
        }
    }
}

/// Reads the canonical encoding of one record from a slice.
#[derive(Debug)]
pub struct Decoder<'a> {
    bytes: &'a [u8],
}

impl<'a> Decoder<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    pub const fn remaining(&self) -> usize {
        self.bytes.len()
    }

    /// Refuses bytes left after the record.
    pub const fn finish(&self) -> Result<(), RecordError> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(RecordError::TrailingBytes {
                remaining: self.bytes.len(),
            })
        }
    }

    pub const fn take(&mut self, length: usize) -> Result<&'a [u8], RecordError> {
        if length > self.bytes.len() {
            return Err(RecordError::Truncated {
                needed: length,
                remaining: self.bytes.len(),
            });
        }
        let (taken, rest) = self.bytes.split_at(length);
        self.bytes = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], RecordError> {
        let mut array = [0; N];
        array.copy_from_slice(self.take(N)?);
        Ok(array)
    }

    pub fn u8(&mut self) -> Result<u8, RecordError> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> Result<u16, RecordError> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    pub fn u32(&mut self) -> Result<u32, RecordError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub fn u64(&mut self) -> Result<u64, RecordError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub fn u128(&mut self) -> Result<u128, RecordError> {
        Ok(u128::from_le_bytes(self.array()?))
    }

    pub fn bool(&mut self, field: &'static str) -> Result<bool, RecordError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(RecordError::InvalidTag { field, tag }),
        }
    }

    pub fn digest(&mut self) -> Result<Digest, RecordError> {
        Ok(Digest(self.array()?))
    }

    /// A count of elements of at least `element_size` bytes each, refused
    /// above `limit` or above what the bytes left can hold.
    pub fn count(
        &mut self,
        field: &'static str,
        element_size: usize,
        limit: usize,
    ) -> Result<usize, RecordError> {
        let count = self.u32()? as usize;
        if count > limit {
            return Err(RecordError::TooMany {
                field,
                count: count as u64,
                limit: limit as u64,
            });
        }
        let needed = count.saturating_mul(element_size.max(1));
        if needed > self.bytes.len() {
            return Err(RecordError::Truncated {
                needed,
                remaining: self.bytes.len(),
            });
        }
        Ok(count)
    }

    pub fn blob(&mut self, field: &'static str, limit: usize) -> Result<Vec<u8>, RecordError> {
        let length = self.u32()? as usize;
        if length > limit {
            return Err(RecordError::TooLong {
                field,
                length: length as u64,
                limit: limit as u64,
            });
        }
        Ok(self.take(length)?.to_vec())
    }

    pub fn name(&mut self, field: &'static str, limit: usize) -> Result<String, RecordError> {
        let length = usize::from(self.u16()?);
        if length > limit {
            return Err(RecordError::TooLong {
                field,
                length: length as u64,
                limit: limit as u64,
            });
        }
        let bytes = self.take(length)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| RecordError::InvalidUtf8 { field })
    }

    pub fn option<T>(
        &mut self,
        field: &'static str,
        decode: impl FnOnce(&mut Self) -> Result<T, RecordError>,
    ) -> Result<Option<T>, RecordError> {
        match self.u8()? {
            0 => Ok(None),
            1 => decode(self).map(Some),
            tag => Err(RecordError::InvalidTag { field, tag }),
        }
    }
}
