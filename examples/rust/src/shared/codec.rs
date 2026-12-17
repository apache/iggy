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

//! Compression codec of the message compression examples. The producer
//! compresses each payload and names the codec in a user header, and the
//! consumer reads that header to decompress the payload.

use iggy::prelude::*;
use lz4_flex::frame::{FrameDecoder, FrameEncoder};
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::io::{self, Read, Write};
use std::str::FromStr;

/// Stream that the compression producer creates and the consumer reads.
pub const STREAM_NAME: &str = "compression-stream";
/// Topic that the compression producer creates and the consumer reads.
pub const TOPIC_NAME: &str = "compression-topic";
const COMPRESSION_HEADER_KEY: &str = "iggy-compression";
/// Number of messages that the producer sends and the consumer waits for.
pub const NUM_MESSAGES: u32 = 1000;

/// Compression algorithm of a message payload.
pub enum Codec {
    /// The payload is not compressed.
    None,
    /// The payload is an LZ4 frame.
    Lz4,
}

impl Display for Codec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "none"),
            Self::Lz4 => write!(f, "lz4"),
        }
    }
}

impl FromStr for Codec {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "lz4" => Ok(Self::Lz4),
            "none" => Ok(Self::None),
            _ => Err(format!("Unknown compression type: {s}")),
        }
    }
}

impl Codec {
    /// Returns the key to indicate compressed messages as `HeaderKey`.
    ///
    /// # Panics
    ///
    /// Only if `COMPRESSION_HEADER_KEY` were not a valid header key.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "COMPRESSION_HEADER_KEY is a constant and a valid header key"
    )]
    pub fn header_key() -> HeaderKey {
        HeaderKey::try_from(COMPRESSION_HEADER_KEY)
            .expect("COMPRESSION_HEADER_KEY is an InvalidHeaderKey.")
    }

    /// Returns the compression algorithm type as `HeaderValue`.
    ///
    /// # Panics
    ///
    /// Only if a codec name were not a valid header value.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the codec names `none` and `lz4` are valid header values"
    )]
    pub fn to_header_value(&self) -> HeaderValue {
        HeaderValue::try_from(self.to_string()).expect("failed generating HeaderValue.")
    }

    /// Returns a Codec from a `HeaderValue`. Used when reading messages from the server.
    ///
    /// # Errors
    ///
    /// Returns an error when the value is not a string or names no known codec.
    pub fn from_header_value(value: &HeaderValue) -> Result<Self, Box<dyn Error>> {
        let name = value
            .as_str()
            .map_err(|error| format!("could not convert HeaderValue into str: {error}"))?;
        Self::from_str(name)
            .map_err(|error| format!("compression algorithm not available: {error}").into())
    }

    /// Takes a message payload and compresses it using the algorithm from Codec.
    ///
    /// # Errors
    ///
    /// Returns an error when the Lz4 encoder fails.
    pub fn compress(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        match self {
            Self::None => Ok(data.to_vec()),
            Self::Lz4 => {
                let mut encoder = FrameEncoder::new(Vec::new());
                encoder.write_all(data).map_err(|error| {
                    io::Error::other(format!(
                        "Cannot write into buffer using Lz4 compression: {error}"
                    ))
                })?;
                encoder.finish().map_err(|error| {
                    io::Error::other(format!("Cannot finish Lz4 compression: {error}"))
                })
            }
        }
    }

    /// Takes a compressed message payload and decompresses it using the algorithm from Codec.
    ///
    /// # Errors
    ///
    /// Returns an error when the payload is not a valid Lz4 frame, or when it
    /// decompresses to more than `MAX_PAYLOAD_SIZE` bytes.
    pub fn decompress(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        match self {
            Self::None => Ok(data.to_vec()),
            Self::Lz4 => {
                let decoder = FrameDecoder::new(data);
                let mut decompressed_data = Vec::new();
                let bytes_read = decoder
                    .take(u64::from(MAX_PAYLOAD_SIZE) + 1)
                    .read_to_end(&mut decompressed_data)
                    .map_err(|error| {
                        io::Error::other(format!("Cannot decode payload using Lz4: {error}"))
                    })?;

                if bytes_read > MAX_PAYLOAD_SIZE as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Decompressed message exceeds MAX_PAYLOAD_SIZE!",
                    ));
                }
                Ok(decompressed_data)
            }
        }
    }
}
