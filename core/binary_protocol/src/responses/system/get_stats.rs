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
use crate::codec::{WireDecode, WireEncode, read_f32_le, read_str, read_u32_le, read_u64_le};
use bytes::{BufMut, BytesMut};

/// Per-partition cache hit/miss statistics.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheMetricEntry {
    /// Numeric id of the stream.
    pub stream_id: u32,
    /// Numeric id of the topic within the stream.
    pub topic_id: u32,
    /// Partition id within the topic.
    pub partition_id: u32,
    /// Reads that the cache served.
    pub hits: u64,
    /// Reads that missed the cache.
    pub misses: u64,
    /// `hits / (hits + misses)`.
    pub hit_ratio: f32,
}

impl CacheMetricEntry {
    const SIZE: usize = 4 + 4 + 4 + 8 + 8 + 4; // 32
}

/// Server statistics response.
///
/// Wire format:
/// ```text
/// [process_id:4][cpu_usage:f32][total_cpu_usage:f32]
/// [memory_usage:8][total_memory:8][available_memory:8]
/// [run_time:8][start_time:8][read_bytes:8][written_bytes:8]
/// [messages_size_bytes:8][streams_count:4][topics_count:4]
/// [partitions_count:4][segments_count:4][messages_count:8]
/// [clients_count:4][consumer_groups_count:4]
/// [hostname_len:4][hostname:N]
/// [os_name_len:4][os_name:N]
/// [os_version_len:4][os_version:N]
/// [kernel_version_len:4][kernel_version:N]
/// [iggy_server_version_len:4][iggy_server_version:N]
/// [iggy_server_semver:4]
/// [cache_metrics_count:4]
/// For each: [stream_id:4][topic_id:4][partition_id:4][hits:8][misses:8][hit_ratio:f32]
/// [threads_count:4]
/// [free_disk_space:8]
/// [total_disk_space:8]
/// [open_files_count:8][open_files_limit:8]
/// ```
///
/// The last two fields are an optional tail. A server older than them ends
/// the reply at `total_disk_space`, and both decode as 0. A tail shorter than
/// 16 bytes fails the decode.
#[derive(Debug, Clone, PartialEq)]
pub struct StatsResponse {
    /// Id of the server process.
    pub process_id: u32,
    /// CPU usage of the server process in percent. It can exceed 100 on a multi-core machine.
    pub cpu_usage: f32,
    /// Average CPU usage in percent over the cores that the process may run on, or over all host
    /// cores when the process is unrestricted.
    pub total_cpu_usage: f32,
    /// Memory that the server process uses, in bytes.
    pub memory_usage: u64,
    /// Total memory in bytes: the cgroup cap when one applies, else the host total.
    pub total_memory: u64,
    /// Available memory in bytes, within the cgroup cap when one applies.
    pub available_memory: u64,
    /// Run time of the process in microseconds, measured in whole seconds.
    pub run_time: u64,
    /// Start time of the process in microseconds since the Unix epoch, measured in whole seconds.
    pub start_time: u64,
    /// Total bytes that the process has read from disk.
    pub read_bytes: u64,
    /// Total bytes that the process has written to disk.
    pub written_bytes: u64,
    /// Size in bytes of the stored messages of the node. A node-local counter, not a consistent
    /// read.
    pub messages_size_bytes: u64,
    /// Number of streams.
    pub streams_count: u32,
    /// Number of topics.
    pub topics_count: u32,
    /// Number of partitions.
    pub partitions_count: u32,
    /// Number of segments. A partition without storage yet counts as one segment.
    pub segments_count: u32,
    /// Number of stored messages of the node. A node-local counter, not a consistent read.
    pub messages_count: u64,
    /// Number of connected clients.
    pub clients_count: u32,
    /// Number of consumer groups.
    pub consumer_groups_count: u32,
    /// Host name of the server.
    pub hostname: String,
    /// Name of the operating system.
    pub os_name: String,
    /// Version of the operating system.
    pub os_version: String,
    /// Version of the kernel.
    pub kernel_version: String,
    /// Release version of the server, as text.
    pub iggy_server_version: String,
    /// Release version of the server as `major * 1_000_000 + minor * 1000 + patch`, while minor
    /// and patch are below 1000. The wire carries 0 for `None`.
    pub iggy_server_semver: Option<u32>,
    /// Cache statistics per partition. The current server sends none.
    pub cache_metrics: Vec<CacheMetricEntry>,
    /// Number of threads of the process, 0 where the platform lists none.
    pub threads_count: u32,
    /// Bytes available on the data disk, 0 when the disk could not be measured.
    pub free_disk_space: u64,
    /// Size of the data disk in bytes, 0 when the disk could not be measured.
    pub total_disk_space: u64,
    /// Open files of the process. 0 from a server that predates the field.
    pub open_files_count: u64,
    /// Soft limit on the open files of the process (`RLIMIT_NOFILE`). 0 when it is unknown, and
    /// from a server that predates the field.
    pub open_files_limit: u64,
}

// Fixed-size numeric header before the variable-length string section.
const NUMERIC_HEADER_SIZE: usize =
    4 + 4 + 4 + 8 + 8 + 8 + 8 + 8 + 8 + 8 + 8 + 4 + 4 + 4 + 4 + 8 + 4 + 4; // 108

#[expect(
    clippy::cast_possible_truncation,
    reason = "the server fills the texts from host and release names of a few dozen bytes, and a \
              decoded text came with a u32 length"
)]
fn encode_len_prefixed_str(buf: &mut BytesMut, text: &str) {
    buf.put_u32_le(text.len() as u32);
    buf.put_slice(text.as_bytes());
}

/// The text at `pos`, after which `pos` points.
fn decode_len_prefixed_str(buf: &[u8], pos: &mut usize) -> Result<String, WireError> {
    let len = read_u32_le(buf, *pos)? as usize;
    let text = read_str(buf, *pos + 4, len)?;
    *pos += 4 + len;
    Ok(text)
}

/// The cache metrics section at `pos`, a count then the entries, after which `pos` points.
fn decode_cache_metrics(buf: &[u8], pos: &mut usize) -> Result<Vec<CacheMetricEntry>, WireError> {
    let cache_count = read_u32_le(buf, *pos)? as usize;
    *pos += 4;

    let remaining = buf.len().saturating_sub(*pos);
    let mut cache_metrics = Vec::with_capacity(crate::codec::bounded_capacity(
        cache_count,
        remaining,
        CacheMetricEntry::SIZE,
    ));
    for _ in 0..cache_count {
        let entry = *pos;
        cache_metrics.push(CacheMetricEntry {
            stream_id: read_u32_le(buf, entry)?,
            topic_id: read_u32_le(buf, entry + 4)?,
            partition_id: read_u32_le(buf, entry + 8)?,
            hits: read_u64_le(buf, entry + 12)?,
            misses: read_u64_le(buf, entry + 20)?,
            hit_ratio: read_f32_le(buf, entry + 28)?,
        });
        *pos += CacheMetricEntry::SIZE;
    }
    Ok(cache_metrics)
}

impl WireEncode for StatsResponse {
    fn encoded_size(&self) -> usize {
        NUMERIC_HEADER_SIZE
            + (4 + self.hostname.len())
            + (4 + self.os_name.len())
            + (4 + self.os_version.len())
            + (4 + self.kernel_version.len())
            + (4 + self.iggy_server_version.len())
            + 4 // iggy_server_semver (0 sentinel when absent)
            + 4 // cache_metrics_count
            + self.cache_metrics.len() * CacheMetricEntry::SIZE
            + 4 // threads_count
            + 8 // free_disk_space
            + 8 // total_disk_space
            + 8 // open_files_count
            + 8 // open_files_limit
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.process_id);
        buf.put_f32_le(self.cpu_usage);
        buf.put_f32_le(self.total_cpu_usage);
        buf.put_u64_le(self.memory_usage);
        buf.put_u64_le(self.total_memory);
        buf.put_u64_le(self.available_memory);
        buf.put_u64_le(self.run_time);
        buf.put_u64_le(self.start_time);
        buf.put_u64_le(self.read_bytes);
        buf.put_u64_le(self.written_bytes);
        buf.put_u64_le(self.messages_size_bytes);
        buf.put_u32_le(self.streams_count);
        buf.put_u32_le(self.topics_count);
        buf.put_u32_le(self.partitions_count);
        buf.put_u32_le(self.segments_count);
        buf.put_u64_le(self.messages_count);
        buf.put_u32_le(self.clients_count);
        buf.put_u32_le(self.consumer_groups_count);

        encode_len_prefixed_str(buf, &self.hostname);
        encode_len_prefixed_str(buf, &self.os_name);
        encode_len_prefixed_str(buf, &self.os_version);
        encode_len_prefixed_str(buf, &self.kernel_version);
        encode_len_prefixed_str(buf, &self.iggy_server_version);

        buf.put_u32_le(self.iggy_server_semver.unwrap_or(0));

        #[expect(
            clippy::cast_possible_truncation,
            reason = "the server sends no cache metrics, and a decoded list came with a u32 count"
        )]
        buf.put_u32_le(self.cache_metrics.len() as u32);
        for entry in &self.cache_metrics {
            buf.put_u32_le(entry.stream_id);
            buf.put_u32_le(entry.topic_id);
            buf.put_u32_le(entry.partition_id);
            buf.put_u64_le(entry.hits);
            buf.put_u64_le(entry.misses);
            buf.put_f32_le(entry.hit_ratio);
        }

        buf.put_u32_le(self.threads_count);
        buf.put_u64_le(self.free_disk_space);
        buf.put_u64_le(self.total_disk_space);
        buf.put_u64_le(self.open_files_count);
        buf.put_u64_le(self.open_files_limit);
    }
}

impl WireDecode for StatsResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let process_id = read_u32_le(buf, 0)?;
        let cpu_usage = read_f32_le(buf, 4)?;
        let total_cpu_usage = read_f32_le(buf, 8)?;
        let memory_usage = read_u64_le(buf, 12)?;
        let total_memory = read_u64_le(buf, 20)?;
        let available_memory = read_u64_le(buf, 28)?;
        let run_time = read_u64_le(buf, 36)?;
        let start_time = read_u64_le(buf, 44)?;
        let read_bytes = read_u64_le(buf, 52)?;
        let written_bytes = read_u64_le(buf, 60)?;
        let messages_size_bytes = read_u64_le(buf, 68)?;
        let streams_count = read_u32_le(buf, 76)?;
        let topics_count = read_u32_le(buf, 80)?;
        let partitions_count = read_u32_le(buf, 84)?;
        let segments_count = read_u32_le(buf, 88)?;
        let messages_count = read_u64_le(buf, 92)?;
        let clients_count = read_u32_le(buf, 100)?;
        let consumer_groups_count = read_u32_le(buf, 104)?;

        let mut pos = NUMERIC_HEADER_SIZE;
        let hostname = decode_len_prefixed_str(buf, &mut pos)?;
        let os_name = decode_len_prefixed_str(buf, &mut pos)?;
        let os_version = decode_len_prefixed_str(buf, &mut pos)?;
        let kernel_version = decode_len_prefixed_str(buf, &mut pos)?;
        let iggy_server_version = decode_len_prefixed_str(buf, &mut pos)?;

        let raw_semver = read_u32_le(buf, pos)?;
        pos += 4;
        let iggy_server_semver = (raw_semver != 0).then_some(raw_semver);

        let cache_metrics = decode_cache_metrics(buf, &mut pos)?;

        let threads_count = read_u32_le(buf, pos)?;
        pos += 4;

        let free_disk_space = read_u64_le(buf, pos)?;
        pos += 8;

        let total_disk_space = read_u64_le(buf, pos)?;
        pos += 8;

        let mut open_files_count = 0;
        let mut open_files_limit = 0;
        if buf.len() > pos {
            open_files_count = read_u64_le(buf, pos)?;
            open_files_limit = read_u64_le(buf, pos + 8)?;
            pos += 16;
        }

        Ok((
            Self {
                process_id,
                cpu_usage,
                total_cpu_usage,
                memory_usage,
                total_memory,
                available_memory,
                run_time,
                start_time,
                read_bytes,
                written_bytes,
                messages_size_bytes,
                streams_count,
                topics_count,
                partitions_count,
                segments_count,
                messages_count,
                clients_count,
                consumer_groups_count,
                hostname,
                os_name,
                os_version,
                kernel_version,
                iggy_server_version,
                iggy_server_semver,
                cache_metrics,
                threads_count,
                free_disk_space,
                total_disk_space,
                open_files_count,
                open_files_limit,
            },
            pos,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_stats() -> StatsResponse {
        StatsResponse {
            process_id: 1234,
            cpu_usage: 25.5,
            total_cpu_usage: 50.0,
            memory_usage: 1_073_741_824,
            total_memory: 8_589_934_592,
            available_memory: 4_294_967_296,
            run_time: 3600,
            start_time: 1_710_000_000_000,
            read_bytes: 1_000_000,
            written_bytes: 500_000,
            messages_size_bytes: 2_000_000,
            streams_count: 3,
            topics_count: 10,
            partitions_count: 30,
            segments_count: 90,
            messages_count: 50_000,
            clients_count: 5,
            consumer_groups_count: 2,
            hostname: "node-1".to_string(),
            os_name: "Linux".to_string(),
            os_version: "6.1".to_string(),
            kernel_version: "6.1.0".to_string(),
            iggy_server_version: "0.6.0".to_string(),
            iggy_server_semver: Some(600),
            cache_metrics: vec![],
            threads_count: 16,
            free_disk_space: 107_374_182_400,
            total_disk_space: 512_110_190_592,
            open_files_count: 1_234,
            open_files_limit: 1_048_576,
        }
    }

    #[test]
    fn roundtrip_basic() {
        let stats = sample_stats();
        let bytes = stats.to_bytes();
        let (decoded, consumed) = StatsResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, stats);
    }

    #[test]
    fn roundtrip_with_cache_metrics() {
        let mut stats = sample_stats();
        stats.cache_metrics = vec![
            CacheMetricEntry {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                hits: 1000,
                misses: 50,
                hit_ratio: 0.952_380_95,
            },
            CacheMetricEntry {
                stream_id: 2,
                topic_id: 3,
                partition_id: 1,
                hits: 0,
                misses: 100,
                hit_ratio: 0.0,
            },
        ];
        let bytes = stats.to_bytes();
        let (decoded, consumed) = StatsResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, stats);
    }

    #[test]
    fn roundtrip_no_semver() {
        let mut stats = sample_stats();
        stats.iggy_server_semver = None;
        stats.cache_metrics = vec![];
        stats.threads_count = 16;
        stats.free_disk_space = 107_374_182_400;
        stats.total_disk_space = 512_110_190_592;
        let bytes = stats.to_bytes();
        let (decoded, consumed) = StatsResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, stats);
    }

    #[test]
    fn encoded_size_same_with_or_without_semver() {
        let mut with_semver = sample_stats();
        let mut without_semver = sample_stats();
        without_semver.iggy_server_semver = None;
        assert_eq!(with_semver.encoded_size(), without_semver.encoded_size());

        with_semver.iggy_server_semver = None;
        let bytes = with_semver.to_bytes();
        let (decoded, consumed) = StatsResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded.iggy_server_semver, None);
    }

    #[test]
    fn roundtrip_empty_strings() {
        let stats = StatsResponse {
            hostname: String::new(),
            os_name: String::new(),
            os_version: String::new(),
            kernel_version: String::new(),
            iggy_server_version: String::new(),
            iggy_server_semver: None,
            cache_metrics: vec![],
            threads_count: 0,
            free_disk_space: 0,
            total_disk_space: 0,
            ..sample_stats()
        };
        let bytes = stats.to_bytes();
        let (decoded, consumed) = StatsResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, stats);
    }

    #[test]
    fn numeric_header_offset_check() {
        let stats = sample_stats();
        let bytes = stats.to_bytes();
        assert_eq!(read_u32_le(&bytes, 0).unwrap(), 1234);
        assert_eq!(read_u32_le(&bytes, 76).unwrap(), 3);
        assert_eq!(read_u32_le(&bytes, 104).unwrap(), 2);
    }

    #[test]
    fn given_reply_without_open_files_fields_when_decoding_should_read_them_as_zero() {
        let stats = sample_stats();
        let bytes = stats.to_bytes();
        let older_reply = &bytes[..bytes.len() - 16];

        let (decoded, consumed) = StatsResponse::decode(older_reply).unwrap();

        assert_eq!(consumed, older_reply.len());
        assert_eq!(decoded.open_files_count, 0);
        assert_eq!(decoded.open_files_limit, 0);
        assert_eq!(decoded.total_disk_space, stats.total_disk_space);
    }

    #[test]
    fn given_truncated_open_files_fields_when_decoding_should_fail() {
        let bytes = sample_stats().to_bytes();

        assert!(StatsResponse::decode(&bytes[..bytes.len() - 4]).is_err());
    }

    #[test]
    fn f32_values_preserved() {
        let stats = sample_stats();
        let bytes = stats.to_bytes();
        let (decoded, _) = StatsResponse::decode(&bytes).unwrap();
        // Exact comparison is valid: these f32 values are exactly representable
        // and survive a lossless LE roundtrip without any arithmetic.
        assert_eq!(decoded.cpu_usage, 25.5);
        assert_eq!(decoded.total_cpu_usage, 50.0);
    }
}
