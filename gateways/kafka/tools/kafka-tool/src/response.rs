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

//! Kafka response frame parsing and human-readable summaries for `send` / `verify`.

use anyhow::Context;
use bytes::Bytes;
use kafka_protocol::messages::{
    AlterConfigsResponse, ApiKey, ApiVersionsResponse, CreateTopicsResponse, DeleteGroupsResponse,
    DescribeConfigsResponse, DescribeLogDirsResponse, FetchResponse, InitProducerIdResponse,
    ListOffsetsResponse, MetadataResponse, OffsetDeleteResponse, ProduceResponse,
};
use kafka_protocol::protocol::Decodable;

/// Parsed view of one length-prefixed Kafka response payload (excluding the 4-byte frame length).
pub struct ResponseSummary {
    pub frame_bytes: usize,
    pub correlation_id: i32,
    pub response_header_version: i16,
    pub correlation_match: bool,
    /// Highest-severity non-zero error found, or `0` when all decoded codes are zero.
    pub primary_error_code: i16,
    pub details: Vec<String>,
    pub decode_note: Option<String>,
}

impl ResponseSummary {
    #[must_use]
    pub const fn has_nonzero_error(&self) -> bool {
        self.primary_error_code != 0
    }

    /// Reasons `verify` should count this response as a failure.
    ///
    /// Fails on correlation mismatch, schema decode failure, and unexpected non-zero
    /// error codes. Stub APIs may return documented non-zero codes (Produce 6,
    /// Metadata 3, `CreateTopics` 41).
    #[must_use]
    pub fn verify_failure_reason(&self, api_key: i16) -> Option<String> {
        if !self.correlation_match {
            return Some("correlation_id mismatch".into());
        }
        if let Some(note) = &self.decode_note {
            return Some(format!("schema decode failure: {note}"));
        }
        if !is_acceptable_verify_error(api_key, self.primary_error_code) {
            return Some(format!(
                "unexpected error_code={} ({})",
                self.primary_error_code,
                format_error_code(self.primary_error_code)
            ));
        }
        None
    }

    pub fn print(&self, api_name: &str, version: i16, quiet: bool) {
        let sym = if self.has_nonzero_error() {
            "⚠"
        } else {
            "✓"
        };
        let ec_label = format_error_code(self.primary_error_code);
        let corr = if self.correlation_match {
            format!("{}", self.correlation_id)
        } else {
            format!("{} (expected correlation mismatch)", self.correlation_id)
        };

        if quiet {
            println!(
                "{sym} {api_name} v{version} → {}B  ec={} ({ec_label})",
                self.frame_bytes, self.primary_error_code
            );
            return;
        }

        println!(
            "{sym} {api_name} v{version}  frame={}B  correlation={corr}  resp_hdr=v{}  primary_ec={} ({ec_label})",
            self.frame_bytes, self.response_header_version, self.primary_error_code
        );
        for line in &self.details {
            println!("    {line}");
        }
        if let Some(note) = &self.decode_note {
            println!("    note: {note}");
        }
    }
}

const fn is_acceptable_verify_error(api_key: i16, error_code: i16) -> bool {
    if error_code == 0 {
        return true;
    }
    match api_key {
        0..=2 => error_code == 6, // Produce/Fetch/ListOffsets stub: NOT_LEADER_OR_FOLLOWER
        3 => error_code == 3,     // Metadata stub: UNKNOWN_TOPIC_OR_PARTITION
        // CreateTopics / DeleteTopics / DescribeConfigs / AlterConfigs / CreatePartitions stub
        19 | 20 | 32 | 33 | 37 => error_code == 41,
        42 | 47 => error_code == 69, // DeleteGroups / OffsetDelete: `test-group` does not exist
        _ => false,
    }
}

/// Analyze a response payload for the given request `(api_key, api_version)`.
pub fn analyze_response(
    api_key: i16,
    api_version: i16,
    request_correlation_id: i32,
    payload: &[u8],
) -> ResponseSummary {
    let frame_bytes = payload.len();
    let Some(correlation_bytes) = payload.first_chunk::<4>() else {
        return ResponseSummary {
            frame_bytes,
            correlation_id: 0,
            response_header_version: 0,
            correlation_match: false,
            primary_error_code: -1,
            details: vec!["payload shorter than correlation_id".into()],
            decode_note: Some("truncated response".into()),
        };
    };

    let correlation_id = i32::from_be_bytes(*correlation_bytes);
    // Header version comes from kafka-protocol's own per-response `HeaderVersion` impl, not the
    // gateway's table under test - otherwise a bug in the gateway's threshold would identically
    // mis-summarize its own responses and this tool would never catch it.
    let resp_hdr_ver =
        ApiKey::try_from(api_key).map_or(0, |key| key.response_header_version(api_version));
    let body_start = if resp_hdr_ver >= 1 {
        5 // correlation_id + empty tagged fields (0x00)
    } else {
        4
    };

    if payload.len() < body_start {
        return ResponseSummary {
            frame_bytes,
            correlation_id,
            response_header_version: resp_hdr_ver,
            correlation_match: correlation_id == request_correlation_id,
            primary_error_code: -1,
            details: vec![format!(
                "truncated after correlation (need {body_start} bytes)"
            )],
            decode_note: None,
        };
    }

    let body = &payload[body_start..];
    let mut details = Vec::new();
    let mut codes = Vec::new();
    let mut decode_note = None;

    if let Ok(code_bytes) = <[u8; 2]>::try_from(body) {
        let ec = i16::from_be_bytes(code_bytes);
        codes.push(ec);
        details.push(format!(
            "error-only body: error_code={ec} ({})",
            format_error_code(ec)
        ));
    } else {
        match decode_body(api_key, api_version, body, &mut details, &mut codes) {
            Ok(()) => {}
            Err(e) => {
                decode_note = Some(format!("schema decode failed: {e:#}"));
                details.push(format!("raw_body_hex={}", hex::encode(body)));
            }
        }
    }

    let primary_error_code = codes.iter().copied().filter(|&c| c != 0).max().unwrap_or(0);

    ResponseSummary {
        frame_bytes,
        correlation_id,
        response_header_version: resp_hdr_ver,
        correlation_match: correlation_id == request_correlation_id,
        primary_error_code,
        details,
        decode_note,
    }
}

fn optional_topic_name(name: Option<&kafka_protocol::messages::TopicName>) -> String {
    name.map_or_else(|| "<null>".into(), |n| n.0.as_str().to_string())
}

fn topic_name(name: &kafka_protocol::messages::TopicName) -> String {
    name.0.as_str().to_string()
}

fn decode_body(
    api_key: i16,
    api_version: i16,
    body: &[u8],
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let mut buf = Bytes::copy_from_slice(body);
    match api_key {
        18 => decode_api_versions(&mut buf, api_version, details, codes)?,
        3 => decode_metadata(&mut buf, api_version, details, codes)?,
        0 => decode_produce(&mut buf, api_version, details, codes)?,
        1 => decode_fetch(&mut buf, api_version, details, codes)?,
        2 => decode_list_offsets(&mut buf, api_version, details, codes)?,
        19 => decode_create_topics(&mut buf, api_version, details, codes)?,
        32 => decode_describe_configs(&mut buf, api_version, details, codes)?,
        33 => decode_alter_configs(&mut buf, api_version, details, codes)?,
        42 => decode_delete_groups(&mut buf, api_version, details, codes)?,
        // `kafka-protocol` 0.18 decodes up to v4. A v5 body has one more flag per log dir, so only
        // its codes are read.
        35 if api_version >= 5 => {
            let read = iggy_kafka_wire::describe_log_dirs::v5_error_codes(&buf)?;
            let (&top_level, log_dirs) = read.split_first().context("a v5 body has a code")?;
            codes.extend(&read);
            details.push(format!(
                "top_level.error_code={top_level} ({})",
                format_error_code(top_level)
            ));
            details.push(format!("log_dirs={}", log_dirs.len()));
            for (i, &code) in log_dirs.iter().enumerate().take(4) {
                details.push(format!(
                    "log_dirs[{i}]: ec={code} ({})",
                    format_error_code(code)
                ));
            }
        }
        35 => decode_describe_log_dirs(&mut buf, api_version, details, codes)?,
        47 => decode_offset_delete(&mut buf, api_version, details, codes)?,
        22 => decode_init_producer_id(&mut buf, api_version, details, codes)?,
        other => {
            details.push(format!("no schema decoder for api_key={other}"));
            if let Some(code_bytes) = body.first_chunk::<2>() {
                let ec = i16::from_be_bytes(*code_bytes);
                codes.push(ec);
                details.push(format!(
                    "body[0..2] as i16={ec} ({}) — may not be top-level error_code",
                    format_error_code(ec)
                ));
            }
        }
    }
    Ok(())
}

fn decode_api_versions(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    // A v5 response has the fields of v4, and `kafka-protocol` 0.18 decodes up to v4.
    let fields_version = if api_version == 5 { 4 } else { api_version };
    let resp = ApiVersionsResponse::decode(buf, fields_version)?;
    codes.push(resp.error_code);
    details.push(format!(
        "top_level.error_code={} ({})",
        resp.error_code,
        format_error_code(resp.error_code)
    ));
    details.push(format!("api_keys={}", resp.api_keys.len()));
    if api_version >= 1 {
        details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    }
    for (i, k) in resp.api_keys.iter().enumerate().take(8) {
        details.push(format!(
            "api_keys[{i}]: key={} min={} max={}",
            k.api_key, k.min_version, k.max_version
        ));
    }
    if resp.api_keys.len() > 8 {
        details.push(format!("… {} more api_keys", resp.api_keys.len() - 8));
    }
    Ok(())
}

fn decode_metadata(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = MetadataResponse::decode(buf, api_version)?;
    if api_version >= 3 {
        details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    }
    details.push(format!("brokers={}", resp.brokers.len()));
    if let Some(b) = resp.brokers.first() {
        details.push(format!(
            "brokers[0]: id={} host={} port={}",
            b.node_id.0, b.host, b.port
        ));
    }
    details.push(format!("topics={}", resp.topics.len()));
    for (i, t) in resp.topics.iter().enumerate().take(4) {
        codes.push(t.error_code);
        let name = optional_topic_name(t.name.as_ref());
        details.push(format!(
            "topics[{i}]: name={name} ec={} ({}) partitions={}",
            t.error_code,
            format_error_code(t.error_code),
            t.partitions.len()
        ));
    }
    if resp.topics.len() > 4 {
        details.push(format!("… {} more topics", resp.topics.len() - 4));
    }
    Ok(())
}

fn decode_produce(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = ProduceResponse::decode(buf, api_version)?;
    if api_version >= 1 {
        details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    }
    details.push(format!("topics={}", resp.responses.len()));
    for (ti, topic) in resp.responses.iter().enumerate().take(4) {
        let name = topic_name(&topic.name);
        details.push(format!(
            "topics[{ti}]: name={name} partitions={}",
            topic.partition_responses.len()
        ));
        for (pi, p) in topic.partition_responses.iter().enumerate().take(4) {
            codes.push(p.error_code);
            details.push(format!(
                "  partitions[{pi}]: index={} ec={} ({}) offset={}",
                p.index,
                p.error_code,
                format_error_code(p.error_code),
                p.base_offset
            ));
        }
    }
    Ok(())
}

fn decode_fetch(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = FetchResponse::decode(buf, api_version)?;
    if api_version >= 1 {
        details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    }
    if api_version >= 7 {
        codes.push(resp.error_code);
        details.push(format!(
            "top_level.error_code={} ({}) session_id={}",
            resp.error_code,
            format_error_code(resp.error_code),
            resp.session_id
        ));
    }
    details.push(format!("topics={}", resp.responses.len()));
    for (ti, topic) in resp.responses.iter().enumerate().take(4) {
        let name = topic_name(&topic.topic);
        details.push(format!(
            "topics[{ti}]: name={name} partitions={}",
            topic.partitions.len()
        ));
        for (pi, p) in topic.partitions.iter().enumerate().take(4) {
            codes.push(p.error_code);
            details.push(format!(
                "  partitions[{pi}]: index={} ec={} ({}) hw={}",
                p.partition_index,
                p.error_code,
                format_error_code(p.error_code),
                p.high_watermark
            ));
        }
    }
    Ok(())
}

fn decode_list_offsets(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = ListOffsetsResponse::decode(buf, api_version)?;
    if api_version >= 2 {
        details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    }
    details.push(format!("topics={}", resp.topics.len()));
    for (ti, topic) in resp.topics.iter().enumerate().take(4) {
        let name = topic_name(&topic.name);
        details.push(format!(
            "topics[{ti}]: name={name} partitions={}",
            topic.partitions.len()
        ));
        for (pi, p) in topic.partitions.iter().enumerate().take(4) {
            codes.push(p.error_code);
            details.push(format!(
                "  partitions[{pi}]: index={} ec={} ({}) offset={}",
                p.partition_index,
                p.error_code,
                format_error_code(p.error_code),
                p.offset
            ));
        }
    }
    Ok(())
}

fn decode_create_topics(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = CreateTopicsResponse::decode(buf, api_version)?;
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!("topics={}", resp.topics.len()));
    for (i, t) in resp.topics.iter().enumerate().take(4) {
        codes.push(t.error_code);
        let name = topic_name(&t.name);
        details.push(format!(
            "topics[{i}]: name={name} ec={} ({})",
            t.error_code,
            format_error_code(t.error_code)
        ));
    }
    Ok(())
}

fn decode_describe_configs(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = DescribeConfigsResponse::decode(buf, api_version)?;
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!("results={}", resp.results.len()));
    for (i, result) in resp.results.iter().enumerate().take(4) {
        codes.push(result.error_code);
        details.push(format!(
            "results[{i}]: type={} name={} ec={} ({}) configs={}",
            result.resource_type,
            result.resource_name,
            result.error_code,
            format_error_code(result.error_code),
            result.configs.len()
        ));
    }
    Ok(())
}

fn decode_alter_configs(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = AlterConfigsResponse::decode(buf, api_version)?;
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!("responses={}", resp.responses.len()));
    for (i, response) in resp.responses.iter().enumerate().take(4) {
        codes.push(response.error_code);
        details.push(format!(
            "responses[{i}]: type={} name={} ec={} ({})",
            response.resource_type,
            response.resource_name,
            response.error_code,
            format_error_code(response.error_code)
        ));
    }
    Ok(())
}

fn decode_delete_groups(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = DeleteGroupsResponse::decode(buf, api_version)?;
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!("results={}", resp.results.len()));
    for (i, result) in resp.results.iter().enumerate().take(4) {
        codes.push(result.error_code);
        details.push(format!(
            "results[{i}]: group={} ec={} ({})",
            result.group_id.0,
            result.error_code,
            format_error_code(result.error_code)
        ));
    }
    Ok(())
}

fn decode_describe_log_dirs(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = DescribeLogDirsResponse::decode(buf, api_version)?;
    codes.push(resp.error_code);
    details.push(format!(
        "top_level.error_code={} ({})",
        resp.error_code,
        format_error_code(resp.error_code)
    ));
    details.push(format!("log_dirs={}", resp.results.len()));
    for (i, result) in resp.results.iter().enumerate().take(4) {
        codes.push(result.error_code);
        let partitions: usize = result
            .topics
            .iter()
            .map(|topic| topic.partitions.len())
            .sum();
        details.push(format!(
            "log_dirs[{i}]: dir={} ec={} ({}) topics={} partitions={partitions}",
            result.log_dir,
            result.error_code,
            format_error_code(result.error_code),
            result.topics.len()
        ));
    }
    Ok(())
}

fn decode_offset_delete(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = OffsetDeleteResponse::decode(buf, api_version)?;

    codes.push(resp.error_code);
    details.push(format!(
        "top_level.error_code={} ({})",
        resp.error_code,
        format_error_code(resp.error_code)
    ));
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!("topics={}", resp.topics.len()));
    for (ti, topic) in resp.topics.iter().enumerate().take(4) {
        details.push(format!(
            "topics[{ti}]: name={} partitions={}",
            topic_name(&topic.name),
            topic.partitions.len()
        ));
        for (pi, p) in topic.partitions.iter().enumerate().take(4) {
            codes.push(p.error_code);
            details.push(format!(
                "  partitions[{pi}]: index={} ec={} ({})",
                p.partition_index,
                p.error_code,
                format_error_code(p.error_code)
            ));
        }
    }
    Ok(())
}

fn decode_init_producer_id(
    buf: &mut Bytes,
    api_version: i16,
    details: &mut Vec<String>,
    codes: &mut Vec<i16>,
) -> anyhow::Result<()> {
    let resp = InitProducerIdResponse::decode(buf, api_version)?;
    codes.push(resp.error_code);
    details.push(format!("throttle_time_ms={}", resp.throttle_time_ms));
    details.push(format!(
        "top_level.error_code={} ({})",
        resp.error_code,
        format_error_code(resp.error_code)
    ));
    details.push(format!(
        "producer_id={} producer_epoch={}",
        resp.producer_id.0, resp.producer_epoch
    ));
    Ok(())
}

const fn format_error_code(code: i16) -> &'static str {
    match code {
        0 => "NONE",
        1 => "OFFSET_OUT_OF_RANGE",
        2 => "CORRUPT_MESSAGE",
        3 => "UNKNOWN_TOPIC_OR_PARTITION",
        6 => "NOT_LEADER_OR_FOLLOWER",
        35 => "UNSUPPORTED_VERSION",
        36 => "TOPIC_ALREADY_EXISTS",
        37 => "INVALID_PARTITIONS",
        38 => "INVALID_REPLICATION_FACTOR",
        41 => "NOT_CONTROLLER",
        42 => "INVALID_REQUEST",
        68 => "NON_EMPTY_GROUP",
        69 => "GROUP_ID_NOT_FOUND",
        -1 => "UNKNOWN",
        _ => "OTHER",
    }
}
