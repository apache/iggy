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

//! `DescribeLogDirs` (API key 35).
//!
//! Answers one log directory, [`LOG_DIR`], that holds every partition Metadata lists, with the
//! bytes that Iggy stores for each. kminion sums these sizes into its topic and broker size
//! metrics, and `kafka-log-dirs.sh --describe` prints them.
//!
//! Metadata names every gateway as a replica of every partition, so every gateway reports every
//! partition. A tool that sums over brokers, as kminion does, counts each partition once per
//! gateway, which is how it counts the replicas of a Kafka partition too.
//!
//! - Null `Topics` asks for every topic. Named topics get only the requested partitions that
//!   exist. A topic or partition that does not exist, or that the bridge user may not read, is
//!   left out, as Kafka leaves out a partition that the broker holds no replica of.
//! - The log directory carries the error of a failed Iggy call, and then no topics. kminion
//!   then drops every topic size of the scrape, rather than report partial sums.
//! - `OffsetLag` is 0 and `IsFutureKey` false: Iggy moves no replica between directories.
//!   `TotalBytes` and `UsableBytes` (v4+) are -1, unknown, as the schema default.
//!
//! Kafka asks for `DESCRIBE` on the cluster. When a listener names principals, a principal
//! without Iggy's `read_servers` or `manage_servers` gets no log directories, and from v3 the
//! top-level `CLUSTER_AUTHORIZATION_FAILED` (31), as `KafkaApis.handleDescribeLogDirsRequest`
//! answers.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use iggy_kafka_wire::describe_log_dirs;
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::{DescribeLogDirsResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::{BridgeError, IggyBridge};
use crate::error::Result;
use crate::protocol::api::{
    API_KEY_DESCRIBE_LOG_DIRS, ApiVersionRange, ERROR_CLUSTER_AUTHORIZATION_FAILED,
    ERROR_INVALID_REQUEST, ERROR_INVALID_TOPIC_EXCEPTION, ERROR_KAFKA_STORAGE_ERROR, ERROR_NONE,
    ERROR_TOPIC_AUTHORIZATION_FAILED, ERROR_UNKNOWN_TOPIC_OR_PARTITION, ERROR_UNSUPPORTED_VERSION,
    GatewayState, HandleOutcome, REQUEST_DEADLINE, is_supported_version,
};
use crate::protocol::handlers::{respond_or_close, unsupported_version_response};

pub const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_DESCRIBE_LOG_DIRS,
    min_version: 1,
    max_version: 5,
};

/// The one log directory of a gateway. Kafka names an absolute path. Iggy keeps its own data
/// layout, so this is a label for the storage behind the gateway, not a path on its host.
pub const LOG_DIR: &str = "/iggy";

/// Upper bounds of the bytes that one entry adds to a response, at the widest version: a topic
/// adds its name, its length and the array overheads, and a partition its four fixed fields
/// and a tagged-field count.
const RESPONSE_BYTES_OVERHEAD: usize = 64;
const RESPONSE_BYTES_PER_TOPIC: usize = 16;
const RESPONSE_BYTES_PER_PARTITION: usize = 22;

pub async fn handle(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    if !is_supported_version(API_KEY_DESCRIBE_LOG_DIRS, api_version) {
        return unsupported_version_response(API_KEY_DESCRIBE_LOG_DIRS, api_version, |version| {
            encode_error_response(version, ERROR_UNSUPPORTED_VERSION)
        });
    }
    let request = match describe_log_dirs::decode_request(api_version, body) {
        Ok(request) => request,
        Err(error) => {
            // debug!, not warn!: attacker-controlled, not operator-actionable.
            tracing::debug!(%error, api_version, "Failed to decode DescribeLogDirs request");
            return respond_or_close(
                encode_error_response(api_version, ERROR_INVALID_REQUEST),
                "DescribeLogDirs",
            );
        }
    };
    if !may_describe_cluster(principal) {
        return respond_or_close(
            encode_error_response(api_version, ERROR_CLUSTER_AUTHORIZATION_FAILED),
            "DescribeLogDirs",
        );
    }
    let log_dir = match &state.bridge {
        Some(bridge) => describe(bridge, request.topics, state.max_frame_size).await,
        None => LogDir::default(),
    };
    respond_or_close(encode_response(api_version, log_dir), "DescribeLogDirs")
}

/// Whether `principal` may describe the cluster. `None` means no listener of this gateway names
/// principals, and `ANONYMOUS` comes from a listener that authenticates no one: both may, as on a
/// Kafka cluster without an authorizer.
///
/// Iggy's `read_servers`, or `manage_servers` which implies it, is the cluster `DESCRIBE` that
/// `DescribeAcls` shows (`docs/ACL_MAPPING.md`).
fn may_describe_cluster(principal: Option<&AuthenticatedPrincipal>) -> bool {
    let Some(principal) = principal.filter(|principal| !principal.is_anonymous()) else {
        return true;
    };
    if !principal.permissions_known {
        tracing::warn!(
            principal = %principal.username,
            "DescribeLogDirs asked on a connection whose permissions were never read; denying"
        );
        return false;
    }
    principal.permissions.read_servers
}

/// What the one log directory holds: the bytes of each partition by topic, or the error that
/// kept them from being read.
#[derive(Debug, Default, PartialEq, Eq)]
struct LogDir {
    error_code: i16,
    topics: BTreeMap<String, Vec<(u32, u64)>>,
}

/// The partitions that one requested topic names. `None` asks for all of them.
type Wanted = Option<BTreeSet<u32>>;

async fn describe(
    bridge: &IggyBridge,
    requested: Option<Vec<DescribableLogDirTopic>>,
    max_frame_size: usize,
) -> LogDir {
    match tokio::time::timeout(REQUEST_DEADLINE, read(bridge, requested)).await {
        Ok(Ok(topics)) => LogDir {
            error_code: ERROR_NONE,
            topics: fit_frame(topics, max_frame_size),
        },
        // KAFKA_STORAGE_ERROR, as Kafka answers for a log directory it cannot read.
        Ok(Err(error)) => {
            tracing::warn!(%error, "DescribeLogDirs could not read the partition sizes from Iggy");
            LogDir {
                error_code: ERROR_KAFKA_STORAGE_ERROR,
                topics: BTreeMap::new(),
            }
        }
        Err(_elapsed) => {
            tracing::warn!(
                deadline_secs = REQUEST_DEADLINE.as_secs(),
                "DescribeLogDirs exceeded its deadline reading partition sizes from Iggy"
            );
            LogDir {
                error_code: ERROR_KAFKA_STORAGE_ERROR,
                topics: BTreeMap::new(),
            }
        }
    }
}

async fn read(
    bridge: &IggyBridge,
    requested: Option<Vec<DescribableLogDirTopic>>,
) -> std::result::Result<BTreeMap<String, Vec<(u32, u64)>>, BridgeError> {
    let wanted = match requested {
        Some(topics) => requested_topics(topics),
        None => bridge
            .list_kafka_topics()
            .await?
            .into_iter()
            .map(|topic| (topic.kafka_topic, None))
            .collect(),
    };
    let mut sizes = BTreeMap::new();
    for (name, partitions) in wanted {
        let details = match bridge.get_kafka_topic(&name).await {
            Ok(Some(details)) => details,
            Ok(None) => continue,
            Err(error) if leaves_topic_out(&error) => {
                tracing::debug!(%error, topic = %name, "DescribeLogDirs leaves out a topic");
                continue;
            }
            Err(error) => return Err(error),
        };
        let found: Vec<(u32, u64)> = details
            .partitions
            .iter()
            .filter(|partition| {
                partitions
                    .as_ref()
                    .is_none_or(|wanted| wanted.contains(&partition.id))
            })
            .map(|partition| (partition.id, partition.size.as_bytes_u64()))
            .collect();
        if !found.is_empty() {
            sizes.insert(name, found);
        }
    }
    Ok(sizes)
}

/// The requested topics, each named once, with the union of the partitions each entry names.
/// A negative partition index names no partition.
fn requested_topics(topics: Vec<DescribableLogDirTopic>) -> BTreeMap<String, Wanted> {
    let mut wanted: BTreeMap<String, Wanted> = BTreeMap::new();
    for topic in topics {
        let partitions = topic
            .partitions
            .iter()
            .filter_map(|&partition| u32::try_from(partition).ok());
        match wanted.entry(topic.topic.0.to_string()) {
            Entry::Vacant(entry) => {
                entry.insert(Some(partitions.collect()));
            }
            Entry::Occupied(mut entry) => {
                if let Some(known) = entry.get_mut() {
                    known.extend(partitions);
                }
            }
        }
    }
    wanted
}

/// Whether `error` concerns only the one topic: a name Kafka refuses, a topic that does not
/// exist, or one that the bridge user may not read. Anything else fails the log directory.
const fn leaves_topic_out(error: &BridgeError) -> bool {
    matches!(
        error.to_kafka_error_code(),
        ERROR_UNKNOWN_TOPIC_OR_PARTITION
            | ERROR_INVALID_TOPIC_EXCEPTION
            | ERROR_TOPIC_AUTHORIZATION_FAILED
    )
}

/// Keeps whole topics, in name order, while the response fits `max_frame_size`. The size of an
/// all-topics answer follows the catalog, which the client cannot shrink, so a truncated answer
/// is the one that still serves, as in Metadata.
fn fit_frame(
    mut topics: BTreeMap<String, Vec<(u32, u64)>>,
    max_frame_size: usize,
) -> BTreeMap<String, Vec<(u32, u64)>> {
    let mut bytes = RESPONSE_BYTES_OVERHEAD;
    let mut cut = None;
    for (name, partitions) in &topics {
        bytes = bytes
            .saturating_add(RESPONSE_BYTES_PER_TOPIC + name.len())
            .saturating_add(
                partitions
                    .len()
                    .saturating_mul(RESPONSE_BYTES_PER_PARTITION),
            );
        if bytes > max_frame_size {
            cut = Some(name.clone());
            break;
        }
    }
    if let Some(first_left_out) = cut {
        let left_out = topics.split_off(&first_left_out);
        tracing::warn!(
            kept_topics = topics.len(),
            left_out_topics = left_out.len(),
            max_frame_size,
            "DescribeLogDirs response would exceed max_frame_size; truncating"
        );
    }
    topics
}

fn encode_response(version: i16, log_dir: LogDir) -> Result<Bytes> {
    let topics = log_dir
        .topics
        .into_iter()
        .map(|(name, partitions)| {
            DescribeLogDirsTopic::default()
                .with_name(TopicName(StrBytes::from_string(name)))
                .with_partitions(
                    partitions
                        .into_iter()
                        .map(|(partition, size)| {
                            DescribeLogDirsPartition::default()
                                .with_partition_index(i32::try_from(partition).unwrap_or(i32::MAX))
                                .with_partition_size(i64::try_from(size).unwrap_or(i64::MAX))
                        })
                        .collect(),
                )
        })
        .collect();
    let result = DescribeLogDirsResult::default()
        .with_error_code(log_dir.error_code)
        .with_log_dir(StrBytes::from_static_str(LOG_DIR))
        .with_topics(topics);
    let response = DescribeLogDirsResponse::default().with_results(vec![result]);
    describe_log_dirs::encode_response(version, &response).map_err(Into::into)
}

/// A response with no log directories. The error code goes on the wire from v3, where the
/// schema has the field. Before that, the empty list is the whole answer, as in Kafka.
///
/// # Errors
///
/// Returns an error when the response cannot be encoded at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> Result<Bytes> {
    let response = DescribeLogDirsResponse::default().with_error_code(error_code);
    describe_log_dirs::encode_response(version, &response).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::DescribeLogDirsResponse as Response;
    use kafka_protocol::protocol::Decodable;

    use super::*;

    fn requested(name: &str, partitions: &[i32]) -> DescribableLogDirTopic {
        DescribableLogDirTopic::default()
            .with_topic(TopicName(StrBytes::from_string(name.to_string())))
            .with_partitions(partitions.to_vec())
    }

    fn decode(version: i16, body: Bytes) -> Response {
        let mut body = body;
        // kafka-protocol decodes up to v4. v5 adds one byte per log directory, so a test reads
        // the v4 encoding and checks v5 by length.
        Response::decode(&mut body, version.min(4)).expect("decodes")
    }

    fn log_dir() -> LogDir {
        LogDir {
            error_code: ERROR_NONE,
            topics: BTreeMap::from([
                ("a".to_string(), vec![(0, 10), (1, 0)]),
                ("b".to_string(), vec![(0, 7)]),
            ]),
        }
    }

    #[test]
    fn given_every_version_when_encoding_a_log_dir_should_carry_its_partition_sizes() {
        for version in RANGE.min_version..=4 {
            let response = decode(
                version,
                encode_response(version, log_dir()).expect("encodes"),
            );
            assert_eq!(response.results.len(), 1, "v{version}");
            let result = &response.results[0];
            assert_eq!(result.error_code, ERROR_NONE);
            assert_eq!(result.log_dir.as_str(), LOG_DIR);
            let sizes: Vec<(&str, i32, i64)> = result
                .topics
                .iter()
                .flat_map(|topic| {
                    topic.partitions.iter().map(|partition| {
                        (
                            topic.name.0.as_str(),
                            partition.partition_index,
                            partition.partition_size,
                        )
                    })
                })
                .collect();
            assert_eq!(sizes, vec![("a", 0, 10), ("a", 1, 0), ("b", 0, 7)]);
            if version >= 4 {
                assert_eq!((result.total_bytes, result.usable_bytes), (-1, -1));
            }
        }
        let v4 = encode_response(4, log_dir()).expect("v4");
        let v5 = encode_response(5, log_dir()).expect("v5");
        assert_eq!(
            v5.len(),
            v4.len() + 1,
            "one IsCordoned byte for the one log dir"
        );
    }

    #[test]
    fn given_an_error_response_when_encoded_should_carry_the_code_from_v3() {
        for version in RANGE.min_version..=4 {
            let response = decode(
                version,
                encode_error_response(version, ERROR_CLUSTER_AUTHORIZATION_FAILED)
                    .expect("encodes"),
            );
            assert_eq!(response.results, Vec::new());
            let expected = if version >= 3 {
                ERROR_CLUSTER_AUTHORIZATION_FAILED
            } else {
                ERROR_NONE
            };
            assert_eq!(response.error_code, expected, "v{version}");
        }
        assert!(encode_error_response(5, ERROR_CLUSTER_AUTHORIZATION_FAILED).is_ok());
    }

    #[test]
    fn given_repeated_topics_when_requested_should_merge_their_partitions() {
        let wanted = requested_topics(vec![
            requested("a", &[0, 2]),
            requested("b", &[]),
            requested("a", &[1, 2, -1]),
        ]);
        assert_eq!(
            wanted,
            BTreeMap::from([
                ("a".to_string(), Some(BTreeSet::from([0, 1, 2]))),
                ("b".to_string(), Some(BTreeSet::new())),
            ])
        );
    }

    #[test]
    fn given_a_catalog_past_the_frame_when_fitting_should_keep_whole_topics_in_name_order() {
        let topics = BTreeMap::from([
            ("a".to_string(), vec![(0, 1); 10]),
            ("b".to_string(), vec![(0, 1); 10]),
            ("c".to_string(), vec![(0, 1); 10]),
        ]);
        let one_topic = RESPONSE_BYTES_OVERHEAD
            + RESPONSE_BYTES_PER_TOPIC
            + 1
            + 10 * RESPONSE_BYTES_PER_PARTITION;
        let kept = fit_frame(topics.clone(), one_topic * 2 - RESPONSE_BYTES_OVERHEAD);
        assert_eq!(kept.keys().collect::<Vec<_>>(), vec!["a", "b"]);
        assert_eq!(fit_frame(topics.clone(), usize::MAX), topics);
    }

    #[test]
    fn given_no_principals_or_an_anonymous_one_when_checking_should_allow() {
        assert!(may_describe_cluster(None));
        assert!(may_describe_cluster(Some(
            &AuthenticatedPrincipal::anonymous()
        )));
    }

    #[test]
    fn given_a_principal_when_checking_should_ask_for_read_servers() {
        let mut principal = AuthenticatedPrincipal::anonymous();
        principal.username = "alice".to_string();
        assert!(!may_describe_cluster(Some(&principal)));
        principal.permissions.read_servers = true;
        assert!(may_describe_cluster(Some(&principal)));
        principal.permissions_known = false;
        assert!(!may_describe_cluster(Some(&principal)));
    }
}
