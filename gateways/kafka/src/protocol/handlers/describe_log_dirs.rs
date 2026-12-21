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
//! The replica list that Metadata gives a partition names as many replicas as the replication
//! factor of its topic. But every gateway reads the same Iggy and reports every partition. So a
//! tool that sums over brokers, as kminion does, reports the Iggy size of a topic times the
//! number of gateways, whatever the replication factor. Kafka's sum is the size times the factor.
//!
//! - Null `Topics` asks for every topic. Named topics get only the requested partitions that
//!   exist. A topic or partition that does not exist, or that the bridge user may not read, is
//!   left out, as Kafka leaves out a partition that the broker holds no replica of.
//! - The log directory carries the error of a failed Iggy call, and then no topics. kminion
//!   then drops every topic size of the scrape, rather than report partial sums. A name that
//!   can name a shadow topic fails it the same way until the gateway has read Iggy's shadows.
//! - `OffsetLag` is 0 and `IsFutureKey` false: Iggy moves no replica between directories.
//!   `TotalBytes` and `UsableBytes` (v4+) are -1, unknown, as the schema default.
//!
//! Kafka asks for `DESCRIBE` on the cluster. When a listener names principals, a principal
//! without Iggy's `read_servers` or `manage_servers` gets no log directories, and from v3 the
//! top-level `CLUSTER_AUTHORIZATION_FAILED` (31), as `KafkaApis.handleDescribeLogDirsRequest`
//! answers.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use futures::future;
use futures::stream::{self, StreamExt, TryStreamExt};
use iggy_kafka_wire::describe_log_dirs;
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::{DescribeLogDirsResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::iggy_bridge::LISTING_CALLS;
use crate::bridge::{BridgeError, IggyBridge};
use crate::error::Result;
use crate::protocol::api::{
    API_KEY_DESCRIBE_LOG_DIRS, ApiVersionRange, ERROR_CLUSTER_AUTHORIZATION_FAILED,
    ERROR_INVALID_TOPIC_EXCEPTION, ERROR_KAFKA_STORAGE_ERROR, ERROR_NONE,
    ERROR_TOPIC_AUTHORIZATION_FAILED, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState,
    HandleOutcome, REQUEST_DEADLINE,
};
use crate::protocol::handlers::{decode_request, respond_or_close};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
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

/// Answers one `DescribeLogDirs` request: the bytes that Iggy stores for each partition.
///
/// A `principal` needs Iggy's `read_servers`. An anonymous one, or `None` on a listener that
/// authenticates no one, is not checked.
pub async fn handle(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    let decoded = decode_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        api_version,
        body,
        |version, body| describe_log_dirs::decode_request(version, body).map_err(Into::into),
        encode_error_response,
        "DescribeLogDirs",
    );
    let request = match decoded {
        Ok(request) => request,
        Err(outcome) => return outcome,
    };
    if !may_describe_cluster(principal) {
        return respond_or_close(
            encode_error_response(api_version, ERROR_CLUSTER_AUTHORIZATION_FAILED),
            "DescribeLogDirs",
        );
    }
    let log_dir = match &state.bridge {
        Some(bridge) => describe(bridge, request.topics, state.max_frame_size).await,
        None => log_dir(ERROR_NONE, Vec::new()),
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

/// The partitions that one requested topic names. `None` asks for all of them.
type Wanted = Option<BTreeSet<u32>>;

/// The log directory with the partitions that `requested` names, or with the error that kept
/// them from being read.
async fn describe(
    bridge: &IggyBridge,
    requested: Option<Vec<DescribableLogDirTopic>>,
    max_frame_size: usize,
) -> DescribeLogDirsResult {
    let read = tokio::time::timeout(REQUEST_DEADLINE, read(bridge, requested))
        .await
        .unwrap_or(Err(BridgeError::Timeout));
    match read {
        Ok(topics) => log_dir(ERROR_NONE, fit_frame(topics, max_frame_size)),
        // KAFKA_STORAGE_ERROR, as Kafka answers for a log directory it cannot read.
        Err(error) => {
            tracing::warn!(%error, "DescribeLogDirs could not read the partition sizes from Iggy");
            log_dir(ERROR_KAFKA_STORAGE_ERROR, Vec::new())
        }
    }
}

/// The requested partitions that exist, with their sizes, in topic name order.
async fn read(
    bridge: &IggyBridge,
    requested: Option<Vec<DescribableLogDirTopic>>,
) -> std::result::Result<Vec<DescribeLogDirsTopic>, BridgeError> {
    let wanted = match requested {
        Some(topics) => requested_topics(topics),
        None => bridge
            .list_kafka_topics()
            .await?
            .into_iter()
            .map(|topic| (topic.kafka_topic, None))
            .collect(),
    };
    let mut topics: Vec<DescribeLogDirsTopic> = stream::iter(wanted)
        .map(|(name, partitions)| read_topic(bridge, name, partitions))
        .buffer_unordered(LISTING_CALLS)
        .try_filter_map(future::ok)
        .try_collect()
        .await?;
    topics.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    Ok(topics)
}

/// The partitions of topic `name` that `wanted` names, with their sizes. `None` when it holds
/// none of them, or when [`leaves_topic_out`] leaves it out.
async fn read_topic(
    bridge: &IggyBridge,
    name: String,
    wanted: Wanted,
) -> std::result::Result<Option<DescribeLogDirsTopic>, BridgeError> {
    // By the shadows the bridge last saw, so a shadow costs no read of its whole stream.
    let read = match bridge.topic_target(&name) {
        Ok(target) => bridge.get_topic(&target).await,
        Err(error) => Err(error),
    };
    let details = match read {
        Ok(Some(details)) => details,
        Ok(None) => return Ok(None),
        Err(error) if leaves_topic_out(&error) => {
            tracing::debug!(%error, topic = %name, "DescribeLogDirs leaves out a topic");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let partitions: Vec<DescribeLogDirsPartition> = details
        .partitions
        .iter()
        .filter(|partition| {
            wanted
                .as_ref()
                .is_none_or(|wanted| wanted.contains(&partition.id))
        })
        .map(|partition| {
            DescribeLogDirsPartition::default()
                .with_partition_index(i32::try_from(partition.id).unwrap_or(i32::MAX))
                .with_partition_size(
                    i64::try_from(partition.size.as_bytes_u64()).unwrap_or(i64::MAX),
                )
        })
        .collect();
    Ok((!partitions.is_empty()).then(|| {
        DescribeLogDirsTopic::default()
            .with_name(TopicName(StrBytes::from_string(name)))
            .with_partitions(partitions)
    }))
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
        wanted
            .entry(topic.topic.0.to_string())
            .or_default()
            .get_or_insert_default()
            .extend(partitions);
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
    mut topics: Vec<DescribeLogDirsTopic>,
    max_frame_size: usize,
) -> Vec<DescribeLogDirsTopic> {
    let mut bytes = RESPONSE_BYTES_OVERHEAD;
    let kept = topics
        .iter()
        .take_while(|topic| {
            bytes = bytes
                .saturating_add(RESPONSE_BYTES_PER_TOPIC + topic.name.0.len())
                .saturating_add(
                    topic
                        .partitions
                        .len()
                        .saturating_mul(RESPONSE_BYTES_PER_PARTITION),
                );
            bytes <= max_frame_size
        })
        .count();
    if kept < topics.len() {
        tracing::warn!(
            kept_topics = kept,
            left_out_topics = topics.len() - kept,
            max_frame_size,
            "DescribeLogDirs response would exceed max_frame_size; truncating"
        );
        topics.truncate(kept);
    }
    topics
}

/// The one log directory of this gateway, holding `topics`.
fn log_dir(error_code: i16, topics: Vec<DescribeLogDirsTopic>) -> DescribeLogDirsResult {
    DescribeLogDirsResult::default()
        .with_error_code(error_code)
        .with_log_dir(StrBytes::from_static_str(LOG_DIR))
        .with_topics(topics)
}

fn encode_response(version: i16, log_dir: DescribeLogDirsResult) -> Result<Bytes> {
    let response = DescribeLogDirsResponse::default().with_results(vec![log_dir]);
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
    use kafka_protocol::protocol::Decodable;

    use super::*;

    fn requested(name: &str, partitions: &[i32]) -> DescribableLogDirTopic {
        DescribableLogDirTopic::default()
            .with_topic(TopicName(StrBytes::from_string(name.to_string())))
            .with_partitions(partitions.to_vec())
    }

    fn topic(name: &str, sizes: &[(i32, i64)]) -> DescribeLogDirsTopic {
        DescribeLogDirsTopic::default()
            .with_name(TopicName(StrBytes::from_string(name.to_string())))
            .with_partitions(
                sizes
                    .iter()
                    .map(|&(partition, size)| {
                        DescribeLogDirsPartition::default()
                            .with_partition_index(partition)
                            .with_partition_size(size)
                    })
                    .collect(),
            )
    }

    fn decode(version: i16, body: Bytes) -> DescribeLogDirsResponse {
        let mut body = body;
        // kafka-protocol decodes up to v4. v5 adds one byte per log directory, so a test reads
        // the v4 encoding and checks v5 by length.
        DescribeLogDirsResponse::decode(&mut body, version.min(4)).expect("decodes")
    }

    fn log_dir_of_two_topics() -> DescribeLogDirsResult {
        log_dir(
            ERROR_NONE,
            vec![topic("a", &[(0, 10), (1, 0)]), topic("b", &[(0, 7)])],
        )
    }

    #[test]
    fn given_every_version_when_encoding_a_log_dir_should_carry_its_partition_sizes() {
        for version in RANGE.min_version..=4 {
            let response = decode(
                version,
                encode_response(version, log_dir_of_two_topics()).expect("encodes"),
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
        let v4 = encode_response(4, log_dir_of_two_topics()).expect("v4");
        let v5 = encode_response(5, log_dir_of_two_topics()).expect("v5");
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
        let v5 = encode_error_response(5, ERROR_CLUSTER_AUTHORIZATION_FAILED).expect("v5");
        assert_eq!(
            describe_log_dirs::v5_error_codes(&v5).expect("a v5 body walks"),
            vec![ERROR_CLUSTER_AUTHORIZATION_FAILED]
        );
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
        let topics = vec![
            topic("a", &[(0, 1); 10]),
            topic("b", &[(0, 1); 10]),
            topic("c", &[(0, 1); 10]),
        ];
        let one_topic = RESPONSE_BYTES_OVERHEAD
            + RESPONSE_BYTES_PER_TOPIC
            + 1
            + 10 * RESPONSE_BYTES_PER_PARTITION;
        let kept = fit_frame(topics.clone(), one_topic * 2 - RESPONSE_BYTES_OVERHEAD);
        let names: Vec<&str> = kept.iter().map(|topic| topic.name.0.as_str()).collect();
        assert_eq!(names, vec!["a", "b"]);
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
