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

//! Metadata (API key 3).

use std::sync::Arc;

use bytes::Bytes;
use iggy_common::MAX_REPLICATION_FACTOR;
use iggy_kafka_wire::KafkaWireError;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{BrokerId, MetadataResponse, TopicName};
use kafka_protocol::protocol::{Encodable, StrBytes};

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::IggyBridge;
use crate::bridge::topic_map::is_valid_kafka_topic_name;
use crate::cluster_id::ClusterId;
use crate::coordinator::Placement;
use crate::error::Result;
use crate::protocol::api::{
    API_KEY_METADATA, ApiVersionRange, BrokerAdvertise, Brokers, ConnectionState, DEFAULT_NODE_ID,
    ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE, ERROR_REQUEST_TIMED_OUT,
    ERROR_TOPIC_AUTHORIZATION_FAILED, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState,
    HandleOutcome, NO_CONTROLLER_ID, REQUEST_DEADLINE, is_supported_version, supported_max_version,
};
use crate::protocol::auto_topic_creation::is_internal_topic_name;
use crate::protocol::bounds_guard::validate_metadata_shape;
use crate::protocol::dedup::dedup_first_seen;
use crate::protocol::handlers::{decode_metadata_guarded, encode_message, respond_or_close};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_METADATA,
    min_version: 0,
    max_version: 9,
};

/// Above this many partition replicas in a response, each partition counted once for each replica
/// it lists, `encode_real_response` runs on a blocking-pool thread instead of inline (see the
/// call site). Conservative relative to the one measured data point available (20-54ms at
/// 131,000 partitions of one replica) rather than a profiled threshold - tune with a real
/// benchmark if it proves too high or too low in practice.
const BLOCKING_ENCODE_REPLICA_THRESHOLD: u64 = 20_000;

/// Answers one `Metadata` request: the brokers of this listener, and the named topics or all of
/// them.
///
/// With auto topic creation on, and allowed by the request, it starts creating each missing topic,
/// which a `principal` without Iggy's `manage_topics` is refused.
pub async fn handle(
    state: &GatewayState,
    connection: &ConnectionState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    if !is_supported_version(API_KEY_METADATA, api_version) {
        // Clamping the response to the supported max leaves a body the client parses at its own
        // (unsupported) version, so UNSUPPORTED_VERSION never survives. Clients that skip
        // ApiVersions get a naked close instead.
        tracing::warn!(
            api_version,
            max_supported = supported_max_version(API_KEY_METADATA),
            "Metadata version unsupported; closing connection"
        );
        return HandleOutcome::Close;
    }

    let Some(bridge) = &state.bridge else {
        return stub_response(state, connection, api_version, body);
    };

    let (requested, allow_auto_topic_creation) =
        match decode_requested_topics(api_version, body, state.max_frame_size) {
            Ok(requested) => requested,
            Err(error) => {
                tracing::debug!(
                    %error,
                    api_version,
                    "Failed to decode Metadata request; closing connection"
                );
                return HandleOutcome::Close;
            }
        };

    let per_partition_bytes = template_partition_bytes(api_version);

    let results = match requested {
        None => match tokio::time::timeout(REQUEST_DEADLINE, bridge.list_kafka_topics()).await {
            Ok(Ok(topics)) => {
                let results: Vec<TopicResult> = topics.into_iter().map(found_result).collect();
                truncate_all_topics_to_frame_budget(
                    results,
                    state.max_frame_size,
                    per_partition_bytes,
                )
            }
            Ok(Err(error)) => {
                // Same "no top-level error field" constraint as a decode failure: there is no
                // way to answer "the bridge itself is unreachable" for an all-topics request
                // that doesn't also falsely claim zero topics exist.
                tracing::warn!(%error, "Failed to list Kafka topics from the Iggy bridge; closing connection");
                return HandleOutcome::Close;
            }
            Err(_elapsed) => {
                // No per-name cap to answer against here (this is the server-driven all-topics
                // path), so there is no honest per-topic RETRIABLE list to send back either -
                // same close as an unreachable bridge, not a different case.
                tracing::warn!(
                    deadline_secs = REQUEST_DEADLINE.as_secs(),
                    "Listing Kafka topics from the Iggy bridge exceeded its deadline; closing \
                     connection"
                );
                return HandleOutcome::Close;
            }
        },
        Some(names) => {
            let mut results = resolve_requested_named_topics(bridge, &names).await;
            if allow_auto_topic_creation {
                auto_create_missing(state, bridge, principal, &mut results);
            }
            results
        }
    };

    // `bounds_guard` cannot see this: it charges the projected response by *requested* element
    // (one topic name), but one real topic can carry up to Iggy's own per-topic partition cap
    // (1000) - a handful of names can still expand into a response `bounds_guard` never had the
    // information to price in before this bridge round trip returned. The all-topics arm is
    // pre-truncated to this same budget above (`truncate_all_topics_to_frame_budget`) since its
    // size is server-side, not client-controllable - closing over it would take down every
    // client's bootstrap Metadata call, permanently, the moment the catalog grows past the
    // trip point. This check is what still enforces the budget for the named-lookup arm, where
    // the cap (100 distinct topics) bounds the request but not what each one costs to answer.
    let total_bytes: usize = results
        .iter()
        .map(|result| estimated_response_bytes(result, per_partition_bytes))
        .sum();
    if response_would_exceed_frame_size(total_bytes, state.max_frame_size) {
        tracing::warn!(
            total_bytes,
            max_frame_size = state.max_frame_size,
            "Metadata response would exceed max_frame_size; closing connection"
        );
        return HandleOutcome::Close;
    }

    let total_replicas: u64 = results
        .iter()
        .filter(|result| result.error_code == ERROR_NONE)
        .map(|result| u64::from(result.partitions_count) * u64::from(listed_replicas(result)))
        .sum();

    let encoded = if total_replicas > BLOCKING_ENCODE_REPLICA_THRESHOLD {
        // Building `MetadataResponsePartition` once per partition and serializing the whole
        // response is measured at 20-54ms at 131,000 partitions - long enough, on a
        // shared-nothing shard's single executor, to stall every other connection's request on
        // this shard for the duration. `spawn_blocking` moves that cost off the shard's own task
        // so ordinary requests keep their latency regardless of how large one all-topics response
        // gets.
        let answer = Answer::new(state, connection);
        tokio::task::spawn_blocking(move || answer.encode(api_version, &results))
            .await
            .unwrap_or_else(|join_error| {
                tracing::error!(%join_error, "Metadata all-topics encode task panicked");
                Err(KafkaWireError::Malformed(join_error.to_string()).into())
            })
    } else {
        Answer::new(state, connection).encode(api_version, &results)
    };
    respond_or_close(encoded, "Metadata")
}

/// What an answer names besides the topics, owned so a blocking task can encode it.
struct Answer {
    broker: BrokerAdvertise,
    brokers: Arc<Brokers>,
    cluster_id: ClusterId,
    placement: Placement,
}

impl Answer {
    fn new(state: &GatewayState, connection: &ConnectionState) -> Self {
        Self {
            broker: connection.broker.clone(),
            brokers: Arc::clone(&connection.brokers),
            cluster_id: state.cluster_id.clone(),
            placement: state.placement(),
        }
    }

    fn encode(&self, version: i16, results: &[TopicResult]) -> Result<Bytes> {
        encode_real_response(
            version,
            results,
            &self.broker,
            &self.brokers,
            &self.cluster_id,
            &self.placement,
        )
    }
}

/// Metadata without a bridge: each requested name, `UNKNOWN_TOPIC_OR_PARTITION`.
fn stub_response(
    state: &GatewayState,
    connection: &ConnectionState,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    match decode_topics(api_version, body, state.max_frame_size) {
        Ok(topics) => respond_or_close(
            encode_response(
                api_version,
                &topics,
                &connection.broker,
                &connection.brokers,
                &state.cluster_id,
                ERROR_NONE,
            ),
            "Metadata",
        ),
        Err(error) => {
            // Metadata has no top-level error field; a malformed body cannot carry
            // INVALID_REQUEST in a version-correct way for every client. Close.
            // debug!, not warn!: attacker-controlled, not operator-actionable.
            tracing::debug!(
                %error,
                api_version,
                "Failed to decode Metadata request; closing connection"
            );
            HandleOutcome::Close
        }
    }
}

/// Resolves a named-lookup Metadata request's topics: dedupes first so the response is built from
/// the distinct set rather than one entry per request occurrence - real Kafka answers a topic
/// named more than once with one response entry, not one per repeat, and re-expanding to match
/// the request would let a handful of repeats of one large topic name amplify a response sized
/// off the repeat count instead of the distinct count.
///
/// No cap on how many distinct names one request may carry (`bounds_guard`'s
/// `MAX_REQUEST_ELEMENTS`, 4,096, is still the decode-time ceiling): the bridge round trip cost
/// this used to bound was one call per name, but [`IggyBridge::get_kafka_topics`] batches by the
/// distinct *streams* those names resolve to instead, which is a config-time-bounded quantity a
/// large name count doesn't grow. A Java producer's `ProducerMetadata` resends every topic it has
/// ever produced to on each refresh, not just the ones in the current batch - once that set
/// crossed a per-request name cap, every subsequent Metadata call answered every topic
/// `INVALID_REQUEST` and the producer could never recover, since it has no way to shrink its own
/// tracked set. A single timeout still bounds the one batched call.
async fn resolve_requested_named_topics(
    bridge: &IggyBridge,
    names: &[StrBytes],
) -> Vec<TopicResult> {
    let distinct = dedup_first_seen(names);
    match tokio::time::timeout(REQUEST_DEADLINE, bridge.get_kafka_topics(&distinct)).await {
        Ok(Ok(resolved)) => resolved
            .into_iter()
            .map(|(name, metadata)| match metadata {
                Some(metadata) => TopicResult {
                    name,
                    error_code: ERROR_NONE,
                    partitions_count: metadata.partitions_count,
                    replication_factor: metadata.replication_factor,
                    missing: false,
                },
                None => TopicResult {
                    missing: true,
                    ..error_result(name, ERROR_UNKNOWN_TOPIC_OR_PARTITION)
                },
            })
            .collect(),
        Ok(Err(error)) => {
            tracing::error!(%error, "Metadata: resolving requested topics failed against the Iggy bridge");
            let error_code = error.to_kafka_error_code();
            distinct
                .into_iter()
                .map(|name| error_result(name, error_code))
                .collect()
        }
        Err(_elapsed) => {
            tracing::warn!(
                distinct_topics = distinct.len(),
                deadline_secs = REQUEST_DEADLINE.as_secs(),
                "Metadata request's aggregate bridge work exceeded its deadline; answering \
                 retriable instead of blocking further"
            );
            distinct
                .into_iter()
                .map(|name| error_result(name, ERROR_REQUEST_TIMED_OUT))
                .collect()
        }
    }
}

/// Kafka's `auto.create.topics.enable` for the topics a named lookup found missing
/// (`KafkaApis.getTopicMetadata`).
///
/// A principal that may not create topics gets `TOPIC_AUTHORIZATION_FAILED` for them, one whose
/// permissions were never read gets `UNKNOWN_TOPIC_OR_PARTITION` and nothing is created, and an
/// invalid name gets `INVALID_TOPIC_EXCEPTION`. A Kafka-internal name, or one that resolves onto
/// an override's Iggy topic without being its key, is left `UNKNOWN_TOPIC_OR_PARTITION` and not
/// created. Every other missing topic starts being
/// created and is answered `UNKNOWN_TOPIC_OR_PARTITION`, so the client finds it on a later refresh.
fn auto_create_missing(
    state: &GatewayState,
    bridge: &Arc<IggyBridge>,
    principal: Option<&AuthenticatedPrincipal>,
    results: &mut [TopicResult],
) {
    let Some(creator) = &state.auto_topic_creation else {
        return;
    };
    if !results.iter().any(|result| result.missing) {
        return;
    }
    let refusal = match principal {
        None => None,
        Some(principal) if !principal.permissions_known => {
            tracing::warn!(
                principal = %principal.username,
                "Metadata asked to auto-create topics on a connection whose permissions were \
                 never read; denying"
            );
            // Not 29: Java consumers, Streams and producers treat it as fatal, and an unread set
            // would fail every refresh for the connection's life while Produce and Fetch work.
            Some(ERROR_UNKNOWN_TOPIC_OR_PARTITION)
        }
        Some(principal) if principal.permissions.manage_topics => None,
        Some(_) => Some(ERROR_TOPIC_AUTHORIZATION_FAILED),
    };
    for result in results.iter_mut().filter(|result| result.missing) {
        let name = result.name.as_str();
        if let Some(error_code) = refusal {
            result.error_code = error_code;
        } else if !is_valid_kafka_topic_name(name) {
            result.error_code = ERROR_INVALID_TOPIC_EXCEPTION;
        } else if !is_internal_topic_name(name) && !bridge.aliases_an_override(name) {
            let _started = creator.start(bridge, name);
        }
    }
}

/// Fallback per-partition byte cost, used only if [`template_partition_bytes`]'s own
/// `compute_size` call somehow fails for the fixed, always-well-formed shape it builds. Chosen
/// well above every version's real cost (measured 26-34 bytes) so a fallback can only truncate
/// more eagerly than the real encoder would, never less.
const RESPONSE_BYTES_PER_PARTITION_FALLBACK: usize = 64;

/// Exact per-partition byte cost of one encoded `MetadataResponsePartition` at `version`, shaped
/// identically to what [`encode_real_response`] actually emits for a successful topic: one
/// `replica_nodes` entry, one `isr_nodes` entry, an empty `offline_replicas`.
///
/// A flat constant here previously overcharged every version below v9 (the densest wire shape,
/// which a flat 64-byte charge was measured against) - v0-v8's smaller encodings (fewer or
/// narrower fixed fields, no tagged-field byte) cost as little as 26 bytes, so the flat charge
/// started truncating an all-topics response at 41-53% of `max_frame_size` instead of near its
/// actual limit. `compute_size` asks the encoder itself, so this tracks every version exactly
/// instead of re-deriving and re-verifying a magic number per version by hand.
fn template_partition_bytes(version: i16) -> usize {
    MetadataResponsePartition::default()
        .with_partition_index(0)
        .with_leader_id(BrokerId(1))
        .with_replica_nodes(vec![BrokerId(1)])
        .with_isr_nodes(vec![BrokerId(1)])
        .compute_size(version)
        .unwrap_or(RESPONSE_BYTES_PER_PARTITION_FALLBACK)
}

/// Fixed per-`MetadataResponseTopic` cost, independent of name length or partition count:
/// `error_code`(2) + `is_internal`(1) + the `partitions` array's own compact-length varint
/// (charged at its 5-byte worst case) + `topic_authorized_operations`(4) + empty tagged fields(1).
/// Every result pays this once - `encode_real_response` emits a full wrapper even for an error
/// result, just with an empty `partitions` array, so this cost isn't conditional on `ERROR_NONE`.
const RESPONSE_BYTES_TOPIC_OVERHEAD: usize = 13;

/// Estimated encoded byte cost of one [`TopicResult`]: the fixed per-topic overhead, the name's
/// own bytes (compact string: length plus a short varint prefix, charged at a flat +2), and -
/// only for a successful result, since `encode_real_response` sends an empty array otherwise -
/// [`template_partition_bytes`] per partition.
///
/// `bounds_guard` cannot see any of this: it charges the request by name count alone, with no way
/// to know a name's length, a topic's per-entry overhead, or its partition count before this
/// bridge round trip returns real data. Charging partitions alone (this function's earlier form)
/// undercounted every result: a name costs bytes whether or not the lookup succeeded, and a
/// zero-partition or errored result - free under a partitions-only charge - still costs a full
/// wrapper to encode. 500 topics with 255-byte names and one partition each encode to ~146 KB
/// against the ~32 KB a partitions-only charge would have priced in.
fn estimated_response_bytes(result: &TopicResult, per_partition_bytes: usize) -> usize {
    let name_bytes = result.name.as_str().len() + 2;
    let partition_bytes = if result.error_code == ERROR_NONE {
        // The template names one replica. Each further replica adds a node id to the replica list
        // and one to the in-sync list. Both list lengths stay one varint byte up to 126 entries.
        let extra_replicas = listed_replicas(result).saturating_sub(1) as usize;
        let per_partition = per_partition_bytes + extra_replicas * 2 * size_of::<i32>();
        (result.partitions_count as usize).saturating_mul(per_partition)
    } else {
        0
    };
    RESPONSE_BYTES_TOPIC_OVERHEAD + name_bytes + partition_bytes
}

/// How many replicas each partition of `result` lists: the factor Iggy stored, one for a topic
/// created before Iggy stored one, and never more than Iggy keeps.
fn listed_replicas(result: &TopicResult) -> u32 {
    result
        .replication_factor
        .unwrap_or(1)
        .clamp(1, MAX_REPLICATION_FACTOR)
}

const fn response_would_exceed_frame_size(total_bytes: usize, max_frame_size: usize) -> bool {
    total_bytes > max_frame_size
}

/// Trims an all-topics [`IggyBridge::list_kafka_topics`] result to fit `max_frame_size`, keeping
/// as many whole topics (in listing order) as the budget allows.
///
/// Unlike the named-lookup arm, the all-topics response's size is a server-side property (the
/// cluster's total partition count) that the requesting client never chose and cannot shrink -
/// closing the connection over it, as the shared frame-size guard below does for the
/// client-controllable named-lookup case, would make every all-topics Metadata call fail
/// identically and permanently once the catalog crosses the trip point. That call is the
/// bootstrap and refresh shape both librdkafka and the Java client use, so a hard close reads as
/// "broker down" and reconnect-loops rather than surfacing a usable, if partial, result. This
/// wire protocol has no pagination cursor to ask for the rest with, so a truncated list - honest
/// about being incomplete via the dropped entries, not via an error code - is what's available.
fn truncate_all_topics_to_frame_budget(
    mut results: Vec<TopicResult>,
    max_frame_size: usize,
    per_partition_bytes: usize,
) -> Vec<TopicResult> {
    let mut cumulative_bytes = 0usize;
    let mut keep = results.len();
    for (index, result) in results.iter().enumerate() {
        let next = cumulative_bytes + estimated_response_bytes(result, per_partition_bytes);
        if response_would_exceed_frame_size(next, max_frame_size) {
            keep = index;
            break;
        }
        cumulative_bytes = next;
    }
    if keep < results.len() {
        tracing::warn!(
            total_topics = results.len(),
            kept_topics = keep,
            max_frame_size,
            "All-topics Metadata response would exceed max_frame_size; truncating rather than \
             closing the connection"
        );
        results.truncate(keep);
    }
    results
}

/// One resolved topic result for the real (bridge-backed) path - `partitions_count` is
/// meaningless when `error_code != ERROR_NONE`.
struct TopicResult {
    name: StrBytes,
    error_code: i16,
    partitions_count: u32,
    /// The replication factor Iggy stored, or `None` for a topic created before Iggy stored one.
    replication_factor: Option<u32>,
    /// The lookup found no such topic, as opposed to failing.
    missing: bool,
}

fn found_result(metadata: crate::bridge::KafkaTopicMetadata) -> TopicResult {
    TopicResult {
        name: StrBytes::from_string(metadata.kafka_topic),
        error_code: ERROR_NONE,
        partitions_count: metadata.partitions_count,
        replication_factor: metadata.replication_factor,
        missing: false,
    }
}

const fn error_result(name: StrBytes, error_code: i16) -> TopicResult {
    TopicResult {
        name,
        error_code,
        partitions_count: 0,
        replication_factor: None,
        missing: false,
    }
}

/// Drops repeats, keeping first-seen order so a capped or timed-out response still answers a
/// deterministic prefix of the request rather than an arbitrary hash-order subset.
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `response_version`.
pub fn encode_response(
    response_version: i16,
    topics: &[StrBytes],
    broker: &BrokerAdvertise,
    brokers: &Brokers,
    cluster_id: &ClusterId,
    topic_error_override: i16,
) -> Result<Bytes> {
    // Stub has no topic catalog: echo requested names with UNKNOWN_TOPIC_OR_PARTITION,
    // or a forced override (unused today; kept for symmetry with other encoders).
    let topic_error = if topic_error_override == ERROR_NONE {
        ERROR_UNKNOWN_TOPIC_OR_PARTITION
    } else {
        topic_error_override
    };

    let response_topics = topics
        .iter()
        .map(|name| {
            MetadataResponseTopic::default()
                .with_error_code(topic_error)
                .with_name(Some(TopicName(name.clone())))
        })
        .collect();

    let resp = MetadataResponse::default()
        .with_brokers(response_brokers(
            broker,
            brokers,
            &Placement::alone(DEFAULT_NODE_ID),
        ))
        .with_cluster_id(Some(StrBytes::from_string(cluster_id.to_string())))
        .with_controller_id(BrokerId(brokers.node_id))
        .with_topics(response_topics);

    encode_message(&resp, response_version, 256)
}

/// Real (bridge-backed) response: unlike [`encode_response`], each topic carries its own
/// resolved error code and, on success, one [`MetadataResponsePartition`] per partition with
/// this gateway as leader. Every gateway can serve every partition, because the SDK sends each
/// partition request to its Iggy primary. So a client of a gateway that stops, or crashes, goes on
/// through another at its next Metadata, and a producer holds one Iggy session.
///
/// The replica list holds as many ids as the topic's replication factor ([`Brokers::replicas`]):
/// this gateway first, then the other gateways, then stand-in ids when the factor is above the
/// number of gateways. Tools such as the Strimzi Topic Operator and Terraform read the factor
/// that Iggy stored from its length. The topic listing gives the factor but not the nodes of each
/// partition, so the list names gateways, not the nodes that hold the partition, and each replica
/// counts as in sync. A topic created before Iggy stored a factor names this gateway alone.
/// `placement` names the controller and the live gateways.
fn encode_real_response(
    response_version: i16,
    results: &[TopicResult],
    broker: &BrokerAdvertise,
    brokers: &Brokers,
    cluster_id: &ClusterId,
    placement: &Placement,
) -> Result<Bytes> {
    let own = BrokerId(brokers.node_id);
    let response_topics = results
        .iter()
        .map(|result| {
            let partitions = if result.error_code == ERROR_NONE {
                let replicas: Vec<BrokerId> = brokers
                    .replicas(listed_replicas(result))
                    .into_iter()
                    .map(BrokerId)
                    .collect();
                (0..result.partitions_count)
                    .map(|index| {
                        MetadataResponsePartition::default()
                            .with_partition_index(i32::try_from(index).unwrap_or(i32::MAX))
                            .with_leader_id(own)
                            .with_replica_nodes(replicas.clone())
                            .with_isr_nodes(replicas.clone())
                    })
                    .collect()
            } else {
                Vec::new()
            };
            // Set by name, for each Kafka internal topic answered 0. Of those, the gateway answers
            // only `__consumer_offsets`, and only while it serves it. kminion's end offsets come
            // from kadm's `ListTopics`, which leaves internal topics out, as on Kafka. Burrow and
            // kminion's `offsetsTopic` mode read the topic whatever the flag. The field starts at
            // v1.
            let internal = response_version >= 1
                && result.error_code == ERROR_NONE
                && is_internal_topic_name(result.name.as_str());
            MetadataResponseTopic::default()
                .with_error_code(result.error_code)
                .with_name(Some(TopicName(result.name.clone())))
                .with_is_internal(internal)
                .with_partitions(partitions)
        })
        .collect();

    let resp = MetadataResponse::default()
        .with_brokers(response_brokers(broker, brokers, placement))
        .with_cluster_id(Some(StrBytes::from_string(cluster_id.to_string())))
        .with_controller_id(BrokerId(
            brokers.controller(placement).unwrap_or(NO_CONTROLLER_ID),
        ))
        .with_topics(response_topics);

    encode_message(&resp, response_version, 256)
}

/// Every live gateway, with `broker` as this one's endpoint.
fn response_brokers(
    broker: &BrokerAdvertise,
    brokers: &Brokers,
    placement: &Placement,
) -> Vec<MetadataResponseBroker> {
    brokers
        .live(broker, placement)
        .into_iter()
        .map(|(node, endpoint)| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(node))
                .with_host(StrBytes::from_string(endpoint.host.clone()))
                .with_port(endpoint.port)
        })
        .collect()
}

/// Decodes a Metadata request body so the response can echo topic names.
///
/// A null topics array (`-1` legacy / `varint=0` compact) means "all topics" and decodes to an
/// empty list for this stub. A null per-topic `name` (v10+ allows topic-id-only lookups) has no
/// name to echo, so it errors rather than silently dropping the topic from the response.
fn decode_topics(api_version: i16, body: Bytes, max_frame_size: usize) -> Result<Vec<StrBytes>> {
    let req = decode_metadata_guarded(api_version, body, |v, b| {
        validate_metadata_shape(v, b, max_frame_size)
    })?;
    req.topics
        .unwrap_or_default()
        .into_iter()
        .map(|topic| {
            topic
                .name
                .map(|name| name.0)
                .ok_or_else(|| KafkaWireError::NullTopicName.into())
        })
        .collect()
}

/// Like [`decode_topics`], but for the real (bridge-backed) path, which must tell apart what
/// `decode_topics`' `unwrap_or_default()` deliberately collapses: a null topics array (`None`,
/// "all topics") from an explicit, merely empty one (`Some(vec![])`, "these zero topics") - the
/// stub has no topic catalog to answer either request differently, but the real path does.
///
/// At `api_version == 0` an explicit empty array is folded into `None` too: Kafka's own rule
/// (`MetadataRequest.isAllTopics()`) is `topics == null || (topics.isEmpty() && version == 0)` -
/// there is no v0 wire shape for "cluster info only, zero topics" (that distinct shape, KIP-4's
/// `describeCluster()`, starts at v1), so an empty array at v0 can only mean "all topics."
/// Also returns the request's `allow_auto_topic_creation`, which below v4 is always true, as in
/// Kafka.
fn decode_requested_topics(
    api_version: i16,
    body: Bytes,
    max_frame_size: usize,
) -> Result<(Option<Vec<StrBytes>>, bool)> {
    let req = decode_metadata_guarded(api_version, body, |v, b| {
        validate_metadata_shape(v, b, max_frame_size)
    })?;
    let allow_auto_topic_creation = req.allow_auto_topic_creation;
    let requested = req
        .topics
        .map(|topics| {
            topics
                .into_iter()
                .map(|topic| {
                    topic
                        .name
                        .map(|name| name.0)
                        .ok_or_else(|| KafkaWireError::NullTopicName.into())
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;
    let requested = match requested {
        Some(topics) if topics.is_empty() && api_version == 0 => None,
        other => other,
    };
    Ok((requested, allow_auto_topic_creation))
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use kafka_protocol::protocol::Decodable;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::error::KafkaProtocolError;
    use crate::group::{GroupCoordinator, GroupCoordinatorConfig};
    use crate::protocol::auto_topic_creation::AutoTopicCreationConfig;

    const TEST_MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

    #[test]
    fn decode_topics_legacy_null_topic_name_fails() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one topic
            0xff, 0xff, // null topic name
        ]);
        let err = decode_topics(0, body, TEST_MAX_FRAME_SIZE).unwrap_err();
        assert!(matches!(
            err,
            KafkaProtocolError::Wire(KafkaWireError::NullTopicName)
        ));
    }

    #[test]
    fn decode_topics_legacy_null_array_means_all_topics() {
        // -1 is the spec-defined "all topics" sentinel for the legacy i32 array count, not a
        // malformed request - must decode to an empty list.
        let body = Bytes::from_static(&[0xff, 0xff, 0xff, 0xff]); // -1
        let topics = decode_topics(0, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(topics, [] as [StrBytes; 0]);
    }

    #[test]
    fn decode_topics_empty_body_is_malformed() {
        assert!(decode_topics(0, Bytes::new(), TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn decode_topics_flexible_truncated_after_topics_fails() {
        // topics = null (all topics) but missing allow_auto / auth flags / tagged fields.
        let body = Bytes::from_static(&[0x00]);
        assert!(decode_topics(9, body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn decode_requested_topics_librdkafka_30_byte_all_topics_v9_accepted() {
        // Captured 30-byte librdkafka 2.x request body (8 bytes, 3 trailing zero bytes from placeholder).
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
        let (requested, allow_auto) =
            decode_requested_topics(9, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested, None); // None means all topics
        assert!(!allow_auto);
    }

    #[test]
    fn decode_topics_librdkafka_30_byte_all_topics_v9_accepted() {
        // Stub path collapses null topics array to empty vector.
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
        let topics = decode_topics(9, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(topics, [] as [StrBytes; 0]);
    }

    #[test]
    fn decode_requested_topics_v9_standard_5_byte_all_topics_accepted() {
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00]);
        let (requested, allow_auto) =
            decode_requested_topics(9, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested, None);
        assert!(!allow_auto);
    }

    #[test]
    fn decode_requested_topics_v9_excessive_trailing_bytes_rejected() {
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
        assert!(decode_requested_topics(9, body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn decode_requested_topics_v9_nonzero_trailing_bytes_rejected() {
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]);
        assert!(decode_requested_topics(9, body, TEST_MAX_FRAME_SIZE).is_err());
    }

    #[test]
    fn decode_requested_topics_legacy_null_array_is_none_not_some_empty() {
        // The exact distinction decode_topics' unwrap_or_default() collapses: -1 must decode to
        // None ("all topics"), not Some(vec![]) ("these zero topics").
        let body = Bytes::from_static(&[0xff, 0xff, 0xff, 0xff]); // -1
        let requested = decode_requested_topics(0, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested.0, None);
    }

    #[test]
    fn decode_requested_topics_v1_explicit_empty_array_is_some_empty_not_none() {
        // v1+, unlike v0 (see the next test): an explicit empty array really does mean "these
        // zero topics" (KIP-4's describeCluster() shape).
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00]); // 0 topics, not -1
        let requested = decode_requested_topics(1, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested.0, Some(Vec::new()));
    }

    #[test]
    fn decode_requested_topics_v0_explicit_empty_array_means_all_topics_too() {
        // Kafka's own isAllTopics(): topics == null || (topics.isEmpty() && version == 0). No v0
        // client can express "cluster info only, zero topics" - that shape starts at v1.
        let body = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00]); // 0 topics, not -1
        let requested = decode_requested_topics(0, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested.0, None);
    }

    #[test]
    fn decode_requested_topics_legacy_named_topic_is_some_with_that_name() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one topic
            0x00, 0x06, b'o', b'r', b'd', b'e', b'r', b's', // "orders"
        ]);
        let requested = decode_requested_topics(0, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested.0, Some(vec![StrBytes::from_static_str("orders")]));
    }

    #[test]
    fn response_would_exceed_frame_size_rejects_bytes_over_the_limit() {
        assert!(response_would_exceed_frame_size(1025, 1024));
    }

    #[test]
    fn response_would_exceed_frame_size_accepts_bytes_at_the_limit() {
        assert!(!response_would_exceed_frame_size(1024, 1024));
    }

    /// Below v4 the request has no `allow_auto_topic_creation` field, and Kafka treats it as
    /// allowed.
    #[test]
    fn given_a_v3_request_when_decoding_should_allow_auto_topic_creation() {
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one topic
            0x00, 0x06, b'o', b'r', b'd', b'e', b'r', b's',
        ]);
        let (requested, allow) = decode_requested_topics(3, body, TEST_MAX_FRAME_SIZE).unwrap();
        assert_eq!(requested, Some(vec![StrBytes::from_static_str("orders")]));
        assert!(allow);
    }

    /// A lookup that failed tells nothing about whether the topic exists, so an Iggy outage must
    /// not start creating every topic clients name while it lasts.
    #[tokio::test]
    async fn given_auto_creation_when_the_lookup_fails_should_not_start_creating() {
        let bridge = Arc::new(IggyBridge::offline());
        let state = GatewayState::new(
            Some(Arc::clone(&bridge)),
            TEST_MAX_FRAME_SIZE,
            0,
            GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
        )
        .with_auto_topic_creation(AutoTopicCreationConfig { enabled: true });
        let body = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one topic
            0x00, 0x06, b'o', b'r', b'd', b'e', b'r', b's',
        ]);

        let outcome = handle(&state, &ConnectionState::default(), None, 3, body).await;

        let _ = outcome.expect_response("a failed lookup is still answered");
        let creator = state.auto_topic_creation.as_ref().expect("creation is on");
        assert_eq!(creator.in_flight(), 0);
    }

    fn topic_result(name: &'static str, error_code: i16, partitions_count: u32) -> TopicResult {
        TopicResult {
            name: StrBytes::from_static_str(name),
            error_code,
            partitions_count,
            replication_factor: None,
            missing: false,
        }
    }

    const TEST_PER_PARTITION_BYTES: usize = RESPONSE_BYTES_PER_PARTITION_FALLBACK;

    #[test]
    fn estimated_response_bytes_charges_name_and_overhead_even_at_zero_partitions() {
        // Regression: a partitions-only charge (the earlier form of this function) priced a
        // zero-partition result at 0, when `encode_real_response` still emits a full
        // `MetadataResponseTopic` wrapper with the name in it.
        let result = topic_result("orders", ERROR_NONE, 0);
        assert_eq!(
            estimated_response_bytes(&result, TEST_PER_PARTITION_BYTES),
            RESPONSE_BYTES_TOPIC_OVERHEAD + "orders".len() + 2
        );
    }

    #[test]
    fn estimated_response_bytes_charges_overhead_and_name_on_an_error_result_too() {
        // Regression: the earlier per-topic sum filtered to `error_code == ERROR_NONE` before
        // charging anything, so an all-erroring batch (e.g. every requested name unknown) was
        // priced at 0 bytes total despite `encode_real_response` emitting one wrapper per result
        // regardless of its error code.
        let result = topic_result("orders", ERROR_UNKNOWN_TOPIC_OR_PARTITION, 0);
        assert_eq!(
            estimated_response_bytes(&result, TEST_PER_PARTITION_BYTES),
            RESPONSE_BYTES_TOPIC_OVERHEAD + "orders".len() + 2
        );
    }

    #[test]
    fn estimated_response_bytes_ignores_partitions_count_on_an_error_result() {
        // `encode_real_response` sends an empty `partitions` array whenever `error_code !=
        // ERROR_NONE`, so a stale non-zero `partitions_count` on an error result (shouldn't occur,
        // but nothing enforces it structurally) must not inflate the charge.
        let ok = topic_result("orders", ERROR_NONE, 10);
        let err = topic_result("orders", ERROR_UNKNOWN_TOPIC_OR_PARTITION, 10);
        assert_eq!(
            estimated_response_bytes(&err, TEST_PER_PARTITION_BYTES),
            RESPONSE_BYTES_TOPIC_OVERHEAD + "orders".len() + 2
        );
        assert!(
            estimated_response_bytes(&ok, TEST_PER_PARTITION_BYTES)
                > estimated_response_bytes(&err, TEST_PER_PARTITION_BYTES)
        );
    }

    #[test]
    fn estimated_response_bytes_charges_longer_names_more() {
        let short = topic_result("a", ERROR_NONE, 0);
        let long = topic_result("a-much-longer-topic-name", ERROR_NONE, 0);
        assert!(
            estimated_response_bytes(&long, TEST_PER_PARTITION_BYTES)
                > estimated_response_bytes(&short, TEST_PER_PARTITION_BYTES)
        );
    }

    #[test]
    fn template_partition_bytes_is_smaller_at_v0_than_the_conservative_fallback() {
        // v0 has no leader_epoch, no offline_replicas tagged-field byte, and a legacy (non-compact)
        // array encoding - real cost is well under the flat 64-byte charge this replaced.
        assert!(template_partition_bytes(0) < RESPONSE_BYTES_PER_PARTITION_FALLBACK);
    }

    #[test]
    fn template_partition_bytes_is_never_larger_than_the_fallback() {
        for version in RANGE.min_version..=RANGE.max_version {
            assert!(
                template_partition_bytes(version) <= RESPONSE_BYTES_PER_PARTITION_FALLBACK,
                "v{version} exceeded the conservative fallback"
            );
        }
    }

    #[test]
    fn given_a_bridged_response_should_report_the_cluster_id_from_v2() {
        let cluster_id = ClusterId::random();
        let broker = BrokerAdvertise {
            host: "gateway.example".to_string(),
            port: 9092,
        };
        let results = [topic_result("orders", ERROR_NONE, 1)];
        for version in RANGE.min_version..=RANGE.max_version {
            let mut body = encode_real_response(
                version,
                &results,
                &broker,
                &Brokers::default(),
                &cluster_id,
                &Placement::alone(DEFAULT_NODE_ID),
            )
            .expect("encode");
            let response =
                MetadataResponse::decode(&mut body, version).expect("a Metadata response");
            let expected = (version >= 2).then_some(cluster_id.as_str());
            assert_eq!(response.cluster_id.as_deref(), expected, "v{version}");
        }
    }

    #[test]
    fn given_other_gateways_when_answering_should_list_each_and_lead_every_partition_itself() {
        let own = BrokerAdvertise {
            host: "gateway-2.example".to_string(),
            port: 9092,
        };
        let peer = |node: i32| {
            let endpoint = BrokerAdvertise {
                host: format!("gateway-{node}.example"),
                port: 9092,
            };
            (node, endpoint)
        };
        let brokers = Brokers {
            node_id: 2,
            peers: vec![peer(1), peer(3)],
        };
        let results = [topic_result("orders", ERROR_NONE, 2)];
        for version in RANGE.min_version..=RANGE.max_version {
            let mut body = encode_real_response(
                version,
                &results,
                &own,
                &brokers,
                &ClusterId::random(),
                &Placement::alone(2),
            )
            .expect("encode");
            let response =
                MetadataResponse::decode(&mut body, version).expect("a Metadata response");
            let listed: Vec<(i32, String)> = response
                .brokers
                .iter()
                .map(|broker| (broker.node_id.0, broker.host.to_string()))
                .collect();
            assert_eq!(
                listed,
                [1, 2, 3].map(|node| (node, format!("gateway-{node}.example"))),
                "v{version}"
            );
            if version >= 1 {
                assert_eq!(response.controller_id, BrokerId(2), "v{version}");
            }
            let partitions = &response.topics[0].partitions;
            assert_eq!(partitions.len(), 2, "v{version}");
            for partition in partitions {
                assert_eq!(partition.leader_id, BrokerId(2), "v{version}");
                assert_eq!(partition.replica_nodes, [BrokerId(2)], "v{version}");
                assert_eq!(partition.isr_nodes, [BrokerId(2)], "v{version}");
            }
        }
    }

    #[test]
    fn given_a_replication_factor_when_answering_should_name_that_many_gateways_from_this_one() {
        let own = BrokerAdvertise {
            host: "gateway-2.example".to_string(),
            port: 9092,
        };
        let peer = |node: i32| {
            let endpoint = BrokerAdvertise {
                host: format!("gateway-{node}.example"),
                port: 9092,
            };
            (node, endpoint)
        };
        let brokers = Brokers {
            node_id: 2,
            peers: vec![peer(1), peer(3)],
        };
        let results = [
            TopicResult {
                replication_factor: Some(2),
                ..topic_result("orders", ERROR_NONE, 2)
            },
            TopicResult {
                replication_factor: Some(5),
                ..topic_result("payments", ERROR_NONE, 1)
            },
            topic_result("legacy", ERROR_NONE, 1),
        ];
        for version in RANGE.min_version..=RANGE.max_version {
            let mut body = encode_real_response(
                version,
                &results,
                &own,
                &brokers,
                &ClusterId::random(),
                &Placement::alone(2),
            )
            .expect("encode");
            let response =
                MetadataResponse::decode(&mut body, version).expect("a Metadata response");
            let replicas = |topic: usize| -> Vec<Vec<i32>> {
                response.topics[topic]
                    .partitions
                    .iter()
                    .map(|partition| {
                        assert_eq!(partition.leader_id, BrokerId(2), "v{version}");
                        assert_eq!(partition.isr_nodes, partition.replica_nodes, "v{version}");
                        partition.replica_nodes.iter().map(|node| node.0).collect()
                    })
                    .collect()
            };
            assert_eq!(replicas(0), [vec![2, 3], vec![2, 3]], "v{version}");
            assert_eq!(
                replicas(1),
                [vec![2, 3, 1, 65_536, 65_537]],
                "every gateway, then stand-ins up to the factor, v{version}"
            );
            assert_eq!(replicas(2), [vec![2]], "no stored factor, v{version}");
        }
    }

    #[test]
    fn estimated_response_bytes_charges_each_further_replica() {
        let one = topic_result("orders", ERROR_NONE, 10);
        let three = TopicResult {
            replication_factor: Some(3),
            ..topic_result("orders", ERROR_NONE, 10)
        };
        assert_eq!(
            estimated_response_bytes(&three, TEST_PER_PARTITION_BYTES)
                - estimated_response_bytes(&one, TEST_PER_PARTITION_BYTES),
            10 * 2 * 2 * size_of::<i32>()
        );
    }

    #[test]
    fn given_one_gateway_and_a_larger_factor_the_estimate_should_match_the_encoded_partition() {
        let alone = Brokers::default();
        for factor in [1_u32, 3, 5, MAX_REPLICATION_FACTOR] {
            let replicas: Vec<BrokerId> =
                alone.replicas(factor).into_iter().map(BrokerId).collect();
            assert_eq!(
                replicas.len(),
                factor as usize,
                "the list carries the factor"
            );
            for version in RANGE.min_version..=RANGE.max_version {
                let encoded = MetadataResponsePartition::default()
                    .with_partition_index(0)
                    .with_leader_id(BrokerId(1))
                    .with_replica_nodes(replicas.clone())
                    .with_isr_nodes(replicas.clone())
                    .compute_size(version)
                    .expect("a partition encodes");
                let extra = (factor as usize - 1) * 2 * size_of::<i32>();
                assert_eq!(
                    encoded,
                    template_partition_bytes(version) + extra,
                    "factor {factor}, v{version}"
                );
            }
        }
        let over = TopicResult {
            replication_factor: Some(1_000),
            ..topic_result("orders", ERROR_NONE, 1)
        };
        assert_eq!(listed_replicas(&over), MAX_REPLICATION_FACTOR);
    }

    /// A gateway that crashed stays an owner until another claims its partitions. Leading every
    /// partition here keeps its clients going through the others meanwhile.
    #[test]
    fn given_owned_coordinator_partitions_when_answering_should_list_live_gateways_and_lead_here() {
        let own = BrokerAdvertise {
            host: "gateway-2.example".to_string(),
            port: 9092,
        };
        let peer = |node: i32| {
            let endpoint = BrokerAdvertise {
                host: format!("gateway-{node}.example"),
                port: 9092,
            };
            (node, endpoint)
        };
        let brokers = Brokers {
            node_id: 2,
            peers: vec![peer(1), peer(3)],
        };
        // Gateway 3 owns no partition, so it is not live. Gateway 1 owns the even ones.
        let owners = (0..crate::coordinator::PARTITIONS)
            .map(|partition| Some(if partition % 2 == 0 { 1 } else { 2 }))
            .collect();
        let placement = Placement::with_owners(2, Some(1), owners);
        let results = [topic_result("orders", ERROR_NONE, 32)];
        let version = RANGE.max_version;
        let mut body = encode_real_response(
            version,
            &results,
            &own,
            &brokers,
            &ClusterId::random(),
            &placement,
        )
        .expect("encode");
        let response = MetadataResponse::decode(&mut body, version).expect("a Metadata response");
        let listed: Vec<i32> = response
            .brokers
            .iter()
            .map(|broker| broker.node_id.0)
            .collect();
        assert_eq!(listed, [1, 2]);
        assert_eq!(response.controller_id, BrokerId(1));
        for partition in &response.topics[0].partitions {
            assert_eq!(partition.leader_id, BrokerId(2));
            assert_eq!(partition.replica_nodes, vec![BrokerId(2)]);
        }
    }

    /// A gateway that names itself instead gets topic changes that the controller also gets.
    #[test]
    fn given_no_known_controller_when_answering_should_name_none() {
        let endpoint = |node: i32| BrokerAdvertise {
            host: format!("gateway-{node}.example"),
            port: 9092,
        };
        let brokers = Brokers {
            node_id: 2,
            peers: vec![(1, endpoint(1))],
        };
        let owners = vec![None; crate::coordinator::PARTITIONS as usize];
        // The field starts at v1.
        for version in 1..=RANGE.max_version {
            let mut body = encode_real_response(
                version,
                &[topic_result("orders", ERROR_NONE, 1)],
                &endpoint(2),
                &brokers,
                &ClusterId::random(),
                &Placement::with_owners(2, None, owners.clone()),
            )
            .expect("encode");
            let response =
                MetadataResponse::decode(&mut body, version).expect("a Metadata response");
            assert_eq!(response.controller_id, BrokerId(-1), "v{version}");
            assert_eq!(response.brokers.len(), 1, "v{version}");
            assert_eq!(response.brokers[0].node_id, BrokerId(2), "v{version}");
        }
    }
}
