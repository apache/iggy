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

//! `OffsetCommit` (API key 8).
//!
//! Checks the committer against its group, then stores each offset in Iggy
//! (`docs/OFFSET_STORAGE.md`). The response has no top-level error, so a group answer goes on
//! every partition.
//!
//! With the coordinator log, each offset goes to the log first, with its metadata, and to Iggy once
//! the log holds it. The log answers `OffsetFetch`, and Iggy answers for a partition that the log
//! holds nothing of. Only the log tells a gateway that it lost the group, so one that did changes
//! nothing in Iggy.
//!
//! Each store in Iggy names the incarnation of the partition that the gateway read, so Iggy refuses
//! it once the topic was created again. The gateway reads a topic from Iggy at its first commit and
//! after such a refusal, and checks later commits against what it read, as Kafka checks a commit
//! against its metadata. The request names no topic id, so an offset of the older topic goes to the
//! new one when the gateway reads only that. Each logged offset names the incarnation of its topic,
//! so a late deletion of an older topic leaves it.
//!
//! A principal commits only to topics it may read in Iggy (`commit_access`), checked against the
//! change log's ids before any store. Elsewhere the partition gets `GROUP_AUTHORIZATION_FAILED`
//! (30), as Kafka answers a principal without `READ` on the group. A principal that may read no
//! topic gets it before the group is asked, because a member's commit refreshes its session.
//!
//! When the gateway serves `__consumer_offsets`, each partition that commits, or deletes with a
//! negative offset, is then queued there as Kafka's own offset record, with its metadata. So
//! metadata over Kafka's limit fails then too. The commit stands whatever that append does.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use iggy::prelude::{IggyError, PartitionContext};
use iggy_kafka_wire::consumer_offsets::{OffsetCommit, offset_commit_record, offset_commit_value};
use kafka_protocol::messages::offset_commit_request::OffsetCommitRequestPartition;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::{OffsetCommitRequest, OffsetCommitResponse};
use kafka_protocol::records::Record;

use crate::auth::{AuthenticatedPrincipal, TopicReads};
use crate::bridge::{
    BridgeError, CommitTopic, IggyBridge, OffsetCalls, OffsetGroupSource, OffsetWrite, TopicTarget,
};
use crate::coordinator::record::CommittedOffset;
use crate::coordinator::{Coordination, unix_millis};
use crate::error::Result;
use crate::group::CommitRequest;
use crate::observability::{unix_secs, warn_due};
use crate::protocol::api::{
    API_KEY_OFFSET_COMMIT, ApiVersionRange, ConnectionState, ERROR_COORDINATOR_LOAD_IN_PROGRESS,
    ERROR_GROUP_AUTHORIZATION_FAILED, ERROR_NONE, ERROR_OFFSET_METADATA_TOO_LARGE,
    ERROR_UNKNOWN_SERVER_ERROR, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, HandleOutcome,
    is_supported_version,
};
use crate::protocol::bounds_guard::validate_offset_commit_shape;
use crate::protocol::handlers::{
    CommitAccess, commit_access, decode_guarded, encode_message, group_refusal, offset_deadline,
    offset_refusal_cause, respond_or_close,
};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_OFFSET_COMMIT,
    min_version: 2,
    max_version: 9,
};

/// Partition index, error code and tagged fields of one echoed partition.
const PER_PARTITION_BYTES: usize = 7;

/// Kafka's default `offset.metadata.max.bytes`. Kafka compares it with the metadata's Java
/// `String.length()`, which counts UTF-16 units, not bytes. Only the coordinator log keeps
/// metadata.
const MAX_OFFSET_METADATA_BYTES: usize = 4096;

/// How often a refused commit warns at most. The others log at debug.
const REFUSAL_WARN_EVERY: Duration = Duration::from_mins(1);

/// When a refused commit last warned, in seconds since the Unix epoch.
static REFUSAL_WARNED_AT: AtomicU64 = AtomicU64::new(0);

/// Answers one `OffsetCommit` request: checks the committer against its group, then stores each
/// offset in Iggy. A `principal` commits only to topics that it may read in Iggy.
pub async fn handle(
    state: &GatewayState,
    connection: &ConnectionState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    // A client reads a partition left out of the answer as committed, so a request that cannot be
    // answered partition by partition closes the connection instead.
    if !is_supported_version(API_KEY_OFFSET_COMMIT, api_version) {
        return HandleOutcome::Close;
    }
    let request = match decode_guarded::<OffsetCommitRequest>(api_version, body, |version, body| {
        validate_offset_commit_shape(version, body, state.max_frame_size)
    }) {
        Ok(request) => request,
        Err(error) => {
            // debug!, not warn!: attacker-controlled, not operator-actionable.
            tracing::debug!(%error, api_version, "Failed to decode OffsetCommit request");
            return HandleOutcome::Close;
        }
    };

    if let Some(code) = group_refusal(state, principal, "OffsetCommit", &request.group_id.0) {
        let topics = same_code(&request, code);
        return respond_or_close(encode_response(api_version, topics), "OffsetCommit");
    }
    let committer = CommitRequest::from(&request);
    let validated = state.groups.validate_commit(&committer).await;
    let topics = match (&state.bridge, validated) {
        (Some(bridge), Ok(commit)) => {
            // The commit stays counted until none of its Iggy calls can land, also past the
            // deadline, so a deletion of the group's offsets waits for them.
            let calls = OffsetCalls::new(offset_deadline(state, connection).await).keeping(commit);
            let coordination = state.coordination.as_deref();
            let targets = targets(bridge, &request);
            // The coordinator log and the feed both keep the metadata.
            let keeps_metadata = coordination.is_some() || bridge.serves_consumer_offsets();
            let (mut topics, planned) = plan(&request, &targets, keeps_metadata);
            let access = commit_access(principal);
            let planned = admit(bridge, access, &request, planned, &mut topics, &calls).await;
            if let Some(principal) = principal {
                log_refusal(principal, &request, &topics);
            }
            let commits = Commits {
                bridge,
                coordination,
                committer: &committer,
                request: &request,
                calls: &calls,
            };
            commits.run(planned, &mut topics).await;
            append_to_consumer_offsets(bridge, &request, &topics);
            topics
        }
        (None, Ok(_)) => same_code(&request, ERROR_COORDINATOR_LOAD_IN_PROGRESS),
        (_, Err(error)) => same_code(&request, error),
    };
    respond_or_close(encode_response(api_version, topics), "OffsetCommit")
}

/// Appends each partition that `topics` answers 0 to `__consumer_offsets`, when the gateway
/// serves it: the offset with its leader epoch, metadata and commit time, or a deletion for a
/// negative offset. The commit stands whatever the append does.
fn append_to_consumer_offsets(
    bridge: &IggyBridge,
    request: &OffsetCommitRequest,
    topics: &[OffsetCommitResponseTopic],
) {
    if !bridge.serves_consumer_offsets() {
        return;
    }
    let commit_timestamp_ms = unix_millis();
    let group = request.group_id.0.as_str();
    let records: Vec<Record> = request
        .topics
        .iter()
        .zip(topics)
        .flat_map(|(topic, answered)| {
            topic
                .partitions
                .iter()
                .zip(&answered.partitions)
                .filter(|(_, answer)| answer.error_code == ERROR_NONE)
                .map(move |(partition, _)| (topic.name.0.as_str(), partition))
        })
        // `plan` refused metadata past Kafka's limit, and Kafka names fit an `int16` length, so
        // each record encodes.
        .filter_map(|(topic, partition)| {
            offset_record(group, topic, partition, commit_timestamp_ms).ok()
        })
        .collect();
    bridge.append_consumer_offsets(records);
}

/// The `__consumer_offsets` record of `partition` of `topic` committed by `group`.
fn offset_record(
    group: &str,
    topic: &str,
    partition: &OffsetCommitRequestPartition,
    commit_timestamp_ms: i64,
) -> iggy_kafka_wire::Result<Record> {
    let value = (partition.committed_offset >= 0)
        .then(|| {
            offset_commit_value(&OffsetCommit {
                offset: partition.committed_offset,
                leader_epoch: partition.committed_leader_epoch,
                metadata: partition.committed_metadata.as_deref().unwrap_or_default(),
                commit_timestamp_ms,
            })
        })
        .transpose()?;
    offset_commit_record(
        group,
        topic,
        partition.partition_index,
        value,
        commit_timestamp_ms,
    )
}

/// The partitions of `planned` on topics that `access` lets the principal read. Each other one
/// gets `GROUP_AUTHORIZATION_FAILED` (30) in `topics`, or `UNKNOWN_TOPIC_OR_PARTITION` (3), which
/// clients retry, where the topic's ids are not known.
async fn admit<'a>(
    bridge: &IggyBridge,
    access: CommitAccess<'_>,
    request: &OffsetCommitRequest,
    planned: Vec<Planned<'a>>,
    topics: &mut [OffsetCommitResponseTopic],
    calls: &OffsetCalls,
) -> Vec<Planned<'a>> {
    let codes = match access {
        CommitAccess::Any => return planned,
        CommitAccess::Never => vec![ERROR_GROUP_AUTHORIZATION_FAILED; request.topics.len()],
        CommitAccess::Scoped(reads) => {
            let wanted: BTreeSet<usize> = planned.iter().map(|planned| planned.at.0).collect();
            read_codes(bridge, reads, request, &wanted, calls).await
        }
    };
    planned
        .into_iter()
        .filter(|planned| {
            let (topic_at, partition_at) = planned.at;
            let code = codes[topic_at];
            topics[topic_at].partitions[partition_at].error_code = code;
            code == ERROR_NONE
        })
        .collect()
}

/// For each requested topic at `wanted`, positions in the request, whether `reads` cover it:
/// `ERROR_NONE`, or the partition's code. The ids come from the change log, which also keeps the
/// grants, so both are as new. A bridge that does not follow the change log reads them from Iggy.
async fn read_codes(
    bridge: &IggyBridge,
    reads: &TopicReads,
    request: &OffsetCommitRequest,
    wanted: &BTreeSet<usize>,
    calls: &OffsetCalls,
) -> Vec<i16> {
    let mut codes = vec![ERROR_NONE; request.topics.len()];
    let ids_per_topic: Vec<core::result::Result<Option<(u32, u32)>, BridgeError>> =
        if bridge.offset_group_source() == OffsetGroupSource::ChangeLog {
            let shown = bridge.topic_shapes();
            let shapes = shown.borrow();
            wanted
                .iter()
                .map(|topic_at| {
                    let shape = shapes.get(request.topics[*topic_at].name.0.as_str());
                    Ok(shape.map(|shape| (shape.stream_id, shape.topic_id)))
                })
                .collect()
        } else {
            join_all(
                wanted.iter().map(|topic_at| {
                    bridge.topic_ids(request.topics[*topic_at].name.0.as_str(), calls)
                }),
            )
            .await
        };
    for (topic_at, ids) in wanted.iter().zip(ids_per_topic) {
        codes[*topic_at] = match ids {
            Ok(Some((stream, topic))) if reads.covers(stream, topic) => ERROR_NONE,
            Ok(Some(_)) => ERROR_GROUP_AUTHORIZATION_FAILED,
            Ok(None) => ERROR_UNKNOWN_TOPIC_OR_PARTITION,
            Err(error) => error.to_offset_error_code(),
        };
    }
    codes
}

/// Logs a request whose partitions `admit` refused: a warning at most once per
/// [`REFUSAL_WARN_EVERY`], since a consumer commits every few seconds, and debug otherwise.
fn log_refusal(
    principal: &AuthenticatedPrincipal,
    request: &OffsetCommitRequest,
    topics: &[OffsetCommitResponseTopic],
) {
    let refused = topics.iter().find(|topic| {
        topic
            .partitions
            .iter()
            .any(|partition| partition.error_code == ERROR_GROUP_AUTHORIZATION_FAILED)
    });
    let Some(refused) = refused else {
        return;
    };
    let cause = "the principal may not read the topic in Iggy; grant it a read or manage \
                 permission on topics or streams, on the topic's stream, or on the topic";
    let (principal, group, kafka_topic) = (
        principal.username.as_str(),
        request.group_id.0.as_str(),
        refused.name.0.as_str(),
    );
    if warn_due(&REFUSAL_WARNED_AT, REFUSAL_WARN_EVERY, unix_secs()) {
        tracing::warn!(
            principal,
            group,
            kafka_topic,
            "OffsetCommit answered GROUP_AUTHORIZATION_FAILED: {cause}"
        );
    } else {
        tracing::debug!(
            principal,
            group,
            kafka_topic,
            "OffsetCommit answered GROUP_AUTHORIZATION_FAILED: {cause}"
        );
    }
}

/// One requested partition that passed the gateway's own checks.
#[derive(Clone, Copy)]
struct Planned<'a> {
    /// Where its code goes: (topic, partition) in the answer.
    at: (usize, usize),
    target: &'a TopicTarget,
    index: u32,
    /// The incarnation of the topic for the coordinator log, `None` when it is not known.
    incarnation: Option<u64>,
    /// The incarnation of the partition for the store in Iggy. A zero context names none.
    context: PartitionContext,
    geo: bool,
}

impl Planned<'_> {
    /// This partition with the incarnations of `topic`, `None` when `topic` has no such partition.
    fn of(self, topic: &CommitTopic) -> Option<Self> {
        Some(Self {
            incarnation: topic.incarnation,
            context: topic.partition(self.index)?,
            geo: topic.geo,
            ..self
        })
    }
}

/// The commits of one request, which go to the coordinator log, if there is one, and then to Iggy.
struct Commits<'a> {
    bridge: &'a IggyBridge,
    coordination: Option<&'a Coordination>,
    committer: &'a CommitRequest,
    request: &'a OffsetCommitRequest,
    calls: &'a OffsetCalls,
}

impl Commits<'_> {
    /// Commits each offset of `plans`, and puts each failure's code in `topics`.
    ///
    /// The partitions of the topics that the gateway knows go first, so they do not wait for a read
    /// of the others.
    async fn run(&self, plans: Vec<Planned<'_>>, topics: &mut [OffsetCommitResponseTopic]) {
        let mut answer = Answer {
            topics,
            unknown: UnknownFailures::default(),
        };
        let known: Vec<Option<CommitTopic>> = self
            .request
            .topics
            .iter()
            .map(|topic| self.bridge.commit_topic(topic.name.0.as_str()))
            .collect();
        let mut ready = Vec::with_capacity(plans.len());
        let mut unknown = Vec::new();
        for planned in plans {
            match known[planned.at.0]
                .as_ref()
                .and_then(|topic| planned.of(topic))
            {
                Some(planned) => ready.push(planned),
                None => unknown.push(planned),
            }
        }
        self.log_then_store(&ready, &mut answer).await;
        if !unknown.is_empty() {
            let found = self.find_in_iggy(unknown, &mut answer).await;
            self.log_then_store(&found, &mut answer).await;
        }
        answer.unknown.log(self.request);
    }

    /// Appends each offset of `plans` to the log, if there is one, and then stores it in Iggy. When
    /// the log refuses them, each gets its code, and Iggy keeps what it holds. When Iggy fails, the
    /// next commit of the same offset stores it there again.
    async fn log_then_store(&self, plans: &[Planned<'_>], answer: &mut Answer<'_>) {
        if plans.is_empty() {
            return;
        }
        if let Some(coordination) = self.coordination {
            let offsets = logged_offsets(self.request, plans, unix_millis());
            // The log stops waiting where the Iggy stores do.
            let logged = coordination
                .commit_offsets(self.committer, offsets, self.calls.deadline())
                .await;
            if let Err(code) = logged {
                for planned in plans {
                    answer.set_code(planned.at, code);
                }
                return;
            }
        }
        store_in_iggy(self.bridge, self.request, plans, self.calls, answer).await;
    }

    /// The partitions of `plans` that Iggy holds, with their incarnations. Each other one gets its
    /// code in `answer`.
    async fn find_in_iggy<'p>(
        &self,
        plans: Vec<Planned<'p>>,
        answer: &mut Answer<'_>,
    ) -> Vec<Planned<'p>> {
        let wanted: BTreeSet<usize> = plans.iter().map(|planned| planned.at.0).collect();
        let for_log = self.coordination.is_some();
        let reads = join_all(wanted.iter().map(|topic_at| {
            let kafka_topic = self.request.topics[*topic_at].name.0.as_str();
            self.bridge
                .read_commit_topic(kafka_topic, for_log, self.calls)
        }))
        .await;
        let read: BTreeMap<usize, core::result::Result<Option<CommitTopic>, BridgeError>> =
            wanted.into_iter().zip(reads).collect();
        plans
            .into_iter()
            .filter_map(|planned| {
                match &read[&planned.at.0] {
                    Ok(topic) => {
                        let found = topic.as_ref().and_then(|topic| planned.of(topic));
                        if found.is_none() {
                            answer.set_code(planned.at, ERROR_UNKNOWN_TOPIC_OR_PARTITION);
                        }
                        return found;
                    }
                    Err(error) => answer.refuse(planned.at, error),
                }
                None
            })
            .collect()
    }
}

/// The codes of one request's partitions, as its commits fill them in.
struct Answer<'a> {
    topics: &'a mut [OffsetCommitResponseTopic],
    unknown: UnknownFailures,
}

impl Answer<'_> {
    /// Gives the partition `at`, (topic, partition) in the request, the code of `error`.
    fn refuse(&mut self, at: (usize, usize), error: &BridgeError) {
        self.set_code(at, error.to_offset_error_code());
        self.unknown.note(at, error);
    }

    fn set_code(&mut self, at: (usize, usize), code: i16) {
        let (topic_at, partition_at) = at;
        self.topics[topic_at].partitions[partition_at].error_code = code;
    }
}

/// The partitions of one request that its client sees as `UNKNOWN_SERVER_ERROR` (-1).
#[derive(Default)]
struct UnknownFailures {
    count: usize,
    first: Option<UnknownFailure>,
}

struct UnknownFailure {
    /// The partition: (topic, partition) in the request.
    at: (usize, usize),
    error: String,
    cause: &'static str,
}

impl UnknownFailures {
    /// Counts `error`, which refused the partition `at`, when the client sees no other code for it.
    fn note(&mut self, at: (usize, usize), error: &BridgeError) {
        if error.to_offset_error_code() != ERROR_UNKNOWN_SERVER_ERROR {
            return;
        }
        self.count += 1;
        if self.first.is_none() {
            self.first = Some(UnknownFailure {
                at,
                error: error.to_string(),
                cause: offset_refusal_cause(error),
            });
        }
    }

    /// Logs the first failure, and how many there are. One line per request: a full partition or an
    /// old server refuses each commit, every few seconds.
    fn log(&self, request: &OffsetCommitRequest) {
        let Some(first) = &self.first else {
            return;
        };
        let (topic_at, partition_at) = first.at;
        let topic = &request.topics[topic_at];
        tracing::error!(
            group = request.group_id.0.as_str(),
            kafka_topic = topic.name.0.as_str(),
            partition = topic.partitions[partition_at].partition_index,
            refused = self.count,
            error = first.error,
            cause = first.cause,
            "Iggy refused Kafka offset commits"
        );
    }
}

/// The offset of each of `plans` as the coordinator log keeps it.
fn logged_offsets(
    request: &OffsetCommitRequest,
    plans: &[Planned<'_>],
    commit_timestamp_ms: i64,
) -> Vec<(String, i32, CommittedOffset)> {
    plans
        .iter()
        .map(|planned| {
            let (topic_at, partition_at) = planned.at;
            let topic = &request.topics[topic_at];
            let partition = &topic.partitions[partition_at];
            let committed = CommittedOffset {
                offset: partition.committed_offset,
                leader_epoch: partition.committed_leader_epoch,
                metadata: partition
                    .committed_metadata
                    .as_ref()
                    .map(ToString::to_string),
                commit_timestamp_ms,
                topic_incarnation: planned.incarnation,
            };
            (
                topic.name.0.to_string(),
                partition.partition_index,
                committed,
            )
        })
        .collect()
}

/// The Iggy topic of each requested topic, in request order.
fn targets(
    bridge: &IggyBridge,
    request: &OffsetCommitRequest,
) -> Vec<core::result::Result<TopicTarget, BridgeError>> {
    request
        .topics
        .iter()
        .map(|topic| bridge.topic_target(topic.name.0.as_str()))
        .collect()
}

/// The answer with the code of each partition that fails the gateway's own checks, and the
/// partitions that pass them. With `keeps_metadata`, metadata over Kafka's limit fails.
fn plan<'a>(
    request: &OffsetCommitRequest,
    targets: &'a [core::result::Result<TopicTarget, BridgeError>],
    keeps_metadata: bool,
) -> (Vec<OffsetCommitResponseTopic>, Vec<Planned<'a>>) {
    let mut topics = same_code(request, ERROR_NONE);
    let mut planned = Vec::new();
    for (topic_at, (topic, target)) in request.topics.iter().zip(targets).enumerate() {
        for (partition_at, partition) in topic.partitions.iter().enumerate() {
            let oversized = keeps_metadata
                && partition
                    .committed_metadata
                    .as_ref()
                    .is_some_and(|metadata| {
                        metadata.encode_utf16().count() > MAX_OFFSET_METADATA_BYTES
                    });
            let code = match (target, u32::try_from(partition.partition_index)) {
                _ if oversized => ERROR_OFFSET_METADATA_TOO_LARGE,
                (Err(error), _) => error.to_offset_error_code(),
                (Ok(_), Err(_)) => ERROR_UNKNOWN_TOPIC_OR_PARTITION,
                (Ok(target), Ok(index)) => {
                    planned.push(Planned {
                        at: (topic_at, partition_at),
                        target,
                        index,
                        incarnation: None,
                        context: PartitionContext::default(),
                        geo: false,
                    });
                    continue;
                }
            };
            topics[topic_at].partitions[partition_at].error_code = code;
        }
    }
    (topics, planned)
}

/// Stores the offset of each partition of `plans` in Iggy, and puts each failure's code in
/// `answer`. The slots run at once, each one partition at a time, and a partition that the
/// deadline leaves out answers 14 and makes no call. So does one that Iggy refuses because the topic
/// was created again, and the next commit then goes to the new topic.
async fn store_in_iggy(
    bridge: &IggyBridge,
    request: &OffsetCommitRequest,
    plans: &[Planned<'_>],
    calls: &OffsetCalls,
    answer: &mut Answer<'_>,
) {
    let commits: Vec<_> = plans
        .iter()
        .map(|planned| {
            let (topic_at, partition_at) = planned.at;
            OffsetWrite {
                topic: planned.target,
                partition: planned.index,
                offset: request.topics[topic_at].partitions[partition_at].committed_offset,
                context: planned.context,
                geo: planned.geo,
            }
        })
        .collect();
    let results = bridge
        .commit_group_offsets(request.group_id.0.as_str(), &commits, calls)
        .await;
    for (planned, result) in plans.iter().zip(&results) {
        let Err(error) = result else {
            continue;
        };
        // The topic is gone, or another one has its name now.
        if error.to_offset_error_code() == ERROR_UNKNOWN_TOPIC_OR_PARTITION
            || matches!(error, BridgeError::Iggy(IggyError::HistoryUnavailable))
        {
            bridge.forget_commit_topic(request.topics[planned.at.0].name.0.as_str());
        }
        answer.refuse(planned.at, error);
    }
}

/// Every requested topic and partition, in request order, with `code`.
fn same_code(request: &OffsetCommitRequest, code: i16) -> Vec<OffsetCommitResponseTopic> {
    request
        .topics
        .iter()
        .map(|topic| {
            OffsetCommitResponseTopic::default()
                .with_name(topic.name.clone())
                .with_partitions(
                    topic
                        .partitions
                        .iter()
                        .map(|partition| {
                            OffsetCommitResponsePartition::default()
                                .with_partition_index(partition.partition_index)
                                .with_error_code(code)
                        })
                        .collect(),
                )
        })
        .collect()
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_response(version: i16, topics: Vec<OffsetCommitResponseTopic>) -> Result<Bytes> {
    let echoed: usize = topics
        .iter()
        .map(|topic| topic.name.0.len() + topic.partitions.len() * PER_PARTITION_BYTES)
        .sum();
    encode_message(
        &OffsetCommitResponse::default().with_topics(topics),
        version,
        16 + echoed,
    )
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names from one step to the next"
)]
mod tests {
    use std::sync::Arc;

    use bytes::BytesMut;
    use iggy::prelude::{Permissions, StreamPermissions};
    use kafka_protocol::messages::offset_commit_request::{
        OffsetCommitRequestPartition, OffsetCommitRequestTopic,
    };
    use kafka_protocol::messages::{GroupId, TopicName};
    use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
    use tokio::time::{Instant, advance};

    use super::*;
    use crate::auth::{TopicReads, UserKey};
    use crate::bridge::{TopicShape, TopicShapes};
    use crate::group::{CONSUMER_PROTOCOL_TYPE, JoinRequest};
    use crate::protocol::acl::PrincipalPermissions;
    use crate::protocol::api::ERROR_UNKNOWN_MEMBER_ID;

    fn request(generation_id: i32, member_id: &'static str) -> OffsetCommitRequest {
        OffsetCommitRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("g")))
            .with_generation_id_or_member_epoch(generation_id)
            .with_member_id(StrBytes::from_static_str(member_id))
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(5),
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(1)
                            .with_committed_offset(7),
                    ]),
            ])
    }

    /// A partition can fail when the gateway reads its topic, and at either of two rounds of
    /// stores. The log still gets one line for the whole request.
    #[test]
    fn given_partitions_refused_at_different_points_should_count_them_together() {
        let mut topics = same_code(&request(1, "m"), ERROR_NONE);
        let mut answer = Answer {
            topics: &mut topics,
            unknown: UnknownFailures::default(),
        };

        answer.refuse((0, 0), &BridgeError::Timeout);
        assert!(answer.unknown.first.is_none(), "the client sees a 14");
        answer.refuse(
            (0, 1),
            &BridgeError::Iggy(IggyError::TooManyConsumerOffsets),
        );
        answer.refuse((0, 0), &BridgeError::Iggy(IggyError::InvalidCommand));

        let UnknownFailures { count, first } = answer.unknown;
        assert_eq!(count, 2);
        assert_eq!(first.map(|first| first.at), Some((0, 1)), "the first one");
        let codes: Vec<i16> = topics[0]
            .partitions
            .iter()
            .map(|partition| partition.error_code)
            .collect();
        assert_eq!(codes, [ERROR_UNKNOWN_SERVER_ERROR; 2]);
    }

    fn body(version: i16, request: &OffsetCommitRequest) -> Bytes {
        let mut buf = BytesMut::new();
        request.encode(&mut buf, version).unwrap();
        buf.freeze()
    }

    async fn codes(version: i16, request: &OffsetCommitRequest) -> Vec<(String, i32, i16)> {
        let state = GatewayState::stub(8 * 1024 * 1024);
        codes_for(&state, None, version, request).await
    }

    /// The code of each partition that `principal` commits with `request`.
    async fn codes_for(
        state: &GatewayState,
        principal: Option<&AuthenticatedPrincipal>,
        version: i16,
        request: &OffsetCommitRequest,
    ) -> Vec<(String, i32, i16)> {
        let connection = ConnectionState::default();
        let mut response = handle(
            state,
            &connection,
            principal,
            version,
            body(version, request),
        )
        .await
        .expect_response("OffsetCommit answers");
        let response = OffsetCommitResponse::decode(&mut response, version).unwrap();
        response
            .topics
            .iter()
            .flat_map(|topic| {
                topic.partitions.iter().map(|partition| {
                    (
                        topic.name.0.to_string(),
                        partition.partition_index,
                        partition.error_code,
                    )
                })
            })
            .collect()
    }

    /// After a gateway restart every group is gone. A member's commit must make it rejoin.
    #[tokio::test]
    async fn given_an_unknown_group_when_a_member_commits_should_answer_unknown_member_id() {
        for version in [2, 8, 9] {
            assert_eq!(
                codes(version, &request(3, "m-1")).await,
                vec![
                    ("orders".to_string(), 0, ERROR_UNKNOWN_MEMBER_ID),
                    ("orders".to_string(), 1, ERROR_UNKNOWN_MEMBER_ID),
                ],
                "v{version}"
            );
        }
    }

    fn principal(read_topics: bool, permissions_known: bool) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            username: "ann".to_string(),
            user: Some(UserKey {
                user_id: 7,
                created_at: 1,
            }),
            permissions: PrincipalPermissions {
                read_topics,
                poll_messages: true,
                ..PrincipalPermissions::default()
            },
            topic_reads: Arc::default(),
            permissions_known,
            cached_login: None,
        }
    }

    /// The kind of [`CommitAccess`] that `principal` gets.
    fn access(principal: Option<&AuthenticatedPrincipal>) -> &'static str {
        match commit_access(principal) {
            CommitAccess::Any => "any",
            CommitAccess::Scoped(_) => "scoped",
            CommitAccess::Never => "never",
        }
    }

    /// `principal(false, true)` with a read grant on every topic of stream 1.
    fn on_stream_1() -> AuthenticatedPrincipal {
        let mut on_stream = principal(false, true);
        on_stream.topic_reads = Arc::new(TopicReads::of(&Permissions {
            streams: Some(BTreeMap::from([(
                1,
                StreamPermissions {
                    read_stream: true,
                    ..StreamPermissions::default()
                },
            )])),
            ..Permissions::default()
        }));
        on_stream
    }

    #[test]
    fn given_each_kind_of_principal_should_commit_only_where_iggy_would_create_its_group() {
        assert_eq!(access(None), "any", "no listener names principals");
        assert_eq!(
            access(Some(&AuthenticatedPrincipal::anonymous())),
            "any",
            "a listener that authenticates no one"
        );
        assert_eq!(access(Some(&principal(true, true))), "any");
        assert_eq!(
            access(Some(&principal(false, true))),
            "never",
            "polling alone does not create a consumer group in Iggy"
        );
        assert_eq!(
            access(Some(&principal(true, false))),
            "never",
            "permissions never read"
        );
        assert_eq!(
            access(Some(&on_stream_1())),
            "scoped",
            "a grant on one stream covers that stream's topics"
        );

        let unread_anonymous = AuthenticatedPrincipal {
            username: AuthenticatedPrincipal::ANONYMOUS.to_string(),
            user: None,
            permissions: PrincipalPermissions::default(),
            topic_reads: Arc::default(),
            permissions_known: false,
            cached_login: None,
        };
        assert_eq!(
            access(Some(&unread_anonymous)),
            "never",
            "an Iggy user named ANONYMOUS whose read failed is not the anonymous principal"
        );
    }

    /// The ids come from the change log, so a scoped check costs no Iggy call. A topic it does
    /// not show answers 3, which clients retry, as for a topic deleted meanwhile.
    #[tokio::test]
    async fn given_a_scoped_principal_should_refuse_each_topic_its_grants_do_not_cover() {
        let bridge = IggyBridge::offline_following();
        let shape = |stream_id| TopicShape {
            incarnation: 1,
            created_at: 1,
            partitions: 1,
            stream_id,
            topic_id: 4,
            geo: false,
        };
        bridge.show_topic_shapes(TopicShapes::from([
            ("orders".to_string(), shape(1)),
            ("refunds".to_string(), shape(2)),
        ]));
        let request = request(-1, "").with_topics(
            ["orders", "refunds", "payments"]
                .into_iter()
                .map(|name| {
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str(name)))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default().with_committed_offset(1),
                        ])
                })
                .collect(),
        );
        let targets = targets(&bridge, &request);
        let (mut topics, planned) = plan(&request, &targets, true);
        let calls = OffsetCalls::new(Instant::now() + Duration::from_secs(1));

        let principal = on_stream_1();
        let access = commit_access(Some(&principal));
        let admitted = admit(&bridge, access, &request, planned, &mut topics, &calls).await;

        assert_eq!(
            admitted
                .iter()
                .map(|planned| planned.at)
                .collect::<Vec<_>>(),
            [(0, 0)]
        );
        let codes: Vec<i16> = topics
            .iter()
            .map(|topic| topic.partitions[0].error_code)
            .collect();
        assert_eq!(
            codes,
            [
                ERROR_NONE,
                ERROR_GROUP_AUTHORIZATION_FAILED,
                ERROR_UNKNOWN_TOPIC_OR_PARTITION
            ]
        );
    }

    /// A commit of a member refreshes its session. A principal that may read no topic refreshes
    /// none, and gets the same code whether the member exists or not.
    #[tokio::test(start_paused = true)]
    async fn given_a_principal_that_may_read_no_topic_when_committing_should_not_ask_the_group() {
        const SESSION: Duration = Duration::from_secs(10);
        let state = GatewayState::stub(8 * 1024 * 1024);
        let joined = state
            .groups
            .join(&JoinRequest {
                group_id: StrBytes::from_static_str("g"),
                session_timeout: SESSION,
                rebalance_timeout: SESSION,
                member_id: StrBytes::new(),
                group_instance_id: None,
                client_id: StrBytes::new(),
                client_host: StrBytes::new(),
                protocol_type: StrBytes::from_static_str(CONSUMER_PROTOCOL_TYPE),
                protocols: vec![(StrBytes::from_static_str("range"), Bytes::new())],
                require_known_member_id: false,
                supports_skip_assignment: false,
            })
            .await;
        let commit = request(joined.generation_id, "").with_member_id(joined.member_id.clone());
        let ann = principal(false, true);
        let mut refused = Vec::new();

        for _ in 0..3 {
            advance(SESSION / 3).await;
            refused.extend(codes_for(&state, Some(&ann), 9, &commit).await);
        }
        refused.extend(codes_for(&state, Some(&ann), 9, &request(3, "m-1")).await);
        advance(SESSION / 3).await;
        let after_the_session = codes_for(&state, None, 9, &commit).await;

        assert_eq!(joined.error, ERROR_NONE);
        assert_eq!(refused.len(), 8);
        assert!(
            refused
                .iter()
                .all(|(_, _, code)| *code == ERROR_GROUP_AUTHORIZATION_FAILED),
            "{refused:?}"
        );
        assert!(
            after_the_session
                .iter()
                .all(|(_, _, code)| *code == ERROR_UNKNOWN_MEMBER_ID),
            "the member left when its own session ended, {after_the_session:?}"
        );
    }

    #[tokio::test]
    async fn given_no_bridge_when_committing_should_answer_retriable_on_every_partition() {
        assert_eq!(
            codes(9, &request(-1, "")).await,
            vec![
                ("orders".to_string(), 0, ERROR_COORDINATOR_LOAD_IN_PROGRESS),
                ("orders".to_string(), 1, ERROR_COORDINATOR_LOAD_IN_PROGRESS),
            ]
        );
    }

    #[test]
    fn given_bridge_errors_when_mapped_for_offsets_should_keep_retriable_failures_retriable() {
        for retriable in [
            BridgeError::Timeout,
            BridgeError::Iggy(IggyError::Disconnected),
            BridgeError::Iggy(IggyError::TransientNotCommitted),
            BridgeError::Iggy(IggyError::RequestTooOld),
            BridgeError::Iggy(IggyError::LaneBlocked(7)),
            BridgeError::Iggy(IggyError::HistoryUnavailable),
        ] {
            assert_eq!(
                retriable.to_offset_error_code(),
                ERROR_COORDINATOR_LOAD_IN_PROGRESS
            );
        }
        assert_eq!(
            BridgeError::Iggy(IggyError::TooManyConsumerOffsets).to_offset_error_code(),
            ERROR_UNKNOWN_SERVER_ERROR
        );
        assert_eq!(
            BridgeError::Iggy(IggyError::TopicNameNotFound(
                "orders".to_string(),
                "kafka".to_string(),
            ))
            .to_offset_error_code(),
            ERROR_UNKNOWN_TOPIC_OR_PARTITION
        );
    }

    /// A partition left out of the answer reads as committed, so nothing short of a full answer
    /// may go back.
    #[tokio::test]
    async fn given_an_unreadable_request_should_close_rather_than_answer() {
        let state = GatewayState::stub(8 * 1024 * 1024);
        let connection = ConnectionState::default();

        let truncated = body(9, &request(-1, "")).slice(..5);
        assert!(
            handle(&state, &connection, None, 9, truncated)
                .await
                .is_close()
        );
        assert!(
            handle(&state, &connection, None, 10, body(9, &request(-1, "")))
                .await
                .is_close()
        );
    }
}
