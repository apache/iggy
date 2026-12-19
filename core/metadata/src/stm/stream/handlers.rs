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

use super::{
    Partition, PartitionChange, PartitionChangeKind, Stream, Topic, absolute_partition_ids_fault,
    admits_slab_key, assignment_members, members_for_topic,
};
use crate::change_log::{AppliedChange, change_actor, stream_body, topic_body};
use crate::stm::id_slab::IdSlab;
use crate::stm::lifecycle::LifecycleAction;
use crate::stm::result::{
    ApplyReply, CreatePartitionsResult, CreateStreamResult, CreateTopicResult,
    DeletePartitionsResult, DeleteStreamResult, DeleteTopicResult, DeletedResource,
    ShadowTopicResult, UpdateStreamResult, UpdateTopicResult,
};
use crate::stm::shadow::ShadowTopic;
use crate::stm::stream::StreamsInner;
use crate::stm::{ApplyContext, StateHandler};
use ahash::AHashMap;
use bytes::Bytes;
use consensus::ReplicaSet;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChange, WireStreamBody, WireStreamDeletedBody, WireStreamKey, WireTopicDeletedBody,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{
    CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeysRequest, UpdateStreamResolvedRequest,
};
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest, UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::topics::get_topic::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::{WireName, WireOptions};
use iggy_common::wire_conversions::{
    resource_options_from_wire, resource_options_to_wire, resource_options_to_wire_split,
};
use iggy_common::{
    GeoMode, HeaderKey, HeaderValue, IggyTimestamp, MaxTopicSize, OptionKey, OptionValue,
    OptionsProvenance, OptionsScope, ResourceOptions, TopicCreateOptions, TopicStats, TopicType,
    WrapSet, fix_options_by_mode, public_options, stream_wrap_set, validate_geo_mode_switch,
    validate_read_cache,
};
use server_common::sharding::{IggyNamespace, MAX_PARTITIONS, MAX_STREAMS, MAX_TOPICS};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

impl StateHandler for CreateStreamRequest {
    type State = StreamsInner;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a stream id at or above `MAX_STREAMS`, which fits `u32`"
    )]
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        if state.refuses_stream_name(self.name.as_str()) {
            return ApplyReply::err(CreateStreamResult::InvalidStreamName);
        }
        let name_arc: Arc<str> = Arc::from(self.name.as_str());
        if state.index.contains_key(&name_arc) {
            return ApplyReply::err(CreateStreamResult::NameAlreadyExists);
        }
        let Ok(options) = resource_options_from_wire(&self.options, true) else {
            return ApplyReply::err(CreateStreamResult::InvalidOptionValue);
        };
        // The edge replaces a client key with its wrapped form. A plaintext key
        // reaching apply means that step was skipped, and it is never stored.
        if options.contains_key(&HeaderKey::from(OptionKey::EncryptionKey)) {
            return ApplyReply::err(CreateStreamResult::InvalidOptionValue);
        }

        // Share one `Arc<StreamStats>` across both left-right buffers via the
        // registry (see `StatsRegistry`). The id the next insert will use is
        // deterministic, so both buffers resolve the same registry key.
        let id = state.items.vacant_key();
        if !admits_slab_key(id, MAX_STREAMS) {
            return ApplyReply::err(CreateStreamResult::TooManyStreams);
        }
        // The reply is cached for retries and folded into snapshots, so it is
        // projected here, before caching: internal keys such as the wrapped
        // stream key never leave the state machine. The projections come from
        // committed state alone, so every node caches the same reply. A replay
        // keeps the create-time KEK fingerprints, which a later rewrap outdates.
        let reply_options = public_reply_options(OptionsScope::Stream, &options);
        let stream_stats = state.stats_registry.stream(id);
        let new_stream = Stream {
            id,
            name: name_arc.clone(),
            created_at: timestamp,
            options,
            created_op: state.apply_context.metadata_op,
            shadow: None,
            stats: stream_stats,
            topics: IdSlab::new(),
            topic_index: AHashMap::default(),
            topics_by_creation: BTreeSet::new(),
        };
        let inserted = state
            .items
            .insert(Arc::new(new_stream), state.apply_context.metadata_op);
        debug_assert_eq!(inserted, id, "vacant_key must match the insert slot");
        // Validation found the name free, and the stream id is new.
        let _: Option<usize> = state.index.insert(name_arc, id);
        let _: bool = state.created_index.insert((timestamp.as_micros(), id));
        let changes = state
            .items
            .get(id)
            .and_then(|stream| stream_body(stream))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::StreamCreated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();

        // Reply body: a freshly created stream has no topics. The SDK
        // `create_stream` decodes a `GetStreamResponse`. Serialization is
        // local to this state machine (it owns the committed shape).
        let reply = ApplyReply::ok(
            GetStreamResponse {
                stream: StreamResponse {
                    id: id as u32,
                    created_at: timestamp.as_micros(),
                    topics_count: 0,
                    size_bytes: 0,
                    messages_count: 0,
                    name: self.name.clone(),
                    options: reply_options.0,
                    derived_options: reply_options.1,
                },
                topics: Vec::new(),
            }
            .to_bytes(),
        );
        ApplyReply { changes, ..reply }
    }
}

impl StateHandler for UpdateStreamResolvedRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(UpdateStreamResult::ShadowStreamReadOnly);
        }
        if self
            .name
            .as_ref()
            .is_some_and(|name| state.refuses_stream_name(name.as_str()))
        {
            return ApplyReply::err(UpdateStreamResult::InvalidStreamName);
        }
        if state.lifecycle_blocks(stream_id, None) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }
        let Some(current_stream) = state.items.get(stream_id) else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        // Every check runs before any mutation, so a refused patch leaves the
        // stream exactly as it was: no half-applied rename or option change.
        let new_name: Option<Arc<str>> = self.name.as_ref().map(|name| Arc::from(name.as_str()));
        if let Some(name) = &new_name
            && let Some(&existing_id) = state.index.get(name)
            && existing_id != stream_id
        {
            return ApplyReply::err(UpdateStreamResult::NameAlreadyExists);
        }
        let options = match patched_options(
            &current_stream.options,
            &self.explicit_options,
            &self.derived_options,
        ) {
            Ok(options) => options,
            Err(PatchError::InvalidValue) => {
                return ApplyReply::err(UpdateStreamResult::InvalidOptionValue);
            }
            Err(PatchError::TooLarge) => {
                return ApplyReply::err(UpdateStreamResult::OptionsBlockTooLarge);
            }
        };
        // An equal patch stores nothing new, so it must not copy a stream
        // that a checkpoint capture shares.
        if options == current_stream.options
            && new_name
                .as_ref()
                .is_none_or(|name| *name == current_stream.name)
        {
            return ApplyReply::ok(Bytes::new());
        }
        let before = stream_body(current_stream);

        let Some(stream) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
        else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        if let Some(name) = new_name {
            let _: Option<usize> = state.index.remove(&stream.name);
            stream.name = name.clone();
            let _: Option<usize> = state.index.insert(name, stream_id);
        }
        stream.options = options;
        // A patch of options that the body leaves out changes nothing public.
        let after = stream_body(stream);
        let changes = after
            .filter(|after| before.as_ref() != Some(after))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::StreamUpdated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for DeleteStreamRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeleteStreamResult::StreamNotFound);
        };
        if state.refuses_shadow_delete(stream_id) {
            return ApplyReply::err(DeleteStreamResult::ShadowStreamReadOnly);
        }

        if let Some(reply) = state.begin_lifecycle(stream_id, None, LifecycleAction::DeleteStream) {
            return reply;
        }
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(DeleteStreamResult::StreamNotFound);
        };
        let name = stream.name.clone();
        let (requested_op, actor) = state.deletion_origin();
        let deleted = WireName::new(name.as_ref())
            .ok()
            .map(|wire_name| WireStreamDeletedBody {
                key: WireStreamKey::from(stream.as_ref()),
                created_at: stream.created_at.as_micros(),
                name: wire_name,
                requested_op,
            });
        // Roll the stream out of the node totals and evict its entries, so a
        // reused slab id starts with fresh stats. Before the removal: the
        // committed tree is what names the entries.
        state.stats_registry.remove_stream(stream_id, stream);
        let removed = state
            .items
            .remove(stream_id, state.apply_context.metadata_op);
        let _: Option<usize> = state.index.remove(&name);
        let _: bool = state
            .created_index
            .remove(&(removed.created_at.as_micros(), stream_id));
        state.revision = state.revision.wrapping_add(1);
        state.namespace_revision = state.revision;
        for (topic_id, topic) in &removed.topics {
            state.retire_partitions(
                stream_id,
                topic_id,
                &topic.partitions,
                topic.skips_object_deletes(),
            );
            state.catalog_counts.remove_topic(topic);
        }
        // The dropped stream may have held groups with pending revocations.
        state.recompute_consumer_group_metadata();
        ApplyReply {
            deleted_resource: Some(DeletedResource::Stream(stream_id)),
            changes: deleted
                .map(|body| AppliedChange::new(&WireMetadataChange::StreamDeleted(body), actor))
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for CreateTopicWithAssignmentsRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.request.stream_id) else {
            return ApplyReply::err(CreateTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(CreateTopicResult::ShadowStreamReadOnly);
        }
        create_topic(state, stream_id, None, self, timestamp)
    }
}

/// Where a topic goes whose create does not pick its id.
#[derive(Debug, Clone, Copy)]
pub enum FixedTopic<'a> {
    /// A shadow topic: at the peer's topic id, serving the peer's
    /// incarnation.
    Shadow {
        topic_id: usize,
        shadow: ShadowTopic,
    },
    /// A geo topic taken back from the store of a cluster that lost every
    /// disk: at that cluster's topic id, with its partitions at that
    /// cluster's revision, so their objects keep their keys.
    Restored {
        topic_id: usize,
        created_revision: u64,
        retired_cluster_uid: u128,
    },
    /// A topic a migration imports: at the source cluster's topic id.
    Imported {
        topic_id: usize,
        deleted_up_to_offsets: &'a [u64],
    },
}

impl FixedTopic<'_> {
    const fn topic_id(self) -> usize {
        match self {
            Self::Shadow { topic_id, .. }
            | Self::Restored { topic_id, .. }
            | Self::Imported { topic_id, .. } => topic_id,
        }
    }

    const fn deleted_up_to_offset(self, partition_id: usize) -> u64 {
        match self {
            Self::Imported {
                deleted_up_to_offsets,
                ..
            } => deleted_up_to_offsets[partition_id],
            Self::Shadow { .. } | Self::Restored { .. } => 0,
        }
    }

    const fn shadow(self) -> Option<ShadowTopic> {
        match self {
            Self::Shadow { shadow, .. } => Some(shadow),
            Self::Restored { .. } | Self::Imported { .. } => None,
        }
    }

    const fn recovered_from(self) -> Option<u128> {
        match self {
            Self::Restored {
                retired_cluster_uid,
                ..
            } => Some(retired_cluster_uid),
            Self::Shadow { .. } | Self::Imported { .. } => None,
        }
    }
}

/// Create the topic that `request` describes in the stream `stream_id`: at
/// the lowest free topic id, or where `fixed` says.
pub fn create_topic(
    state: &mut StreamsInner,
    stream_id: usize,
    fixed: Option<FixedTopic<'_>>,
    request: &CreateTopicWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if state.lifecycle_blocks_topic_creation(stream_id) {
        return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
    }
    let name_arc: Arc<str> = Arc::from(request.request.name.as_str());
    // Validate under a short immutable borrow that ends before the
    // revision bump below takes `&mut state`.
    let topic_id = match created_topic_id(state, stream_id, fixed, request, &name_arc) {
        ControlFlow::Continue(topic_id) => topic_id,
        ControlFlow::Break(reply) => return reply,
    };

    // Decoded before the revision bump and the stats-registry insert below,
    // so a block this build cannot read at all leaves no orphaned registry
    // entry and wakes no reconciler.
    let mut options = match committed_topic_options(state, stream_id, request) {
        ControlFlow::Continue(options) => options,
        ControlFlow::Break(reply) => return reply,
    };

    let Ok(partition_members) = assignment_members(&request.partitions) else {
        return ApplyReply::err(CreateTopicResult::InvalidReplicationFactor);
    };

    // Past validation: this commit adds partitions, so bump the
    // monotonic revision and stamp every new partition with it.
    let new_revision = match fixed {
        Some(FixedTopic::Restored {
            created_revision, ..
        }) => created_revision,
        _ => state.revision.wrapping_add(1),
    };
    state.revision = new_revision;
    state.namespace_revision = state.revision;

    let Some(topic_stats) = new_topic_stats(state, stream_id, topic_id) else {
        return ApplyReply::err(CreateTopicResult::StreamNotFound);
    };

    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(CreateTopicResult::StreamNotFound);
    };

    let shadow = fixed.and_then(FixedTopic::shadow);
    let resolved = fix_options_by_mode(&mut options, shadow.map(|shadow| shadow.geo_mode));
    let new_topic = Topic {
        id: topic_id,
        name: name_arc.clone(),
        created_at: timestamp,
        resolved,
        options,
        stats: topic_stats,
        partitions: Vec::new(),
        round_robin_counter: Arc::new(AtomicUsize::new(0)),
        consumer_groups: BTreeMap::new(),
        consumer_group_index: AHashMap::default(),
        next_consumer_group_id: 0,
        consumer_group_catalog_op: 0,
        created_op: state.apply_context.metadata_op,
        shadow,
        recovered_from: fixed.and_then(FixedTopic::recovered_from),
    };

    let inserted = if fixed.is_some() {
        // Validation found the key free.
        let _: bool = stream.topics.insert_at(topic_id, new_topic);
        topic_id
    } else {
        stream.topics.insert(new_topic)
    };
    debug_assert_eq!(inserted, topic_id, "vacant_key must match the insert slot");
    state.catalog_counts.topics += 1;
    if let Some(topic) = stream.topics.get_mut(inserted) {
        let skips_object_deletes = topic.skips_object_deletes();
        for (partition, members) in request.partitions.iter().zip(partition_members) {
            let id = partition.partition_id as usize;
            let partition = Partition {
                id,
                consensus_group_id: partition.consensus_group_id,
                created_at: timestamp,
                created_revision: new_revision,
                created_view: partition.initial_view,
                deleted_up_to_offset: fixed.map_or(0, |source| source.deleted_up_to_offset(id)),
                members,
                retirement_debt_op: 0,
                created_op: state.apply_context.metadata_op,
                configuration_epoch: 0,
                incarnations: Vec::new(),
                epoch_view: 0,
                transition: None,
                first_offset_deleted: false,
            };
            state.placement_index.insert(&partition);
            state.recent_partition_changes.push(
                new_revision,
                PartitionChange {
                    namespace: IggyNamespace::new(stream_id, inserted, partition.id),
                    created_revision: new_revision,
                    kind: PartitionChangeKind::Created,
                    skips_object_deletes,
                },
            );
            topic.partitions.push(partition);
        }
        topic.debug_assert_partition_ids_ascend();
    }

    // Validation found the name free, and the topic id is new.
    let _: Option<usize> = stream.topic_index.insert(name_arc, topic_id);
    let _: bool = stream
        .topics_by_creation
        .insert((timestamp.as_micros(), topic_id));

    topic_created_reply(stream, topic_id, request, &state.apply_context)
}

/// The stats of the new topic `topic_id`, for [`create_topic`]: one `Arc`
/// that both left-right buffers share through the registry, parented to the
/// shared stats of the stream. The id that the insert uses is deterministic
/// across buffers. `None` when the stream does not exist. The immutable
/// borrow ends before the caller takes the stream mutably, so the registry
/// access (a sibling field) does not alias.
fn new_topic_stats(
    state: &StreamsInner,
    stream_id: usize,
    topic_id: usize,
) -> Option<Arc<TopicStats>> {
    let parent_stats = state.items.get(stream_id)?.stats.clone();
    Some(
        state
            .stats_registry
            .topic(stream_id, topic_id, parent_stats),
    )
}

/// The id the topic of a create gets in the stream `stream_id`, after the
/// checks that refuse the create before any mutation.
fn created_topic_id(
    state: &StreamsInner,
    stream_id: usize,
    fixed: Option<FixedTopic<'_>>,
    request: &CreateTopicWithAssignmentsRequest,
    name_arc: &Arc<str>,
) -> ControlFlow<ApplyReply, usize> {
    let Some(stream) = state.items.get(stream_id) else {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::StreamNotFound));
    };
    if stream.topic_index.contains_key(name_arc)
        || fixed.is_some_and(|fixed| stream.topics.contains(fixed.topic_id()))
    {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::NameAlreadyExists));
    }
    // Revisions only rise, and the reconcilers read the partition changes
    // after the revision they last saw.
    if let Some(FixedTopic::Restored {
        created_revision, ..
    }) = fixed
        && created_revision <= state.revision
    {
        return ControlFlow::Break(ApplyReply::err(ShadowTopicResult::InvalidTopicId));
    }
    // Topic slabs are per stream, so this caps topics WITHIN one stream.
    let topic_id = fixed.map_or_else(|| stream.topics.vacant_key(), FixedTopic::topic_id);
    if !admits_slab_key(topic_id, MAX_TOPICS) {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::TooManyTopics));
    }
    // Checked before any mutation, so a rejected batch leaves no
    // half-built topic.
    if let Some(fault) = absolute_partition_ids_fault(&request.partitions) {
        return ControlFlow::Break(ApplyReply::err(fault));
    }
    ControlFlow::Continue(topic_id)
}

/// The options a created topic stores: the derived block, the explicit block
/// over it, and every typed key at its resolved value.
pub fn committed_topic_options(
    state: &StreamsInner,
    stream_id: usize,
    request: &CreateTopicWithAssignmentsRequest,
) -> ControlFlow<ApplyReply, ResourceOptions> {
    // Both blocks were validated and resolved at admission, so apply reads
    // them leniently: a key this build does not know is skipped, not
    // refused. Refusing would make the verdict depend on the build, and a
    // replica that predates a key would then be missing a topic its peers
    // committed.
    let explicit = TopicCreateOptions::parse_committed(&request.request.options);
    let derived = TopicCreateOptions::parse_committed(&request.derived_options);
    let (Ok(explicit_map), Ok(derived_map)) = (
        resource_options_from_wire(&request.request.options, true),
        resource_options_from_wire(&request.derived_options, false),
    ) else {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::InvalidOptionValue));
    };
    let mut resolved = explicit.resolved_over(&derived);
    // The durability fields have no unset state, so a block without the key
    // parses as replicated. The derived block holds what admission chose for
    // the topic, which the overwrite below must keep.
    if !explicit_map.contains_key(&HeaderKey::from(OptionKey::Durability)) {
        resolved.durability = derived.durability;
    }
    if !explicit_map.contains_key(&HeaderKey::from(OptionKey::ConsumerOffsetDurability)) {
        resolved.consumer_offset_durability = derived.consumer_offset_durability;
    }
    let Ok(resolved_map) = resolved.to_option_map() else {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::InvalidOptionValue));
    };
    // A geo topic's primary uploads a send before its partition encrypts
    // it, so the topic would store an encrypted stream's messages in the
    // clear. A stream gets its key at creation only, so a topic create is
    // the one place to refuse the pair, and only here does the stream's
    // committed state decide it.
    if resolved.is_geo()
        && state
            .items
            .get(stream_id)
            .is_some_and(|stream| !matches!(stream_wrap_set(&stream.options), Ok(None)))
    {
        return ControlFlow::Break(ApplyReply::err(CreateTopicResult::FeatureUnavailable));
    }

    // Explicit wins on collision. `partitions_count` cannot appear here at
    // all: it is a fixed field of the command, not an option key.
    let mut options = derived_map;
    options.extend(explicit_map);
    // A client may send the literal server-default sentinel (0) for a typed
    // key. The typed fields normalize it to absent and resolve the node
    // default, so the map has to report the resolved value too: otherwise
    // the merge above drops the derived entry and one `GetTopic` response
    // carries the resolved value in the fixed field and 0 in the options
    // block. Provenance is left alone - the client did name the key.
    for (key, resolved_value) in resolved_map {
        if let Some(option) = options.get_mut(&key) {
            option.value = resolved_value.value;
        }
    }
    ControlFlow::Continue(options)
}

/// The reply of a topic create, with the change record of the topic it added.
fn topic_created_reply(
    stream: &Stream,
    topic_id: usize,
    request: &CreateTopicWithAssignmentsRequest,
    apply_context: &ApplyContext,
) -> ApplyReply {
    let Some(topic) = stream.topics.get(topic_id) else {
        return ApplyReply::err(CreateTopicResult::StreamNotFound);
    };
    let changes = topic_body(stream, topic)
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::TopicCreated(body),
                change_actor(apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(encode_create_topic_reply(
            &request.request.name,
            topic_id,
            topic,
            apply_context.metadata_op,
            request.initial_segments_count,
        ))
    }
}

/// A create reply's option blocks: the public projection, or none for a
/// resource this build cannot serve. The resource is stored either way, so the
/// committed verdict never depends on the local catalog.
pub fn public_reply_options(
    scope: OptionsScope,
    stored: &ResourceOptions,
) -> (WireOptions, WireOptions) {
    public_options(scope, stored)
        .and_then(|public| resource_options_to_wire_split(&public))
        .unwrap_or_else(|_| (WireOptions::empty(), WireOptions::empty()))
}

/// Encode the `CreateTopic` reply as `[TopicResponse][PartitionResponse]*`,
/// the `GetTopicResponse` shape the SDK already decodes, so the create
/// reply deserializes without a schema break. The partitions have not been
/// materialized yet, so they carry the count the committed create recorded,
/// the same count an immediate `GetTopic` reports for a partition whose
/// storage is still absent. The count travels in the replicated body: a
/// create committed before that field existed decodes it as zero, so replay
/// reproduces the reply those builds recorded rather than this build's floor.
/// Returns empty bytes on a `u32` overflow (same contract as a validation
/// rejection) rather than saturating to `u32::MAX`.
fn encode_create_topic_reply(
    name: &WireName,
    topic_id: usize,
    topic: &Topic,
    metadata_op: u64,
    initial_segments_count: u32,
) -> Bytes {
    let Ok(topic_id_u32) = u32::try_from(topic_id) else {
        return Bytes::new();
    };
    let Ok(partitions_count_u32) = u32::try_from(topic.partitions.len()) else {
        return Bytes::new();
    };
    let (options, derived_options) = public_reply_options(OptionsScope::Topic, &topic.options);
    let header = TopicResponse {
        id: topic_id_u32,
        created_at: topic.created_at.into(),
        partitions_count: partitions_count_u32,
        size_bytes: 0,
        messages_count: 0,
        name: name.clone(),
        options,
        derived_options,
    };
    let Ok(partitions_resp) = topic
        .partitions
        .iter()
        .map(|p| {
            u32::try_from(p.id).map(|id| PartitionResponse {
                id,
                created_at: p.created_at.into(),
                segments_count: initial_segments_count,
                current_offset: 0,
                size_bytes: 0,
                messages_count: 0,
                context: PartitionContext {
                    incarnation: p.created_revision,
                    owner_generation: 0,
                    metadata_op,
                },
                // A new topic always lists its members. Nothing is in sync
                // before the partition's primary first reports.
                members: p.members.map_or_default(|members| members.nodes().to_vec()),
                in_sync_members: Vec::new(),
            })
        })
        .collect::<Result<Vec<PartitionResponse>, _>>()
    else {
        return Bytes::new();
    };

    GetTopicResponse {
        topic: header,
        partitions: partitions_resp,
    }
    .to_bytes()
}

impl StateHandler for UpdateTopicResolvedRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(UpdateTopicResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        if state.lifecycle_blocks(stream_id, Some(topic_id)) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }
        let Some(current_stream) = state.items.get(stream_id) else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        let Some(current_topic) = current_stream.topics.get(topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        if let Some(fault) = geo_patch_fault(self, current_topic) {
            return ApplyReply::err(fault);
        }
        // Every check runs before any mutation, so a refused patch leaves the
        // topic exactly as it was: no half-applied rename or option change.
        // The blocks are read leniently, a key this build does not know is
        // stored rather than refused, so the verdict never depends on the
        // build applying it.
        let new_name: Option<Arc<str>> = self.name.as_ref().map(|name| Arc::from(name.as_str()));
        if let Some(name) = &new_name
            && let Some(&existing_id) = current_stream.topic_index.get(name)
            && existing_id != topic_id
        {
            return ApplyReply::err(UpdateTopicResult::NameAlreadyExists);
        }
        let options = match patched_options(
            &current_topic.options,
            &self.explicit_options,
            &self.derived_options,
        ) {
            Ok(options) => options,
            Err(PatchError::InvalidValue) => {
                return ApplyReply::err(UpdateTopicResult::InvalidOptionValue);
            }
            Err(PatchError::TooLarge) => {
                return ApplyReply::err(UpdateTopicResult::OptionsBlockTooLarge);
            }
        };
        if let Some(fault) = patched_limits_fault(self, current_topic, &options) {
            return ApplyReply::err(fault);
        }
        // An equal patch stores nothing new, so it must not copy a stream
        // that a checkpoint capture shares.
        if options == current_topic.options
            && new_name
                .as_ref()
                .is_none_or(|name| *name == current_topic.name)
        {
            return ApplyReply::ok(Bytes::new());
        }
        let before = topic_body(current_stream, current_topic);

        let Some(stream) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
        else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        let Some(patched_topic) = stream.topics.get_mut(topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        if let Some(name) = new_name {
            let _: Option<usize> = stream.topic_index.remove(&patched_topic.name);
            patched_topic.name = name.clone();
            let _: Option<usize> = stream.topic_index.insert(name, topic_id);
        }
        let was_tiered = patched_topic.resolved.tiered_storage;
        let mode_before = patched_topic.resolved.geo_mode;
        patched_topic.set_options(options);
        let partition_changes = updated_partition_changes(patched_topic, was_tiered, mode_before);
        // A patch of options that the body leaves out changes nothing public.
        let after = stream
            .topics
            .get(topic_id)
            .and_then(|topic| topic_body(stream, topic));
        let changes = after
            .filter(|after| before.as_ref() != Some(after))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::TopicUpdated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        for kind in partition_changes.into_iter().flatten() {
            state.revision = state.revision.wrapping_add(1);
            state.record_topic_partition_changes(stream_id, topic_id, kind);
        }
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// Why the kind of `topic` refuses the patch. A geo topic keeps the name and
/// the options it was created with, all but the ones `is_geo_updatable` names,
/// and only a geo topic has durations. A reset of one of those reaches here as
/// its catalog default in the derived block. The edge refuses such a patch by
/// key when it can read the topic, and this refuses one that reached the
/// primary without that read.
fn geo_patch_fault(
    request: &UpdateTopicResolvedRequest,
    topic: &Topic,
) -> Option<UpdateTopicResult> {
    if topic.resolved.topic_type == TopicType::Geo {
        let mode = topic.resolved.geo_mode.unwrap_or_default();
        if request.name.is_some()
            || !sets_only_geo_updatable(&request.explicit_options, mode)
            || !sets_only_geo_updatable(&request.derived_options, mode)
        {
            return Some(UpdateTopicResult::OptionNotUpdatable);
        }
    } else if sets_a_geo_duration(&request.explicit_options) {
        return Some(UpdateTopicResult::InvalidOptionValue);
    }
    None
}

/// The partition changes that an update leaves on `topic`, whose tiering and
/// mode before it were `was_tiered` and `mode_before`, in the order that
/// every replica records them. A topic without partitions has none.
fn updated_partition_changes(
    topic: &Topic,
    was_tiered: bool,
    mode_before: Option<GeoMode>,
) -> [Option<PartitionChangeKind>; 2] {
    let has_partitions = !topic.partitions.is_empty();
    [
        // Only a build that knows the option admits its enable, and only once
        // every member of the cluster runs one, so every replica that applies
        // this takes the same branch and bumps the same revision.
        (!was_tiered && topic.resolved.tiered_storage && has_partitions)
            .then_some(PartitionChangeKind::TieringEnabled),
        // Each replica of a partition takes the mode from the reconciler of
        // its node, which this change wakes for the partition.
        (topic.resolved.geo_mode != mode_before && has_partitions)
            .then_some(PartitionChangeKind::GeoModeSwitched),
    ]
}

/// Why the size limit or the read cache settings that the patch leaves on
/// `topic` are refused.
fn patched_limits_fault(
    request: &UpdateTopicResolvedRequest,
    topic: &Topic,
    options: &ResourceOptions,
) -> Option<UpdateTopicResult> {
    // The edge floor ran on a view a delete and recreate can outrun, and
    // `segment_size` is create-only, so the committed topic's value decides.
    let segment_size = topic.resolved.runtime.effective_segment_size();
    if let Some(max_topic_size) =
        TopicCreateOptions::parse_committed(&request.explicit_options).max_topic_size
        && !matches!(max_topic_size, MaxTopicSize::ServerDefault)
        && max_topic_size.as_bytes_u64() < segment_size.as_bytes_u64()
    {
        return Some(UpdateTopicResult::InvalidTopicSize);
    }
    // Two patches admitted on the same stored pair can each meet the rule
    // and break it together, so the pair this commit leaves decides.
    if validate_read_cache(options).is_err()
        || validate_geo_mode_switch(&topic.options, options).is_err()
    {
        return Some(UpdateTopicResult::InvalidOptionValue);
    }
    None
}

impl StateHandler for RewrapStreamKeysRequest {
    type State = StreamsInner;
    /// Replace the wrap set of every stream incarnation an entry still names.
    /// An entry for a recreated stream, another key or a malformed set is
    /// skipped, so a late or repeated rewrap never touches the wrong stream.
    /// Reply body: the number of sets replaced, `u32` LE.
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let mut replaced = 0u32;
        // The record of each rewrapped stream compares its first and last
        // state in this op, ascending by stream id.
        let mut before: BTreeMap<usize, Option<WireStreamBody>> = BTreeMap::new();
        for entry in &self.entries {
            let stream_id = entry.stream_id as usize;
            let Some(current_stream) = state.items.get(stream_id) else {
                continue;
            };
            if current_stream.created_op != entry.created_op {
                continue;
            }
            let Ok(Some(stored)) = stream_wrap_set(&current_stream.options) else {
                continue;
            };
            let Ok(set) = WrapSet::try_from(entry.wrap_set.as_ref()) else {
                continue;
            };
            if stored.key_fingerprint_bytes() != entry.key_fingerprint
                || set.key_fingerprint_bytes() != entry.key_fingerprint
                || set.origin() != stored.origin()
            {
                continue;
            }
            let Ok(value) = HeaderValue::try_from(set.as_ref()) else {
                continue;
            };
            let _: &mut Option<WireStreamBody> = before
                .entry(stream_id)
                .or_insert_with(|| stream_body(current_stream));
            let Some(stream) = state
                .items
                .make_mut(stream_id, state.apply_context.metadata_op)
            else {
                continue;
            };
            let _: Option<OptionValue> = stream.options.insert(
                HeaderKey::from(OptionKey::EncryptionKeyWrapped),
                OptionValue::explicit(value),
            );
            replaced += 1;
        }
        let actor = change_actor(&state.apply_context);
        let changes = before
            .into_iter()
            .filter_map(|(stream_id, before)| {
                let after = state
                    .items
                    .get(stream_id)
                    .and_then(|stream| stream_body(stream))?;
                (before.as_ref() != Some(&after))
                    .then(|| AppliedChange::new(&WireMetadataChange::StreamUpdated(after), actor))
            })
            .collect();
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::copy_from_slice(&replaced.to_le_bytes()))
        }
    }
}

/// Why a committed patch could not be applied.
pub enum PatchError {
    /// A block held an entry of a known kind with the wrong payload.
    InvalidValue,
    /// The patched map would exceed the options block limits.
    TooLarge,
}

/// Whether every key that `block` sets names one that an update can change
/// on a geo topic in `mode`. The names and the mode alone decide, so every
/// build gives the same verdict for them. The primary adds the `critical_keys` marker to a patch
/// that sets or resets `geo_mode`, a critical key, so the marker passes too.
fn sets_only_geo_updatable(block: &WireOptions, mode: GeoMode) -> bool {
    block.into_iter().all(|entry| {
        names_a(entry.key, |key| {
            key == OptionKey::CriticalKeys || key.is_updatable_in_geo_mode(mode)
        })
    })
}

/// Whether a key that `explicit` sets names a duration of a geo topic.
fn sets_a_geo_duration(explicit: &WireOptions) -> bool {
    explicit
        .into_iter()
        .any(|entry| names_a(entry.key, OptionKey::is_geo_duration))
}

fn names_a(key: &[u8], kind: impl Fn(OptionKey) -> bool) -> bool {
    str::from_utf8(key)
        .ok()
        .and_then(|name| name.parse::<OptionKey>().ok())
        .is_some_and(kind)
}

/// `current` with the patch applied: derived resets first, then the explicit
/// set entries, each replacing the stored entry of the same key. The patch's
/// `critical_keys` names are added to the stored marker instead.
///
/// The size check runs on the result, against the same caps a response
/// encoder enforces, so a stored map can always be read back. It depends only
/// on the committed blocks and state, so every replica reaches the same
/// verdict.
pub fn patched_options(
    current: &ResourceOptions,
    explicit: &WireOptions,
    derived: &WireOptions,
) -> Result<ResourceOptions, PatchError> {
    let mut explicit =
        resource_options_from_wire(explicit, true).map_err(|_| PatchError::InvalidValue)?;
    let derived =
        resource_options_from_wire(derived, false).map_err(|_| PatchError::InvalidValue)?;
    let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
    let mut options = current.clone();
    options.extend(derived);
    if let Some(added) = explicit.remove(&marker_key) {
        let merged = merged_critical_marker(current.get(&marker_key), &added)?;
        let _: Option<OptionValue> = options.insert(marker_key, OptionValue::explicit(merged));
    }
    options.extend(explicit);
    // Only the size check matters here. The map is the stored form.
    let _: WireOptions = resource_options_to_wire(&options, OptionsProvenance::All)
        .map_err(|_| PatchError::TooLarge)?;
    Ok(options)
}

/// The stored marker's names joined with the patch's, sorted and unique.
///
/// Plain text work, never a catalog lookup, so a name this build does not know
/// survives and every replica stores the same marker.
fn merged_critical_marker(
    stored: Option<&OptionValue>,
    added: &OptionValue,
) -> Result<HeaderValue, PatchError> {
    let mut names = BTreeSet::new();
    for marker in stored.into_iter().chain([added]) {
        let text = str::from_utf8(marker.value.as_bytes()).map_err(|_| PatchError::InvalidValue)?;
        names.extend(text.split(','));
    }
    let merged = names.into_iter().collect::<Vec<_>>().join(",");
    HeaderValue::try_from(merged.as_str()).map_err(|_| PatchError::TooLarge)
}

impl StateHandler for DeleteTopicRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeleteTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_delete(stream_id) {
            return ApplyReply::err(DeleteTopicResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(DeleteTopicResult::TopicNotFound);
        };
        if let Some(reply) =
            state.begin_lifecycle(stream_id, Some(topic_id), LifecycleAction::DeleteTopic)
        {
            return reply;
        }
        let (requested_op, actor) = state.deletion_origin();
        let Some(stream) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
        else {
            return ApplyReply::err(DeleteTopicResult::StreamNotFound);
        };

        let Some(topic) = stream.topics.get(topic_id) else {
            return ApplyReply::err(DeleteTopicResult::TopicNotFound);
        };
        let name = topic.name.clone();
        let deleted = WireName::new(name.as_ref())
            .ok()
            .map(|wire_name| WireTopicDeletedBody {
                key: stream.topic_key(topic),
                created_at: topic.created_at.as_micros(),
                name: wire_name,
                requested_op,
            });
        // Read the ids off the committed topic before it goes: they are what
        // names its registry entries.
        let partition_ids: Vec<usize> = topic
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect();
        let removed = stream.topics.remove(topic_id);
        let _: Option<usize> = stream.topic_index.remove(&name);
        let _: bool = stream
            .topics_by_creation
            .remove(&(removed.created_at.as_micros(), topic_id));
        // Roll the topic and its partitions out of the stream total and evict
        // their entries, so a reused slab id starts from zero.
        state
            .stats_registry
            .remove_topic(stream_id, topic_id, &partition_ids);
        state.revision = state.revision.wrapping_add(1);
        state.namespace_revision = state.revision;
        state.retire_partitions(
            stream_id,
            topic_id,
            &removed.partitions,
            removed.skips_object_deletes(),
        );
        state.catalog_counts.remove_topic(&removed);
        // The dropped topic may have held groups with pending revocations.
        state.recompute_consumer_group_metadata();
        ApplyReply {
            deleted_resource: Some(DeletedResource::Topic {
                stream_id,
                topic_id,
            }),
            changes: deleted
                .map(|body| AppliedChange::new(&WireMetadataChange::TopicDeleted(body), actor))
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for CreatePartitionsWithAssignmentsRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.request.stream_id) else {
            return ApplyReply::err(CreatePartitionsResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(CreatePartitionsResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.request.topic_id) else {
            return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
        };
        if state.lifecycle_blocks(stream_id, Some(topic_id)) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }
        let Some(topic) = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
        else {
            return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
        };
        if !topic.resolved.partition_resize_policy.allows_growth() {
            return ApplyReply::err(CreatePartitionsResult::PartitionResizeDisabled);
        }
        add_partitions(state, stream_id, topic_id, &self.partitions, timestamp)
    }
}

/// Append `partitions` to the topic after its highest partition id, and
/// rebalance its consumer groups onto them. The caller checked that the
/// topic may grow.
pub fn add_partitions(
    state: &mut StreamsInner,
    stream_id: usize,
    topic_id: usize,
    partitions: &[CreatedPartitionAssignment],
    timestamp: IggyTimestamp,
) -> ApplyReply {
    // Resolve absolute partition ids under a borrow that ends before
    // the revision bump.
    let (resolved, partition_members, incarnation) =
        match resolved_partitions(state, stream_id, topic_id, partitions) {
            ControlFlow::Continue(resolved) => resolved,
            ControlFlow::Break(reply) => return reply,
        };

    let new_revision = state.revision.wrapping_add(1);
    state.revision = new_revision;
    state.namespace_revision = state.revision;
    let created_revision = incarnation.unwrap_or(new_revision);

    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(CreatePartitionsResult::StreamNotFound);
    };
    let Some(topic) = stream.topics.get_mut(topic_id) else {
        return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
    };
    let skips_object_deletes = topic.skips_object_deletes();
    for ((resolved_id_usize, partition), members) in resolved
        .into_iter()
        .zip(partitions.iter())
        .zip(partition_members)
    {
        let partition = Partition {
            id: resolved_id_usize,
            consensus_group_id: partition.consensus_group_id,
            created_at: timestamp,
            created_revision,
            created_view: partition.initial_view,
            deleted_up_to_offset: 0,
            members,
            retirement_debt_op: 0,
            created_op: state.apply_context.metadata_op,
            configuration_epoch: 0,
            incarnations: Vec::new(),
            epoch_view: 0,
            transition: None,
            first_offset_deleted: false,
        };
        state.placement_index.insert(&partition);
        state.recent_partition_changes.push(
            new_revision,
            PartitionChange {
                namespace: IggyNamespace::new(stream_id, topic_id, partition.id),
                created_revision,
                kind: PartitionChangeKind::Created,
                skips_object_deletes,
            },
        );
        topic.partitions.push(partition);
    }
    topic.debug_assert_partition_ids_ascend();
    // Added partitions are unassigned until the groups rebalance.
    topic.rebalance_consumer_groups(state.apply_context.metadata_op, timestamp);
    state.recompute_consumer_group_metadata();
    let changes = if partitions.is_empty() {
        Vec::new()
    } else {
        state
            .partitions_changed(stream_id, topic_id, Vec::new(), None)
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::PartitionsChanged(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect()
    };

    // Matches legacy CreatePartitions wire contract: empty-ok body on
    // success. SDK discards the reply payload (resolved ids are derivable
    // from the request's base + count).
    ApplyReply {
        changes,
        ..ApplyReply::ok(Bytes::new())
    }
}

/// The absolute ids of a batch of added partitions, their member lists and
/// the incarnation they join, as [`resolved_partitions`] returns them.
type ResolvedPartitions = (Vec<usize>, Vec<Option<ReplicaSet>>, Option<u64>);

/// The absolute ids of `partitions` in the topic, one past its highest id and
/// up, with their member lists and the incarnation that a topic without
/// partition deletes keeps for them. Validates every id transition before
/// mutating `topic.partitions`: a mid-batch overflow and a retry would
/// otherwise re-base over a partial set and mint duplicate ids.
fn resolved_partitions(
    state: &StreamsInner,
    stream_id: usize,
    topic_id: usize,
    partitions: &[CreatedPartitionAssignment],
) -> ControlFlow<ApplyReply, ResolvedPartitions> {
    let Some(stream) = state.items.get(stream_id) else {
        return ControlFlow::Break(ApplyReply::err(CreatePartitionsResult::StreamNotFound));
    };
    let Some(topic) = stream.topics.get(topic_id) else {
        return ControlFlow::Break(ApplyReply::err(CreatePartitionsResult::TopicNotFound));
    };
    // Not `TransientNotAccepted`: a committed refusal is cached against
    // the request id, so a retry would replay it instead of admitting.
    let Some(members) = members_for_topic(
        topic.effective_replication_factor(state.cluster.static_roster_size()),
        partitions,
    ) else {
        return ControlFlow::Break(ApplyReply::err(
            CreatePartitionsResult::InvalidReplicationFactor,
        ));
    };

    let base_partition_id = topic
        .partitions
        .iter()
        .map(|partition| partition.id)
        .max()
        .and_then(|partition_id| partition_id.checked_add(1))
        .unwrap_or(0);
    let Ok(base_partition_id) = u32::try_from(base_partition_id) else {
        return ControlFlow::Break(ApplyReply::err(
            CreatePartitionsResult::InvalidPartitionsCount,
        ));
    };

    let mut resolved: Vec<usize> = Vec::with_capacity(partitions.len());
    for partition in partitions {
        let Some(resolved_id_u32) = partition.partition_id.checked_add(base_partition_id) else {
            return ControlFlow::Break(ApplyReply::err(
                CreatePartitionsResult::InvalidPartitionsCount,
            ));
        };
        let Ok(resolved_id_usize) = usize::try_from(resolved_id_u32) else {
            return ControlFlow::Break(ApplyReply::err(
                CreatePartitionsResult::InvalidPartitionsCount,
            ));
        };
        // The `u32` guards above only catch overflow.
        // `MAX_PARTITIONS_PER_REQUEST` bounds one call, not the running
        // total, so without this a topic accumulates past the packed
        // field across calls and its ids alias. Against `MAX_PARTITIONS`,
        // never `PARTITION_MASK`, which is the looser bound.
        if resolved_id_usize >= MAX_PARTITIONS {
            return ControlFlow::Break(ApplyReply::err(
                CreatePartitionsResult::PartitionIdSpaceExhausted,
            ));
        }
        // Two offsets resolving to one id alias onto a single namespace,
        // and ids that do not ascend hide a partition from the lookups
        // that search `topic.partitions` by id. Existing partitions sit
        // below every new id: `base` is one past the max.
        if resolved
            .last()
            .is_some_and(|last| resolved_id_usize <= *last)
        {
            return ControlFlow::Break(ApplyReply::err(
                CreatePartitionsResult::InvalidPartitionsCount,
            ));
        }
        resolved.push(resolved_id_usize);
    }
    let incarnation = topic
        .shares_one_incarnation()
        .then(|| topic.partitions.first().map(|first| first.created_revision))
        .flatten();
    ControlFlow::Continue((resolved, members, incarnation))
}

impl StateHandler for DeletePartitionsRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeletePartitionsResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(DeletePartitionsResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };

        let Some(current_stream) = state.items.get(stream_id) else {
            return ApplyReply::err(DeletePartitionsResult::StreamNotFound);
        };
        let Some(current_topic) = current_stream.topics.get(topic_id) else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };

        let count_to_delete = self.partitions_count as usize;
        if !current_topic
            .resolved
            .partition_resize_policy
            .allows_shrink()
        {
            return ApplyReply::err(DeletePartitionsResult::PartitionResizeDisabled);
        }
        if count_to_delete > current_topic.partitions.len() {
            return ApplyReply::err(DeletePartitionsResult::InvalidPartitionsCount);
        }
        if let Some(reply) = state.begin_lifecycle(
            stream_id,
            Some(topic_id),
            LifecycleAction::DeletePartitions {
                count: self.partitions_count,
            },
        ) {
            return reply;
        }
        let Some(topic) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };
        // Zero count is rejected pre-consensus; a replayed legacy entry still
        // applies as the historical ok no-op.
        let mut changes = Vec::new();
        if count_to_delete > 0 {
            let retained = topic.partitions.len() - count_to_delete;
            // Read the ids off the removed tail: `retained` is a count, and
            // only a primary that minted dense ids makes it double as an id
            // threshold.
            let removed = topic.partitions.split_off(retained);
            let skips_object_deletes = topic.skips_object_deletes();
            let removed_ids: Vec<usize> = removed.iter().map(|partition| partition.id).collect();
            // Members assigned the removed partitions must give them up.
            topic.rebalance_consumer_groups(state.apply_context.metadata_op, timestamp);
            state.recompute_consumer_group_metadata();
            // Roll the removed partitions out of the topic and stream totals
            // and evict their entries, so re-minted ids start from zero.
            state
                .stats_registry
                .remove_partitions(stream_id, topic_id, &removed_ids);
            state.revision = state.revision.wrapping_add(1);
            state.namespace_revision = state.revision;
            state.retire_partitions(stream_id, topic_id, &removed, skips_object_deletes);
            let (requested_op, actor) = state.deletion_origin();
            let mut removed_ids: Vec<u32> = removed_ids
                .iter()
                .filter_map(|&id| u32::try_from(id).ok())
                .collect();
            removed_ids.sort_unstable();
            changes.extend(
                state
                    .partitions_changed(stream_id, topic_id, removed_ids, requested_op)
                    .map(|body| {
                        AppliedChange::new(&WireMetadataChange::PartitionsChanged(body), actor)
                    }),
            );
        }
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}
