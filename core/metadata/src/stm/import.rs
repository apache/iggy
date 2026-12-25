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

use crate::change_log::{AppliedChange, change_actor, stream_body};
use crate::stm::activation::{ActivationGroupKey, static_members};
use crate::stm::cluster::ClusterState;
use crate::stm::consumer_group::ConsumerGroup;
use crate::stm::id_slab::IdSlab;
use crate::stm::migration::{
    FrozenGroup, ImportPhase, ImportRecord, MIGRATION_REPLICATION_FACTOR, MigrationError,
    MigrationOperation, SealReceipt,
};
use crate::stm::partitions_per_prepare;
use crate::stm::result::{ApplyReply, ManageClusterResult};
use crate::stm::stream::{
    FixedTopic, Partition, Stream, StreamsInner, Topic, admits_slab_key, committed_topic_options,
    create_topic,
};
use ahash::AHashMap;
use bytes::Bytes;
use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::primitives::metadata_changes::{
    WireConsumerGroupCreatedBody, WireMetadataChange,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
pub use iggy_binary_protocol::requests::cluster::import_catalog::MAX_IMPORT_SLOT_GAP;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterResolvedRequest, WireClusterAction, WireImportCatalog, WireImportConsumerGroups,
    WireImportStep, WireImportStream, WireImportTopic,
};
use iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX;
use iggy_binary_protocol::requests::topics::CreateTopicWithAssignmentsRequest;
use iggy_common::wire_conversions::resource_options_from_wire;
use iggy_common::{
    HeaderKey, IggyError, IggyTimestamp, OptionKey, TopicCreateOptions, fix_options_by_mode,
    stream_wrap_set,
};
use server_common::PartitionRuntimeOptions;
use server_common::sharding::{IggyNamespace, MAX_STREAMS, MAX_TOPICS};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

/// The replication factor of every partition the first transfer profile
/// imports.
pub const IMPORT_REPLICATION_FACTOR: u8 = 3;

/// The highest `next_consumer_group_id` an import installs: one past the
/// last group id that the `u32` offset key holds.
pub const MAX_IMPORT_GROUP_COUNTER: u64 = u32::MAX as u64 + 1;

const ROOT_USER_ID: u32 = 0;

/// Why an import step installs nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportRefusal {
    /// The prepare was not proposed by the root user.
    NotRoot,
    /// No import is closed under this operation id and generation.
    NotImporting,
    /// The stream id is at or above `MAX_STREAMS`.
    StreamIdOutOfRange,
    /// The topic id is at or above `MAX_TOPICS`.
    TopicIdOutOfRange,
    /// The stream id leaves more than [`MAX_IMPORT_SLOT_GAP`] free slots below it.
    SparseSlot,
    /// Another stream or topic holds the slot.
    Occupied,
    /// Another stream, topic or group of the scope has the name.
    DuplicateName,
    /// The stream or topic the step names does not exist.
    MissingParent,
    /// The options do not decode, or the step contradicts itself.
    Malformed,
    /// The groups or their counter cannot be installed as given.
    GroupCounter,
    /// The topic already holds groups other than these.
    GroupsDiffer,
    /// The step needs a feature the first transfer profile does not carry.
    Unsupported(UnsupportedFeature),
}

/// A feature an imported catalog entry uses that the first transfer profile
/// refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedFeature {
    /// An encrypted stream.
    Encryption,
    /// Tiered storage.
    TieredStorage,
    /// A geo topic.
    Geo,
    /// A durability other than persisted.
    Durability,
    /// A replication factor other than three.
    ReplicationFactor,
}

/// Whether a step changed the catalog.
#[derive(Debug, PartialEq, Eq)]
enum Installed {
    /// The step installed what it carries, with the change records.
    New(Vec<AppliedChange>),
    /// The catalog already held exactly what the step carries.
    Already,
}

impl StreamsInner {
    /// Only partitions created during the import may contain imported batches.
    #[must_use]
    pub fn partition_runtime(
        &self,
        topic: &Topic,
        partition: &Partition,
    ) -> PartitionRuntimeOptions {
        PartitionRuntimeOptions {
            migration_import: self.imported_partition(partition),
            topic: topic.resolved.runtime,
        }
    }

    /// Whether an import created this partition incarnation.
    #[must_use]
    pub fn imported_partition(&self, partition: &Partition) -> bool {
        self.cluster
            .migration
            .operations()
            .any(|operation| created_during_import(operation, partition.created_op))
    }

    /// Why a partition read of the migration `operation_id` at `generation`
    /// answers nothing, `None` while that export or import is retained.
    #[must_use]
    pub fn migration_read_refusal(&self, operation_id: u64, generation: u64) -> Option<IggyError> {
        self.cluster
            .migration
            .operation(operation_id)
            .is_none_or(|operation| operation.generation != generation)
            .then_some(IggyError::ClusterOperationNotFound)
    }

    /// Why a partition step of the import `operation_id` at `generation`
    /// installs nothing now, `None` while that import is closed.
    #[must_use]
    pub fn import_step_refusal(&self, operation_id: u64, generation: u64) -> Option<IggyError> {
        if closed_import(self, operation_id, generation).is_ok() {
            return None;
        }
        let known = self
            .cluster
            .migration
            .operation(operation_id)
            .is_some_and(|operation| operation.generation == generation);
        Some(if known {
            IggyError::ClusterOperationFinished
        } else {
            IggyError::ClusterOperationNotFound
        })
    }
}

impl ClusterState {
    /// One group per partition of `streams` with its three participants, the
    /// groups whose fences of import writes the opening waits for.
    pub(crate) fn import_groups(
        &self,
        streams: &StreamsInner,
        roster: u32,
    ) -> Result<BTreeMap<ActivationGroupKey, FrozenGroup>, MigrationError> {
        let static_members = static_members(roster);
        let mut groups = BTreeMap::new();
        for (_, stream) in &streams.items {
            for (_, topic) in &stream.topics {
                self.freeze_topic(stream.id, topic, &static_members, roster, &mut groups)?;
            }
        }
        Ok(groups)
    }

    pub(crate) fn freeze_topic(
        &self,
        stream_id: usize,
        topic: &Topic,
        static_members: &[u8],
        roster: u32,
        groups: &mut BTreeMap<ActivationGroupKey, FrozenGroup>,
    ) -> Result<(), MigrationError> {
        if topic
            .effective_replication_factor(None)
            .is_some_and(|factor| factor != u32::from(IMPORT_REPLICATION_FACTOR))
        {
            return Err(MigrationError::ReplicationFactor);
        }
        for partition in &topic.partitions {
            let members = partition
                .members
                .as_ref()
                .map_or(static_members, |members| members.nodes());
            if members.len() != MIGRATION_REPLICATION_FACTOR {
                return Err(MigrationError::ReplicationFactor);
            }
            let participants = self
                .activation_bindings(members, &partition.incarnations, roster)
                .map_err(MigrationError::from)?;
            let key = ActivationGroupKey {
                namespace: IggyNamespace::new(stream_id, topic.id, partition.id).inner(),
                incarnation: partition.created_revision,
                configuration_epoch: partition.configuration_epoch,
            };
            let group = FrozenGroup {
                participants,
                seal: None,
                sealed_slots: 0,
                unsealed_slots: 0,
                producer_slots: 0,
                range_conflict_slots: 0,
                range_conflicts: BTreeMap::new(),
                unsealed_op: None,
            };
            if groups.insert(key, group).is_some() {
                return Err(MigrationError::InvalidRequest);
            }
        }
        Ok(())
    }
}

impl ImportRecord {
    /// Record one participant's durable fence of import writes, reported as
    /// a seal receipt. Returns whether the record changed.
    pub(crate) fn record_fence(&mut self, receipt: SealReceipt) -> Result<bool, MigrationError> {
        if self.phase != ImportPhase::Prepared {
            return Err(MigrationError::OutOfOrder);
        }
        let group = self
            .groups
            .get_mut(&receipt.group)
            .ok_or(MigrationError::ReceiptMismatch)?;
        group.record_receipt(receipt)
    }

    /// Whether every participant of every group reported the same fence.
    #[must_use]
    pub fn fenced(&self) -> bool {
        self.groups.values().all(FrozenGroup::all_sealed)
    }
}

/// Apply one committed import step of the closed import `import` names.
///
/// A step that finds exactly its own entry installed succeeds without a
/// change, so a resumed importer can send it again. Every refusal leaves the
/// catalog as it was.
pub fn apply_import_catalog(state: &mut StreamsInner, import: &WireImportCatalog) -> ApplyReply {
    match install_step(state, import) {
        Ok(Installed::New(changes)) => ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        },
        Ok(Installed::Already) => ApplyReply::ok(Bytes::new()),
        Err(refusal) => ApplyReply::err(ManageClusterResult::from(refusal)),
    }
}

/// The partitions the metadata primary assigns to the topic step of
/// `resolved`, `None` for any other request.
///
/// # Errors
/// [`IggyError::InvalidCommand`] for a step that arrives assigned, and
/// [`IggyError::TooBigMessagePayload`] for one whose assignments do not fit
/// one prepare of `frame_limit` bytes.
pub fn import_partitions_to_assign(
    resolved: &ManageClusterResolvedRequest,
    frame_limit: usize,
) -> Result<Option<u32>, IggyError> {
    let Some(topic) = import_topic(resolved) else {
        return Ok(None);
    };
    if !topic.partitions.is_empty() {
        return Err(IggyError::InvalidCommand);
    }
    let capacity = partitions_per_prepare(
        resolved,
        usize::from(IMPORT_REPLICATION_FACTOR),
        frame_limit,
    );
    if capacity.is_none_or(|limit| topic.request.partitions_count as usize > limit) {
        return Err(IggyError::TooBigMessagePayload);
    }
    Ok(Some(topic.request.partitions_count))
}

/// Store the assignments the primary chose in the topic step of `resolved`.
pub fn set_import_assignments(
    resolved: &mut ManageClusterResolvedRequest,
    partitions: Vec<CreatedPartitionAssignment>,
) {
    if let WireClusterAction::ImportCatalog(WireImportCatalog {
        step: WireImportStep::Topic(topic),
        ..
    }) = &mut resolved.request.action
    {
        topic.partitions = partitions;
    }
}

/// The highest consensus group a committed `ManageClusterResolved` body
/// assigns, so a backup's allocator never hands it out again.
#[must_use]
pub fn imported_consensus_group_ceiling(body: &[u8]) -> Option<u64> {
    let resolved = ManageClusterResolvedRequest::decode_from(body).ok()?;
    import_topic(&resolved)?
        .partitions
        .iter()
        .map(|partition| partition.consensus_group_id)
        .max()
}

const fn import_topic(resolved: &ManageClusterResolvedRequest) -> Option<&WireImportTopic> {
    let WireClusterAction::ImportCatalog(WireImportCatalog {
        step: WireImportStep::Topic(topic),
        ..
    }) = &resolved.request.action
    else {
        return None;
    };
    Some(topic)
}

impl From<ImportRefusal> for ManageClusterResult {
    fn from(refusal: ImportRefusal) -> Self {
        match refusal {
            ImportRefusal::NotRoot => Self::Unauthorized,
            ImportRefusal::NotImporting => Self::OperationNotFound,
            ImportRefusal::Occupied
            | ImportRefusal::DuplicateName
            | ImportRefusal::GroupsDiffer => Self::RequestMismatch,
            ImportRefusal::MissingParent => Self::StreamNotFound,
            ImportRefusal::Unsupported(UnsupportedFeature::ReplicationFactor) => {
                Self::InvalidReplicationFactor
            }
            ImportRefusal::StreamIdOutOfRange
            | ImportRefusal::TopicIdOutOfRange
            | ImportRefusal::SparseSlot
            | ImportRefusal::Malformed
            | ImportRefusal::GroupCounter
            | ImportRefusal::Unsupported(_) => Self::InvalidCommand,
        }
    }
}

fn install_step(
    state: &mut StreamsInner,
    import: &WireImportCatalog,
) -> Result<Installed, ImportRefusal> {
    if state.apply_context.user_id != ROOT_USER_ID {
        return Err(ImportRefusal::NotRoot);
    }
    closed_import(state, import.operation_id, import.generation)?;
    install(state, &import.step)
}

fn install(state: &mut StreamsInner, step: &WireImportStep) -> Result<Installed, ImportRefusal> {
    match step {
        WireImportStep::Stream(stream) => install_stream(state, stream),
        WireImportStep::Topic(topic) => install_topic(state, topic),
        WireImportStep::ConsumerGroups(groups) => install_consumer_groups(state, groups),
        // `gated_apply` hands a users step to `Users` before the mux sees it.
        WireImportStep::Users(_) => Err(ImportRefusal::Malformed),
    }
}

/// Whether the import `operation_id` names is the active one, closed, at
/// `generation`.
pub(crate) fn closed_import(
    state: &StreamsInner,
    operation_id: u64,
    generation: u64,
) -> Result<(), ImportRefusal> {
    let closed = state.cluster.migration.active().is_some_and(|operation| {
        operation.operation_id == operation_id
            && operation.generation == generation
            && operation
                .import()
                .is_some_and(|import| import.phase == ImportPhase::Closed)
    });
    if closed {
        Ok(())
    } else {
        Err(ImportRefusal::NotImporting)
    }
}

/// Whether the metadata op `created_op` lies inside the window of the import
/// `operation`: after its begin and, once it opened, before its open.
fn created_during_import(operation: &MigrationOperation, created_op: u64) -> bool {
    operation.import().is_some_and(|import| {
        operation.operation_id < created_op
            && (import.phase != ImportPhase::Opened || created_op < operation.updated_op)
    })
}

fn install_stream(
    state: &mut StreamsInner,
    step: &WireImportStream,
) -> Result<Installed, ImportRefusal> {
    let stream_id = step.stream_id as usize;
    let name: Arc<str> = Arc::from(step.name.as_str());
    let options =
        resource_options_from_wire(&step.options, true).map_err(|_| ImportRefusal::Malformed)?;
    if let Some(existing) = state.items.get(stream_id) {
        return if existing.name == name
            && existing.created_at.as_micros() == step.created_at_us
            && existing.options == options
        {
            Ok(Installed::Already)
        } else {
            Err(ImportRefusal::Occupied)
        };
    }
    if !admits_slab_key(stream_id, MAX_STREAMS) {
        return Err(ImportRefusal::StreamIdOutOfRange);
    }
    if stream_id.saturating_sub(state.items.len()) > MAX_IMPORT_SLOT_GAP {
        return Err(ImportRefusal::SparseSlot);
    }
    if state.refuses_stream_name(&name) {
        return Err(ImportRefusal::Malformed);
    }
    if state.index.contains_key(&name) {
        return Err(ImportRefusal::DuplicateName);
    }
    if options.contains_key(&HeaderKey::from(OptionKey::EncryptionKey))
        || !matches!(stream_wrap_set(&options), Ok(None))
    {
        return Err(ImportRefusal::Unsupported(UnsupportedFeature::Encryption));
    }
    let metadata_op = state.apply_context.metadata_op;
    let created_at = IggyTimestamp::from(step.created_at_us);
    let stream = Stream {
        id: stream_id,
        name: name.clone(),
        created_at,
        options,
        created_op: metadata_op,
        shadow: None,
        stats: state.stats_registry.stream(stream_id),
        topics: IdSlab::new(),
        topic_index: AHashMap::default(),
        topics_by_creation: BTreeSet::new(),
    };
    // The checks above found the slot free.
    let _: bool = state
        .items
        .insert_at(stream_id, Arc::new(stream), metadata_op);
    let _: Option<usize> = state.index.insert(name, stream_id);
    let _: bool = state
        .created_index
        .insert((created_at.as_micros(), stream_id));
    let actor = change_actor(&state.apply_context);
    Ok(Installed::New(
        state
            .items
            .get(stream_id)
            .and_then(|created| stream_body(created))
            .map(|body| AppliedChange::new(&WireMetadataChange::StreamCreated(body), actor))
            .into_iter()
            .collect(),
    ))
}

pub(crate) fn import_topic_is_retry(
    state: &StreamsInner,
    resolved: &ManageClusterResolvedRequest,
) -> bool {
    import_topic(resolved).is_some_and(|step| matches!(installed_topic(state, step), Ok(true)))
}

fn topic_request(step: &WireImportTopic) -> CreateTopicWithAssignmentsRequest {
    CreateTopicWithAssignmentsRequest {
        request: step.request.clone(),
        derived_options: step.derived_options.clone(),
        partitions: step.partitions.clone(),
        initial_segments_count: 0,
    }
}

fn installed_topic(state: &StreamsInner, step: &WireImportTopic) -> Result<bool, ImportRefusal> {
    let stream_id = step
        .request
        .stream_id
        .as_u32()
        .ok_or(ImportRefusal::Malformed)? as usize;
    let stream = state
        .items
        .get(stream_id)
        .ok_or(ImportRefusal::MissingParent)?;
    let Some(existing) = stream.topics.get(step.topic_id as usize) else {
        return Ok(false);
    };
    let ControlFlow::Continue(mut options) =
        committed_topic_options(state, stream_id, &topic_request(step))
    else {
        return Err(ImportRefusal::Malformed);
    };
    let _resolved = fix_options_by_mode(&mut options, None);
    if &*existing.name == step.request.name.as_str()
        && existing.created_at.as_micros() == step.created_at_us
        && existing.partitions.len() == step.request.partitions_count as usize
        && existing
            .partitions
            .iter()
            .map(|partition| partition.deleted_up_to_offset)
            .eq(step.deleted_up_to_offsets.iter().copied())
        && existing.options == options
    {
        Ok(true)
    } else {
        Err(ImportRefusal::Occupied)
    }
}

fn install_topic(
    state: &mut StreamsInner,
    step: &WireImportTopic,
) -> Result<Installed, ImportRefusal> {
    if installed_topic(state, step)? {
        return Ok(Installed::Already);
    }
    let stream_id = step
        .request
        .stream_id
        .as_u32()
        .ok_or(ImportRefusal::Malformed)? as usize;
    let stream = state
        .items
        .get(stream_id)
        .ok_or(ImportRefusal::MissingParent)?;
    let topic_id = step.topic_id as usize;
    let name = step.request.name.as_str();
    if !admits_slab_key(topic_id, MAX_TOPICS) {
        return Err(ImportRefusal::TopicIdOutOfRange);
    }
    if stream.topic_index.contains_key(name) {
        return Err(ImportRefusal::DuplicateName);
    }
    // The primary assigns the partitions, so an unassigned step never commits.
    if step.partitions.len() != step.request.partitions_count as usize
        || step.deleted_up_to_offsets.len() != step.partitions.len()
        || step.deleted_up_to_offsets.contains(&u64::MAX)
        || step
            .partitions
            .iter()
            .enumerate()
            .any(|(id, partition)| partition.partition_id as usize != id)
    {
        return Err(ImportRefusal::Malformed);
    }
    let create = topic_request(step);
    let ControlFlow::Continue(options) = committed_topic_options(state, stream_id, &create) else {
        return Err(ImportRefusal::Malformed);
    };
    if let Some(feature) = unsupported_topic_feature(
        &create,
        &TopicCreateOptions::from_resource_options(&options),
    ) {
        return Err(ImportRefusal::Unsupported(feature));
    }
    let reply = create_topic(
        state,
        stream_id,
        Some(FixedTopic::Imported {
            topic_id,
            deleted_up_to_offsets: &step.deleted_up_to_offsets,
        }),
        &create,
        IggyTimestamp::from(step.created_at_us),
    );
    if reply.code != 0 {
        return Err(ImportRefusal::Malformed);
    }
    Ok(Installed::New(reply.changes))
}

/// The first feature of an imported topic that the first transfer profile
/// refuses, read from the options its create carries.
fn unsupported_topic_feature(
    create: &CreateTopicWithAssignmentsRequest,
    resolved: &TopicCreateOptions,
) -> Option<UnsupportedFeature> {
    if create
        .partitions
        .iter()
        .any(|partition| partition.members.len() != usize::from(IMPORT_REPLICATION_FACTOR))
    {
        return Some(UnsupportedFeature::ReplicationFactor);
    }
    if resolved.is_geo() {
        Some(UnsupportedFeature::Geo)
    } else if resolved.tiered_storage == Some(true) {
        Some(UnsupportedFeature::TieredStorage)
    } else if !resolved.durability.is_persisted()
        || !resolved.consumer_offset_durability.is_persisted()
    {
        Some(UnsupportedFeature::Durability)
    } else if resolved
        .replication_factor
        .is_some_and(|factor| factor != u32::from(IMPORT_REPLICATION_FACTOR))
    {
        Some(UnsupportedFeature::ReplicationFactor)
    } else {
        None
    }
}

fn install_consumer_groups(
    state: &mut StreamsInner,
    step: &WireImportConsumerGroups,
) -> Result<Installed, ImportRefusal> {
    let (stream_id, topic_id) = (step.stream_id as usize, step.topic_id as usize);
    let current = state
        .items
        .get(stream_id)
        .and_then(|stream| stream.topics.get(topic_id))
        .ok_or(ImportRefusal::MissingParent)?;
    let ascending = step
        .groups
        .windows(2)
        .all(|pair| pair[0].group_id < pair[1].group_id);
    if !ascending
        || step.next_consumer_group_id > MAX_IMPORT_GROUP_COUNTER
        || step
            .groups
            .last()
            .is_some_and(|group| u64::from(group.group_id) >= step.next_consumer_group_id)
        || step.groups.len() >= CONSUMER_GROUP_OWNERS_MAX as usize
    {
        return Err(ImportRefusal::GroupCounter);
    }
    let names: BTreeSet<&str> = step
        .groups
        .iter()
        .map(|group| group.name.as_str())
        .collect();
    if names.len() != step.groups.len() {
        return Err(ImportRefusal::DuplicateName);
    }
    let live_groups = current.consumer_groups.len();
    let installed = current.next_consumer_group_id == step.next_consumer_group_id
        && live_groups == step.groups.len()
        && step.groups.iter().all(|group| {
            current
                .consumer_groups
                .get(&u64::from(group.group_id))
                .is_some_and(|installed| &*installed.name == group.name.as_str())
        });
    if installed {
        return Ok(Installed::Already);
    }
    if current.next_consumer_group_id != 0 || live_groups != 0 {
        return Err(ImportRefusal::GroupsDiffer);
    }
    let metadata_op = state.apply_context.metadata_op;
    let topic = state
        .items
        .make_mut(stream_id, metadata_op)
        .and_then(|stream| stream.topics.get_mut(topic_id))
        .ok_or(ImportRefusal::MissingParent)?;
    for group in &step.groups {
        let (id, name) = (u64::from(group.group_id), Arc::from(group.name.as_str()));
        let _: Option<Box<ConsumerGroup>> = topic
            .consumer_groups
            .insert(id, Box::new(ConsumerGroup::new(id, Arc::clone(&name))));
        let _: Option<u64> = topic.consumer_group_index.insert(name, id);
    }
    topic.next_consumer_group_id = step.next_consumer_group_id;
    topic.consumer_group_catalog_op = metadata_op;
    state.catalog_counts.consumer_groups += step.groups.len();
    let actor = change_actor(&state.apply_context);
    let Some(topic_key) = state.topic_key(stream_id, topic_id) else {
        return Ok(Installed::New(Vec::new()));
    };
    Ok(Installed::New(
        step.groups
            .iter()
            .zip(1_u32..)
            .map(|(group, consumer_groups_count)| {
                AppliedChange::new(
                    &WireMetadataChange::ConsumerGroupCreated(WireConsumerGroupCreatedBody {
                        topic: topic_key,
                        group_id: group.group_id,
                        name: group.name.clone(),
                        consumer_groups_count,
                    }),
                    actor,
                )
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests;
