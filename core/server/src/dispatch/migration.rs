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

use crate::dispatch::authz::authorize_uid;
use crate::server_error::AttestationKeyError;
use crate::shell::{ShellBus, ShellShard};
use configs::cluster::ClusterMigrationConfig;
use consensus::MetadataHandle;
use futures::future::{Either, select};
use iggy_binary_protocol::batch::BATCH_PRODUCER_OFFSET;
use iggy_binary_protocol::primitives::cluster::{
    WireClusterBlocker, WireClusterObservation, WireClusterOperationKind, WireClusterOperationState,
};
use iggy_binary_protocol::requests::cluster::AttestMigrationRequest;
use iggy_binary_protocol::responses::cluster::{
    ClusterOperationResponse, MigrationAttestationResponse, WireMigrationStatus, WireOperationGroup,
};
use iggy_binary_protocol::responses::page::PageResponse;
use iggy_binary_protocol::version::{ROUTES_BY_EPOCH, SUPERVISED_MIGRATION_PROTOCOL};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::stm::migration::{
    AttestingNode, ExportPhase, ImportPhase, MigrationError, MigrationOperation, MigrationRole,
};
use metadata::stm::stream::StreamsInner;
use secrecy::zeroize::Zeroizing;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::MetadataSubmit;
use shard::migration_frame::Attestation;
use std::pin::pin;
use std::rc::Rc;
use std::sync::OnceLock;

const ATTESTATION_KEY_LEN: usize = 32;
const PRODUCER_PRESENT: u8 = 1;

/// The node's attestation key, read once at boot. Process-global because the
/// read path carries no server config.
static ATTESTATION_KEY: OnceLock<[u8; ATTESTATION_KEY_LEN]> = OnceLock::new();

/// Read the attestation key file named by `config`, once. An empty path
/// leaves the node unable to attest.
///
/// # Errors
/// The file cannot be read or does not hold 64 hex characters.
pub fn init_attestation_key(config: &ClusterMigrationConfig) -> Result<(), AttestationKeyError> {
    if config.attestation_key_file.is_empty() {
        return Ok(());
    }
    let bytes = Zeroizing::new(
        std::fs::read(&config.attestation_key_file)
            .map_err(|source| AttestationKeyError::Read { source })?,
    );
    let text = std::str::from_utf8(bytes.trim_ascii()).map_err(|_| AttestationKeyError::Format)?;
    let key = Zeroizing::new(parse_key(text)?);
    // A later call keeps the key that the first one set.
    let _: Option<()> = ATTESTATION_KEY.set(*key).map_err(Zeroizing::new).ok();
    Ok(())
}

/// This node's attestation. Shard 0 holds the metadata consensus and answers,
/// another shard asks it under the read budget.
///
/// # Errors
/// As [`attest_on_shard_zero`], or `TransientNotAccepted` when shard 0 does
/// not answer in time.
pub async fn attest_migration_on_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: u32,
    request: AttestMigrationRequest,
) -> Result<MigrationAttestationResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        return attest_on_shard_zero(shard, user_id, &request);
    }
    let (reply, receiver) = shard::channel(1);
    shard.forward_metadata_submit(MetadataSubmit::AttestMigration(Attestation {
        user_id,
        request,
        reply,
    }));
    let outcome = pin!(receiver.recv());
    let deadline = pin!(
        shard
            .bus
            .sleep(shard.plane.metadata().applied_frontier().read_budget())
    );
    match select(outcome, deadline).await {
        Either::Left((result, _)) => result.map_err(|_| IggyError::TransientNotAccepted)?,
        Either::Right(_) => Err(IggyError::TransientNotAccepted),
    }
}

/// The permission check, then the attestation, on shard 0 with no await
/// between them.
///
/// # Errors
/// `Unauthorized` without `manage_cluster`, else as [`attest_migration`].
pub fn attest_on_shard_zero<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    user_id: u32,
    request: &AttestMigrationRequest,
) -> Result<MigrationAttestationResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_uid(shard, Some(user_id), Permissioner::manage_cluster)?;
    attest_migration(shard, request)
}

/// `FeatureUnavailable` without a key or outside a cluster,
/// `ClusterOperationNotFound` for an unknown export and
/// `ClusterOperationActive` while no decision is applied here.
fn attest_migration<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: &AttestMigrationRequest,
) -> Result<MigrationAttestationResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let key = ATTESTATION_KEY.get().ok_or(IggyError::FeatureUnavailable)?;
    let metadata = shard.plane.metadata();
    let consensus = metadata
        .consensus
        .as_ref()
        .ok_or(IggyError::FeatureUnavailable)?;
    let disk = shard
        .bus
        .release_activation_disk()
        .ok_or(IggyError::FeatureUnavailable)?;
    let node = AttestingNode {
        slot: consensus.node_id(),
        disk,
        boot: consensus.incarnation(),
        configuration_epoch: consensus.configuration_epoch(),
    };
    metadata
        .mux_stm
        .streams()
        .read(|state| {
            state
                .cluster
                .migration
                .attest(request.operation_id, node, request.challenge, key)
        })
        .map_err(|error| match error {
            MigrationError::OperationNotFound => IggyError::ClusterOperationNotFound,
            MigrationError::ActivationRequired
            | MigrationError::OperationActive
            | MigrationError::Lifecycle(_)
            | MigrationError::MetadataGroupTooSmall
            | MigrationError::ReplicationFactor
            | MigrationError::MissingDisk(_)
            | MigrationError::UnsupportedProfile
            | MigrationError::NotEmpty
            | MigrationError::HistoryFull
            | MigrationError::InvalidRequest
            | MigrationError::StaleGeneration
            | MigrationError::OutOfOrder
            | MigrationError::Decided
            | MigrationError::InvalidSignature
            | MigrationError::ReceiptMismatch => IggyError::ClusterOperationActive,
        })
}

/// The status of a migration export or import. Its frozen groups are not
/// paged: the status counts them and names the first outstanding receipt.
pub fn migration_operation(
    record: &MigrationOperation,
    revision: u64,
    observation: WireClusterObservation,
    groups: PageResponse<WireOperationGroup>,
) -> ClusterOperationResponse {
    let (kind, state) = match &record.role {
        MigrationRole::Export(export) => (
            WireClusterOperationKind::MigrationExport,
            match export.phase {
                ExportPhase::Capturing
                | ExportPhase::Sealing
                | ExportPhase::Sealed
                | ExportPhase::Aborting => WireClusterOperationState::InProgress,
                ExportPhase::Granted => WireClusterOperationState::Completed,
                ExportPhase::Aborted => WireClusterOperationState::Cancelled,
            },
        ),
        MigrationRole::Import(import) => (
            WireClusterOperationKind::MigrationImport,
            match import.phase {
                ImportPhase::Closed | ImportPhase::Prepared => {
                    WireClusterOperationState::InProgress
                }
                ImportPhase::Opened => WireClusterOperationState::Completed,
                ImportPhase::Aborted => WireClusterOperationState::Cancelled,
            },
        ),
    };
    ClusterOperationResponse {
        operation_id: record.operation_id,
        request_id: record.request.request_id,
        kind,
        state,
        revision,
        node_id: record.subject_node,
        created_at_us: record.created_at_us,
        expires_at_us: 0,
        updated_op: record.updated_op,
        bound_incarnation: 0,
        blocker: WireClusterBlocker::None,
        observation,
        placement: None,
        metadata: None,
        activation: None,
        migration: Some(WireMigrationStatus::from(record)),
        groups,
    }
}

/// Check the migration gate and resolve local ownership in the same committed view.
pub(super) fn write_placement(
    state: &StreamsInner,
    namespace: IggyNamespace,
    node: u8,
    operation: Operation,
    body: &[u8],
    protocol_version: u32,
) -> Result<bool, IggyError> {
    let migration = &state.cluster.migration;
    if migration.refuses(operation) {
        return Err(migration.refusal());
    }
    let partition = state.committed_partition(namespace);
    if operation == Operation::SendMessages && carries_producer(body) {
        if migration.exporting() && !migration.transfers_producers() {
            return Err(IggyError::ClusterMigrationProducerState);
        }
        // Pre-0.12.7 clients derive producer IDs as `session << 20`, which can
        // collide with imported producer history on the destination cluster and
        // receive a false commit reply without appending.
        if protocol_version & !ROUTES_BY_EPOCH < SUPERVISED_MIGRATION_PROTOCOL
            && partition.is_some_and(|partition| state.imported_partition(partition))
        {
            return Err(IggyError::ClusterMigrationProducerState);
        }
    }
    Ok(partition
        .and_then(|partition| partition.members)
        .is_none_or(|members| members.member(node).is_some()))
}

/// Whether a `SendMessages` body carries an idempotent producer batch.
fn carries_producer(body: &[u8]) -> bool {
    let Some(metadata_length) = body
        .get(..4)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map(u32::from_le_bytes)
        .and_then(|length| usize::try_from(length).ok())
    else {
        return false;
    };
    4usize
        .checked_add(metadata_length)
        .and_then(|start| start.checked_add(BATCH_PRODUCER_OFFSET))
        .and_then(|flags| body.get(flags))
        .is_some_and(|flags| flags & PRODUCER_PRESENT != 0)
}

fn parse_key(text: &str) -> Result<[u8; ATTESTATION_KEY_LEN], AttestationKeyError> {
    let mut key = Zeroizing::new([0; ATTESTATION_KEY_LEN]);
    hex::decode_to_slice(text, key.as_mut()).map_err(|_| AttestationKeyError::Format)?;
    if *key == [0; ATTESTATION_KEY_LEN] {
        return Err(AttestationKeyError::Zero);
    }
    Ok(*key)
}

#[cfg(test)]
mod tests;
