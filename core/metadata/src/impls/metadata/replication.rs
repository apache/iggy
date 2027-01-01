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
    COMMIT_WALK_OPS_MAX, CommitWalkStop, IggyMetadata, StreamsFrontend, build_prepare_message,
    resolve_acting_user_id, resolve_manage_cluster, resolve_replication_factor,
    resolve_update_resource, validate_partitions_limit,
};
use crate::stm::cluster::AdmissionState;
use crate::stm::import::{
    IMPORT_REPLICATION_FACTOR, import_partitions_to_assign, import_topic_is_retry,
    imported_consensus_group_ceiling, set_import_assignments,
};
use crate::stm::shadow::ShadowTopicRequest;
use crate::stm::{StateMachine, partitions_per_prepare};
use consensus::{
    Pipeline, PipelineEntry, Project, VsrConsensus, replicate_prepare,
    send_prepare_ok as send_prepare_ok_common,
};
use iggy_binary_protocol::requests::cluster::ManageClusterRequest;
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest as WireCreatePartitionsRequest,
    CreatePartitionsWithAssignmentsRequest as PersistedCreatePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::CreateStreamRequest as WireCreateStreamRequest;
use iggy_binary_protocol::requests::system::UpdateResourceRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest as WireCreateTopicRequest,
    CreateTopicWithAssignmentsRequest as PersistedCreateTopicRequest,
};
use iggy_binary_protocol::{
    Command, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireDecode, WireEncode,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::wire_conversions::{resource_options_from_wire, resource_options_to_wire};
use iggy_common::{
    HeaderKey, IggyError, OptionAdmissionContext, OptionKey, OptionOperation, OptionValue,
    OptionVisibility, OptionsProvenance, OptionsScope, TopicCreateOptions, TopicResolvedOptions,
    admit, admit_geo_topic, admit_tiered_storage, critical_keys_marker, derived_defaults,
    stream_wrap_set, topic_option_keys, validate_geo_topic, validate_local_retention,
    validate_read_cache, validate_segment_max_age, validate_topic_segment_size,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use server_common::Message;
use std::mem::size_of;
use tracing::{debug, warn};

impl<B, P, J, S, M, SB> IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    #[expect(
        clippy::unwrap_used,
        reason = "only the primary on shard 0 prepares client requests, and shard 0 always owns \
                  the metadata consensus"
    )]
    #[expect(
        clippy::expect_used,
        reason = "the routed request header was validated on receipt, so its bytes cast back"
    )]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "every client `Operation` of the protocol not named here projects unchanged"
    )]
    pub(super) fn prepare_request(
        &self,
        mut message: Message<RoutedRequestHeader>,
    ) -> Result<Message<PrepareHeader>, iggy_common::IggyError> {
        let consensus = self.consensus.as_ref().unwrap();
        let request_operation = message.header().operation;
        let client_id = message.header().client;
        // `TruncatePartition` is server-originated (the owning shard resolves a
        // client `DeleteSegments` count to a concrete offset) but replicated AS
        // the client's own request, so the commit records the client's request
        // sequence in the `ClientTable`. It is internal -- no wire command code
        // maps to it, so a client cannot construct one directly -- hence the
        // `is_client_allowed` gate excludes it; admit it explicitly. The default
        // match arm below projects it through unchanged.
        if !request_operation.is_client_allowed()
            && request_operation != Operation::TruncatePartition
        {
            return Err(IggyError::InvalidCommand);
        }

        // Stamp the acting user id into the replicated header so the in-apply
        // RBAC gate (`crate::stm::authz`) resolves the same identity on every
        // replica, WAL replay included. Every client-op
        // prepare funnels through here, primary-only by construction, so stamping
        // here -- not in the in-process client path alone -- also covers the
        // wire-plane ingresses (`on_request` and the request-queue drain). The
        // wire `user_id` is never trusted: it is overwritten for every gated
        // client op, and a client whose session is unknown is denied here
        // (fail-closed), never defaulted to root. `Register` / `Logout` are exempt
        // (see `resolve_acting_user_id`); server-originated internal ops
        // (`CompleteConsumerGroupRevocation`, the PAT-cleaner delete) build their
        // prepare directly, bypassing this path, and keep `user_id` 0 (gate skips).
        // A Logout is not gated, so it gets no acting user above, yet its apply
        // removes a dedup fence keyed by user. Resolve the owner of the session
        // it ends here, on the primary, from the live entry or its fence, so
        // every replica drops the same fence; an unmatched session stamps 0
        // and the apply leaves the fences alone.
        if request_operation == Operation::Logout {
            let request_header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
                &mut message.as_mut_slice()[..size_of::<RoutedRequestHeader>()],
            )
            .expect("a routed request header was validated on receipt");
            request_header.user_id = self
                .client_table
                .borrow()
                .user_id_for_session(client_id, request_header.session)
                .unwrap_or(0);
        }
        if let Some(acting_user_id) =
            resolve_acting_user_id(request_operation, client_id, &self.client_table)?
        {
            let request_header = bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(
                &mut message.as_mut_slice()[..size_of::<RoutedRequestHeader>()],
            );
            request_header.user_id = acting_user_id;
        }

        // The caps count the creates already in the prepare pipeline, and every
        // caller pushes this prepare before its next await, so no create passes
        // on a count that misses another.
        self.admit_partitions(&message)?;
        self.admit_personal_access_token(&message)?;

        // Must be read AFTER the stamp: the `CreateTopic` / `CreatePartitions`
        // arms hand this `header` copy to `build_prepare_message`, so it has to
        // carry the stamped acting user. Reading it before the stamp would ship
        // those prepares with the untrusted wire `user_id` (0 = root from
        // well-behaved SDKs, attacker-chosen otherwise), silently bypassing the
        // authz gate. The default arm projects the mutated buffer directly and
        // is order-independent.
        let header = *message.header();
        let request_body =
            &message.as_slice()[size_of::<RoutedRequestHeader>()..header.size as usize];

        let prepare = match header.operation {
            Operation::CreateTopic => self.project_create_topic(consensus, &header, request_body),
            Operation::CreatePartitions => {
                self.project_create_partitions(consensus, &header, request_body)
            }
            Operation::CreateStream => {
                self.admit_create_stream(request_body)?;
                Ok(message.project(consensus))
            }
            Operation::UpdateResource => {
                let request = UpdateResourceRequest::decode_from(request_body)
                    .map_err(|_| IggyError::InvalidCommand)?;
                let (operation, body) =
                    resolve_update_resource(&request, self.tiered_storage_cluster_ready())?;
                Ok(build_prepare_message(consensus, &header, operation, &body))
            }
            Operation::ManageCluster => {
                self.project_manage_cluster(consensus, &header, request_body)
            }
            _ => Ok(message.project(consensus)),
        }?;
        let prepare = consensus::seal_prepare_capacity(
            prepare,
            consensus.retry_capacity(&self.client_table.borrow()),
        );
        let _: Option<u64> = self
            .placement
            .borrow_mut()
            .remember(&prepare, consensus.replica_count())?;
        Ok(prepare)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one flat sequence of admission checks, each for one kind of cluster change"
    )]
    fn project_manage_cluster(
        &self,
        consensus: &VsrConsensus<B, P>,
        header: &RoutedRequestHeader,
        request_body: &[u8],
    ) -> Result<Message<PrepareHeader>, IggyError> {
        self.mux_stm
            .users()
            .authorize(|permissions| permissions.manage_cluster(header.user_id))?;
        let (_, _, kind) = ManageClusterRequest::decode_header(request_body)
            .map_err(|_| IggyError::InvalidCommand)?;
        if kind.is_migration() && header.user_id != DEFAULT_ROOT_USER_ID {
            return Err(IggyError::Unauthorized);
        }
        let request = ManageClusterRequest::decode_from(request_body)
            .map_err(|_| IggyError::InvalidCommand)?;
        if let WireClusterAction::BeginMigration { verifier: None, .. }
        | WireClusterAction::BeginUntrimmedMigration { verifier: None, .. } = &request.action
            && !self
                .mux_stm
                .streams()
                .read(|inner| inner.cluster.has_request(request.request_id))
        {
            return Err(IggyError::InvalidCommand);
        }
        if let (Some(pinned), WireClusterAction::PromoteMetadataVoters(promotion)) =
            (self.pinned_slots.get(), &request.action)
            && self.mux_stm.streams().read(|inner| {
                !inner.cluster.has_request(request.request_id)
                    && promotion.nodes.iter().any(|node| {
                        inner
                            .cluster
                            .admissions
                            .values()
                            .find(|entry| {
                                entry.slot.get() == *node && entry.state == AdmissionState::Bound
                            })
                            .map_or_else(
                                || pinned & 1_u32.checked_shl(u32::from(*node)).unwrap_or(0) == 0,
                                |entry| entry.certificate.is_none(),
                            )
                    })
            })
        {
            return Err(IggyError::ClusterVoterCertificateUnpinned);
        }
        let mut request = request;
        self.upgrade_legacy_manage_action(&mut request);
        self.refuse_during_origin_recovery(&request)?;
        if matches!(request.action, WireClusterAction::MaintainNode { .. }) {
            self.check_pending_membership_changes()?;
        }
        self.mux_stm
            .streams()
            .read(|inner| inner.cluster.admit_maintenance(&request))?;
        self.redirect_placement_cancel(&mut request)?;
        let roster = self
            .static_roster
            .get()
            .unwrap_or_else(|| consensus.replica_count());
        let mut resolved = resolve_manage_cluster(request, roster);
        if let Some(partitions_count) =
            import_partitions_to_assign(&resolved, consensus.message_bus().max_message_size())?
            && !self
                .mux_stm
                .streams()
                .read(|state| import_topic_is_retry(state, &resolved))
        {
            let limit = self.partitions_max.get();
            if limit != 0 {
                let committed =
                    u64::try_from(self.mux_stm.streams().partition_count()).unwrap_or(u64::MAX);
                validate_partitions_limit(limit, partitions_count, committed)?;
                let pending = self.pending_partitions()?;
                validate_partitions_limit(
                    limit,
                    partitions_count,
                    committed.saturating_add(pending),
                )
                .map_err(|_| IggyError::TransientNotAccepted)?;
            }
            let partitions = self.assign_partitions(
                consensus.view(),
                partitions_count,
                Some(IMPORT_REPLICATION_FACTOR),
            )?;
            set_import_assignments(&mut resolved, partitions);
        }
        if let WireClusterAction::MovePartition(movement) = &resolved.request.action {
            self.check_pending_placement_changes()?;
            self.mux_stm
                .streams()
                .read(|inner| inner.cluster.admit_move(&resolved, movement, inner))?;
        } else if matches!(
            resolved.request.action,
            WireClusterAction::ReplaceNode { .. }
                | WireClusterAction::EvacuateNode { .. }
                | WireClusterAction::PromoteMetadataVoters(_)
                | WireClusterAction::RemoveMetadataVoter { .. }
                | WireClusterAction::RedistributeNodes { .. }
        ) {
            self.check_pending_placement_changes()?;
            self.mux_stm
                .streams()
                .read(|inner| inner.cluster.admit_placement(&resolved, inner))?;
        }
        let body = resolved.to_bytes();
        Ok(build_prepare_message(
            consensus,
            header,
            Operation::ManageClusterResolved,
            &body,
        ))
    }

    /// Rewrites newly admitted legacy `CancelAdmission` and `DecideMigration`
    /// actions to their revision-20 variants, and `BeginMigration` to its
    /// revision-35 variant, so WAL replay applies the new rules
    /// deterministically while keeping retries of pre-upgrade requests matched
    /// against their stored records.
    fn upgrade_legacy_manage_action(&self, request: &mut ManageClusterRequest) {
        match &request.action {
            WireClusterAction::CancelAdmission { operation_id } => {
                let operation_id = *operation_id;
                let keep_legacy = self
                    .mux_stm
                    .streams()
                    .read(|inner| inner.cluster.matches_legacy_request(request));
                if !keep_legacy {
                    request.action = WireClusterAction::CancelOperation { operation_id };
                }
            }
            WireClusterAction::DecideMigration {
                proof,
                operation_id,
                decision,
            } => {
                let (proof, operation_id, decision) = (*proof, *operation_id, *decision);
                let keep_legacy = self.mux_stm.streams().read(|inner| {
                    inner
                        .cluster
                        .migration
                        .operation_of_request(request.request_id)
                        .is_some()
                });
                if !keep_legacy {
                    request.action = WireClusterAction::DecideSignedMigration {
                        proof,
                        operation_id,
                        decision,
                    };
                }
            }
            // A stored export matches a retry of either begin kind.
            WireClusterAction::BeginMigration {
                verifier,
                migration_id,
                generation,
                target_cluster,
            } => {
                request.action = WireClusterAction::BeginUntrimmedMigration {
                    verifier: *verifier,
                    migration_id: *migration_id,
                    generation: *generation,
                    target_cluster: *target_cluster,
                };
            }
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::EvacuateNode { .. }
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::ReplaceNode { .. }
            | WireClusterAction::MaintainNode { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::RemoveMetadataVoter { .. }
            | WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => {}
        }
    }

    /// Project a `CreateTopic` request into a `CreateTopicWithAssignments`
    /// prepare, for [`Self::prepare_request`]: admit its options, resolve
    /// every absent option to its default and assign its partitions.
    fn project_create_topic(
        &self,
        consensus: &VsrConsensus<B, P>,
        header: &RoutedRequestHeader,
        request_body: &[u8],
    ) -> Result<Message<PrepareHeader>, IggyError> {
        let mut request = WireCreateTopicRequest::decode_from(request_body)
            .map_err(|_| IggyError::InvalidCommand)?;
        // Resolve every absent catalog key to its catalog default here,
        // at primary admission, so the replicated payload carries
        // concrete values and every replica commits the same state
        // whatever its build. Resolved defaults ride a separate derived
        // block, preserving per-key provenance for `GetTopic`.
        let mut admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Create,
            &request.options,
            &[],
            &OptionAdmissionContext::default(),
        )?;
        // A node that does not understand a critical key must refuse
        // the topic rather than serve it without that key's effect. A
        // geo topic writes in a mode even when the request names none,
        // so its mode is critical either way.
        let geo = TopicCreateOptions::from_resource_options(&admitted.explicit).is_geo();
        let critical: Vec<OptionKey> = admitted
            .explicit
            .keys()
            .filter_map(|key| OptionKey::try_from(key).ok())
            .filter(|key| key.descriptor().critical)
            .chain(geo.then_some(OptionKey::GeoMode))
            .collect();
        if !critical.is_empty() {
            let _: Option<OptionValue> = admitted.explicit.insert(
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(critical_keys_marker(&critical)?),
            );
        }
        // Re-encode the admitted block rather than forwarding the
        // client's bytes. Admission drops a zero sentinel, so the
        // resolved value goes in the derived block, but apply merges
        // with explicit winning, so a forwarded literal `0` would land
        // back on top as the stored effective value. Re-encoding also
        // canonicalizes kinds (a `"128MiB"` string becomes `Uint64`).
        request.options = resource_options_to_wire(&admitted.explicit, OptionsProvenance::All)?;
        let mut derived = derived_defaults(OptionsScope::Topic, &admitted.explicit)?;
        let replication_factor = resolve_replication_factor(
            TopicCreateOptions::from_resource_options(&admitted.explicit).replication_factor,
            self.default_replication_factor(consensus.replica_count()),
            consensus.replica_count(),
            &mut derived,
        )?;
        let mut stored = derived.clone();
        stored.extend(admitted.explicit.clone());
        let resolved = TopicResolvedOptions::from(&stored);
        let resolved_segment_size = resolved.runtime.effective_segment_size();
        // Backstop for the transport-side typed checks: an explicit
        // segment size outside its bounds, or a topic cap below one
        // segment, must never enter the WAL.
        if let Some(segment_size) =
            TopicCreateOptions::from_resource_options(&admitted.explicit).segment_size
        {
            validate_topic_segment_size(
                segment_size.as_bytes_u64(),
                iggy_common::MAX_TOPIC_SEGMENT_SIZE,
            )?;
        }
        if resolved.max_topic_size.as_bytes_u64() < resolved_segment_size.as_bytes_u64() {
            return Err(IggyError::InvalidOptionValue(
                topic_option_keys::MAX_TOPIC_SIZE.to_string(),
            ));
        }
        validate_segment_max_age(resolved.runtime)?;
        validate_geo_topic(&admitted.explicit)?;
        admit_geo_topic(&admitted.explicit, self.geo_topic_admission()).inspect_err(|error| {
            if *error == IggyError::InvalidConfiguration {
                warn!(
                    "refusing a geo topic in the geo_link mode: this cluster has no \
                     [geo] origin, and no peer can link a topic without it"
                );
            }
        })?;
        admit_tiered_storage(&admitted.explicit, self.tiered_storage_cluster_ready())?;
        validate_local_retention(&stored)?;
        validate_read_cache(&stored)?;
        let derived_options = resource_options_to_wire(&derived, OptionsProvenance::All)?;
        let mut create = PersistedCreateTopicRequest {
            request,
            derived_options,
            partitions: Vec::new(),
            initial_segments_count: iggy_common::MATERIALIZED_SEGMENTS_FLOOR,
        };
        let capacity = partitions_per_prepare(
            &create,
            usize::from(replication_factor),
            consensus.message_bus().max_message_size(),
        );
        if capacity.is_none_or(|limit| create.request.partitions_count as usize > limit) {
            return Err(IggyError::TooBigMessagePayload);
        }
        create.partitions = self.assign_partitions(
            consensus.view(),
            create.request.partitions_count,
            Some(replication_factor),
        )?;
        Ok(build_prepare_message(
            consensus,
            header,
            Operation::CreateTopicWithAssignments,
            &create.to_bytes(),
        ))
    }

    /// Project a `CreatePartitions` request into a
    /// `CreatePartitionsWithAssignments` prepare, for
    /// [`Self::prepare_request`].
    fn project_create_partitions(
        &self,
        consensus: &VsrConsensus<B, P>,
        header: &RoutedRequestHeader,
        request_body: &[u8],
    ) -> Result<Message<PrepareHeader>, IggyError> {
        let request = WireCreatePartitionsRequest::decode_from(request_body)
            .map_err(|_| IggyError::InvalidCommand)?;
        // Parent-existence is validated at apply, returning
        // `CreatePartitionsResult::{Stream,Topic}NotFound`. A preflight
        // read here would decide against possibly-uncommitted state and
        // drop without a reply (TOCTOU + wedge). See the metadata
        // validation design doc. The replication factor comes from the
        // committed topic: a missing topic gets no member list, and
        // apply answers it with `TopicNotFound`.
        let replication_factor =
            self.committed_replication_factor(&request.stream_id, &request.topic_id)?;
        let partitions = self.assign_partitions(
            consensus.view(),
            request.partitions_count,
            replication_factor,
        )?;
        let body = PersistedCreatePartitionsRequest {
            request,
            partitions,
        }
        .to_bytes();
        Ok(build_prepare_message(
            consensus,
            header,
            Operation::CreatePartitionsWithAssignments,
            &body,
        ))
    }

    /// Refuse a `CreateStream` request that names a secret option in plain
    /// text, or a key set that no peer can open, for
    /// [`Self::prepare_request`].
    fn admit_create_stream(&self, request_body: &[u8]) -> Result<(), IggyError> {
        let request = WireCreateStreamRequest::decode_from(request_body)
            .map_err(|_| IggyError::InvalidCommand)?;
        let options = resource_options_from_wire(&request.options, true)?;
        // Apply refuses a plaintext key too, but only after every replica journaled it.
        if let Some(secret) = options
            .keys()
            .filter_map(|key| OptionKey::try_from(key).ok())
            .find(|key| key.descriptor().visibility == OptionVisibility::Secret)
        {
            return Err(IggyError::InvalidOptionValue(secret.to_string()));
        }
        // An edge whose keys no peer holds wraps only under its own, and
        // data committed under such a wrap opens nowhere else.
        if let Some(set) = stream_wrap_set(&options)?
            && self.stream_key_context.open(&set).is_err()
        {
            return Err(IggyError::StreamEncryptionUnavailable);
        }
        Ok(())
    }

    /// Replicate a prepare message to the backups.
    ///
    /// Only the acting primary sends: it enqueues one copy for every backup
    /// (`replicate_prepare`). Backups never forward a prepare.
    ///
    /// Caller must have already appended `message` to the local journal
    /// before invoking this helper (VSR tail-ahead-of-head). Sending
    /// an un-persisted prepare would leave backup WALs with an op
    /// this replica's journal does not hold.
    #[expect(
        clippy::unwrap_used,
        reason = "only the primary on shard 0 replicates, and shard 0 always owns the metadata \
                  consensus and journal"
    )]
    pub(super) async fn replicate(&self, message: &Message<PrepareHeader>) {
        let consensus = self.consensus.as_ref().unwrap();
        let journal = self.journal.as_ref().unwrap();

        let header = *message.header();

        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                      64-bit targets the server builds for"
        )]
        let op = header.op as usize;
        assert_eq!(header.command, Command::Prepare);
        assert!(
            journal.handle().header(op).is_some(),
            "replicate: prepare must be durable in local journal before the send"
        );
        if let Err(e) = replicate_prepare(consensus, message).await {
            tracing::warn!(target: "metadata::impls::metadata", op = header.op, error = ?e, "prepare replication enqueue failed");
        }
    }

    /// Apply ops `[commit_min+1 .. commit_max]` to state machine and
    /// `client_table`. Backup does NOT ship wire replies (primary's job).
    ///
    /// # Safety: ordering invariant
    ///
    /// `advance_commit_min(op)` and matching `client_table` mutation
    /// (`commit_register` / `commit_reply`) run back-to-back, no `.await`
    /// between. [`consensus::is_caught_up_primary`] reads
    /// `commit_min == commit_max` as proof the table is caught up; an await
    /// here lets another task observe transient equality with stale table,
    /// dispatch a fresh Register on an already-registered client, and bump
    /// the epoch past the reply the live client holds.
    ///
    /// Inner block sync today. Future async state-machine must either:
    /// 1. Apply SM + bump `commit_min` in one `RefCell` borrow, or
    /// 2. Buffer apply, bump `commit_min` post table-mutation, gate
    ///    `is_caught_up_primary` on a higher "applied frontier".
    ///
    /// `is_caught_up_primary_gate_states` pins clauses, NOT intra-loop window.
    ///
    /// Returns why the walk stopped; callers that only drive the walk ignore
    /// it.
    ///
    /// # Panics
    /// On a shard without the metadata consensus or journal: only shard 0
    /// owns them, and only shard 0 walks the commits.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                  64-bit targets the server builds for"
    )]
    #[expect(
        clippy::unwrap_used,
        reason = "only shard 0 walks the commits, and shard 0 always owns the metadata \
                  consensus and journal"
    )]
    pub async fn commit_journal(&self) -> CommitWalkStop {
        let consensus = self.consensus.as_ref().unwrap();
        if consensus.view_log_unproven() {
            return CommitWalkStop::ViewLogUnproven;
        }
        let journal = self.journal.as_ref().unwrap();

        let mut applied = 0usize;
        while consensus.commit_min() < consensus.commit_max() {
            if applied == COMMIT_WALK_OPS_MAX {
                debug!(
                    target: "metadata::impls::metadata",
                    "commit_journal: stopping at op={} after {applied} ops; resuming next tick",
                    consensus.commit_min()
                );
                return CommitWalkStop::WalkCap;
            }
            applied += 1;
            let op = consensus.commit_min() + 1;

            // Never apply the op the pipeline holds: `on_ack` pops that entry
            // and advances past it, so applying it here strands it below
            // `peek_committable_head`'s floor. Nothing pops it after that (the
            // only `pop_committed_prepare` sits inside that loop), so its wire
            // reply is never built and its `reply_sender` neither fires nor drops.
            //
            // Compared per op, not hoisted: the body read below awaits and a
            // sibling driver can move the head. Comparing against `op` also gets
            // the two edge cases right for free -- an absent head is a backup's
            // empty pipeline and caps nothing, and a head at or below `commit_min`
            // is already stranded and must not freeze the walk on top of that.
            if consensus
                .pipeline_head_header()
                .is_some_and(|head| head.op == op)
            {
                return CommitWalkStop::PipelineHead;
            }

            // Copied out of its guard: the body read below awaits, and a
            // checkpoint job that trims the WAL meanwhile borrows the index
            // mutably.
            let Some(header) = journal.handle().header(op as usize).map(|header| *header) else {
                // Gap-stop: the walk halts at the first missing prepare and
                // resumes once it is refilled -- by the primary's retransmit
                // while the op still lacks quorum, otherwise by a
                // `MetadataRepairSession` (shard), armed at recovery, at
                // StartView adoption, or by `tick_metadata`'s gap detector,
                // which is the only one of those a live drop under sustained
                // traffic reaches.
                return CommitWalkStop::HeaderMissing { op };
            };

            let Some(prepare) = journal.handle().entry(&header).await else {
                warn!(target: "metadata::impls::metadata", "commit_journal: prepare body missing for op={op}, stopping");
                return CommitWalkStop::BodyMissing { op };
            };
            // Checked again after the read: a second walk can apply this op
            // while it awaits, the pump's beside the tail of an in-process
            // submit on its caller's task, and a view adopted meanwhile can
            // fence the log or rebuild the pipeline at this op.
            if consensus.view_log_unproven() {
                return CommitWalkStop::ViewLogUnproven;
            }
            if consensus.commit_min() + 1 != op {
                continue;
            }
            if consensus
                .pipeline_head_header()
                .is_some_and(|head| head.op == op)
            {
                return CommitWalkStop::PipelineHead;
            }

            // SM apply + client_table mutation BEFORE `advance_commit_min`
            // (see `on_ack` for matching invariant). No await between table
            // mutation and counter bump. The post-commit notifier (e.g. partition
            // reconciler wake-up) fires on backups too, so reconcilers converge
            // after replicated commits, not only quorum-acked ones reached via
            // `on_ack` on the primary.
            //
            // The replay table follows the snapshot while the transferred table
            // retains newer protection for client admission.
            // A backup ships no reply; the primary does.
            //
            // A prepare that journal repair or cut repair appended never passed
            // `on_replicate`, so its consensus groups are counted here, before
            // this replica can lead.
            self.observe_prepare_runtime_state(&prepare);
            let _: Message<ReplyHeader> = self.apply_prepare(prepare);
            consensus.advance_commit_min(op);
            self.start_checkpoint_job_if_due(consensus, journal);
            self.advance_applied_frontier(op);
            self.refresh_applied_settled_primary_hint();
            debug!(target: "metadata::impls::metadata", "commit_journal: committed op={op}");
        }
        CommitWalkStop::CaughtUp
    }

    #[expect(
        clippy::expect_used,
        reason = "the primary encoded the body of a journaled prepare, and the checksum check on \
                  receipt proved it unchanged, so it decodes"
    )]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the three `Operation`s named here assign consensus groups, and every \
                  other operation of the protocol leaves the allocator as it is"
    )]
    pub(super) fn observe_prepare_runtime_state(&self, prepare: &Message<PrepareHeader>) {
        let header = prepare.header();
        let body = &prepare.as_slice()[size_of::<PrepareHeader>()..header.size as usize];

        match header.operation {
            Operation::CreateTopicWithAssignments => {
                let request = PersistedCreateTopicRequest::decode_from(body)
                    .expect("create topic with assignments prepare must decode");
                // A topic may be created with zero partitions and grown later,
                // so there may be no consensus group to observe yet.
                if let Some(highest_consensus_group_id) = request
                    .partitions
                    .iter()
                    .map(|partition| partition.consensus_group_id)
                    .max()
                {
                    self.allocator.observe(highest_consensus_group_id);
                }
            }
            Operation::CreatePartitionsWithAssignments => {
                let request = PersistedCreatePartitionsRequest::decode_from(body)
                    .expect("create partitions with assignments prepare must decode");
                if let Some(highest_consensus_group_id) = request
                    .partitions
                    .iter()
                    .map(|partition| partition.consensus_group_id)
                    .max()
                {
                    self.allocator.observe(highest_consensus_group_id);
                }
            }
            // A shadow adoption, restore or growth carries assignments too, and
            // a backup promoted later must not hand out their ids again.
            Operation::ShadowTopic => {
                let request = ShadowTopicRequest::decode_from(body)
                    .expect("shadow topic prepare must decode");
                let partitions = match request.operation() {
                    ShadowTopicRequest::AdoptTopic { create, .. }
                    | ShadowTopicRequest::RestoreTopic { create, .. } => &create.partitions,
                    ShadowTopicRequest::AddPartitions { create, .. }
                    | ShadowTopicRequest::RestorePartitions { create, .. } => &create.partitions,
                    ShadowTopicRequest::CreateStream { .. }
                    | ShadowTopicRequest::RenameStream { .. }
                    | ShadowTopicRequest::RemoveStream { .. }
                    | ShadowTopicRequest::DetachTopic { .. }
                    | ShadowTopicRequest::RemoveTopic { .. }
                    | ShadowTopicRequest::RestoreStream { .. }
                    | ShadowTopicRequest::SetReadCache { .. }
                    | ShadowTopicRequest::FollowSuccessor { .. }
                    | ShadowTopicRequest::SetGeoMode { .. }
                    | ShadowTopicRequest::StartTiering { .. }
                    | ShadowTopicRequest::ProveTopics { .. }
                    | ShadowTopicRequest::FinishRecovery { .. }
                    | ShadowTopicRequest::LegacyUnchecked(_) => return,
                };
                if let Some(highest_consensus_group_id) = partitions
                    .iter()
                    .map(|partition| partition.consensus_group_id)
                    .max()
                {
                    self.allocator.observe(highest_consensus_group_id);
                }
            }
            Operation::ManageClusterResolved => {
                if let Some(highest_consensus_group_id) = imported_consensus_group_ceiling(body) {
                    self.allocator.observe(highest_consensus_group_id);
                }
            }
            _ => {}
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                  64-bit targets the server builds for"
    )]
    #[expect(
        clippy::unwrap_used,
        reason = "only shard 0 acks metadata prepares, and shard 0 always owns the metadata \
                  consensus and journal"
    )]
    pub(super) async fn send_prepare_ok(&self, header: &PrepareHeader) {
        let consensus = self.consensus.as_ref().unwrap();
        // Durable-before-send: a PrepareOk implies this replica's (view, log_view), so
        // it must not leave until they are durable, or a crash could recover an older
        // view than the one this ack helped commit in, losing a committed op. Mirrors
        // the view-change dispatch gate; withhold on persist failure and let the
        // primary's prepare retransmit re-drive the ack once the next tick persists.
        if !self.persist_superblock_if_needed(consensus).await {
            return;
        }
        // Containment, not occupancy: after a refused append (slot collision,
        // view-change race) the slot can hold a DIFFERENT prepare at this op,
        // and acking it would vouch durability for bytes this replica never
        // journaled. Checksum equality withholds the ack; the primary's
        // retransmit re-drives it once the right prepare lands.
        let journal = self.journal.as_ref().unwrap().handle();
        stop_on_poisoned_journal(journal);
        let persisted = journal
            .header(header.op as usize)
            .is_some_and(|stored| stored.checksum == header.checksum);
        // A withheld ack is driven again by the retransmit of the primary.
        let _: bool = send_prepare_ok_common(consensus, header, persisted).await;
    }

    /// The header of the prepare this replica applied at `op`, while the journal
    /// still holds it: the `applied_at` of
    /// [`VsrConsensus::contradicts_applied_log`].
    ///
    /// Above the snapshot floor only. A state-transfer install keeps the entries
    /// at or below the floor it installed, and this replica applied the snapshot
    /// there, not those entries.
    #[must_use]
    pub fn applied_header(&self, op: u64) -> Option<PrepareHeader> {
        let handle = self.journal.as_ref()?.handle();
        if op <= handle.snapshot_op() {
            return None;
        }
        usize::try_from(op)
            .ok()
            .and_then(|slot| handle.header(slot))
            .map(|header| *header)
    }
}
