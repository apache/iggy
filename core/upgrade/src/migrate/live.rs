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

use super::control::{self, Inventory, MigrationError, Plan, Result, RevocationState, Settings};
use super::{
    AttestationVerifier, AttestationVoter, MigrationEffect as Effect, MigrationIntent,
    MigrationOutcome as Outcome,
};
use crate::deployment::{Deployment, SlotSettings, is_mount_point, read_password_file};
use crate::ids::{ClusterLifetime, Digest, DiskIncarnation, NodeSlot};
use crate::migration::export::{
    ClusterLink, MigrationBinding, PAGE_MESSAGES, TargetUser, TransferError, UserMapping,
    export_manifest,
};
use crate::migration::import::Importer;
use crate::migration::records::{
    Catalog, FeatureSet, FinalManifest, Manifest, SCHEMA_VERSION, TransferIdentity,
};
use crate::selection::read_root_identity;
use crate::supervisor::{Supervisor, digest_file};
use futures_util::stream::{FuturesUnordered, StreamExt};
use iggy::prelude::{
    AttestMigration, BeginImport, BeginMigration, Client, ClusterClient, ClusterCommittedRole,
    ClusterIdentity, ClusterMembers, ClusterMigrationBlockerReason, ClusterMigrationDecision,
    ClusterMigrationPhase as Phase, ClusterMigrationStatus, ClusterMutation, ClusterNodeId,
    ClusterObserverRole, ClusterOperationKind, ClusterOperationSelector, ClusterRequestId,
    ClusterUid, DecideMigration, Identifier, IggyClient, IggyError, IggyExpiry, MaxTopicSize,
    MigrationAttestation, MigrationDecision, MigrationDigest, MigrationOpening, MigrationSignature,
    OpenImport, PageQuery, PrepareImport, SealMigration, StreamClient, SystemClient, TopicClient,
    TopicResolvedOptions, UserClient,
};
use iggy_binary_protocol::MAX_PARTITIONS_PER_REQUEST;
use iggy_binary_protocol::requests::cluster::import_catalog::{
    MAX_IMPORT_SLOT_GAP, MAX_IMPORTED_CONSUMER_GROUPS,
};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_common::defaults::{
    DEFAULT_ROOT_USER_ID, MAX_PASSWORD_LENGTH, MAX_USERNAME_LENGTH, MIN_PASSWORD_LENGTH,
    MIN_USERNAME_LENGTH,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::{Instant, sleep, timeout};
use zeroize::Zeroizing;

const KEY: &str = "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE";
const POLL: Duration = Duration::from_millis(100);
const GRANT_CHECK_BACKOFF: Duration = Duration::from_millis(250);
const GRANT_CHECK_BACKOFF_LIMIT: Duration = Duration::from_secs(4);

pub(super) trait World {
    fn source_only(&self) -> bool {
        false
    }
    /// The data directories of the source voters, next to which a grant is recorded.
    fn source_directories(&self) -> Vec<PathBuf>;
    fn release_target(&mut self, _plan: &Plan) -> Result<()> {
        Ok(())
    }
    async fn capture_revision(&mut self, plan: &Plan) -> Result<u64>;
    /// Reach the destination before the journal records a Close dispatch, so a
    /// connection that fails leaves the Close unsent and no revocation owed.
    async fn connect_destination(&mut self, _plan: &Plan) -> Result<()> {
        Ok(())
    }
    /// Deliver a signed destination revocation that is still pending.
    async fn deliver_revocation(&self, _plan: &Plan) -> Result<()> {
        Ok(())
    }
    /// Repeat prefix catch-up and pause estimation before preparing the first seal intent.
    async fn prepare_seal(&mut self, _plan: &Plan) -> Result<()> {
        Ok(())
    }
    /// Realtime of the current source metadata primary.
    async fn source_clock(&mut self, plan: &Plan) -> Result<Duration>;
    /// The decision the source committed for this transfer, `None` while undecided.
    async fn source_decision(&mut self, plan: &Plan) -> Result<Option<Outcome>>;
    async fn perform(&mut self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome>;
    /// Log what the source checks behind a refused capture. Called only after
    /// the journal settles the refusal, because a scan cut short before that
    /// leaves the capture unrecorded and both reservations held.
    async fn explain_capture_refusal(&mut self, _plan: &Plan, _error: &IggyError) {}
}

/// Whether a destination check at the grant step failed only to reach the
/// destination, so a later attempt within the write pause can still pass. Any
/// other failure cannot clear by waiting: a membership or profile change, such
/// as a learner joining or a voter dropping, surfaces as `InvalidProfile`, a
/// changed preparation as `Changed`, and a destination that lost the import as
/// a client error. Those withhold the grant at once.
pub(super) const fn grant_target_unreachable(error: &MigrationError) -> bool {
    matches!(
        error,
        MigrationError::Unreachable { .. }
            | MigrationError::Pending
            | MigrationError::Client(
                IggyError::Disconnected
                    | IggyError::NotConnected
                    | IggyError::CannotEstablishConnection
                    | IggyError::ConnectionClosed
                    | IggyError::StaleClient
                    | IggyError::TcpError
                    | IggyError::NotPrimary
                    | IggyError::TransientNotCommitted
                    | IggyError::TransientNotAccepted
                    | IggyError::TaskTimeout
            )
    )
}

/// Run the destination check of a grant until it passes or fails for a cause
/// that cannot clear, and return whether it passed. A destination that cannot
/// be reached is retried with bounded backoff. The grant runs under the pause
/// deadline, whose expiry requests the abort, so the retries end there.
pub(super) async fn check_grant_target<T>(mut check: impl AsyncFnMut() -> Result<T>) -> bool {
    let mut delay = GRANT_CHECK_BACKOFF;
    loop {
        match check().await {
            Ok(_) => return true,
            Err(error) if grant_target_unreachable(&error) => {
                tracing::warn!(%error, "The destination is unreachable at the grant step. Retrying until the pause deadline");
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(GRANT_CHECK_BACKOFF_LIMIT);
            }
            Err(error) => {
                tracing::warn!(%error, "Withholding the grant: the destination no longer matches the transfer");
                return false;
            }
        }
    }
}

/// Translate a failed destination lookup of the import during revocation. A
/// not-found operation is not proof the Close will never commit, so the
/// revocation stays pending and keeps its signing key for a later resume to
/// deliver, rather than recording a false delivery. The not-found case
/// surfaces as a dedicated halted error naming the missing Close, so an
/// operator can tell it from a non-primary reply or an unconfirmed abort and
/// knows to run `migrate --discard-revocation` when the Close can never be
/// delivered; any other error propagates.
pub(super) fn close_operation_missing(error: impl Into<MigrationError>) -> MigrationError {
    let error = error.into();
    if matches!(
        error,
        MigrationError::Client(IggyError::ClusterOperationNotFound)
    ) {
        MigrationError::CloseMissing
    } else {
        error
    }
}

pub(super) struct Destination<'a> {
    pub target: &'a Deployment,
    pub settings: &'a Settings,
    pub lock: Option<control::DeploymentJournal>,
}

pub(super) struct Deployments<'a> {
    pub source_lock: control::DeploymentJournal,
    pub source: &'a Deployment,
    pub destination: Option<Destination<'a>>,
    pub directory: PathBuf,
    pub source_client: &'a OnceCell<IggyClient>,
    pub target_client: &'a OnceCell<IggyClient>,
    pub source_link: Option<ClusterLink<'a>>,
    pub target_link: Option<ClusterLink<'a>>,
}

impl World for Deployments<'_> {
    fn source_only(&self) -> bool {
        self.destination.is_none()
    }
    fn source_directories(&self) -> Vec<PathBuf> {
        self.source
            .slots
            .iter()
            .map(|slot| slot.data_directory.clone())
            .collect()
    }
    fn release_target(&mut self, plan: &Plan) -> Result<()> {
        let target = self
            .destination
            .as_mut()
            .and_then(|side| side.lock.as_mut())
            .ok_or(MigrationError::Missing)?;
        control::release_target(&self.directory, plan, target)
    }

    async fn connect_destination(&mut self, plan: &Plan) -> Result<()> {
        let _client = self.target_client(plan).await?;
        Ok(())
    }

    async fn deliver_revocation(&self, plan: &Plan) -> Result<()> {
        self.revoke_target(plan).await
    }

    async fn capture_revision(&mut self, plan: &Plan) -> Result<u64> {
        self.check_source(plan)?;
        let client = self.source_client(plan).await?;
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await?;
        if members.observation.observer_role != ClusterObserverRole::Primary {
            return Err(MigrationError::Pending);
        }
        Ok(members.revision)
    }

    async fn prepare_seal(&mut self, plan: &Plan) -> Result<()> {
        let manifest = self.manifest(plan)?;
        let progress = self.file(plan, "progress");
        let _source = self.link(plan, Side::Source).await?;
        let _target = self.link(plan, Side::Target).await?;
        let target = self.target_link.as_ref().ok_or(MigrationError::Missing)?;
        let source = self.source_link.as_ref().ok_or(MigrationError::Missing)?;
        let mut importer = Importer::resume(target, &manifest, progress).await?;
        let limit = self
            .destination
            .as_ref()
            .and_then(|side| side.settings.max_copy_lag_messages)
            .unwrap_or_else(|| u64::from(PAGE_MESSAGES));
        let remaining = importer.copy_prefix(source, limit).await?;
        if remaining > limit {
            return Err(MigrationError::CopyLagging { remaining, limit });
        }
        check_pause_work(&importer, source).await
    }

    async fn source_clock(&mut self, plan: &Plan) -> Result<Duration> {
        self.check_source(plan)?;
        let client = self.source_client(plan).await?;
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await?;
        if members.observation.observer_role != ClusterObserverRole::Primary {
            return Err(MigrationError::Pending);
        }
        Ok(Duration::from_micros(
            members.observation.served_at.as_micros(),
        ))
    }

    async fn source_decision(&mut self, plan: &Plan) -> Result<Option<Outcome>> {
        let operation_id = plan.source_operation()?;
        // A committed decision stays readable after a later membership change.
        let (client, identity, _) = primary(self.source).await?;
        if identity.cluster_uid.map(u128::from) != Some(plan.plan.source.uid.0) {
            return Err(MigrationError::Changed(
                "the source cluster identity no longer matches the capture",
            ));
        }
        let status = migration_status(&client, operation_id, plan, Side::Source).await?;
        if !matches!(
            status.phase,
            Phase::Aborting | Phase::Aborted | Phase::Granted
        ) {
            return Ok(None);
        }
        settle(&client, operation_id, plan, &status).await.map(Some)
    }

    async fn perform(&mut self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome> {
        let effect = intent.effect;
        let request = ClusterRequestId::try_from(intent.request.0)?;
        if !matches!(effect, Effect::Reserve | Effect::Retire) {
            self.check_source(plan)?;
            if !matches!(
                effect,
                Effect::Abort | Effect::Attest | Effect::SelectSource
            ) && !plan.cancel_requested
            {
                let target = self
                    .destination
                    .as_ref()
                    .ok_or(MigrationError::Missing)?
                    .target;
                control::check_guard(&self.directory, plan, &target.journal, plan.plan.target.uid)?;
            }
        }
        match effect {
            Effect::Reserve => self.reserve(plan),
            Effect::Capture => self.capture(plan, intent).await,
            Effect::Export => {
                let path = self.file(plan, "manifest");
                let mapping = self.mapping()?;
                let source = self.link(plan, Side::Source).await?;
                check_topics(source.client()).await?;
                let manifest = export_manifest(source, plan.identity(), &mapping).await?;
                check_frozen_users(&mapping, &manifest.catalog)?;
                source.check_coverage(&manifest).await?;
                let capture = phase(
                    source.client(),
                    source.binding().operation_id,
                    plan,
                    Phase::Capturing,
                )
                .await?;
                check_partition_count(manifest.totals.partitions, capture.groups_total)?;
                control::archive(&path, &manifest.encode())?;
                Ok(Outcome::Manifest(manifest.digest))
            }
            Effect::Close => self.close(plan, request).await,
            Effect::Copy | Effect::Finish | Effect::Prepare | Effect::Fence => {
                self.copy(plan, effect, request).await
            }
            Effect::Seal => {
                let operation_id = plan.source_operation()?;
                let exported = self.manifest(plan)?;
                let source = self.link(plan, Side::Source).await?;
                source.check_coverage(&exported).await?;
                let client = source.client();
                let _operation = submit(client, request, async |expected_revision| {
                    client
                        .seal_migration(&SealMigration {
                            deadline_us: intent.deadline_us,
                            request_id: request,
                            expected_revision,
                            operation_id,
                        })
                        .await
                })
                .await?;
                let sealed = wait_for_seal(source, operation_id, plan, &exported).await?;
                check_partition_count(exported.totals.partitions, sealed.groups_total)?;
                if sealed.groups_total != sealed.groups_sealed
                    || sealed.receipts_present != sealed.receipts_total
                    || sealed.manifest.is_zero()
                {
                    return Err(MigrationError::Changed(
                        "source seal is missing a receipt or the manifest",
                    ));
                }
                Ok(Outcome::Sealed(Digest(sealed.manifest.into())))
            }
            Effect::Grant | Effect::Abort => self.decide(plan, request, effect).await,
            Effect::Attest => self.certify(plan).await,
            Effect::SelectSource => {
                if plan.target_operation().is_ok() || plan.dispatched_close_request().is_some() {
                    self.archive_revocation(plan)?;
                    if let Err(error) = self.revoke_target(plan).await {
                        tracing::warn!(%error,"The source aborted. Resume to deliver the signed destination revocation");
                    }
                }
                Ok(Outcome::Source)
            }
            Effect::SelectTarget => Ok(Outcome::Target),
            Effect::Open => self.open(plan, request).await,
            Effect::Verify => {
                self.verify_opened(plan).await?;
                Ok(Outcome::Verified(control::now()?))
            }
            Effect::Retire => self.retire(plan).await,
        }
    }

    async fn explain_capture_refusal(&mut self, plan: &Plan, error: &IggyError) {
        if !matches!(error, IggyError::ClusterMigrationUnsupportedProfile) {
            return;
        }
        match self.source_client(plan).await {
            Ok(client) => log_unsupported_profile(check_topics(client).await),
            Err(cause) => {
                tracing::warn!(%cause, "Cannot read the source topics to explain the refused capture");
            }
        }
    }
}

impl<'a> Deployments<'a> {
    fn archive_revocation(&self, plan: &Plan) -> Result<()> {
        if control::read_revocation(&self.directory, plan)?.is_some() {
            return Ok(());
        }
        if let Ok(operation_id) = plan.target_operation() {
            let signature = self.sign_revocation(plan, operation_id)?;
            return control::write_revocation(
                &self.directory,
                plan,
                RevocationState::Pending,
                signature,
            );
        }
        let close_request = plan
            .dispatched_close_request()
            .ok_or(MigrationError::Missing)?;
        control::write_close_revocation(
            &self.directory,
            plan,
            close_request,
            None,
            RevocationState::Pending,
            None,
        )
    }

    fn sign_revocation(&self, plan: &Plan, operation_id: u64) -> Result<MigrationSignature> {
        let statement = MigrationOpening::revocation(
            plan.plan.id,
            plan.generation.0,
            plan.plan.source.uid.0.into(),
            plan.plan.target.uid.0.into(),
            operation_id,
            self.manifest(plan)?.digest.0.into(),
        );
        let seed = control::signing_key(&self.directory, &plan.plan)?;
        Ok(MigrationSignature::sign_preparation(&seed, &statement)?)
    }

    pub(super) async fn revoke_target(&self, plan: &Plan) -> Result<()> {
        let revocation =
            control::read_revocation(&self.directory, plan)?.ok_or(MigrationError::Missing)?;
        if revocation.state == RevocationState::Delivered {
            return Ok(());
        }
        if let (Some(operation_id), Some(signature)) = (revocation.operation, revocation.signature)
        {
            self.submit_revocation(plan, operation_id, signature)
                .await?;
            if let Some(close_request) = revocation.close_request {
                control::write_close_revocation(
                    &self.directory,
                    plan,
                    close_request,
                    Some(operation_id),
                    RevocationState::Delivered,
                    Some(signature),
                )?;
                control::remove_signing_key(&self.directory, plan.plan.id)?;
            } else {
                control::write_revocation(
                    &self.directory,
                    plan,
                    RevocationState::Delivered,
                    signature,
                )?;
            }
            return Ok(());
        }
        let close_request = revocation.close_request.ok_or(MigrationError::Missing)?;
        let target = control::aborted_destination(plan)?;
        control::check_guard(&self.directory, plan, &target.journal, plan.plan.target.uid)?;
        let (client, identity, _) = primary(&target).await?;
        check_retirement_uid(plan, identity.cluster_uid)?;
        let operation = match client
            .get_cluster_operation(
                ClusterOperationSelector::Request(ClusterRequestId::try_from(close_request.0)?),
                &PageQuery::default(),
            )
            .await
        {
            Ok(operation) => operation,
            Err(error) => return Err(close_operation_missing(error)),
        };
        if operation.observation.observer_role != ClusterObserverRole::Primary {
            return Err(MigrationError::Pending);
        }
        let _status = matching_status(
            plan,
            Side::Target,
            operation.operation_id,
            operation.operation_id,
            operation.kind,
            operation.migration.as_ref(),
        )?;
        let signature = self.sign_revocation(plan, operation.operation_id)?;
        control::write_close_revocation(
            &self.directory,
            plan,
            close_request,
            Some(operation.operation_id),
            RevocationState::Pending,
            Some(signature),
        )?;
        control::remove_signing_key(&self.directory, plan.plan.id)?;
        self.submit_revocation(plan, operation.operation_id, signature)
            .await?;
        control::write_close_revocation(
            &self.directory,
            plan,
            close_request,
            Some(operation.operation_id),
            RevocationState::Delivered,
            Some(signature),
        )
    }

    async fn submit_revocation(
        &self,
        plan: &Plan,
        operation_id: u64,
        proof: MigrationSignature,
    ) -> Result<()> {
        let target = control::aborted_destination(plan)?;
        control::check_guard(&self.directory, plan, &target.journal, plan.plan.target.uid)?;
        let (client, identity, _) = primary(&target).await?;
        check_retirement_uid(plan, identity.cluster_uid)?;
        // Map a missing import here, not in `migration_status`, which the
        // source lookups share.
        let status = migration_status(&client, operation_id, plan, Side::Target)
            .await
            .map_err(close_operation_missing)?;
        if status.phase == Phase::Aborted {
            return Ok(());
        }
        if !matches!(status.phase, Phase::Closed | Phase::Prepared) {
            return Err(MigrationError::Changed(
                "the abort conflicts with the destination decision",
            ));
        }
        let step = plan
            .migration
            .iter()
            .find(|step| step.intent.effect == Effect::SelectSource)
            .ok_or(MigrationError::Missing)?;
        let request = ClusterRequestId::try_from(step.intent.request.0)?;
        let _operation = submit(&client, request, async |expected_revision| {
            client
                .decide_migration(&DecideMigration {
                    request_id: request,
                    expected_revision,
                    operation_id,
                    decision: MigrationDecision::Abort,
                    proof: Some(proof),
                })
                .await
        })
        .await?;
        if migration_status(&client, operation_id, plan, Side::Target)
            .await?
            .phase
            != Phase::Aborted
        {
            return Err(MigrationError::Pending);
        }
        Ok(())
    }

    async fn current_target(&self, plan: &Plan) -> Result<(IggyClient, ClusterMigrationStatus)> {
        let target = self
            .destination
            .as_ref()
            .ok_or(MigrationError::Missing)?
            .target;
        let (client, identity, _) = primary(target).await?;
        check_retirement_uid(plan, identity.cluster_uid)?;
        if client.get_me().await?.user_id != Some(DEFAULT_ROOT_USER_ID) {
            return Err(MigrationError::InvalidProfile(
                "migration requires the root account",
            ));
        }
        let status =
            migration_status(&client, plan.target_operation()?, plan, Side::Target).await?;
        Ok((client, status))
    }

    pub(super) async fn verify_opened(&self, plan: &Plan) -> Result<()> {
        let (_, status) = self.current_target(plan).await?;
        check_opened(plan, self.manifest(plan)?.digest.0.into(), &status)
    }

    async fn prepared_target(&self, plan: &Plan) -> Result<IggyClient> {
        let target = self
            .destination
            .as_ref()
            .ok_or(MigrationError::Missing)?
            .target;
        let (client, inventory) = connect(target).await?;
        if inventory != plan.plan.target {
            return Err(MigrationError::Changed(
                "prepared destination inventory changed",
            ));
        }
        let status =
            migration_status(&client, plan.target_operation()?, plan, Side::Target).await?;
        let manifest = self.manifest(plan)?;
        if status.phase != Phase::Prepared
            || status.groups_total != manifest.totals.partitions
            || status.groups_total != status.groups_sealed
            || status.receipts_present != status.receipts_total
            || status.target_root != plan.root()?
            || status.manifest != manifest.digest.0.into()
        {
            return Err(MigrationError::Changed(
                "destination preparation no longer matches the transfer",
            ));
        }
        Ok(client)
    }

    async fn open(&self, plan: &Plan, request: ClusterRequestId) -> Result<Outcome> {
        let transfer = &plan.plan;
        let operation_id = plan.target_operation()?;
        let (_, status) = self.current_target(plan).await?;
        if status.phase == Phase::Opened {
            check_opened(plan, self.manifest(plan)?.digest.0.into(), &status)?;
            return Ok(Outcome::Opened);
        }
        let evidence = plan.grant_digest()?;
        let manifest = self.manifest(plan)?;
        let record = self.final_manifest(plan, &manifest)?;
        let opening = MigrationOpening {
            migration_id: transfer.id,
            generation: plan.generation.0,
            source_cluster: ClusterUid::from(transfer.source.uid.0),
            target_cluster: ClusterUid::from(transfer.target.uid.0),
            manifest: manifest.digest.0.into(),
            operation_id,
            target_root: plan.root()?,
            fence_root: record.fence_root()?,
            evidence,
        };
        let seed = control::signing_key(&self.directory, transfer)?;
        let signature = opening.sign(&seed)?;
        let client = self.prepared_target(plan).await?;
        let _operation = submit(&client, request, async |expected_revision| {
            client
                .open_import(&OpenImport {
                    request_id: request,
                    expected_revision,
                    operation_id,
                    evidence,
                    signature,
                })
                .await
        })
        .await?;
        Ok(Outcome::Opened)
    }

    fn reserve(&mut self, plan: &Plan) -> Result<Outcome> {
        control::reserve(
            &self.directory,
            plan,
            &mut self.source_lock,
            plan.plan.source.uid,
        )?;
        if let Some(target) = self
            .destination
            .as_mut()
            .and_then(|side| side.lock.as_mut())
        {
            control::reserve(&self.directory, plan, target, plan.plan.target.uid)?;
        } else if !plan.cancel_requested {
            return Err(MigrationError::Missing);
        }
        Ok(if plan.cancel_requested {
            Outcome::NotStarted
        } else {
            Outcome::Reserved
        })
    }

    fn check_source(&self, plan: &Plan) -> Result<()> {
        control::check_guard(
            &self.directory,
            plan,
            &self.source.journal,
            plan.plan.source.uid,
        )
    }

    async fn capture(&self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome> {
        let request = ClusterRequestId::try_from(intent.request.0)?;
        let client = self.source_client(plan).await?;
        let page = PageQuery::default();
        let lookup = async || {
            client
                .get_cluster_operation(ClusterOperationSelector::Request(request), &page)
                .await
        };
        let operation = match lookup().await {
            Ok(operation) => operation,
            Err(IggyError::ClusterOperationNotFound) => {
                let expected_revision = match intent.expected_revision {
                    Some(revision) => revision,
                    None => client.get_cluster_members_page(&page).await?.revision,
                };
                let key = control::signing_key(&self.directory, &plan.plan)?;
                let begin = BeginMigration {
                    verifier: Some(MigrationOpening::verification_key(&key)?),
                    request_id: request,
                    expected_revision,
                    migration_id: plan.plan.id,
                    generation: plan.generation.0,
                    target_cluster: ClusterUid::from(plan.plan.target.uid.0),
                };
                let captured = match client.begin_migration(&begin).await {
                    Ok(reply) => Some(reply.operation_id),
                    // A legacy intent lacks the revision of the first send. Only
                    // the matching primary record can settle a conflicting retry.
                    Err(IggyError::ClusterRequestMismatch) => None,
                    Err(error) => return Err(MigrationError::from_capture(error)),
                };
                let found = match lookup().await {
                    Ok(operation) => operation,
                    Err(IggyError::ClusterOperationNotFound) => {
                        return Err(MigrationError::Pending);
                    }
                    Err(error) => return Err(error.into()),
                };
                if captured.is_some_and(|id| id != found.operation_id) {
                    return Err(MigrationError::Changed(
                        "the capture reply and request lookup name different operations",
                    ));
                }
                found
            }
            Err(error) => return Err(error.into()),
        };
        if operation.observation.observer_role != ClusterObserverRole::Primary {
            return Err(MigrationError::Pending);
        }
        let status = operation
            .migration
            .ok_or(MigrationError::Changed("capture has no migration status"))?;
        if operation.operation_id == 0
            || operation.request_id != request
            || operation.kind != ClusterOperationKind::MigrationExport
            || status.migration_id != plan.plan.id
            || status.generation != plan.generation.0
            || u128::from(status.peer_cluster) != plan.plan.target.uid.0
        {
            return Err(MigrationError::Changed(
                "source capture differs from the pending request",
            ));
        }
        if status.phase == Phase::Capturing && status.decision.is_none() {
            return Ok(Outcome::Capturing(operation.operation_id));
        }
        if matches!(status.phase, Phase::Aborting | Phase::Aborted)
            && status.decision.is_some_and(|decision| !decision.grant)
        {
            return Ok(Outcome::CaptureAborting(operation.operation_id));
        }
        Err(MigrationError::Changed(
            "the source capture reached a conflicting phase",
        ))
    }

    async fn close(&self, plan: &Plan, request: ClusterRequestId) -> Result<Outcome> {
        let transfer = &plan.plan;
        let manifest = self.manifest(plan)?;
        for stream in &manifest.catalog.streams {
            for topic in &stream.topics {
                if topic.consumer_groups.len() > MAX_IMPORTED_CONSUMER_GROUPS {
                    return Err(MigrationError::UnsupportedTopic {
                        stream: stream.id.0,
                        topic: topic.id.0,
                    });
                }
            }
        }
        let client = self.target_client(plan).await?;
        let id = submit(client, request, async |expected_revision| {
            client
                .begin_import(&BeginImport {
                    request_id: request,
                    expected_revision,
                    migration_id: transfer.id,
                    generation: plan.generation.0,
                    source_cluster: ClusterUid::from(transfer.source.uid.0),
                    manifest: manifest.digest.0.into(),
                    verification_key: transfer.verification_key,
                })
                .await
        })
        .await?;
        let _status = phase(client, id, plan, Phase::Closed).await?;
        Ok(Outcome::Closed(id))
    }

    async fn copy(
        &mut self,
        plan: &Plan,
        effect: Effect,
        request: ClusterRequestId,
    ) -> Result<Outcome> {
        let manifest = self.manifest(plan)?;
        let progress = self.file(plan, "progress");
        let archive = self.file(plan, "final");
        let operation_id = plan.target_operation()?;
        let copying = matches!(effect, Effect::Copy | Effect::Finish);
        if copying || effect == Effect::Fence {
            let _source = self.link(plan, Side::Source).await?;
        }
        let _target = self.link(plan, Side::Target).await?;
        let target = self.target_link.as_ref().ok_or(MigrationError::Missing)?;
        let client = target.client();
        if copying {
            let mut importer = Importer::resume(target, &manifest, progress).await?;
            let mapping = self.mapping()?;
            let source = self.source_link.as_ref().ok_or(MigrationError::Missing)?;
            if effect == Effect::Copy {
                importer.install_catalog(&mapping).await?;
                let limit = self
                    .destination
                    .as_ref()
                    .and_then(|side| side.settings.max_copy_lag_messages)
                    .unwrap_or_else(|| u64::from(PAGE_MESSAGES));
                let remaining = importer.copy_prefix(source, limit).await?;
                if remaining > limit {
                    return Err(MigrationError::CopyLagging { remaining, limit });
                }
                check_pause_work(&importer, source).await?;
                return Ok(Outcome::Copied);
            }
            let record = importer.finish_transfer(source, &mapping).await?;
            tracing::info!(
                payload_bytes = record.totals.payload_bytes,
                messages = record.totals.messages,
                "Sealed transfer is ready for readback"
            );
            control::archive(&archive, &record.encode())?;
            return Ok(Outcome::Finished {
                manifest: record.digest,
                root: record.root,
            });
        }
        let record = self.final_manifest(plan, &manifest)?;
        if effect == Effect::Prepare {
            // Prepare closes the import to new writes. Verify the destination after every fence is durable.
            let target_root = MigrationDigest::from(record.root.0);
            let _operation = submit(client, request, async |expected_revision| {
                client
                    .prepare_import(&PrepareImport {
                        request_id: request,
                        expected_revision,
                        operation_id,
                        target_root,
                    })
                    .await
            })
            .await?;
            let _status = phase(client, operation_id, plan, Phase::Prepared).await?;
            return Ok(Outcome::Prepared);
        }
        let source = self.source_link.as_ref().ok_or(MigrationError::Missing)?;
        let (root, producer_root) = target
            .verify_with_producers(&manifest, &record, source)
            .await?;
        let prepared = phase(client, operation_id, plan, Phase::Prepared).await?;
        if prepared.groups_total != prepared.groups_sealed
            || prepared.receipts_present != prepared.receipts_total
            || prepared.target_root != root.0.into()
            || prepared.manifest != manifest.digest.0.into()
        {
            return Err(MigrationError::Changed(
                "prepared import has incomplete fences, a different root or a different manifest",
            ));
        }
        let evidence = Digest::of(&serde_json::to_vec(&(
            plan.digest,
            plan.generation,
            plan.source_operation()?,
            operation_id,
            manifest.digest,
            plan.seal()?,
            record.digest,
            record.root,
            root,
            producer_root,
            prepared,
        ))?);
        Ok(Outcome::Fenced(evidence))
    }

    async fn decide(
        &self,
        plan: &Plan,
        request: ClusterRequestId,
        effect: Effect,
    ) -> Result<Outcome> {
        let operation_id = plan.source_operation()?;
        let (client, inventory) = connect(self.source).await?;
        if inventory != plan.plan.source {
            return Err(MigrationError::Changed(
                "source inventory no longer matches the capture",
            ));
        }
        let mut status = migration_status(&client, operation_id, plan, Side::Source).await?;
        if !matches!(
            status.phase,
            Phase::Aborting | Phase::Aborted | Phase::Granted
        ) {
            let decision = if effect == Effect::Grant {
                if plan.cancel_requested
                    || status.phase != Phase::Sealed
                    || status.manifest != plan.seal()?
                {
                    return Ok(Outcome::Withheld);
                }
                if !check_grant_target(async || self.prepared_target(plan).await).await {
                    return Ok(Outcome::Withheld);
                }
                drop(control::signing_key(&self.directory, &plan.plan)?);
                MigrationDecision::Grant {
                    evidence: plan.evidence()?,
                    final_manifest: plan.seal()?,
                    target_root: plan.root()?,
                }
            } else {
                MigrationDecision::Abort
            };
            let proof = if let MigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } = decision
            {
                let manifest = self.manifest(plan)?;
                let final_record = self.final_manifest(plan, &manifest)?;
                let statement = MigrationOpening {
                    migration_id: plan.plan.id,
                    generation: plan.generation.0,
                    source_cluster: plan.plan.source.uid.0.into(),
                    target_cluster: plan.plan.target.uid.0.into(),
                    manifest: final_manifest,
                    operation_id,
                    target_root,
                    fence_root: final_record.fence_root()?,
                    evidence,
                };
                let seed = control::signing_key(&self.directory, &plan.plan)?;
                Some(MigrationSignature::sign_preparation(&seed, &statement)?)
            } else {
                None
            };
            let submitted = submit(&client, request, async |expected_revision| {
                client
                    .decide_migration(&DecideMigration {
                        proof,
                        request_id: request,
                        expected_revision,
                        operation_id,
                        decision,
                    })
                    .await
            })
            .await;
            status = migration_status(&client, operation_id, plan, Side::Source).await?;
            if !matches!(
                status.phase,
                Phase::Aborting | Phase::Aborted | Phase::Granted
            ) {
                let _operation = submitted?;
                return Err(MigrationError::Pending);
            }
        }
        settle(&client, operation_id, plan, &status).await
    }

    async fn certify(&self, plan: &Plan) -> Result<Outcome> {
        let operation_id = plan.source_operation()?;
        let decision = plan
            .outcomes()
            .find_map(|value| {
                let (Outcome::Granted(record) | Outcome::Aborted(record)) = value else {
                    return None;
                };
                Some(*record)
            })
            .ok_or(MigrationError::Changed(
                "the journal has no signed decision",
            ))?;
        let challenge = MigrationDigest::from(
            Digest::of(&u128::from(ClusterRequestId::generate()?).to_le_bytes()).0,
        );
        let source = self.source;
        let client = self
            .source_client
            .get_or_try_init(|| async {
                let (client, inventory) = connect(source).await?;
                if inventory.uid != plan.plan.source.uid
                    || inventory.epoch != plan.plan.source.epoch
                {
                    return Err(MigrationError::Changed(
                        "attestation came from a different cluster or configuration epoch",
                    ));
                }
                Ok(client)
            })
            .await?;
        let request = AttestMigration {
            operation_id,
            challenge,
        };
        certify_voters(
            plan,
            &source.slots,
            decision,
            challenge,
            |node| async move {
                timeout(Duration::from_secs(5), async {
                    loop {
                        match client.attest_migration(node, &request).await {
                            Err(IggyError::ClusterOperationActive) => sleep(POLL).await,
                            result => break result,
                        }
                    }
                })
                .await
                .map_err(|_| "attestation timed out")?
                .map_err(|_| "attestation request failed")
            },
        )
        .await
    }

    fn file(&self, plan: &Plan, kind: &str) -> PathBuf {
        self.directory
            .join(format!("g{}.{kind}", plan.generation.0))
    }

    fn final_manifest(&self, plan: &Plan, manifest: &Manifest) -> Result<FinalManifest> {
        let path = self.file(plan, "final");
        let record = FinalManifest::decode(&fs::read(&path).map_err(control::io_at(&path))?)?;
        let matches = plan.outcomes().any(|outcome| {
            matches!(outcome, Outcome::Finished { manifest: digest, root }
                if *digest == record.digest && *root == record.root)
        });
        if !matches {
            return Err(MigrationError::Changed(
                "final manifest digest or root differs from the journal",
            ));
        }
        record.validate(manifest)?;
        Ok(record)
    }

    fn manifest(&self, plan: &Plan) -> Result<Manifest> {
        let path = self.file(plan, "manifest");
        let manifest = Manifest::decode(&fs::read(&path).map_err(control::io_at(&path))?)?;
        if manifest.identity != plan.identity()
            || !plan.outcomes().any(
                |outcome| matches!(outcome,Outcome::Manifest(digest) if *digest==manifest.digest),
            )
        {
            return Err(MigrationError::Changed(
                "manifest identity or digest differs from the journal",
            ));
        }
        Ok(manifest)
    }

    fn mapping(&self) -> Result<UserMapping> {
        self.destination
            .as_ref()
            .ok_or(MigrationError::Missing)?
            .settings
            .mapping()
    }

    async fn source_client(&self, plan: &Plan) -> Result<&'a IggyClient> {
        session(self.source, &plan.plan.source, self.source_client).await
    }

    async fn target_client(&self, plan: &Plan) -> Result<&'a IggyClient> {
        let target = self
            .destination
            .as_ref()
            .ok_or(MigrationError::Missing)?
            .target;
        session(target, &plan.plan.target, self.target_client).await
    }

    async fn link(&mut self, plan: &Plan, side: Side) -> Result<&ClusterLink<'a>> {
        let (client, binding, link) = match side {
            Side::Source => (
                self.source_client(plan).await?,
                plan.source_binding()?,
                &mut self.source_link,
            ),
            Side::Target => (
                self.target_client(plan).await?,
                MigrationBinding {
                    operation_id: plan.target_operation()?,
                    generation: plan.generation,
                },
                &mut self.target_link,
            ),
        };
        if link.is_none() {
            *link = Some(ClusterLink::new(client, binding).await?);
        }
        link.as_ref()
            .filter(|current| current.binding() == binding)
            .ok_or(MigrationError::Changed(
                "the migration link belongs to another operation",
            ))
    }

    async fn retire(&self, plan: &Plan) -> Result<Outcome> {
        let generation = plan.plan.retire.ok_or(MigrationError::Missing)?;
        let state = control::history(&self.directory)?;
        let transfer = state
            .plans
            .iter()
            .find(|earlier| {
                earlier.generation == generation
                    && earlier.plan.id == plan.plan.id
                    && earlier.terminal.is_some()
            })
            .ok_or(MigrationError::Missing)?;
        self.check_source(transfer)?;
        let (_, status) = self.current_target(transfer).await?;
        check_opened(transfer, self.manifest(transfer)?.digest.0.into(), &status)?;
        self.archive_disks(plan)
    }

    fn archive_disks(&self, plan: &Plan) -> Result<Outcome> {
        let mut supervisor = Supervisor::new(
            self.source
                .launches()
                .into_iter()
                .filter(|launch| launch.data_directory.exists()),
        )?;
        let mut disks = Vec::new();
        for entry in &self.source.slots {
            let slot = NodeSlot(entry.slot);
            let path = &entry.data_directory;
            let name =
                path.file_name()
                    .and_then(|name| name.to_str())
                    .ok_or(MigrationError::Changed(
                        "source path has no UTF-8 directory name",
                    ))?;
            let retired = path.with_file_name(format!("{name}.retired-{}", plan.plan.id));
            let original = path.try_exists().map_err(control::io_at(path))?;
            if retired.try_exists().map_err(control::io_at(&retired))? == original {
                return Err(MigrationError::Changed(
                    "expected exactly one of the source and retired directories",
                ));
            }
            let root = read_root_identity(if original { path } else { &retired })?;
            if root.node != entry.slot || plan.plan.source.voters.get(&slot) != Some(&root.disk) {
                return Err(MigrationError::Changed(
                    "source slot or disk differs from the frozen inventory",
                ));
            }
            if original {
                check_retirement_path(path)?;
                let occupants = supervisor.occupants(slot)?;
                if occupants.len() > 1 || occupants.len() != supervisor.volume_holders(slot)?.len()
                {
                    return Err(MigrationError::Changed(
                        "a source volume has an unidentified occupant",
                    ));
                }
                if let Some(process) = occupants.first()
                    && process.executable != digest_file(&entry.executable)?
                {
                    return Err(MigrationError::Changed(
                        "a source process runs a different executable",
                    ));
                }
                disks.push((slot, path, retired, occupants));
            } else {
                sync_parent(path)?;
            }
        }
        for (_, _, _, occupants) in &disks {
            for process in occupants {
                let _report = supervisor.stop(process, self.source.stop_grace())?;
            }
        }
        for (slot, path, retired, _) in disks {
            if !supervisor.volume_holders(slot)?.is_empty()
                || plan.plan.source.voters.get(&slot) != Some(&read_root_identity(path)?.disk)
            {
                return Err(MigrationError::Changed(
                    "source disk identity or holders changed after stop",
                ));
            }
            fs::rename(path, retired).map_err(control::io_at(path))?;
            sync_parent(path)?;
        }
        Ok(Outcome::Retired)
    }
}

async fn check_pause_work(importer: &Importer<'_, '_>, source: &ClusterLink<'_>) -> Result<()> {
    let start = Instant::now();
    let work = timeout(control::PAUSE_BUDGET, importer.pause_work(source))
        .await
        .map_err(|_| {
            MigrationError::Changed(
                "preliminary readback exceeds the pause budget. Keep the source writable",
            )
        })??;
    let measured = start.elapsed();
    tracing::info!(
        remaining_bytes = work.iter().fold(0u64, |total, entry| total
            .saturating_add(entry.suffix_bytes)),
        readback_bytes = work.iter().fold(0u64, |total, entry| total
            .saturating_add(entry.readback_bytes)),
        elapsed_ms = measured.as_millis(),
        "Measured migration work before sealing"
    );
    control::check_pause_estimate(measured, &work, control::PAUSE_BUDGET)
}

fn check_retirement_path(path: &Path) -> Result<()> {
    if is_mount_point(path).map_err(control::io_at(path))? {
        return Err(control::io_at(path)(io::Error::other(
            "cannot retire a mount point",
        )));
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .ok_or(MigrationError::Changed("source directory has no parent"))?;
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(control::io_at(parent))
}

impl Plan {
    fn source_binding(&self) -> Result<MigrationBinding> {
        Ok(MigrationBinding {
            operation_id: self.source_operation()?,
            generation: self.generation,
        })
    }

    const fn identity(&self) -> TransferIdentity {
        TransferIdentity {
            source_cluster: self.plan.source.uid,
            target_cluster: self.plan.target.uid,
            migration: self.plan.id,
            generation: self.generation,
            schema: SCHEMA_VERSION,
            features: FeatureSet::FIRST_PROFILE,
        }
    }

    pub(super) fn grant_digest(&self) -> Result<MigrationDigest> {
        let decision = self
            .outcomes()
            .find_map(|outcome| {
                if let Outcome::Granted(record) = outcome {
                    Some(*record)
                } else {
                    None
                }
            })
            .ok_or(MigrationError::Changed("no grant decision is recorded"))?;
        if !decision.grant
            || decision.digest != self.decision_digest(decision)?
            || !self
                .outcomes()
                .any(|outcome| matches!(outcome, Outcome::Certified(_)))
        {
            return Err(MigrationError::Changed(
                "the recorded grant has no matching certificate",
            ));
        }
        Ok(decision.digest)
    }

    fn evidence(&self) -> Result<MigrationDigest> {
        self.outcomes()
            .find_map(|value| {
                let Outcome::Fenced(digest) = value else {
                    return None;
                };
                Some(digest.0.into())
            })
            .ok_or(MigrationError::Missing)
    }

    pub(super) fn root(&self) -> Result<MigrationDigest> {
        self.outcomes()
            .find_map(|value| {
                let Outcome::Finished { root, .. } = value else {
                    return None;
                };
                Some(root.0.into())
            })
            .ok_or(MigrationError::Missing)
    }

    fn seal(&self) -> Result<MigrationDigest> {
        self.outcomes()
            .find_map(|value| {
                let Outcome::Sealed(digest) = value else {
                    return None;
                };
                Some(digest.0.into())
            })
            .ok_or(MigrationError::Missing)
    }

    fn verifier(&self, grant: bool) -> Result<AttestationVerifier> {
        Ok(AttestationVerifier {
            operation_id: self.source_operation()?,
            migration_id: u128::from(self.plan.id),
            generation: self.generation.0,
            target_cluster: self.plan.target.uid.0,
            configuration_epoch: self.plan.source.epoch,
            decision: if grant {
                MigrationDecision::Grant {
                    evidence: self.evidence()?,
                    final_manifest: self.seal()?,
                    target_root: self.root()?,
                }
            } else {
                MigrationDecision::Abort
            },
        })
    }

    pub(super) fn decision_digest(
        &self,
        decision: ClusterMigrationDecision,
    ) -> Result<MigrationDigest> {
        Ok(self
            .verifier(decision.grant)?
            .digest(decision.op, decision.checksum))
    }

    pub(super) fn verify_signature(
        &self,
        slot: NodeSlot,
        key: &[u8; 32],
        decision: ClusterMigrationDecision,
        challenge: MigrationDigest,
        response: &MigrationAttestation,
    ) -> Result<()> {
        let wire = MigrationAttestationResponse::from(*response);
        let verifier = self.verifier(decision.grant)?;
        let voter = self
            .plan
            .keys
            .get(&slot)
            .zip(self.plan.source.voters.get(&slot));
        if !voter.is_some_and(|(&key_digest, &disk)| {
            verifier.verify(
                AttestationVoter {
                    slot,
                    disk,
                    key_digest,
                },
                key,
                decision,
                challenge,
                &wire,
            )
        }) {
            return Err(MigrationError::Changed(
                "invalid voter identity, decision or attestation signature",
            ));
        }
        Ok(())
    }
}

pub(super) async fn certify_voters<F>(
    plan: &Plan,
    slots: &[SlotSettings],
    decision: ClusterMigrationDecision,
    challenge: MigrationDigest,
    attest: impl Fn(ClusterNodeId) -> F + Send,
) -> Result<Outcome>
where
    F: Future<Output = std::result::Result<MigrationAttestation, &'static str>> + Send,
{
    let mut signed = Vec::with_capacity(2);
    let mut failures = BTreeMap::new();
    let mut requests = FuturesUnordered::new();
    for entry in slots {
        let slot = NodeSlot(entry.slot);
        let key = match read_key(entry) {
            Ok(key) => key,
            Err(MigrationError::Key { reason, .. }) => {
                let _prior = failures.insert(slot.0, reason);
                continue;
            }
            Err(error) => return Err(error),
        };
        if plan.plan.keys.get(&slot) != Some(&Digest::of(&*key)) {
            let _prior = failures.insert(slot.0, "key differs from the frozen inventory");
            continue;
        }
        let node = ClusterNodeId::try_from(slot.0)?;
        let request = attest(node);
        requests.push(async move { (slot, key, request.await) });
    }
    while let Some((slot, key, reply)) = requests.next().await {
        let response = match reply {
            Ok(response) => response,
            Err(reason) => {
                let _prior = failures.insert(slot.0, reason);
                continue;
            }
        };
        if let Err(error) = plan.verify_signature(slot, &key, decision, challenge, &response) {
            let MigrationError::Changed(reason) = error else {
                return Err(error);
            };
            let _prior = failures.insert(slot.0, reason);
            continue;
        }
        if signed.iter().any(|known: &MigrationAttestation| {
            known.storage_incarnation == response.storage_incarnation
                || known.node_id == response.node_id
        }) {
            let _prior = failures.insert(slot.0, "repeated voter or disk");
            continue;
        }
        signed.push(response);
        if signed.len() == 2 {
            break;
        }
    }
    signed.sort_unstable_by_key(|response| u8::from(response.node_id));
    Ok(Outcome::Certified(Box::new(
        signed
            .try_into()
            .map_err(|_| MigrationError::Certificate { failures })?,
    )))
}

fn read_key(entry: &SlotSettings) -> Result<Zeroizing<[u8; 32]>> {
    let invalid = |reason| MigrationError::Key {
        slot: entry.slot,
        reason,
    };
    let path = entry
        .environment
        .get(KEY)
        .ok_or_else(|| invalid("missing IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE"))?;
    if !Path::new(path).is_absolute() {
        return Err(invalid("expected an absolute key path"));
    }
    let bytes = Zeroizing::new(fs::read(path).map_err(|_| invalid("cannot read key file"))?);
    let mut key = Zeroizing::new([0; 32]);
    hex::decode_to_slice(bytes.trim_ascii(), key.as_mut())
        .map_err(|_| invalid("expected 64 hexadecimal digits"))?;
    if *key == [0; 32] {
        return Err(invalid("all-zero key"));
    }
    Ok(key)
}

pub(super) fn keys(source: &Deployment) -> Result<BTreeMap<NodeSlot, Digest>> {
    let mut keys = BTreeMap::new();
    let mut distinct = BTreeSet::new();
    for slot in &source.slots {
        let key = Digest::of(&*read_key(slot)?);
        if !distinct.insert(key) {
            return Err(MigrationError::Key {
                slot: slot.slot,
                reason: "another slot uses this key",
            });
        }
        let _previous = keys.insert(NodeSlot(slot.slot), key);
    }
    Ok(keys)
}

impl Settings {
    pub(super) fn mapping(&self) -> Result<UserMapping> {
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        let mapping = self
            .users
            .iter()
            .map(|(name, user)| {
                if user.id == DEFAULT_ROOT_USER_ID || !ids.insert(user.id) {
                    return Err(MigrationError::InvalidProfile(
                        "target user ids must be distinct and nonzero",
                    ));
                }
                if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&user.username.len())
                    || !names.insert(&user.username)
                {
                    return Err(MigrationError::InvalidProfile(
                        "target usernames must be distinct and within the server length limits",
                    ));
                }
                let contents = read_password_file(&user.password_file)?;
                let mut lines = contents.lines();
                let password = lines
                    .next()
                    .filter(|line| {
                        (MIN_PASSWORD_LENGTH..=MAX_PASSWORD_LENGTH).contains(&line.len())
                            && lines.next().is_none()
                    })
                    .ok_or_else(|| MigrationError::Password(user.password_file.clone()))?;
                Ok((
                    name.clone(),
                    TargetUser {
                        id: user.id,
                        username: user.username.clone(),
                        password: password.to_owned(),
                    },
                ))
            })
            .collect::<Result<UserMapping>>()?;
        for (index, id) in ids.into_iter().enumerate() {
            let installed = 1 + index;
            if (id as usize).saturating_sub(installed) > MAX_IMPORT_SLOT_GAP {
                return Err(MigrationError::InvalidProfile(
                    "target user ids leave too many vacant slots",
                ));
            }
        }
        Ok(mapping)
    }
}

const fn check_partition_count(exported: u64, frozen: u64) -> Result<()> {
    if exported != frozen {
        return Err(MigrationError::Changed(
            "the export does not cover every frozen partition",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum Side {
    Source,
    Target,
}

pub(super) fn check_users<'a>(
    side: Side,
    mapping: &UserMapping,
    users: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    match side {
        Side::Source => {
            let mut count = 0;
            for username in users {
                if !mapping.contains_key(username) {
                    return Err(MigrationError::InvalidProfile(
                        "a source user has no mapping",
                    ));
                }
                count += 1;
            }
            if count != mapping.len() {
                return Err(MigrationError::InvalidProfile(
                    "the mapping lists an unknown source user",
                ));
            }
        }
        Side::Target => {
            let mut names = users.into_iter();
            let bootstrap = names.next().ok_or(MigrationError::Occupied)?;
            if names.next().is_some() {
                return Err(MigrationError::Occupied);
            }
            if mapping.values().any(|entry| entry.username == bootstrap) {
                return Err(MigrationError::InvalidProfile(
                    "a mapped username conflicts with the destination bootstrap account",
                ));
            }
        }
    }
    Ok(())
}

/// Refuse a mapping that names a source user the frozen catalog lacks.
/// [`check_users`] matched the mapping when the plan was accepted, but a user
/// deleted before capture leaves its target id vacant, and a gap the plan did
/// not count can make the destination refuse every copy of the users.
pub(super) fn check_frozen_users(mapping: &UserMapping, catalog: &Catalog) -> Result<()> {
    let frozen = catalog
        .users
        .iter()
        .map(|user| user.target_id.0)
        .collect::<BTreeSet<_>>();
    match mapping
        .iter()
        .find(|(_, target)| !frozen.contains(&target.id))
    {
        Some((username, _)) => Err(MigrationError::MappedUserMissing {
            username: username.clone(),
        }),
        None => Ok(()),
    }
}

pub(super) async fn inventory(
    deployment: &Deployment,
    side: Side,
    mapping: &UserMapping,
) -> Result<Inventory> {
    let (client, inventory) = connect(deployment).await?;
    let users = client.get_users().await?;
    check_users(
        side,
        mapping,
        users.iter().map(|user| user.username.as_str()),
    )?;
    match side {
        Side::Target if !client.get_streams().await?.is_empty() => {
            return Err(MigrationError::Occupied);
        }
        Side::Target => {}
        Side::Source => check_topics(&client).await?,
    }
    for entry in &deployment.slots {
        let root = read_root_identity(&entry.data_directory)?;
        if entry.slot != root.node
            || inventory.voters.get(&NodeSlot(entry.slot)) != Some(&root.disk)
        {
            return Err(MigrationError::Changed(
                "slot or disk differs from the live cluster",
            ));
        }
    }
    Ok(inventory)
}

async fn check_topics(client: &IggyClient) -> Result<()> {
    let streams = client.get_streams().await?;
    for stream in streams {
        let stream_id = Identifier::numeric(stream.id)?;
        for topic in client.get_topics(&stream_id).await? {
            check_topic(stream.id, topic.id, &topic.resolved_options())?;
            let details = client
                .get_topic(&stream_id, &Identifier::numeric(topic.id)?)
                .await?
                .ok_or(MigrationError::Changed(
                    "topic disappeared while reading the source inventory",
                ))?;
            if details.partitions.len() != topic.partitions_count as usize
                || details
                    .partitions
                    .iter()
                    .any(|partition| partition.members.len() != 3)
            {
                return Err(MigrationError::UnsupportedTopic {
                    stream: stream.id,
                    topic: topic.id,
                });
            }
        }
    }
    Ok(())
}

pub(super) const fn check_topic(
    stream: u32,
    topic: u32,
    resolved: &TopicResolvedOptions,
) -> Result<()> {
    if resolved.tiered_storage || resolved.runtime.tiered_storage {
        return Err(MigrationError::Tiered { stream, topic });
    }
    if matches!(resolved.message_expiry, IggyExpiry::ExpireDuration(_))
        || matches!(resolved.max_topic_size, MaxTopicSize::Custom(_))
    {
        return Err(MigrationError::Retention { stream, topic });
    }
    if resolved.geo_mode.is_some()
        || resolved.runtime.geo_topic
        || resolved.runtime.long_term_log
        || !resolved.runtime.durability.is_persisted()
        || !resolved.runtime.consumer_offset_durability.is_persisted()
    {
        return Err(MigrationError::UnsupportedTopic { stream, topic });
    }
    Ok(())
}

/// Log the cause of a capture that the source refused with
/// `ClusterMigrationUnsupportedProfile`. The refusal names no cause, and
/// [`check_topics`], whose result is `checked`, covers only part of what the
/// source checks.
fn log_unsupported_profile(checked: Result<()>) {
    if let Err(cause) = checked {
        tracing::error!(%cause, "The source refused the capture outside the supported profile");
    } else {
        tracing::error!(
            "The source refused the capture outside the supported profile, but every topic passes the supervisor's check. The source also refuses a user with stored options, an encrypted or shadow stream, a stream with more than {MAX_IMPORT_SLOT_GAP} vacant IDs below its ID, a shadow topic and a topic with more than {MAX_PARTITIONS_PER_REQUEST} partitions or {MAX_IMPORTED_CONSUMER_GROUPS} consumer groups"
        );
    }
}

async fn session<'a>(
    deployment: &Deployment,
    expected: &Inventory,
    client: &'a OnceCell<IggyClient>,
) -> Result<&'a IggyClient> {
    client
        .get_or_try_init(|| async {
            let (connected, actual) = connect(deployment).await?;
            if expected != &actual {
                return Err(MigrationError::Changed(
                    "cluster, configuration epoch or voter disks differ from the frozen inventory",
                ));
            }
            Ok(connected)
        })
        .await
}

/// Refuse a destination whose opened import is not the one this grant names.
pub(super) fn check_opened(
    plan: &Plan,
    manifest: MigrationDigest,
    status: &ClusterMigrationStatus,
) -> Result<()> {
    if status.phase != Phase::Opened
        || status.evidence != plan.grant_digest()?
        || status.target_root != plan.root()?
        || status.manifest != manifest
    {
        return Err(MigrationError::Changed(
            "opened target has different evidence, manifest or data",
        ));
    }
    Ok(())
}

pub(super) fn check_retirement_uid(transfer: &Plan, actual: Option<ClusterUid>) -> Result<()> {
    if actual.map(u128::from) != Some(transfer.plan.target.uid.0) {
        return Err(MigrationError::Changed(
            "the destination cluster identity no longer matches the grant",
        ));
    }
    Ok(())
}

async fn connect(deployment: &Deployment) -> Result<(IggyClient, Inventory)> {
    let (client, identity, members) = primary(deployment).await?;
    if client.get_me().await?.user_id != Some(DEFAULT_ROOT_USER_ID) {
        return Err(MigrationError::InvalidProfile(
            "migration requires the root account for a complete inventory",
        ));
    }
    let uid = ClusterLifetime(
        identity
            .cluster_uid
            .ok_or(MigrationError::InvalidProfile(
                "the cluster has no persistent identity",
            ))?
            .into(),
    );
    let mut voters = BTreeMap::new();
    for member in members.members.items {
        let disk = DiskIncarnation(member.storage_incarnation.into());
        if member.committed_role != ClusterCommittedRole::Voter
            || disk.0 == 0
            || voters.values().any(|other| *other == disk)
        {
            return Err(MigrationError::InvalidProfile(
                "the cluster needs three committed voters with unique, bound disks and no geo origin",
            ));
        }
        let _previous = voters.insert(NodeSlot(member.node_id.into()), disk);
    }
    if voters.len() != 3 || identity.geo_origin.is_some() {
        return Err(MigrationError::InvalidProfile(
            "the cluster needs three committed voters with unique, bound disks and no geo origin",
        ));
    }
    Ok((
        client,
        Inventory {
            uid,
            epoch: members.observation.configuration_epoch,
            voters,
        },
    ))
}

async fn primary(deployment: &Deployment) -> Result<(IggyClient, ClusterIdentity, ClusterMembers)> {
    let credentials = deployment.credentials()?;
    let mut reason = String::from("no endpoints configured");
    for entry in &deployment.slots {
        let client = entry.client()?;
        let login = async {
            client.connect().await?;
            let _identity = client
                .login_user(&credentials.username, credentials.password())
                .await?;
            client.get_cluster_members_page(&PageQuery::default()).await
        };
        let members = match timeout(deployment.call_timeout(), login).await {
            Ok(Ok(members)) => members,
            Ok(Err(error)) => {
                reason = format!(
                    "slot {} failed to connect, authenticate or list members ({error})",
                    entry.slot
                );
                continue;
            }
            Err(_) => {
                reason = format!("slot {} timed out", entry.slot);
                continue;
            }
        };
        if members.observation.observer_role != ClusterObserverRole::Primary {
            if reason == "no endpoints configured" {
                reason = format!("slot {} is not primary", entry.slot);
            }
            continue;
        }
        let identity = client.get_cluster_identity().await?;
        return Ok((client, identity, members));
    }
    Err(MigrationError::Unreachable {
        deployment: deployment.journal.clone(),
        reason,
    })
}

async fn submit(
    client: &IggyClient,
    request: ClusterRequestId,
    action: impl AsyncFn(u64) -> std::result::Result<ClusterMutation, IggyError>,
) -> Result<u64> {
    let query = PageQuery::default();
    match client
        .get_cluster_operation(ClusterOperationSelector::Request(request), &query)
        .await
    {
        Ok(operation) => return Ok(operation.operation_id),
        Err(IggyError::ClusterOperationNotFound) => {}
        Err(error) => return Err(error.into()),
    }
    let revision = client.get_cluster_members_page(&query).await?.revision;
    Ok(action(revision).await?.operation_id)
}

async fn wait_for_seal(
    source: &ClusterLink<'_>,
    operation_id: u64,
    plan: &Plan,
    manifest: &Manifest,
) -> Result<ClusterMigrationStatus> {
    let check_offsets = async {
        sleep(Duration::from_secs(2)).await;
        for key in manifest.catalog.partitions() {
            if let Err(
                error @ TransferError::Client(IggyError::ClusterMigrationUnsupportedProfile),
            ) = source.read_end(key).await
            {
                return Err(MigrationError::Transfer(error));
            }
        }
        Ok(())
    };
    tokio::select! {
        result = phase(source.client(),operation_id,plan,Phase::Sealed) => result,
        Err(error @ MigrationError::Transfer(TransferError::Client(IggyError::ClusterMigrationUnsupportedProfile))) = check_offsets => Err(error),
    }
}

/// Wait for a committed abort to unseal every group and check the decision against the journal.
async fn settle(
    client: &IggyClient,
    operation_id: u64,
    plan: &Plan,
    status: &ClusterMigrationStatus,
) -> Result<Outcome> {
    let refreshed;
    let status = if status.phase == Phase::Aborting {
        refreshed = phase(client, operation_id, plan, Phase::Aborted).await?;
        &refreshed
    } else {
        status
    };
    if status.phase == Phase::Aborted && status.groups_unsealed != status.groups_total {
        return Err(MigrationError::Pending);
    }
    let record = status.decision.ok_or(MigrationError::Changed(
        "the source returned no migration decision",
    ))?;
    if record.grant != (status.phase == Phase::Granted)
        || record.digest != plan.decision_digest(record)?
    {
        return Err(MigrationError::Changed(
            "the source decision or digest did not match the request",
        ));
    }
    Ok(if record.grant {
        Outcome::Granted(record)
    } else {
        Outcome::Aborted(record)
    })
}

async fn migration_status(
    client: &IggyClient,
    id: u64,
    plan: &Plan,
    side: Side,
) -> Result<ClusterMigrationStatus> {
    let operation = client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(id),
            &PageQuery::default(),
        )
        .await?;
    if operation.observation.observer_role != ClusterObserverRole::Primary {
        return Err(MigrationError::Pending);
    }
    matching_status(
        plan,
        side,
        id,
        operation.operation_id,
        operation.kind,
        operation.migration.as_ref(),
    )
}

/// Refuse an operation of another transfer, attempt or peer, such as one a restored cluster holds.
pub(super) fn matching_status(
    plan: &Plan,
    side: Side,
    id: u64,
    operation_id: u64,
    kind: ClusterOperationKind,
    status: Option<&ClusterMigrationStatus>,
) -> Result<ClusterMigrationStatus> {
    let (peer, expected_kind) = match side {
        Side::Source => (plan.plan.target.uid, ClusterOperationKind::MigrationExport),
        Side::Target => (plan.plan.source.uid, ClusterOperationKind::MigrationImport),
    };
    let status = status.ok_or(MigrationError::Changed(
        "operation is missing its migration status",
    ))?;
    if operation_id != id
        || kind != expected_kind
        || status.migration_id != plan.plan.id
        || status.generation != plan.generation.0
        || u128::from(status.peer_cluster) != peer.0
    {
        return Err(MigrationError::Changed(
            "operation, migration id, generation or peer differs from the journal",
        ));
    }
    Ok(*status)
}

async fn phase(
    client: &IggyClient,
    id: u64,
    plan: &Plan,
    expected: Phase,
) -> Result<ClusterMigrationStatus> {
    let side = if matches!(expected, Phase::Closed | Phase::Prepared | Phase::Opened) {
        Side::Target
    } else {
        Side::Source
    };
    timeout(Duration::from_secs(60), async {
        loop {
            let status = migration_status(client, id, plan, side).await?;
            if expected == Phase::Sealed
                && status.blocker.is_some_and(|blocker| {
                    blocker.reason == ClusterMigrationBlockerReason::RangeConflict
                })
            {
                return Err(MigrationError::Changed(
                    "source replicas disagree on the sealed range",
                ));
            }
            if status.phase == expected {
                return Ok(status);
            }
            if matches!(
                status.phase,
                Phase::Opened | Phase::Granted | Phase::Aborted
            ) {
                return Err(MigrationError::Changed(
                    "remote migration reached a conflicting terminal phase",
                ));
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| MigrationError::Pending)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration::records::{UserEntry, UserId};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct CapturedLog(Arc<Mutex<Vec<u8>>>);

    impl io::Write for CapturedLog {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn logged_errors(log: impl FnOnce()) -> String {
        let captured = CapturedLog::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::ERROR)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, log);
        let bytes = captured.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn given_a_profile_refusal_when_every_topic_passes_should_log_the_causes_the_source_checks() {
        let passed = logged_errors(|| log_unsupported_profile(Ok(())));
        assert!(passed.contains("ERROR"), "{passed}");
        assert!(passed.contains("encrypted or shadow stream"), "{passed}");
        assert!(passed.contains("4096 consumer groups"), "{passed}");
        assert!(passed.contains("1000 partitions"), "{passed}");

        let refused = logged_errors(|| {
            log_unsupported_profile(Err(MigrationError::Retention {
                stream: 1,
                topic: 2,
            }));
        });
        assert!(refused.contains("ERROR"), "{refused}");
        assert!(
            refused.contains("topic 1/2 has expiry or a finite size limit"),
            "{refused}"
        );
        assert!(!refused.contains("encrypted"), "{refused}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_a_mount_point_when_checking_retirement_should_refuse_and_name_the_path() {
        let error = check_retirement_path(Path::new("/proc")).unwrap_err();
        assert!(error.to_string().contains("/proc"));
        assert!(error.to_string().contains("mount point"));
        let directory = tempfile::tempdir().unwrap();
        check_retirement_path(directory.path()).unwrap();
    }

    #[test]
    fn given_a_mapped_user_deleted_before_capture_when_exporting_should_refuse_and_name_it() {
        let target = |id: u32, username: &str| TargetUser {
            id,
            username: username.to_owned(),
            password: "secret".to_owned(),
        };
        let mapping = UserMapping::from([
            ("alice".to_owned(), target(1, "alice-target")),
            ("bob".to_owned(), target(2, "bob-target")),
        ]);
        let frozen = |ids: &[u32]| Catalog {
            streams: Vec::new(),
            users: ids
                .iter()
                .map(|&id| UserEntry {
                    source_id: UserId(id + 10),
                    target_id: UserId(id),
                    username: format!("target-{id}"),
                    active: true,
                    permissions: None,
                })
                .collect(),
        };
        assert!(matches!(
            check_frozen_users(&mapping, &frozen(&[1])),
            Err(MigrationError::MappedUserMissing { username }) if username == "bob"
        ));
        assert!(matches!(
            check_frozen_users(&mapping, &frozen(&[])),
            Err(MigrationError::MappedUserMissing { username }) if username == "alice"
        ));
        check_frozen_users(&mapping, &frozen(&[1, 2])).unwrap();
    }

    #[test]
    fn given_a_filtered_manifest_when_exporting_or_sealing_should_refuse_an_incomplete_export() {
        assert!(check_partition_count(0, 1).is_err());
        assert!(check_partition_count(2, 1).is_err());
        assert!(check_partition_count(1, 1).is_ok());
        assert!(check_partition_count(0, 0).is_ok());
    }

    #[test]
    fn given_a_destination_check_at_grant_should_retry_only_a_failure_to_reach_it() {
        assert!(grant_target_unreachable(&MigrationError::Unreachable {
            deployment: PathBuf::from("destination"),
            reason: "connection reset".into(),
        }));
        assert!(grant_target_unreachable(&MigrationError::Pending));
        assert!(grant_target_unreachable(&MigrationError::Client(
            IggyError::Disconnected
        )));
        assert!(!grant_target_unreachable(&MigrationError::Changed(
            "inventory"
        )));
        assert!(!grant_target_unreachable(&MigrationError::InvalidProfile(
            "a destination voter dropped"
        )));
        assert!(!grant_target_unreachable(&MigrationError::Client(
            IggyError::ClusterOperationNotFound
        )));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_destination_that_answers_late_at_grant_should_retry_and_pass() {
        let mut failures = vec![
            MigrationError::Pending,
            MigrationError::Client(IggyError::Disconnected),
            MigrationError::Unreachable {
                deployment: PathBuf::from("destination"),
                reason: "connection reset".into(),
            },
        ];
        let mut attempts = 0;
        assert!(
            check_grant_target(async || {
                attempts += 1;
                failures.pop().map_or(Ok(()), Err)
            })
            .await
        );
        assert_eq!(attempts, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_destination_that_changed_at_grant_should_withhold_without_waiting() {
        let mut failures = vec![
            MigrationError::Changed("destination preparation no longer matches the transfer"),
            MigrationError::Client(IggyError::Disconnected),
        ];
        let mut attempts = 0;
        assert!(
            !check_grant_target(async || {
                attempts += 1;
                failures.pop().map_or(Ok(()), Err)
            })
            .await
        );
        assert_eq!(attempts, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_destination_that_never_answers_at_grant_should_retry_until_the_pause_deadline()
    {
        let mut attempts = 0;
        let checked = timeout(
            control::PAUSE_BUDGET,
            check_grant_target(async || {
                attempts += 1;
                Err::<(), _>(MigrationError::Pending)
            }),
        )
        .await;
        assert!(checked.is_err(), "only the pause deadline ends the retries");
        assert!(attempts > 1);
    }

    #[test]
    fn given_a_missing_close_operation_when_revoking_should_halt_and_name_discard_revocation() {
        let missing = close_operation_missing(IggyError::ClusterOperationNotFound);
        assert!(matches!(missing, MigrationError::CloseMissing));
        assert!(missing.to_string().contains("migrate --discard-revocation"));
        assert!(missing.to_string().contains("has no record"));
        assert!(matches!(
            close_operation_missing(MigrationError::Client(IggyError::ClusterOperationNotFound)),
            MigrationError::CloseMissing
        ));
        assert!(matches!(
            close_operation_missing(IggyError::Disconnected),
            MigrationError::Client(IggyError::Disconnected)
        ));
        assert!(matches!(
            close_operation_missing(MigrationError::Pending),
            MigrationError::Pending
        ));
    }
}
