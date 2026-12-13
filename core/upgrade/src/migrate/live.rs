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

use super::control::{self, Inventory, MigrationError, Plan, Result, Settings};
use super::{MigrationEffect as Effect, MigrationIntent, MigrationOutcome as Outcome};
use crate::deployment::Deployment;
use crate::ids::{ClusterLifetime, Digest, DiskIncarnation, NodeSlot};
use crate::migration::export::{
    ClusterLink, MigrationBinding, PartitionExport, TargetUser, UserMapping, export_manifest,
};
use crate::migration::import::Importer;
use crate::migration::records::{
    FeatureSet, FinalManifest, Manifest, MigrationId as TransferId, SCHEMA_VERSION,
    TransferIdentity,
};
use crate::selection::read_root_identity;
use crate::supervisor::{Supervisor, digest_file};
use iggy::prelude::{
    AttestMigration, BeginImport, BeginMigration, Client, ClusterClient, ClusterCommittedRole,
    ClusterMigrationDecision, ClusterMigrationPhase as Phase, ClusterMigrationStatus,
    ClusterMutation, ClusterNodeId, ClusterObserverRole, ClusterOperationSelector,
    ClusterRequestId, ClusterUid, DecideMigration, Identifier, IggyClient, IggyClientBuilder,
    IggyError, MigrationAttestation, MigrationDecision, MigrationDigest, MigrationOpening,
    OpenImport, PageQuery, PrepareImport, SealMigration, StreamClient, TopicClient,
    TopicResolvedOptions, UserClient,
};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const KEY: &str = "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY";
const POLL: Duration = Duration::from_millis(100);

pub(super) trait World {
    async fn perform(&mut self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome>;
}

pub(super) struct Deployments<'a> {
    pub source_lock: control::DeploymentJournal,
    pub target_lock: control::DeploymentJournal,
    pub source: &'a Deployment,
    pub target: &'a Deployment,
    pub directory: PathBuf,
    pub settings: &'a Settings,
    pub source_client: Option<IggyClient>,
    pub target_client: Option<IggyClient>,
}

impl World for Deployments<'_> {
    async fn perform(&mut self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome> {
        let effect = intent.effect;
        let request = ClusterRequestId::try_from(intent.request.0)?;
        let transfer = &plan.plan;
        if !matches!(effect, Effect::Reserve | Effect::Retire) {
            self.check_guards(plan)?;
        }
        match effect {
            Effect::Reserve => self.reserve(plan),
            Effect::Capture => self.capture(plan, request).await,
            Effect::Export => {
                let path = self.file(plan, "manifest");
                let mapping = self.mapping()?;
                let source =
                    ClusterLink::new(self.source_client(plan).await?, plan.source_binding()?)
                        .await?;
                let manifest = export_manifest(&source, plan.identity(), &mapping).await?;
                control::archive(&path, &manifest.encode())?;
                Ok(Outcome::Manifest(manifest.digest))
            }
            Effect::Close => self.close(plan, request).await,
            Effect::Copy | Effect::Finish | Effect::Prepare | Effect::Fence => {
                self.copy(plan, effect, request).await
            }
            Effect::Seal => {
                let operation_id = plan.source_operation()?;
                let client = self.source_client(plan).await?;
                let _operation = submit(client, request, async |expected_revision| {
                    client
                        .seal_migration(&SealMigration {
                            request_id: request,
                            expected_revision,
                            operation_id,
                        })
                        .await
                })
                .await?;
                let sealed = phase(client, operation_id, plan, Phase::Sealed).await?;
                if sealed.groups_total != sealed.groups_sealed
                    || sealed.receipts_present != sealed.receipts_total
                    || sealed.manifest.is_zero()
                {
                    return Err(MigrationError::Changed);
                }
                Ok(Outcome::Sealed(Digest(sealed.manifest.into())))
            }
            Effect::Grant | Effect::Abort => self.decide(plan, request, effect).await,
            Effect::Attest => self.certify(plan).await,
            Effect::SelectSource => Ok(Outcome::Source),
            Effect::SelectTarget => Ok(Outcome::Target),
            Effect::Open => {
                let operation_id = plan.target_operation()?;
                let evidence = plan.evidence()?;
                let opening = MigrationOpening {
                    migration_id: transfer.id,
                    generation: plan.generation.0,
                    source_cluster: ClusterUid::from(transfer.source.uid.0),
                    manifest: self.manifest(plan)?.digest.0.into(),
                    operation_id,
                    target_root: plan.root()?,
                    evidence,
                };
                let signature = opening.sign(&control::signing_key(&self.directory, transfer)?)?;
                let client = self.target_client(plan).await?;
                let _operation = submit(client, request, async |expected_revision| {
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
            Effect::Verify => {
                let operation_id = plan.target_operation()?;
                let status = phase(
                    self.target_client(plan).await?,
                    operation_id,
                    plan,
                    Phase::Opened,
                )
                .await?;
                if status.evidence != plan.evidence()? || status.target_root != plan.root()? {
                    return Err(MigrationError::Changed);
                }
                Ok(Outcome::Verified(control::now()?))
            }
            Effect::Retire => self.retire(plan).await,
        }
    }
}

impl Deployments<'_> {
    fn reserve(&mut self, plan: &Plan) -> Result<Outcome> {
        control::reserve(
            &self.directory,
            plan,
            &mut self.source_lock,
            plan.plan.source.uid,
        )?;
        control::reserve(
            &self.directory,
            plan,
            &mut self.target_lock,
            plan.plan.target.uid,
        )?;
        Ok(if plan.cancel_requested {
            Outcome::NotStarted
        } else {
            Outcome::Reserved
        })
    }

    fn check_guards(&self, plan: &Plan) -> Result<()> {
        control::check_guard(
            &self.directory,
            plan,
            &self.source.journal,
            plan.plan.source.uid,
        )?;
        control::check_guard(
            &self.directory,
            plan,
            &self.target.journal,
            plan.plan.target.uid,
        )
    }

    async fn capture(&mut self, plan: &Plan, request: ClusterRequestId) -> Result<Outcome> {
        let transfer = &plan.plan;
        let target_cluster = ClusterUid::from(transfer.target.uid.0);
        let client = self.source_client(plan).await?;
        let id = submit(client, request, async |expected_revision| {
            client
                .begin_migration(&BeginMigration {
                    request_id: request,
                    expected_revision,
                    migration_id: transfer.id,
                    generation: plan.generation.0,
                    target_cluster,
                })
                .await
        })
        .await?;
        let _status = phase(client, id, plan, Phase::Capturing).await?;
        Ok(Outcome::Capturing(id))
    }

    async fn close(&mut self, plan: &Plan, request: ClusterRequestId) -> Result<Outcome> {
        let transfer = &plan.plan;
        let manifest = self.manifest(plan)?;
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
        let mapping = self.mapping()?;
        if matches!(effect, Effect::Copy | Effect::Finish) {
            let _source = self.source_client(plan).await?;
        }
        let _target = self.target_client(plan).await?;
        let client = self.target_client.as_ref().ok_or(MigrationError::Missing)?;
        let target = ClusterLink::new(
            client,
            MigrationBinding {
                operation_id,
                generation: plan.generation,
            },
        )
        .await?;
        let mut importer = Importer::open(&target, &manifest, progress)?;
        if matches!(effect, Effect::Copy | Effect::Finish) {
            let source = ClusterLink::new(
                self.source_client.as_ref().ok_or(MigrationError::Missing)?,
                plan.source_binding()?,
            )
            .await?;
            if effect == Effect::Copy {
                importer.install_catalog(&mapping).await?;
                for partition in &manifest.partitions {
                    let mut export = PartitionExport::new(&source, &manifest, partition.key)?;
                    while let Some(chunk) = export.next_chunk().await? {
                        let _verdict = importer.import_chunk(&chunk).await?;
                    }
                }
                return Ok(Outcome::Copied);
            }
            let record = importer.finish_transfer(&source, &mapping).await?;
            control::archive(&archive, &record.encode())?;
            return Ok(Outcome::Finished {
                manifest: record.digest,
                root: record.root,
            });
        }
        let record = FinalManifest::decode(&fs::read(archive)?)?;
        let matches = plan.outcomes().any(|outcome| {
            matches!(outcome, Outcome::Finished { manifest: digest, root }
                if *digest == record.digest && *root == record.root)
        });
        if !matches {
            return Err(MigrationError::Changed);
        }
        if effect == Effect::Prepare {
            let target_root = MigrationDigest::from(importer.verify_transfer(&record).await?.0);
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
        importer.fence(&record).await?;
        let root = importer.verify_transfer(&record).await?;
        let prepared = phase(client, operation_id, plan, Phase::Prepared).await?;
        if prepared.groups_total != prepared.groups_sealed
            || prepared.receipts_present != prepared.receipts_total
            || prepared.target_root != root.0.into()
            || prepared.manifest != manifest.digest.0.into()
        {
            return Err(MigrationError::Changed);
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
            prepared,
        ))?);
        Ok(Outcome::Fenced(evidence))
    }

    async fn decide(
        &mut self,
        plan: &Plan,
        request: ClusterRequestId,
        effect: Effect,
    ) -> Result<Outcome> {
        let operation_id = plan.source_operation()?;
        let decision = if effect == Effect::Grant {
            MigrationDecision::Grant {
                evidence: plan.evidence()?,
                final_manifest: plan.seal()?,
                target_root: plan.root()?,
            }
        } else {
            MigrationDecision::Abort
        };
        let client = self.source_client(plan).await?;
        let _operation = submit(client, request, async |expected_revision| {
            client
                .decide_migration(&DecideMigration {
                    request_id: request,
                    expected_revision,
                    operation_id,
                    decision,
                })
                .await
        })
        .await?;
        let status = phase(
            client,
            operation_id,
            plan,
            if effect == Effect::Grant {
                Phase::Granted
            } else {
                Phase::Aborted
            },
        )
        .await?;
        let record = status.decision.ok_or(MigrationError::Certificate)?;
        if record.grant != (effect == Effect::Grant)
            || record.digest != plan.decision_digest(record)?
        {
            return Err(MigrationError::Certificate);
        }
        Ok(if record.grant {
            Outcome::Granted(record)
        } else {
            Outcome::Aborted(record)
        })
    }

    async fn certify(&mut self, plan: &Plan) -> Result<Outcome> {
        let operation_id = plan.source_operation()?;
        let decision = plan
            .outcomes()
            .find_map(|value| {
                let (Outcome::Granted(record) | Outcome::Aborted(record)) = value else {
                    return None;
                };
                Some(*record)
            })
            .ok_or(MigrationError::Certificate)?;
        let challenge = MigrationDigest::from(
            Digest::of(&u128::from(ClusterRequestId::generate()?).to_le_bytes()).0,
        );
        let keys = keys(self.source)?;
        let client = self.source_client(plan).await?;
        let mut signed = Vec::new();
        for (slot, key) in keys {
            let node = ClusterNodeId::try_from(slot.0)?;
            let request = AttestMigration {
                operation_id,
                challenge,
            };
            let reply = timeout(Duration::from_secs(5), async {
                loop {
                    match client.attest_migration(node, &request).await {
                        Err(IggyError::ClusterOperationActive) => sleep(POLL).await,
                        result => break result,
                    }
                }
            })
            .await;
            if let Ok(Ok(response)) = reply {
                plan.verify_signature(slot, &key, decision, challenge, &response)?;
                signed.push(response);
                if signed.len() == 2 {
                    break;
                }
            }
        }
        Ok(Outcome::Certified(Box::new(
            signed.try_into().map_err(|_| MigrationError::Certificate)?,
        )))
    }

    fn file(&self, plan: &Plan, kind: &str) -> PathBuf {
        self.directory
            .join(format!("g{}.{kind}", plan.generation.0))
    }

    fn manifest(&self, plan: &Plan) -> Result<Manifest> {
        let manifest = Manifest::decode(&fs::read(self.file(plan, "manifest"))?)?;
        if manifest.identity != plan.identity()
            || !plan.outcomes().any(
                |outcome| matches!(outcome,Outcome::Manifest(digest) if *digest==manifest.digest),
            )
        {
            return Err(MigrationError::Changed);
        }
        Ok(manifest)
    }

    fn mapping(&self) -> Result<UserMapping> {
        self.settings
            .users
            .iter()
            .map(|(name, user)| {
                let password = fs::read_to_string(&user.password_file)?;
                let password = password
                    .lines()
                    .next()
                    .filter(|line| !line.is_empty())
                    .ok_or(MigrationError::Settings)?;
                Ok((
                    name.clone(),
                    TargetUser {
                        id: user.id,
                        username: user.username.clone(),
                        password: password.to_owned(),
                    },
                ))
            })
            .collect()
    }

    async fn source_client(&mut self, plan: &Plan) -> Result<&IggyClient> {
        session(self.source, &plan.plan.source, &mut self.source_client).await
    }

    async fn target_client(&mut self, plan: &Plan) -> Result<&IggyClient> {
        session(self.target, &plan.plan.target, &mut self.target_client).await
    }

    async fn retire(&mut self, plan: &Plan) -> Result<Outcome> {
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
        self.check_guards(transfer)?;
        let status = phase(
            self.target_client(plan).await?,
            transfer.target_operation()?,
            transfer,
            Phase::Opened,
        )
        .await?;
        if status.evidence != transfer.evidence()? || status.target_root != transfer.root()? {
            return Err(MigrationError::Changed);
        }
        let mut supervisor = Supervisor::new(self.source.launches())?;
        let mut disks = Vec::new();
        for entry in &self.source.slots {
            let slot = NodeSlot(entry.slot);
            let path = &entry.data_directory;
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or(MigrationError::Changed)?;
            let retired = path.with_file_name(format!("{name}.retired-{}", plan.plan.id));
            let original = path.try_exists()?;
            if retired.try_exists()? == original {
                return Err(MigrationError::Changed);
            }
            let root = read_root_identity(if original { path } else { &retired })?;
            if root.node != entry.slot || plan.plan.source.voters.get(&slot) != Some(&root.disk) {
                return Err(MigrationError::Changed);
            }
            if original {
                let occupants = supervisor.occupants(slot)?;
                if occupants.len() > 1 || occupants.len() != supervisor.volume_holders(slot)?.len()
                {
                    return Err(MigrationError::Changed);
                }
                if let Some(process) = occupants.first()
                    && process.executable != digest_file(&entry.executable)?
                {
                    return Err(MigrationError::Changed);
                }
                disks.push((slot, path, retired, occupants));
            } else {
                fs::File::open(path.parent().ok_or(MigrationError::Changed)?)?.sync_all()?;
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
                return Err(MigrationError::Changed);
            }
            fs::rename(path, retired)?;
            fs::File::open(path.parent().ok_or(MigrationError::Changed)?)?.sync_all()?;
        }
        Ok(Outcome::Retired)
    }
}

impl Plan {
    fn source_binding(&self) -> Result<MigrationBinding> {
        Ok(MigrationBinding {
            operation_id: self.source_operation()?,
            generation: self.generation,
        })
    }

    fn identity(&self) -> TransferIdentity {
        TransferIdentity {
            source_cluster: self.plan.source.uid,
            target_cluster: self.plan.target.uid,
            migration: TransferId(u128::from(self.plan.id)),
            generation: self.generation,
            schema: SCHEMA_VERSION,
            features: FeatureSet::FIRST_PROFILE,
        }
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

    fn root(&self) -> Result<MigrationDigest> {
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

    pub(super) fn decision_digest(
        &self,
        decision: ClusterMigrationDecision,
    ) -> Result<MigrationDigest> {
        let mut hash = blake3::Hasher::new_derive_key("apache.iggy migration decision v1");
        let _: &mut blake3::Hasher = hash
            .update(&self.source_operation()?.to_le_bytes())
            .update(&u128::from(self.plan.id).to_le_bytes())
            .update(&self.generation.0.to_le_bytes())
            .update(&self.plan.target.uid.0.to_le_bytes());
        if decision.grant {
            let _: &mut blake3::Hasher = hash
                .update(&[1])
                .update(self.evidence()?.as_bytes())
                .update(self.seal()?.as_bytes())
                .update(self.root()?.as_bytes());
        } else {
            let _: &mut blake3::Hasher = hash.update(&[2]).update(&[0; 96]);
        }
        let _: &mut blake3::Hasher = hash
            .update(&decision.op.to_le_bytes())
            .update(&decision.checksum.to_le_bytes());
        Ok((*hash.finalize().as_bytes()).into())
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
        if self.plan.keys.get(&slot) != Some(&Digest::of(key))
            || self.plan.source.voters.get(&slot) != Some(&DiskIncarnation(wire.disk))
            || wire.slot != slot.0
            || wire.boot == 0
            || response.challenge != challenge
            || wire.operation_id != self.source_operation()?
            || wire.configuration_epoch != self.plan.source.epoch
            || wire.decision_op != decision.op
            || wire.decision_checksum != decision.checksum
            || response.decision_digest != decision.digest
            || decision.digest != self.decision_digest(decision)?
            || blake3::keyed_hash(key, &wire.signed_bytes()) != wire.mac
        {
            return Err(MigrationError::Certificate);
        }
        Ok(())
    }
}

pub(super) fn keys(source: &Deployment) -> Result<BTreeMap<NodeSlot, [u8; 32]>> {
    let mut keys = BTreeMap::new();
    let mut distinct = BTreeSet::new();
    for slot in &source.slots {
        let path = slot.environment.get(KEY).ok_or(MigrationError::Settings)?;
        let text = fs::read_to_string(path)?;
        let key = *text.trim().parse::<MigrationDigest>()?.as_bytes();
        if key == [0; 32] || !distinct.insert(key) {
            return Err(MigrationError::Certificate);
        }
        let _previous = keys.insert(NodeSlot(slot.slot), key);
    }
    Ok(keys)
}

pub(super) async fn inventory(deployment: &Deployment, empty: bool) -> Result<Inventory> {
    let (client, inventory) = connect(deployment).await?;
    let streams = client.get_streams().await?;
    if empty && (!streams.is_empty() || client.get_users().await?.len() != 1) {
        return Err(MigrationError::Occupied);
    }
    for stream in streams {
        let stream_id = Identifier::numeric(stream.id)?;
        for topic in client.get_topics(&stream_id).await? {
            check_topic(stream.id, topic.id, &topic.resolved_options())?;
            let details = client
                .get_topic(&stream_id, &Identifier::numeric(topic.id)?)
                .await?
                .ok_or(MigrationError::Changed)?;
            if details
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
    for entry in &deployment.slots {
        let root = read_root_identity(&entry.data_directory)?;
        if entry.slot != root.node
            || inventory.voters.get(&NodeSlot(entry.slot)) != Some(&root.disk)
        {
            return Err(MigrationError::Changed);
        }
    }
    Ok(inventory)
}

pub(super) const fn check_topic(
    stream: u32,
    topic: u32,
    resolved: &TopicResolvedOptions,
) -> Result<()> {
    if resolved.tiered_storage || resolved.runtime.tiered_storage {
        return Err(MigrationError::Tiered { stream, topic });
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

async fn session<'a>(
    deployment: &Deployment,
    expected: &Inventory,
    client: &'a mut Option<IggyClient>,
) -> Result<&'a IggyClient> {
    if client.is_none() {
        let (connected, actual) = connect(deployment).await?;
        if expected != &actual {
            return Err(MigrationError::Changed);
        }
        *client = Some(connected);
    }
    client.as_ref().ok_or(MigrationError::Missing)
}

async fn connect(deployment: &Deployment) -> Result<(IggyClient, Inventory)> {
    let credentials = deployment.credentials()?;
    for entry in &deployment.slots {
        let client = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address(entry.tcp.clone())
            .with_reconnection_max_retries(Some(0))
            .build()?;
        let login = async {
            client.connect().await?;
            let _identity = client
                .login_user(&credentials.username, &credentials.password)
                .await?;
            client.get_cluster_members_page(&PageQuery::default()).await
        };
        let Ok(Ok(members)) = timeout(deployment.call_timeout(), login).await else {
            continue;
        };
        if members.observation.observer_role != ClusterObserverRole::Primary {
            continue;
        }
        let identity = client.get_cluster_identity().await?;
        let uid = ClusterLifetime(identity.cluster_uid.ok_or(MigrationError::Profile)?.into());
        let mut voters = BTreeMap::new();
        for member in members.members.items {
            let disk = DiskIncarnation(member.storage_incarnation.into());
            if member.committed_role != ClusterCommittedRole::Voter
                || disk.0 == 0
                || voters.values().any(|other| *other == disk)
            {
                return Err(MigrationError::Profile);
            }
            let _previous = voters.insert(NodeSlot(member.node_id.into()), disk);
        }
        if voters.len() != 3 || identity.geo_origin.is_some() {
            return Err(MigrationError::Profile);
        }
        return Ok((
            client,
            Inventory {
                uid,
                epoch: members.observation.configuration_epoch,
                voters,
            },
        ));
    }
    Err(MigrationError::Pending)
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

async fn phase(
    client: &IggyClient,
    id: u64,
    plan: &Plan,
    expected: Phase,
) -> Result<ClusterMigrationStatus> {
    let target = matches!(expected, Phase::Closed | Phase::Prepared | Phase::Opened);
    let peer = if target {
        plan.plan.source.uid
    } else {
        plan.plan.target.uid
    };
    timeout(Duration::from_secs(60), async {
        loop {
            let operation = client
                .get_cluster_operation(
                    ClusterOperationSelector::Operation(id),
                    &PageQuery::default(),
                )
                .await?;
            let status = operation.migration.ok_or(MigrationError::Changed)?;
            if status.migration_id != plan.plan.id
                || status.generation != plan.generation.0
                || u128::from(status.peer_cluster) != peer.0
            {
                return Err(MigrationError::Changed);
            }
            if status.phase == expected {
                return Ok(status);
            }
            if matches!(
                status.phase,
                Phase::Opened | Phase::Granted | Phase::Aborted
            ) {
                return Err(MigrationError::Changed);
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| MigrationError::Pending)?
}
