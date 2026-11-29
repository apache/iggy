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

mod authority;
mod record;

pub use authority::ServerJoinAuthority;
pub use record::{JOIN_RECORD_FILE, JoinRecord};

use crate::STORAGE_FORMAT;
use crate::release_compatibility::RELEASE_COMPATIBILITY;
use crate::shell::heartbeat_timings;
use crate::storage_identity::{self, STORAGE_IDENTITY_FILE, StorageIdentityError, StorageOrigin};
use configs::ConfigurationError;
use configs::cluster::ClusterTlsConfig;
use configs::server::ServerConfig;
use consensus::ConfigurationInstallError;
use message_bus::MessageBusConfig;
use message_bus::replica::auth::{self, ReplicaAuth};
use message_bus::replica::handshake::{CompatibleRelease, binary_identity};
use message_bus::replica::join::{
    JoinAcceptance, JoinDecision, JoinRefusal, JoinRequest, JoinSecretError,
};
use message_bus::replica::join_handshake::{JoinerCtx, join_seed};
use message_bus::transports::tls::{
    AcceptAnyServerCert, REPLICA_ALPN, install_default_crypto_provider, load_ca_pem,
};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};

/// Wait after the first round of seeds that admitted nothing yet.
const FIRST_RETRY: Duration = Duration::from_millis(250);
/// Longest wait between rounds of seeds.
const MAX_RETRY: Duration = Duration::from_secs(5);

/// Why a node could not join, or cannot run after joining.
#[derive(Debug, Error)]
pub enum JoinError {
    #[error(
        "the stored admission of node {slot} requires learner mode and a slot outside cluster.nodes"
    )]
    AdmittedNodeRequiresLearner { slot: u8 },
    #[error(
        "cluster.nodes does not match the voter IDs and replica endpoints confirmed for admission operation {operation_id}"
    )]
    VoterRosterMismatch { operation_id: u64 },
    #[error("a joining node needs --replica-id set to the slot its admission operation reserved")]
    MissingReplicaId,
    #[error("cluster.join.secret is required to join as node {slot}")]
    MissingSecret { slot: u8 },
    #[error("cluster.join.secret is not a join secret: {0}")]
    Secret(#[source] JoinSecretError),
    #[error("invalid cluster.join configuration")]
    Config(#[source] ConfigurationError),
    #[error(transparent)]
    StorageIdentity(#[from] StorageIdentityError),
    #[error("cannot read or write the join record at {path}: {source}")]
    Record {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("the join record at {path} does not verify. Boot is refused and the record is kept")]
    RecordCorrupt { path: PathBuf },
    #[error("the join record at {path} names {field} {found}, this node has {expected}")]
    RecordMismatch {
        path: PathBuf,
        field: &'static str,
        expected: String,
        found: String,
    },
    #[error("seed {seed} refused admission operation {operation_id}: {refusal}")]
    Refused {
        seed: SocketAddr,
        operation_id: u64,
        refusal: JoinRefusal,
    },
    #[error(
        "admission operation {operation_id} reserved slot {admitted}, but this node runs with --replica-id {configured}. Start the node with --replica-id {admitted}. If the operation is pending, first remove {identity}, which was created for slot {configured}. If it is bound, it is bound to this disk, and only the identity this disk was bound with can join, since a new one is refused"
    )]
    SlotMismatch {
        operation_id: u64,
        configured: u8,
        admitted: u8,
        identity: PathBuf,
    },
    #[error(
        "node {slot} was admitted at replica endpoint {recorded}, but cluster.join.endpoint is {configured}. An admitted node cannot change its endpoint, so set cluster.join.endpoint to {recorded}"
    )]
    EndpointChanged {
        slot: u8,
        recorded: SocketAddr,
        configured: SocketAddr,
    },
    #[error(
        "node {slot} is not in cluster.nodes and has no join record at {path}, so it was never admitted"
    )]
    NotAdmitted { slot: u8, path: PathBuf },
    #[error("admitted node {slot} cannot be a learner of the metadata group: {source}")]
    LearnerSet {
        slot: u8,
        #[source]
        source: consensus::ConfigurationError,
    },
    #[error("admitted node {slot} cannot be a learner of the metadata group: {source}")]
    Learner {
        slot: u8,
        #[source]
        source: ConfigurationInstallError,
    },
    #[error("cannot build the replica TLS client for joining: {0}")]
    Tls(#[source] io::Error),
}

/// Timings of the admission loop.
#[derive(Clone, Copy, Debug)]
struct JoinSchedule {
    attempt_timeout: Duration,
    first_retry: Duration,
    max_retry: Duration,
}

/// Join the cluster before the shards start when this node is a joiner, else
/// `None`. Returns the stored join record, or the one a seed accepted,
/// written durably before this returns.
///
/// # Errors
///
/// See [`JoinError`]. Nothing is written for a refused admission.
#[allow(clippy::future_not_send)]
pub async fn join_cluster(
    config: &ServerConfig,
    replica_id: Option<u8>,
) -> Result<Option<JoinRecord>, JoinError> {
    let schedule = JoinSchedule {
        attempt_timeout: MessageBusConfig::from(config).handshake_grace,
        first_retry: FIRST_RETRY,
        max_retry: MAX_RETRY,
    };
    join_with(config, replica_id, schedule).await
}

/// Whether this node is a cluster member with joining on that the roster does not list.
#[must_use]
pub fn joins(config: &ServerConfig, replica_id: Option<u8>) -> bool {
    let cluster = &config.cluster;
    cluster.enabled
        && cluster.join.enabled
        && replica_id.is_none_or(|slot| !cluster.nodes.iter().any(|node| node.replica_id == slot))
}

#[allow(clippy::future_not_send)]
async fn join_with(
    config: &ServerConfig,
    replica_id: Option<u8>,
    schedule: JoinSchedule,
) -> Result<Option<JoinRecord>, JoinError> {
    let directory = PathBuf::from(config.get_system_path());
    let stored = JoinRecord::load(&directory)?;
    if !joins(config, replica_id) {
        return match stored {
            Some(record) => Err(JoinError::AdmittedNodeRequiresLearner { slot: record.slot }),
            None => Ok(None),
        };
    }
    let cluster = &config.cluster;
    let slot = replica_id.ok_or(JoinError::MissingReplicaId)?;
    let cluster_id = auth::cluster_domain_id(&cluster.name);
    let endpoint = cluster.join.endpoint_address().map_err(JoinError::Config)?;
    let seeds = cluster.join.seed_addresses().map_err(JoinError::Config)?;
    if let Some(record) = stored {
        check_record(&directory, &record, cluster_id, slot)?;
        check_voter_roster(config, &record)?;
        // A record copied from another disk names that disk's incarnation.
        let copied = |expected| JoinError::RecordMismatch {
            path: directory.join(JOIN_RECORD_FILE),
            field: "storage incarnation",
            expected,
            found: record.storage_incarnation.to_string(),
        };
        let identity = storage_identity::load(&directory, cluster_id, slot)
            .await?
            .ok_or_else(|| copied("missing".to_owned()))?;
        if record.storage_incarnation != identity.storage_incarnation {
            return Err(copied(identity.storage_incarnation.to_string()));
        }
        if record.endpoint != endpoint {
            return Err(JoinError::EndpointChanged {
                slot,
                recorded: record.endpoint,
                configured: endpoint,
            });
        }
        info!(
            slot,
            operation_id = record.operation_id,
            directory_revision = record.directory_revision,
            "Node {slot} is admitted and boots from its join record."
        );
        return Ok(Some(record));
    }
    let origin = storage_origin(config);
    let identity = storage_identity::load_or_mint(&directory, cluster_id, slot, origin).await?;
    if cluster.join.secret.is_empty() {
        return Err(JoinError::MissingSecret { slot });
    }
    let request = JoinRequest {
        operation_id: cluster.join.operation_id,
        slot,
        secret: cluster.join.secret.parse().map_err(JoinError::Secret)?,
        storage_incarnation: identity.storage_incarnation,
        endpoint,
    };
    let ctx = joiner_ctx(config)?;
    let acceptance = match admit(&seeds, &ctx, &request, schedule).await {
        Err(JoinError::Refused {
            refusal: JoinRefusal::SlotMismatch { admitted },
            ..
        }) => {
            return Err(JoinError::SlotMismatch {
                operation_id: request.operation_id,
                configured: slot,
                admitted,
                identity: directory.join(STORAGE_IDENTITY_FILE),
            });
        }
        outcome => outcome?,
    };
    let record = JoinRecord {
        cluster: cluster_id,
        operation_id: request.operation_id,
        slot: acceptance.slot,
        storage_incarnation: request.storage_incarnation,
        endpoint: acceptance.endpoint,
        directory_revision: acceptance.directory_revision,
        members: acceptance.members,
    };
    check_voter_roster(config, &record)?;
    record.publish(&directory).await?;
    info!(
        slot,
        operation_id = record.operation_id,
        directory_revision = record.directory_revision,
        endpoint = %record.endpoint,
        "Node {slot} is admitted."
    );
    Ok(Some(record))
}

/// Ask `seeds` in turn until one accepts the slot and endpoint of `request`
/// or refuses in an answer its MAC covers. A handshake reject, a bad seed MAC,
/// a timeout and an acceptance of another slot or endpoint count against that
/// seed alone, since nothing authenticates them or the seed broke the protocol.
#[allow(clippy::future_not_send)]
async fn admit(
    seeds: &[SocketAddr],
    ctx: &JoinerCtx,
    request: &JoinRequest,
    schedule: JoinSchedule,
) -> Result<JoinAcceptance, JoinError> {
    let operation_id = request.operation_id;
    let mut wait = schedule.first_retry;
    loop {
        for &seed in seeds {
            match join_seed(seed, ctx, request, schedule.attempt_timeout).await {
                Ok(JoinDecision::Accepted(acceptance))
                    if acceptance.slot == request.slot
                        && acceptance.endpoint == request.endpoint =>
                {
                    return Ok(acceptance);
                }
                Ok(JoinDecision::Accepted(acceptance)) => warn!(
                    %seed,
                    operation_id,
                    "Seed {seed} accepted admission operation {operation_id} as node {} at {} instead of node {} at {}. The answer is ignored.",
                    acceptance.slot,
                    acceptance.endpoint,
                    request.slot,
                    request.endpoint
                ),
                Ok(JoinDecision::Pending) => {
                    info!(
                        %seed,
                        operation_id,
                        "Seed {seed} submitted the binding of admission operation {operation_id}, waiting for it to commit."
                    );
                    break;
                }
                Ok(JoinDecision::Refused(JoinRefusal::Unavailable)) => {
                    warn!(%seed, "Seed {seed} cannot decide admissions now.");
                }
                Ok(JoinDecision::Refused(refusal)) => {
                    return Err(JoinError::Refused {
                        seed,
                        operation_id,
                        refusal,
                    });
                }
                Err(error) => warn!(
                    %seed,
                    operation_id,
                    "Join attempt through seed {seed} failed: {error}"
                ),
            }
        }
        compio::time::sleep(wait).await;
        wait = wait.saturating_mul(2).min(schedule.max_retry);
    }
}

fn check_record(
    directory: &Path,
    record: &JoinRecord,
    cluster_id: u128,
    slot: u8,
) -> Result<(), JoinError> {
    let mismatch = |field, expected: String, found: String| JoinError::RecordMismatch {
        path: directory.join(JOIN_RECORD_FILE),
        field,
        expected,
        found,
    };
    if record.cluster != cluster_id {
        return Err(mismatch(
            "cluster",
            format!("{cluster_id:032x}"),
            format!("{:032x}", record.cluster),
        ));
    }
    if record.slot != slot {
        return Err(mismatch("slot", slot.to_string(), record.slot.to_string()));
    }
    Ok(())
}

fn check_voter_roster(config: &ServerConfig, record: &JoinRecord) -> Result<(), JoinError> {
    let configured = authority::static_members(config);
    let voters = record
        .members
        .iter()
        .filter(|member| !member.storage_incarnation.is_bound());
    if configured.len() == config.cluster.nodes.len()
        && voters.count() == configured.len()
        && configured
            .iter()
            .all(|voter| record.members.contains(voter))
        && record
            .members
            .iter()
            .all(|member| member.slot != record.slot)
    {
        return Ok(());
    }
    Err(JoinError::VoterRosterMismatch {
        operation_id: record.operation_id,
    })
}

/// A joiner normally starts on an empty disk. Metadata already on it cannot
/// prove it was never copied, and the identity says so.
fn storage_origin(config: &ServerConfig) -> StorageOrigin {
    let metadata = Path::new(&config.path).join("metadata");
    let holds_metadata =
        std::fs::read_dir(metadata).is_ok_and(|mut entries| entries.next().is_some());
    if holds_metadata {
        StorageOrigin::ExistingData
    } else {
        StorageOrigin::EmptyStorage
    }
}

fn joiner_ctx(config: &ServerConfig) -> Result<JoinerCtx, JoinError> {
    let cluster = &config.cluster;
    let mut replica_auth = ReplicaAuth::new(cluster.auth.shared_secret.as_bytes());
    if !cluster.auth.previous_shared_secret.is_empty() {
        replica_auth =
            replica_auth.with_previous_secret(cluster.auth.previous_shared_secret.as_bytes());
    }
    let tls = if cluster.tls.enabled {
        Some(tls_client(&cluster.tls)?)
    } else {
        None
    };
    Ok(JoinerCtx {
        cluster_id: auth::cluster_domain_id(&cluster.name),
        binary_identity: binary_identity(crate::VERSION, STORAGE_FORMAT),
        compatible_releases: RELEASE_COMPATIBILITY
            .compatible_with(crate::VERSION)
            .iter()
            .map(|release| CompatibleRelease::new(release, STORAGE_FORMAT))
            .collect(),
        heartbeat: heartbeat_timings(config),
        auth: Rc::new(replica_auth),
        tls,
    })
}

/// The client half of `cluster.tls`, as the replica dialer builds it.
fn tls_client(tls: &ClusterTlsConfig) -> Result<Arc<rustls::ClientConfig>, JoinError> {
    install_default_crypto_provider();
    let builder = rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13]);
    let mut client = if tls.self_signed {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
            .with_no_client_auth()
    } else {
        let roots = load_ca_pem(Path::new(&tls.ca_file)).map_err(JoinError::Tls)?;
        builder
            .with_root_certificates(Arc::new(roots))
            .with_no_client_auth()
    };
    client.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    Ok(Arc::new(client))
}

#[cfg(test)]
mod tests;
