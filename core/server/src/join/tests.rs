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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and drops the values that it does not check with `let _`"
)]

use super::*;
use configs::cluster::ClusterJoinConfig;
use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
use iggy_common::{JoinGrantSecret, StorageIncarnation};
use message_bus::framing;
use message_bus::replica::auth::{HandshakeStatus, ReplicaAuth};
use message_bus::replica::handshake::ReplicaHandshakeCtx;
use message_bus::replica::join::{DirectoryMember, JoinAuthority};
use message_bus::replica::listener;
use message_bus::replica::preamble::read_preamble;
use message_bus::{AcceptedReplicaFn, IggyMessageBus};
use server_common::Message;
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use tempfile::{TempDir, tempdir};

const CLUSTER_SECRET: &str = "cluster-secret-of-at-least-32-bytes!";
const OTHER_CLUSTER_SECRET: &str = "another-cluster-secret-32-bytes-long";
const SECRET_HEX: &str = "4242424242424242424242424242424242424242424242424242424242424242";
const OPERATION: u64 = 9;
/// The shipped roster lists nodes 0 and 1.
const SLOT: u8 = 2;
const ENDPOINT: &str = "127.0.0.1:18072";
const MOVED_ENDPOINT: &str = "127.0.0.1:18172";
const SCHEDULE: JoinSchedule = JoinSchedule {
    attempt_timeout: Duration::from_secs(5),
    first_retry: Duration::from_millis(10),
    max_retry: Duration::from_millis(40),
};
const FORGED_HELLO_LIMIT: usize = 64 * 1024;

#[compio::test]
async fn given_a_stale_voter_endpoint_when_a_seed_accepts_should_refuse_the_unconfirmed_roster() {
    let directory = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, ModelAuthority::new(SLOT)).await;
    let mut config = joiner_config(&directory, &[seed]);
    config.cluster.nodes[0].ports.tcp_replica = Some(18099);
    assert!(matches!(
        join_with(&config, Some(SLOT), SCHEDULE).await,
        Err(JoinError::SeedVoterMismatch {
            operation_id: OPERATION
        })
    ));
    assert_eq!(
        JoinRecord::load(directory.path()).expect("read record"),
        None
    );
}

#[compio::test]
async fn given_a_recorded_voter_endpoint_that_changed_when_restarting_should_name_the_join_record()
{
    let directory = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, ModelAuthority::new(SLOT)).await;
    let admitted = admit(&directory, seed).await;
    let mut restarted = joiner_config(&directory, &[seed]);
    restarted.cluster.join.secret.clear();
    restarted.cluster.nodes[0].ports.tcp_replica = Some(18099);

    let refused = join_with(&restarted, Some(SLOT), SCHEDULE)
        .await
        .expect_err("the recorded voters no longer match cluster.nodes");
    assert!(
        matches!(
            refused,
            JoinError::VoterRosterMismatch {
                operation_id: OPERATION
            }
        ),
        "{refused}"
    );
    assert!(refused.to_string().contains(JOIN_RECORD_FILE), "{refused}");
    assert_eq!(
        JoinRecord::load(directory.path()).expect("readable"),
        Some(JoinRecord {
            disk_minted: false,
            ..admitted
        })
    );
}

#[compio::test]
async fn given_a_seed_that_lists_the_joiner_as_a_member_when_joining_should_refuse_and_write_nothing()
 {
    let directory = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, Rc::new(SelfListingAuthority)).await;
    let refused = join_with(&joiner_config(&directory, &[seed]), Some(SLOT), SCHEDULE)
        .await
        .expect_err("a seed listing the joiner broke the protocol");
    assert!(
        matches!(
            refused,
            JoinError::SeedListsJoiner {
                operation_id: OPERATION,
                slot: SLOT
            }
        ),
        "{refused}"
    );
    assert_eq!(
        JoinRecord::load(directory.path()).expect("read record"),
        None
    );
}

#[compio::test]
async fn given_a_joiner_when_preflighting_should_require_an_existing_admission_without_contacting_the_seed()
 {
    let directory = tempdir().unwrap();
    let authority = ModelAuthority::new(SLOT);
    let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;
    let config = joiner_config(&directory, &[seed]);
    assert!(matches!(
        inspect_join_record(&config, Some(SLOT)).await,
        Err(JoinError::NotAdmitted { slot: SLOT, .. })
    ));
    assert_eq!(authority.calls.get(), 0);
    assert!(!directory.path().join(JOIN_RECORD_FILE).exists());
    assert!(!directory.path().join(STORAGE_IDENTITY_FILE).exists());

    let admitted = admit(&directory, seed).await;
    let calls = authority.calls.get();
    let mut offline = joiner_config(&directory, &[unreachable_seed().await]);
    offline.cluster.join.secret.clear();
    offline.cluster.join.operation_id = OPERATION + 1;
    assert_eq!(
        inspect_join_record(&offline, Some(SLOT)).await.unwrap(),
        Some(JoinRecord {
            disk_minted: false,
            ..admitted
        })
    );
    offline.cluster.join.enabled = false;
    assert!(matches!(
        inspect_join_record(&offline, Some(SLOT)).await,
        Err(JoinError::AdmittedNodeRequiresLearner { slot: SLOT })
    ));
    assert_eq!(authority.calls.get(), calls);
}

#[compio::test]
async fn given_a_bound_disk_when_the_local_roster_promotes_it_should_refuse_voter_boot() {
    let directory = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, ModelAuthority::new(SLOT)).await;
    admit(&directory, seed).await;
    let mut config = joiner_config(&directory, &[seed]);
    let mut extra = config.cluster.nodes[0].clone();
    extra.replica_id = SLOT;
    config.cluster.nodes.push(extra);
    assert!(matches!(
        join_with(&config, Some(SLOT), SCHEDULE).await,
        Err(JoinError::AdmittedNodeRequiresLearner { slot: SLOT })
    ));
}

#[compio::test]
async fn given_admitted_node_or_its_full_disk_clone_when_restarting_without_the_secret_should_reuse_slot_and_incarnation()
 {
    let original = tempdir().expect("data directory");
    let authority = ModelAuthority::new(SLOT);
    let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;
    let admitted = admit(&original, seed).await;
    let calls = authority.calls.get();

    let clone = tempdir().expect("data directory");
    for file in [JOIN_RECORD_FILE, STORAGE_IDENTITY_FILE] {
        std::fs::copy(original.path().join(file), clone.path().join(file)).expect("clone the disk");
    }
    let unreachable = unreachable_seed().await;
    for directory in [&original, &clone] {
        let mut restarted = joiner_config(directory, &[unreachable]);
        restarted.cluster.join.secret.clear();
        restarted.cluster.join.operation_id = OPERATION + 1;
        let reused = join_cluster(&restarted, Some(SLOT))
            .await
            .expect("boots from its record")
            .expect("a joiner");
        assert_eq!(
            reused,
            JoinRecord {
                disk_minted: false,
                ..admitted.clone()
            }
        );
    }
    assert_eq!(authority.calls.get(), calls, "no seed is asked again");

    std::fs::remove_file(original.path().join(JOIN_RECORD_FILE)).expect("move the record aside");
    let rejoined = admit(&original, seed).await;
    assert_eq!(rejoined.storage_incarnation, admitted.storage_incarnation);
    assert!(!rejoined.disk_minted, "the disk had an earlier life");
}

#[compio::test]
async fn given_admitted_node_at_a_new_endpoint_when_booting_should_refuse_before_asking_a_seed() {
    let directory = tempdir().expect("data directory");
    let authority = ModelAuthority::new(SLOT);
    let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;
    let admitted = admit(&directory, seed).await;
    let calls = authority.calls.get();

    let mut moved = joiner_config(&directory, &[seed]);
    moved.cluster.join.endpoint = MOVED_ENDPOINT.to_owned();
    let refused = join_with(&moved, Some(SLOT), SCHEDULE)
        .await
        .expect_err("an admitted node keeps its endpoint");

    let configured: ReplicaEndpoint = MOVED_ENDPOINT.parse().expect("endpoint");
    assert_eq!(authority.calls.get(), calls, "no seed is asked");
    assert!(
        matches!(
            &refused,
            JoinError::EndpointChanged {
                slot: SLOT,
                recorded,
                configured: refused_configured,
            } if *recorded == admitted.endpoint && *refused_configured == configured
        ),
        "{refused}"
    );
    assert!(
        refused.to_string().contains("cluster.join.endpoint"),
        "{refused}"
    );
    assert_eq!(
        JoinRecord::load(directory.path()).expect("readable"),
        Some(JoinRecord {
            disk_minted: false,
            ..admitted
        })
    );
}

#[compio::test]
async fn given_a_wrong_secret_or_an_operation_bound_to_another_disk_when_a_fresh_disk_joins_should_stop_and_write_nothing()
 {
    let first_disk = tempdir().expect("data directory");
    let authority = ModelAuthority::new(SLOT);
    let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;
    let admitted = admit(&first_disk, seed).await;

    let fresh_disk = tempdir().expect("data directory");
    let mut wrong_secret = joiner_config(&fresh_disk, &[seed]);
    wrong_secret.cluster.join.secret = "17".repeat(32);
    for (config, refusal) in [
        (wrong_secret, JoinRefusal::SecretMismatch),
        (joiner_config(&fresh_disk, &[seed]), JoinRefusal::Consumed),
    ] {
        let refused = join_with(&config, Some(SLOT), SCHEDULE)
            .await
            .expect_err("a seed refuses the admission");
        assert!(
            matches!(&refused, JoinError::Refused { refusal: found, .. } if *found == refusal),
            "{refused}"
        );
        assert!(!fresh_disk.path().join(JOIN_RECORD_FILE).exists());
    }
    assert_eq!(authority.bound(), Some(admitted.storage_incarnation));
}

#[compio::test]
async fn given_a_disk_that_its_slot_released_when_joining_should_ask_for_an_empty_data_directory() {
    let directory = tempdir().expect("data directory");
    let authority = ModelAuthority::new(SLOT);
    authority.disk_released.set(true);
    let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;

    let refused = join_with(&joiner_config(&directory, &[seed]), Some(SLOT), SCHEDULE)
        .await
        .expect_err("the seed refuses the disk");

    assert!(
        matches!(
            &refused,
            JoinError::DiskReleased {
                operation_id: OPERATION,
                slot: SLOT,
                directory: named,
            } if named == directory.path()
        ),
        "{refused}"
    );
    assert_eq!(authority.bound(), None);
    assert!(!directory.path().join(JOIN_RECORD_FILE).exists());
}

#[compio::test]
async fn given_a_join_record_of_another_slot_when_booting_should_refuse_it() {
    let directory = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, ModelAuthority::new(SLOT)).await;
    admit(&directory, seed).await;

    let refused = join_with(
        &joiner_config(&directory, &[seed]),
        Some(SLOT + 1),
        SCHEDULE,
    )
    .await
    .expect_err("a record of another slot does not admit this one");
    assert!(
        matches!(&refused, JoinError::RecordMismatch { field: "slot", .. }),
        "{refused}"
    );
}

#[compio::test]
async fn given_a_join_record_copied_to_a_disk_of_another_identity_when_booting_should_refuse_the_record()
 {
    let original = tempdir().expect("data directory");
    let seed = spawn_seed(CLUSTER_SECRET, ModelAuthority::new(SLOT)).await;
    let found = admit(&original, seed).await.storage_incarnation.to_string();
    let cluster_id = auth::cluster_domain_id(&shipped_config().cluster.name);
    let record_bytes = std::fs::read(original.path().join(JOIN_RECORD_FILE)).expect("record");
    let [bare, minted, voter] = [(); 3].map(|()| tempdir().expect("data directory"));
    let fresh = storage_identity::load_or_mint(minted.path(), cluster_id, SLOT)
        .await
        .expect("a freshly minted identity of the same slot")
        .identity;
    storage_identity::load_or_mint(voter.path(), cluster_id, 0)
        .await
        .expect("the identity of voter 0");
    for directory in [&bare, &minted, &voter] {
        std::fs::write(directory.path().join(JOIN_RECORD_FILE), &record_bytes)
            .expect("copy the record");
    }

    let fresh_incarnation = fresh.storage_incarnation.to_string();
    for (directory, expected) in [(&bare, "missing"), (&minted, fresh_incarnation.as_str())] {
        let refused = join_cluster(&joiner_config(directory, &[seed]), Some(SLOT))
            .await
            .expect_err("another disk cannot use the record");
        assert!(
            matches!(
                &refused,
                JoinError::RecordMismatch {
                    field: "storage incarnation",
                    expected: refused_expected,
                    found: refused_found,
                    ..
                } if refused_expected == expected && *refused_found == found
            ),
            "{refused}"
        );
    }
    assert!(!bare.path().join(STORAGE_IDENTITY_FILE).exists());
    let refused = join_cluster(&joiner_config(&voter, &[seed]), Some(SLOT))
        .await
        .expect_err("another node's disk cannot use the record");
    assert!(
        matches!(
            refused,
            JoinError::StorageIdentity(StorageIdentityError::NodeMismatch {
                expected: SLOT,
                found: 0,
                ..
            })
        ),
        "{refused}"
    );

    for directory in [&minted, &voter] {
        assert_eq!(
            std::fs::read(directory.path().join(JOIN_RECORD_FILE)).expect("record kept"),
            record_bytes
        );
    }
    assert_eq!(
        storage_identity::load(minted.path(), cluster_id, SLOT)
            .await
            .expect("identity kept"),
        Some(fresh)
    );
}

/// Whether the operation is still pending or already bound to this disk, the
/// refusal names the reserved slot, binds nothing new and keeps the identity.
#[compio::test]
async fn given_another_replica_id_than_the_reserved_slot_when_joining_should_bind_nothing_and_name_the_reserved_slot()
 {
    let directory = tempdir().expect("data directory");
    let cluster_id = auth::cluster_domain_id(&shipped_config().cluster.name);
    let identity = storage_identity::load_or_mint(directory.path(), cluster_id, SLOT)
        .await
        .expect("identity")
        .identity;
    let path = directory.path().join(STORAGE_IDENTITY_FILE);
    for bound in [None, Some(identity.storage_incarnation)] {
        let authority = ModelAuthority::new(SLOT + 1);
        authority.bound.replace(bound);
        let seed = spawn_seed(CLUSTER_SECRET, authority.clone()).await;
        let refused = join_with(&joiner_config(&directory, &[seed]), Some(SLOT), SCHEDULE)
            .await
            .expect_err("the operation reserved another slot");

        assert!(
            matches!(
                &refused,
                JoinError::SlotMismatch {
                    operation_id: OPERATION,
                    configured: SLOT,
                    admitted,
                    identity: named,
                } if *admitted == SLOT + 1 && *named == path
            ),
            "{refused}"
        );
        let message = refused.to_string();
        assert!(
            message.contains(&path.display().to_string())
                && message.contains(&format!("--replica-id {}", SLOT + 1))
                && message.contains("If it is bound, it is bound to this disk"),
            "{message}"
        );
        assert_eq!(
            authority.bound(),
            bound,
            "nothing is bound to the wrong slot"
        );
        assert!(!directory.path().join(JOIN_RECORD_FILE).exists());
    }
    assert_eq!(
        storage_identity::load(directory.path(), cluster_id, SLOT)
            .await
            .expect("identity kept"),
        Some(identity)
    );
}

/// An unreachable seed, a seed of another cluster, forged rejects that no MAC
/// covers, and seeds accepting another endpoint or slot each count against
/// that seed alone. The first bind answers pending and a later round admits.
#[compio::test]
async fn given_node_absent_from_every_roster_when_joining_should_skip_seeds_that_cannot_admit_retry_pending_and_persist_the_slot()
 {
    let directory = tempdir().expect("data directory");
    let impostor = ModelAuthority::new(SLOT);
    let mut seeds = vec![
        unreachable_seed().await,
        spawn_seed(OTHER_CLUSTER_SECRET, impostor.clone()).await,
    ];
    for status in [
        HandshakeStatus::ClusterMismatch,
        HandshakeStatus::JoinRequiresAuth,
        HandshakeStatus::HeartbeatMismatch,
    ] {
        seeds.push(spawn_forged_seed(status).await);
    }
    for (slot, endpoint) in [(SLOT, MOVED_ENDPOINT), (SLOT + 1, ENDPOINT)] {
        let misdirected = Rc::new(MisdirectedAuthority { slot, endpoint });
        seeds.push(spawn_seed(CLUSTER_SECRET, misdirected).await);
    }
    let authority = ModelAuthority::new(SLOT);
    seeds.push(spawn_seed(CLUSTER_SECRET, authority.clone()).await);
    let config = joiner_config(&directory, &seeds);

    let record = join_with(&config, Some(SLOT), SCHEDULE)
        .await
        .expect("the conforming seed admits the node")
        .expect("a joiner");

    assert_eq!(
        impostor.calls.get(),
        0,
        "a seed whose MAC fails never sees the secret"
    );
    assert!(authority.calls.get() >= 2, "the first bind answers pending");
    assert_eq!(
        (record.slot, record.endpoint.clone()),
        (SLOT, ENDPOINT.parse().expect("endpoint"))
    );
    assert_eq!(
        record.voters,
        members()
            .into_iter()
            .filter(|member| !member.storage_incarnation.is_bound())
            .map(|member| (member.slot, member.endpoint))
            .collect::<Vec<_>>()
    );
    let identity = storage_identity::load(
        directory.path(),
        auth::cluster_domain_id(&config.cluster.name),
        SLOT,
    )
    .await
    .expect("identity")
    .expect("minted before the first attempt");
    assert_eq!(record.storage_incarnation, identity.storage_incarnation);
    assert!(record.disk_minted);
    assert_eq!(authority.bound(), Some(identity.storage_incarnation));
    assert_eq!(
        JoinRecord::load(directory.path()).expect("readable"),
        Some(JoinRecord {
            disk_minted: false,
            ..record
        })
    );
}

#[compio::test]
async fn given_roster_member_or_join_off_when_joining_should_do_nothing() {
    let directory = tempdir().expect("data directory");
    let config = joiner_config(&directory, &[unreachable_seed().await]);
    let mut join_off = config.clone();
    join_off.cluster.join.enabled = false;
    for (config, replica_id) in [(&config, Some(0)), (&join_off, Some(SLOT))] {
        let outcome = join_with(config, replica_id, SCHEDULE).await;
        assert_eq!(outcome.expect("nothing to join"), None);
    }
    assert!(
        matches!(
            join_with(&config, None, SCHEDULE).await,
            Err(JoinError::MissingReplicaId)
        ),
        "a joiner names its slot"
    );
    assert!(!directory.path().join(STORAGE_IDENTITY_FILE).exists());
}

/// The server authority's checks for one admission of [`OPERATION`] that
/// reserved `slot` at [`ENDPOINT`]. The first valid bind answers `Pending`.
struct ModelAuthority {
    cluster_id: u128,
    slot: u8,
    endpoint: ReplicaEndpoint,
    bound: RefCell<Option<StorageIncarnation>>,
    disk_released: Cell<bool>,
    calls: Cell<usize>,
}

impl ModelAuthority {
    fn new(slot: u8) -> Rc<Self> {
        Rc::new(Self {
            cluster_id: auth::cluster_domain_id(&shipped_config().cluster.name),
            slot,
            endpoint: ENDPOINT.parse().expect("endpoint"),
            bound: RefCell::new(None),
            disk_released: Cell::new(false),
            calls: Cell::new(0),
        })
    }

    fn bound(&self) -> Option<StorageIncarnation> {
        *self.bound.borrow()
    }
}

impl JoinAuthority for ModelAuthority {
    fn decide(&self, request: &JoinRequest, _certificate: Option<[u8; 32]>) -> JoinDecision {
        self.calls.set(self.calls.get() + 1);
        let verifier = SECRET_HEX
            .parse::<JoinGrantSecret>()
            .expect("secret")
            .verifier(self.cluster_id);
        if request.operation_id != OPERATION {
            return JoinDecision::Refused(JoinRefusal::UnknownOperation);
        }
        if request.secret.verifier(self.cluster_id) != verifier {
            return JoinDecision::Refused(JoinRefusal::SecretMismatch);
        }
        let bound = self.bound();
        if bound.is_some_and(|incarnation| incarnation != request.storage_incarnation) {
            return JoinDecision::Refused(JoinRefusal::Consumed);
        }
        if request.slot != self.slot {
            return JoinDecision::Refused(JoinRefusal::SlotMismatch {
                admitted: self.slot,
            });
        }
        if request.endpoint != self.endpoint {
            return JoinDecision::Refused(JoinRefusal::EndpointMismatch);
        }
        if self.disk_released.get() {
            return JoinDecision::Refused(JoinRefusal::DiskReleased);
        }
        if bound.is_none() {
            self.bound.replace(Some(request.storage_incarnation));
            return JoinDecision::Pending;
        }
        JoinDecision::Accepted(JoinAcceptance {
            configuration: None,
            slot: self.slot,
            endpoint: self.endpoint.clone(),
            directory_revision: 5,
            members: members(),
        })
    }
}

/// A seed that holds the cluster secret and accepts every bind with its own
/// slot and endpoint, whatever the joiner asked for.
struct MisdirectedAuthority {
    slot: u8,
    endpoint: &'static str,
}

impl JoinAuthority for MisdirectedAuthority {
    fn decide(&self, _request: &JoinRequest, _certificate: Option<[u8; 32]>) -> JoinDecision {
        JoinDecision::Accepted(JoinAcceptance {
            configuration: None,
            slot: self.slot,
            endpoint: self.endpoint.parse().expect("endpoint"),
            directory_revision: 5,
            members: members(),
        })
    }
}

/// A seed that accepts the bind and lists the joiner's own slot among the other members.
struct SelfListingAuthority;

impl JoinAuthority for SelfListingAuthority {
    fn decide(&self, request: &JoinRequest, _certificate: Option<[u8; 32]>) -> JoinDecision {
        let mut members = members();
        members.push(DirectoryMember {
            slot: request.slot,
            storage_incarnation: request.storage_incarnation,
            endpoint: request.endpoint.clone(),
        });
        JoinDecision::Accepted(JoinAcceptance {
            configuration: None,
            slot: request.slot,
            endpoint: request.endpoint.clone(),
            directory_revision: 5,
            members,
        })
    }
}

fn members() -> Vec<DirectoryMember> {
    (0..SLOT)
        .map(|slot| DirectoryMember {
            slot,
            storage_incarnation: StorageIncarnation::UNBOUND,
            endpoint: SocketAddr::from(([127, 0, 0, 1], 9090 + u16::from(slot)))
                .try_into()
                .unwrap(),
        })
        .collect()
}

async fn admit(directory: &TempDir, seed: SocketAddr) -> JoinRecord {
    join_with(&joiner_config(directory, &[seed]), Some(SLOT), SCHEDULE)
        .await
        .expect("admitted")
        .expect("a joiner")
}

fn shipped_config() -> ServerConfig {
    toml::from_str(include_str!("../../config.toml")).expect("shipped config deserializes")
}

fn joiner_config(directory: &TempDir, seeds: &[SocketAddr]) -> ServerConfig {
    let mut config = shipped_config();
    config.path = directory.path().to_string_lossy().into_owned();
    config.cluster.enabled = true;
    config.cluster.auth.enabled = true;
    config.cluster.auth.shared_secret = CLUSTER_SECRET.to_owned();
    config.cluster.join = ClusterJoinConfig {
        enabled: true,
        seeds: seeds.iter().map(ToString::to_string).collect(),
        operation_id: OPERATION,
        endpoint: ENDPOINT.to_owned(),
        secret: SECRET_HEX.to_owned(),
    };
    config
}

/// A seed's replica listener: shard 0 serves join links and drops every
/// static link, which no test opens.
async fn spawn_seed(cluster_secret: &str, authority: Rc<dyn JoinAuthority>) -> SocketAddr {
    let config = shipped_config();
    let bus = Rc::new(IggyMessageBus::new(0));
    bus.set_replica_handshake_ctx(ReplicaHandshakeCtx {
        binary_identity: binary_identity(crate::VERSION, STORAGE_FORMAT),
        compatible_releases: Rc::default(),
        cluster_id: auth::cluster_domain_id(&config.cluster.name),
        self_id: 0,
        replica_count: SLOT,
        heartbeat: heartbeat_timings(&config),
        auth: Some(Rc::new(ReplicaAuth::new(cluster_secret.as_bytes()))),
        tls: None,
    });
    bus.set_join_authority(authority);
    let (bound, address) = listener::bind("127.0.0.1:0".parse().expect("loopback"))
        .await
        .expect("bind the seed");
    let accept_bus = Rc::clone(&bus);
    let on_accepted: AcceptedReplicaFn = Rc::new(move |stream| {
        listener::admit_inbound(&accept_bus, stream, |_, _, _, _, _| {});
    });
    let token = bus.token();
    compio::runtime::spawn(listener::run(bound, token, on_accepted)).detach();
    address
}

/// A listener on the path to a seed that answers every join hello with a
/// reject challenge carrying `status`. No MAC covers a reject, so anyone who
/// can reach the joiner can send one.
async fn spawn_forged_seed(status: HandshakeStatus) -> SocketAddr {
    let (bound, address) = listener::bind("127.0.0.1:0".parse().expect("loopback"))
        .await
        .expect("bind the forger");
    let cluster_id = auth::cluster_domain_id(&shipped_config().cluster.name);
    compio::runtime::spawn(async move {
        while let Ok((mut stream, _)) = bound.accept().await {
            if read_preamble(&mut stream, SCHEDULE.attempt_timeout)
                .await
                .is_ok()
                && framing::read_message(&mut stream, FORGED_HELLO_LIMIT)
                    .await
                    .is_ok()
            {
                let _ =
                    framing::write_message(&mut stream, forged_reject(cluster_id, status)).await;
            }
        }
    })
    .detach();
    address
}

fn forged_reject(cluster_id: u128, status: HandshakeStatus) -> Message<GenericHeader> {
    Message::<GenericHeader>::new(HEADER_SIZE).transmute_header(|_, header: &mut GenericHeader| {
        header.command = Command::ReplicaChallenge;
        header.cluster = cluster_id;
        header.size = u32::try_from(HEADER_SIZE).unwrap();
        header.reserved_command[auth::STATUS_OFFSET] = status as u8;
    })
}

/// An address nothing listens on.
async fn unreachable_seed() -> SocketAddr {
    let (bound, address) = listener::bind("127.0.0.1:0".parse().expect("loopback"))
        .await
        .expect("bind");
    drop(bound);
    address
}
