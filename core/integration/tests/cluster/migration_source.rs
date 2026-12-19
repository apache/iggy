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

use super::common_move::{MOVE_BUDGET, POLL_INTERVAL, create_topic, send};
use super::metadata_membership::metadata_primary;
use super::release_activation::{await_operation, registered_disks, submit_activation};
use iggy::prelude::*;
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use integration::harness::{TestHarness, TestServerConfig};
use std::collections::HashMap;
use std::fs;
use std::str::FromStr;
use tokio::time::{Instant, sleep};

const VOTERS: [u8; 3] = [0, 1, 2];
const STREAM_NAME: &str = "migration-source-stream";
const TOPIC_NAME: &str = "migration-source-topic";
const ATTESTATION_KEY: [u8; 32] = [0x42; 32];
const TARGET_CLUSTER: u128 = 0xbb;

#[tokio::test]
async fn given_an_activated_cluster_when_exporting_should_freeze_the_catalog_seal_every_node_and_attest_the_grant()
 {
    let key_directory = tempfile::tempdir().expect("key directory");
    let key_path = key_directory.path().join("attestation.key");
    fs::write(&key_path, hex::encode(ATTESTATION_KEY)).expect("write the attestation key");
    let harness = migration_cluster(&key_path.to_string_lossy()).await;
    let primary = usize::from(metadata_primary(&harness, &VOTERS).await);
    let client = harness
        .root_client_for_node(primary)
        .await
        .expect("primary client");
    let (_, activation) = submit_activation(&client).await;
    await_operation(&client, activation.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");

    let first = begin(&client, 1).await;
    await_phase(&client, first, ClusterMigrationPhase::Capturing).await;
    assert_eq!(
        client
            .create_stream("migration-frozen-stream", &StreamCreateOptions::default())
            .await
            .expect_err("a frozen catalog refuses a new stream"),
        IggyError::ClusterOperationActive
    );
    send(&client, &stream, &topic, 0, 8..10).await;

    seal(&client, first).await;
    await_phase(&client, first, ClusterMigrationPhase::Sealed).await;
    for node in VOTERS {
        let node_client = harness
            .root_client_for_node(usize::from(node))
            .await
            .expect("node client");
        for partition_id in 0..2 {
            await_send_refused(&node_client, &stream, &topic, partition_id).await;
        }
    }

    decide(&client, first, MigrationDecision::Abort).await;
    await_phase(&client, first, ClusterMigrationPhase::Aborted).await;
    for partition_id in 0..2 {
        await_send_accepted(&client, &stream, &topic, partition_id).await;
    }

    let second = begin(&client, 2).await;
    seal(&client, second).await;
    let sealed = await_phase(&client, second, ClusterMigrationPhase::Sealed).await;
    assert!(!sealed.manifest.is_zero());
    let grant = MigrationDecision::Grant {
        evidence: MigrationDigest::from([7; 32]),
        final_manifest: sealed.manifest,
        target_root: MigrationDigest::from([9; 32]),
    };
    decide(&client, second, grant).await;
    let granted = await_phase(&client, second, ClusterMigrationPhase::Granted).await;
    assert_eq!(granted.target_root, MigrationDigest::from([9; 32]));
    assert_eq!(
        try_send(&client, &stream, &topic, 0).await,
        Err(IggyError::ClusterMigrated)
    );

    let challenge = MigrationDigest::from([3; 32]);
    let mut attestations = Vec::new();
    for node in VOTERS
        .into_iter()
        .filter(|&node| usize::from(node) != primary)
    {
        let node_client = harness
            .root_client_for_node(usize::from(node))
            .await
            .expect("voter client");
        let node_id = ClusterNodeId::try_from(node).expect("voter id");
        let attestation = await_attestation(&node_client, node_id, second, challenge).await;
        assert_eq!(u8::from(attestation.node_id), node);
        assert_eq!(attestation.challenge, challenge);
        let signed = MigrationAttestationResponse::from(attestation).signed_bytes();
        assert_eq!(
            *attestation.mac.as_bytes(),
            *blake3::keyed_hash(&ATTESTATION_KEY, &signed).as_bytes()
        );
        attestations.push(attestation);
    }
    let [first_voter, second_voter] = attestations.as_slice() else {
        panic!("expected two attestations, got {attestations:?}");
    };
    assert_ne!(first_voter.node_id, second_voter.node_id);
    assert_ne!(
        first_voter.storage_incarnation,
        second_voter.storage_incarnation
    );
    assert_eq!(
        (
            first_voter.decision_op,
            first_voter.decision_checksum,
            first_voter.decision_digest
        ),
        (
            second_voter.decision_op,
            second_voter.decision_checksum,
            second_voter.decision_digest
        )
    );
}

async fn migration_cluster(key_path: &str) -> TestHarness {
    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "migration-source-test-secret-0123456789abcdef".to_owned(),
        ),
        (
            "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE".to_owned(),
            key_path.to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .cluster_nodes(VOTERS.len())
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .expect("migration harness");
    harness.start().await.expect("start the voters");
    let client = harness.tcp_root_client().await.expect("root client");
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members");
        if members.members.items.len() == VOTERS.len()
            && harness.all_servers().iter().all(|server| {
                registered_disks(server, members.revision)
                    .into_iter()
                    .eq(VOTERS)
            })
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "every voter must have a bound disk"
        );
        sleep(POLL_INTERVAL).await;
    }
    create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    send(&client, &stream, &topic, 0, 0..8).await;
    harness
}

fn verifier() -> MigrationDigest {
    MigrationOpening::verification_key(&ATTESTATION_KEY).unwrap()
}

async fn begin(client: &IggyClient, generation: u64) -> u64 {
    let migration_id = MigrationId::generate().expect("migration id");
    submit(client, async |request_id, expected_revision| {
        client
            .begin_migration(&BeginMigration {
                verifier: Some(verifier()),
                request_id,
                expected_revision,
                migration_id,
                generation,
                target_cluster: ClusterUid::from(TARGET_CLUSTER),
            })
            .await
    })
    .await
}

async fn seal(client: &IggyClient, operation_id: u64) {
    submit(client, async |request_id, expected_revision| {
        client
            .seal_migration(&SealMigration {
                deadline_us: None,
                request_id,
                expected_revision,
                operation_id,
            })
            .await
    })
    .await;
}

async fn decide(client: &IggyClient, operation_id: u64, decision: MigrationDecision) {
    let proof = if let MigrationDecision::Grant {
        evidence,
        final_manifest,
        target_root,
    } = decision
    {
        let sealed = await_phase(client, operation_id, ClusterMigrationPhase::Sealed).await;
        let source_cluster = client
            .get_cluster_identity()
            .await
            .unwrap()
            .cluster_uid
            .unwrap();
        let statement = MigrationOpening {
            migration_id: sealed.migration_id,
            generation: sealed.generation,
            source_cluster,
            target_cluster: TARGET_CLUSTER.into(),
            operation_id,
            target_root,
            manifest: final_manifest,
            evidence,
            fence_root: MigrationOpening::fence_root([(0, 0, 11), (1, 0, 1)]),
        };
        Some(MigrationSignature::sign_preparation(&ATTESTATION_KEY, &statement).unwrap())
    } else {
        None
    };
    submit(client, async |request_id, expected_revision| {
        client
            .decide_migration(&DecideMigration {
                proof,
                request_id,
                expected_revision,
                operation_id,
                decision,
            })
            .await
    })
    .await;
}

async fn submit(
    client: &IggyClient,
    action: impl AsyncFn(ClusterRequestId, u64) -> Result<ClusterMutation, IggyError>,
) -> u64 {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let request_id = ClusterRequestId::generate().expect("request id");
        let expected_revision = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members")
            .revision;
        match action(request_id, expected_revision).await {
            Ok(mutation) => return mutation.operation_id,
            Err(IggyError::ClusterRevisionChanged) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("migration action refused: {error}"),
        }
    }
}

async fn await_phase(
    client: &IggyClient,
    operation_id: u64,
    phase: ClusterMigrationPhase,
) -> ClusterMigrationStatus {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await;
        if let Ok(operation) = &operation {
            assert_eq!(operation.kind, ClusterOperationKind::MigrationExport);
            if let Some(status) = operation.migration.filter(|status| status.phase == phase) {
                return status;
            }
        }
        assert!(
            Instant::now() < deadline,
            "migration {operation_id} did not reach {phase}: {operation:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn await_send_refused(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let sent = try_send(client, stream, topic, partition_id).await;
        if sent == Err(IggyError::ClusterOperationActive) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "a sealed partition {partition_id} must refuse sends: {sent:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn await_send_accepted(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let sent = try_send(client, stream, topic, partition_id).await;
        if sent.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "an unsealed partition {partition_id} must accept sends: {sent:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn try_send(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) -> Result<(), IggyError> {
    let mut messages = vec![IggyMessage::from_str("migration").expect("message")];
    client
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(partition_id),
            &mut messages,
        )
        .await
        .map(|_| ())
}

async fn await_attestation(
    client: &IggyClient,
    node_id: ClusterNodeId,
    operation_id: u64,
    challenge: MigrationDigest,
) -> MigrationAttestation {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let attested = client
            .attest_migration(
                node_id,
                &AttestMigration {
                    operation_id,
                    challenge,
                },
            )
            .await;
        match attested {
            Ok(attestation) => return attestation,
            Err(IggyError::ClusterOperationActive) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("attestation of migration {operation_id} refused: {error}"),
        }
    }
}

#[tokio::test]
async fn given_an_idempotent_producer_when_starting_an_export_should_refuse_and_keep_the_catalog_writable()
 {
    let harness = migration_cluster("").await;
    let primary = usize::from(metadata_primary(&harness, &VOTERS).await);
    let client = harness
        .root_client_for_node(primary)
        .await
        .expect("primary client");
    let stream = Identifier::named(STREAM_NAME).expect("stream");
    let topic = Identifier::named(TOPIC_NAME).expect("topic");
    let producer = BatchProducer::new(7000, 2, 0).expect("valid producer");
    let mut messages = vec![IggyMessage::from_str("producer").expect("message")];
    let _sent = client
        .send_producer_messages(&stream, &topic, 0, producer, &mut messages)
        .await
        .expect("producer committed");
    let (_, activation) = submit_activation(&client).await;
    await_operation(&client, activation.operation_id, |operation| {
        operation.state == ClusterOperationState::Completed
    })
    .await;
    let revision = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("membership")
        .revision;
    let refused = client
        .begin_migration(&BeginMigration {
            verifier: None,
            request_id: ClusterRequestId::generate().expect("request"),
            expected_revision: revision,
            migration_id: MigrationId::generate().expect("migration"),
            generation: 1,
            target_cluster: ClusterUid::from(TARGET_CLUSTER),
        })
        .await;
    assert_eq!(
        refused.expect_err("producer state blocks export"),
        IggyError::ClusterMigrationProducerState
    );
    let _created = client
        .create_stream("after-refusal", &StreamCreateOptions::default())
        .await
        .expect("catalog remains writable");

    // A verified export transfers producer history during capture, but sealing
    // without a bounded deadline is still refused while producer state exists.
    let verified = begin(&client, 1).await;
    await_phase(&client, verified, ClusterMigrationPhase::Capturing).await;
    let next_producer = BatchProducer::new(7000, 2, 1).expect("next producer sequence");
    let mut capture_messages =
        vec![IggyMessage::from_str("producer during capture").expect("message")];
    let _sent = client
        .send_producer_messages(&stream, &topic, 0, next_producer, &mut capture_messages)
        .await
        .expect("verified export accepts producer writes during capture");
    let seal_revision = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("membership")
        .revision;
    let unbounded_seal = client
        .seal_migration(&SealMigration {
            deadline_us: None,
            request_id: ClusterRequestId::generate().expect("request"),
            expected_revision: seal_revision,
            operation_id: verified,
        })
        .await;
    assert_eq!(
        unbounded_seal.expect_err("unbounded seal refuses producer state"),
        IggyError::ClusterMigrationProducerState
    );
}
