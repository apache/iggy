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

use super::common_move::{MOVE_BUDGET, POLL_INTERVAL, activated_client};
use bytes::Bytes;
use iggy::prelude::*;
use iggy_binary_protocol::codes::IMPORT_PARTITION_CODE;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep,
};
use iggy_binary_protocol::{WireDecode, WireEncode};
use integration::harness::{TestHarness, TestServerConfig, wait_for_consumer_group_assignment};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::time::{Instant, sleep};
use upgrade::ids::{ClusterLifetime, PlanGeneration};
use upgrade::migration::export::{
    CatalogSide, ClusterLink, MigrationBinding, PartitionExport, TargetUser, TransferError,
    UserMapping, export_manifest, export_offsets, logical_root, read_catalog,
};
use upgrade::migration::import::Importer;
use upgrade::migration::records::{
    ChunkVerdict, FeatureSet, Manifest, MessageChunk, PartitionDescriptor, RetainedRange,
    SCHEMA_VERSION, TransferIdentity, genesis,
};

const VOTERS: [u8; 3] = [0, 1, 2];
const ATTESTATION_KEY: [u8; 32] = [0x24; 32];
const GENERATION: u64 = 1;
const OPENING_SEED: [u8; 32] = [0x42; 32];
// The supervisor's write pause budget.
const PAUSE_BUDGET: Duration = Duration::from_secs(60);
const LARGE_STREAMS: u32 = 4;
const LARGE_TOPICS: u32 = 16;
const LARGE_PARTITIONS: u32 = 8;
const LARGE_MESSAGES: u32 = 32;
const ALPHA: &str = "import-alpha";
const GAP: &str = "import-gap";
const GAMMA: &str = "import-gamma";
const ORDERS: &str = "orders";
const TRIMMED: &str = "trimmed";
const LARGE_PAYLOAD_BYTES: usize = 220_000;
const SEGMENT_BYTES: usize = 1024 * 1024;
const SOURCE_ROOT_TARGET_ID: u32 = 100;

#[tokio::test]
async fn given_a_frozen_source_when_importing_into_a_closed_cluster_should_serve_it_only_to_the_import_with_an_equal_root()
 {
    let key_directory = tempfile::tempdir().expect("key directory");
    let key_path = key_directory.path().join("attestation.key");
    fs::write(&key_path, hex::encode(ATTESTATION_KEY)).expect("write the attestation key");
    let key_path = key_path.to_string_lossy().into_owned();
    let source = migration_cluster("migration_import_source", &key_path).await;
    let target = migration_cluster("migration_import_target", &key_path).await;
    let source_client = activated_client(&source).await;
    let target_client = activated_client(&target).await;
    let mapping = seed_source(&source_client).await;
    let migration_id = MigrationId::generate().expect("migration id");

    let (source_link, manifest) =
        export_source(&source_client, &target_client, migration_id, &mapping).await;
    assert_trimmed_range(trimmed_partition(&manifest, 0));
    let zero = trimmed_partition(&manifest, 1);
    assert_eq!(zero.deleted_up_to_offset, 0);
    assert_eq!(zero.retained.chain_start().expect("first offset").0, 1);
    assert_eq!(zero.retained.next_offset().expect("next offset").0, 2);
    expect_zero_coverage(&source_link, zero).await;
    let source_uid = cluster_uid(&source_client).await;
    let import_operation = submit(&target_client, async |request_id, expected_revision| {
        target_client
            .begin_import(&BeginImport {
                request_id,
                expected_revision,
                migration_id,
                generation: GENERATION,
                source_cluster: source_uid,
                manifest: MigrationDigest::from(manifest.digest.0),
                verification_key: MigrationOpening::verification_key(&OPENING_SEED).expect("key"),
            })
            .await
    })
    .await;
    await_phase(
        &target_client,
        import_operation,
        ClusterMigrationPhase::Closed,
    )
    .await;
    let target_link = ClusterLink::new(&target_client, binding(import_operation))
        .await
        .expect("target link");
    let progress_directory = tempfile::tempdir().expect("progress directory");
    let first_chunks = import_everything(
        &source_link,
        &target_link,
        &manifest,
        &mapping,
        progress_directory.path(),
    )
    .await;
    expect_independent_offsets(&target_link, &first_chunks[0]).await;
    expect_resends(
        &target_link,
        &manifest,
        &first_chunks,
        progress_directory.path(),
    )
    .await;

    for node in VOTERS {
        expect_closed_node(&target, usize::from(node), &mapping, &first_chunks[0]).await;
    }
    let source_root = logical_root(&source_link, &manifest.catalog)
        .await
        .expect("source root");
    let target_catalog = read_catalog(&target_link, CatalogSide::Target)
        .await
        .expect("target catalog");
    let target_root = logical_root(&target_link, &target_catalog)
        .await
        .expect("target root");
    assert_eq!(source_root, target_root);
    append_suffix_and_seal(&source_link).await;
    prepare_and_open(
        &source_link,
        &target_link,
        &manifest,
        &mapping,
        progress_directory.path(),
    )
    .await;
    send(&target_client, ALPHA, ORDERS, 0, vec![small_message(15)]).await;
    for (offset, payload) in [(10, "import-14"), (11, "import-15")] {
        let messages = target_link
            .poll(first_chunks[0].key, PollingStrategy::offset(offset), 1)
            .await
            .expect("read transferred suffix and first new append");
        assert_eq!(messages[0].offset.0, offset);
        assert_eq!(messages[0].payload.as_ref(), payload.as_bytes());
    }
    expect_zero_coverage(&target_link, zero).await;
    let messages = target_link
        .poll(zero.key, PollingStrategy::first(), 1)
        .await
        .expect("read the retained message on the opened target");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].offset.0, 1);
    assert_eq!(messages[0].payload.as_ref(), b"import-1");
}

#[tokio::test]
async fn given_a_large_catalog_when_reading_everything_back_should_finish_within_the_pause_budget()
{
    let key_directory = tempfile::tempdir().expect("key directory");
    let key_path = key_directory.path().join("attestation.key");
    fs::write(&key_path, hex::encode(ATTESTATION_KEY)).expect("write the attestation key");
    let key_path = key_path.to_string_lossy().into_owned();
    let source = migration_cluster("migration_readback_large", &key_path).await;
    let client = activated_client(&source).await;
    let options = TopicCreateOptions {
        partitions_count: Some(LARGE_PARTITIONS),
        replication_factor: Some(3),
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    };
    for stream in 0..LARGE_STREAMS {
        let stream_name = format!("large-{stream}");
        client
            .create_stream(&stream_name, &StreamCreateOptions::default())
            .await
            .expect("create a stream");
        for topic in 0..LARGE_TOPICS {
            let topic_name = format!("topic-{topic}");
            client
                .create_topic(&named(&stream_name), &topic_name, &options)
                .await
                .expect("create a topic");
            for partition in 0..LARGE_PARTITIONS {
                let messages = (0..LARGE_MESSAGES).map(small_message).collect();
                send(&client, &stream_name, &topic_name, partition, messages).await;
            }
        }
    }
    let mapping = seed_users(&client).await;
    let migration_id = MigrationId::generate().expect("migration id");
    let target_cluster = ClusterUid::from(0x77);
    let export_operation = submit(&client, async |request_id, expected_revision| {
        client
            .begin_migration(&BeginMigration {
                verifier: Some(
                    MigrationOpening::verification_key(&OPENING_SEED).expect("verification key"),
                ),
                request_id,
                expected_revision,
                migration_id,
                generation: GENERATION,
                target_cluster,
            })
            .await
    })
    .await;
    await_phase(&client, export_operation, ClusterMigrationPhase::Capturing).await;
    let link = ClusterLink::new(&client, binding(export_operation))
        .await
        .expect("source link");
    let identity = TransferIdentity {
        source_cluster: ClusterLifetime(u128::from(cluster_uid(&client).await)),
        target_cluster: ClusterLifetime(u128::from(target_cluster)),
        migration: migration_id,
        generation: PlanGeneration(GENERATION),
        schema: SCHEMA_VERSION,
        features: FeatureSet::FIRST_PROFILE,
    };
    let manifest = export_manifest(&link, identity, &mapping)
        .await
        .expect("export the manifest");
    let partitions = manifest.partitions.len();
    assert_eq!(
        partitions,
        (LARGE_STREAMS * LARGE_TOPICS * LARGE_PARTITIONS) as usize
    );
    let started = Instant::now();
    let root = logical_root(&link, &manifest.catalog)
        .await
        .expect("full readback");
    let elapsed = started.elapsed();
    eprintln!(
        "Full readback of {partitions} partitions and {} messages took {} ms",
        partitions * LARGE_MESSAGES as usize,
        elapsed.as_millis()
    );
    assert!(elapsed < PAUSE_BUDGET, "readback took {elapsed:?}");
    assert_eq!(
        logical_root(&link, &manifest.catalog)
            .await
            .expect("second readback"),
        root
    );
}

async fn expect_independent_offsets(target_link: &ClusterLink<'_>, first: &MessageChunk) {
    let transferred = target_link
        .stored_offsets(first.key)
        .await
        .expect("offset tables");
    let external = transferred
        .external_groups
        .first()
        .expect("external group offset");
    assert_eq!(external.offset, 42);
    assert!(
        transferred
            .groups
            .iter()
            .any(|entry| entry.id == external.id && entry.offset == 6)
    );
    assert!(
        transferred
            .consumers
            .iter()
            .any(|entry| entry.id == 7 && entry.offset == 4)
    );
}

async fn append_suffix_and_seal(source: &ClusterLink<'_>) {
    let source_client = source.client();
    let export_operation = source.binding().operation_id;
    send(source_client, ALPHA, ORDERS, 0, vec![small_message(14)]).await;
    submit(source_client, async |request_id, expected_revision| {
        source_client
            .seal_migration(&SealMigration {
                deadline_us: None,
                request_id,
                expected_revision,
                operation_id: export_operation,
            })
            .await
    })
    .await;
    await_phase(
        source_client,
        export_operation,
        ClusterMigrationPhase::Sealed,
    )
    .await;
}

async fn prepare_and_open(
    source_link: &ClusterLink<'_>,
    target_link: &ClusterLink<'_>,
    manifest: &Manifest,
    mapping: &UserMapping,
    progress_directory: &Path,
) {
    let target_client = target_link.client();
    let import_operation = target_link.binding().operation_id;
    let mut resumed = Importer::open(
        target_link,
        manifest,
        progress_directory.join("import-progress.json"),
    )
    .expect("resume at final manifest");
    let final_manifest = resumed
        .finish_transfer(source_link, mapping)
        .await
        .expect("finish");
    let mut changed = final_manifest.clone();
    changed.partitions[0].offsets.0[0] ^= 1;
    assert!(resumed.verify_transfer(&changed).await.is_err());
    let root = resumed
        .verify_transfer(&final_manifest)
        .await
        .expect("verify final manifest");
    assert_eq!(root, final_manifest.root);
    submit(target_client, async |request_id, expected_revision| {
        target_client
            .prepare_import(&PrepareImport {
                request_id,
                expected_revision,
                operation_id: import_operation,
                target_root: MigrationDigest::from(root.0),
            })
            .await
    })
    .await;
    await_phase(
        target_client,
        import_operation,
        ClusterMigrationPhase::Prepared,
    )
    .await;
    let progress = progress_directory.join("import-progress.json");
    fs::write(&progress, [0xffu8; 80]).expect("damage copy progress after Finish");
    let fenced = || target_link.verify_fenced(manifest, &final_manifest);
    assert_eq!(fenced().await.expect("durable fences"), root);
    fs::remove_file(progress).expect("remove copy progress");
    assert_eq!(
        fenced().await.expect("idempotent fences and readback"),
        root
    );
    let opening = MigrationOpening {
        migration_id: manifest.identity.migration,
        generation: manifest.identity.generation.0,
        source_cluster: manifest.identity.source_cluster.0.into(),
        target_cluster: manifest.identity.target_cluster.0.into(),
        manifest: manifest.digest.0.into(),
        operation_id: import_operation,
        target_root: root.0.into(),
        fence_root: final_manifest
            .fence_root()
            .expect("signed partition ranges"),
        evidence: final_manifest.digest.0.into(),
    };
    submit(target_client, async |request_id, expected_revision| {
        target_client
            .open_import(&OpenImport {
                request_id,
                expected_revision,
                operation_id: import_operation,
                evidence: opening.evidence,
                signature: opening.sign(&OPENING_SEED).expect("sign"),
            })
            .await
    })
    .await;
    await_phase(
        target_client,
        import_operation,
        ClusterMigrationPhase::Opened,
    )
    .await;
    let external = target_client
        .get_consumer_offset(
            &Consumer::external_group(named("group-a")),
            &named(ALPHA),
            &named(ORDERS),
            Some(0),
        )
        .await
        .expect("external group fetch")
        .expect("imported external position");
    assert_eq!(external.stored_offset, 42);
    assert!(matches!(
        resumed.install_catalog(mapping).await,
        Err(TransferError::Client(_))
    ));
}

/// Capture the manifest while application writes are still accepted.
async fn export_source<'c>(
    source_client: &'c IggyClient,
    target_client: &IggyClient,
    migration_id: MigrationId,
    mapping: &UserMapping,
) -> (ClusterLink<'c>, Manifest) {
    let source_uid = cluster_uid(source_client).await;
    let target_uid = cluster_uid(target_client).await;
    let export_operation = submit(source_client, async |request_id, expected_revision| {
        source_client
            .begin_migration(&BeginMigration {
                verifier: Some(
                    MigrationOpening::verification_key(&OPENING_SEED).expect("verification key"),
                ),
                request_id,
                expected_revision,
                migration_id,
                generation: GENERATION,
                target_cluster: target_uid,
            })
            .await
    })
    .await;
    await_phase(
        source_client,
        export_operation,
        ClusterMigrationPhase::Capturing,
    )
    .await;
    let source_link = ClusterLink::new(source_client, binding(export_operation))
        .await
        .expect("source link");
    let identity = TransferIdentity {
        source_cluster: ClusterLifetime(u128::from(source_uid)),
        target_cluster: ClusterLifetime(u128::from(target_uid)),
        migration: migration_id,
        generation: PlanGeneration(GENERATION),
        schema: SCHEMA_VERSION,
        features: FeatureSet::FIRST_PROFILE,
    };
    let manifest = export_manifest(&source_link, identity, mapping)
        .await
        .expect("export the manifest");
    (source_link, manifest)
}

/// Install the catalog twice, then every chunk and offsets record of each
/// partition, and return the first chunk of every written partition.
async fn import_everything(
    source_link: &ClusterLink<'_>,
    target_link: &ClusterLink<'_>,
    manifest: &Manifest,
    mapping: &UserMapping,
    progress_directory: &Path,
) -> Vec<MessageChunk> {
    let progress = progress_directory.join("import-progress.json");
    let mut importer = Importer::open(target_link, manifest, progress).expect("open the importer");
    importer
        .install_catalog(mapping)
        .await
        .expect("install the catalog");
    importer
        .install_catalog(mapping)
        .await
        .expect("a repeated catalog install changes nothing");
    let mut first_chunks = Vec::new();
    for descriptor in &manifest.partitions {
        let mut export =
            PartitionExport::new(source_link, manifest, descriptor.key).expect("export");
        let mut previous = genesis(manifest.digest, descriptor.key);
        let mut ordinal = 0;
        while let Some(page) = export.next_chunk().await.expect("read a page") {
            // Resume will read native poll pages. A saved chunk may end inside one.
            for messages in page.messages.chunks(2) {
                let chunk = MessageChunk::new(
                    manifest.digest,
                    descriptor.key,
                    ordinal,
                    previous,
                    messages.to_vec(),
                )
                .expect("split page");
                assert_eq!(
                    importer.import_chunk(&chunk).await.expect("import a chunk"),
                    ChunkVerdict::Appended
                );
                previous = chunk.digest();
                if ordinal == 0 {
                    first_chunks.push(chunk);
                }
                ordinal += 1;
            }
        }
        let offsets = export_offsets(source_link, manifest, descriptor.key)
            .await
            .expect("export offsets");
        importer
            .import_offsets(&offsets)
            .await
            .expect("import offsets");
    }
    first_chunks
}

/// A resumed importer skips what its progress holds, an exact resend
/// appends nothing, and another payload at an imported offset is refused.
async fn expect_resends(
    target_link: &ClusterLink<'_>,
    manifest: &Manifest,
    first_chunks: &[MessageChunk],
    progress_directory: &Path,
) {
    let mut resumed = Importer::open(
        target_link,
        manifest,
        progress_directory.join("import-progress.json"),
    )
    .expect("resume the importer");
    let mut fresh = Importer::open(
        target_link,
        manifest,
        progress_directory.join("fresh-progress.json"),
    )
    .expect("open a fresh importer");
    for chunk in first_chunks {
        assert_eq!(
            resumed
                .import_chunk(chunk)
                .await
                .expect("resume skips a chunk"),
            ChunkVerdict::Duplicate
        );
        assert_eq!(
            fresh
                .import_chunk(chunk)
                .await
                .expect("an exact resend appends nothing"),
            ChunkVerdict::Appended
        );
    }
    let mut conflicting = Importer::open(
        target_link,
        manifest,
        progress_directory.join("conflicting-progress.json"),
    )
    .expect("open a conflicting importer");
    let altered = altered_chunk(manifest, &first_chunks[0]);
    assert!(matches!(
        conflicting.import_chunk(&altered).await,
        Err(TransferError::Client(IggyError::ClusterRequestMismatch))
    ));
}

/// Shows on `node` of the closed target that an imported user logs in with
/// the provisioned password and is refused every application request, that
/// root cannot write either, and that root reads what the import wrote.
async fn expect_closed_node(
    target: &TestHarness,
    node: usize,
    mapping: &UserMapping,
    first_chunk: &MessageChunk,
) {
    let key = first_chunk.key;
    let alice = mapping.get("alice").expect("alice is mapped");
    let user = target.all_servers()[node]
        .tcp_client()
        .expect("tcp client")
        .connect()
        .await
        .expect("connect");
    user.login_user(&alice.username, &alice.password)
        .await
        .expect("an imported user logs in with the provisioned password");
    let stream = Identifier::numeric(key.stream.0).expect("stream");
    let topic = Identifier::numeric(key.topic.0).expect("topic");
    let consumer = Consumer::new(Identifier::numeric(1).expect("consumer"));
    assert_eq!(
        user.create_stream("import-refused", &StreamCreateOptions::default())
            .await
            .expect_err("a closed import refuses a catalog change"),
        IggyError::ClusterImportClosed
    );
    assert_eq!(
        try_send(&user, &stream, &topic, key.partition.0).await,
        Err(IggyError::ClusterImportClosed)
    );
    assert_eq!(
        user.poll_messages(
            &stream,
            &topic,
            key.partition.0,
            &consumer,
            &PollingStrategy::first(),
            PollOptions::default(),
        )
        .await
        .map(|polled| polled.messages.len()),
        Err(IggyError::ClusterImportClosed)
    );
    assert_eq!(
        user.store_consumer_offset(&consumer, &stream, &topic, Some(key.partition.0), 0)
            .await,
        Err(IggyError::ClusterImportClosed)
    );

    expect_closed_http(
        target,
        node,
        alice,
        &stream,
        &topic,
        &consumer,
        key.partition.0,
    )
    .await;
    let root = target
        .root_client_for_node(node)
        .await
        .expect("root client");
    expect_closed_root(&root, &stream, &topic, &consumer, first_chunk).await;
}

async fn expect_closed_root(
    root: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    first_chunk: &MessageChunk,
) {
    let partition = first_chunk.key.partition.0;
    assert_eq!(
        try_send(root, stream, topic, partition).await,
        Err(IggyError::ClusterImportClosed)
    );
    assert_eq!(
        root.create_stream("ordinary-root-write", &StreamCreateOptions::default())
            .await
            .expect_err("root ordinary writes cannot enter the import"),
        IggyError::ClusterImportClosed
    );
    assert_eq!(
        root.poll_messages(
            stream,
            topic,
            partition,
            consumer,
            &PollingStrategy::first(),
            PollOptions {
                commit: CommitPolicy::OnRead,
                ..PollOptions::default()
            },
        )
        .await
        .map(|messages| messages.messages.len()),
        Err(IggyError::ClusterImportClosed)
    );
    let polled = root
        .poll_messages(
            stream,
            topic,
            partition,
            consumer,
            &PollingStrategy::first(),
            PollOptions::default(),
        )
        .await
        .expect("root reads the imported messages");
    let first = &first_chunk.messages[0];
    assert_eq!(
        polled
            .messages
            .first()
            .map(|message| (message.header.offset, message.payload.to_vec())),
        Some((first.offset.0, first.payload.to_vec()))
    );
}

async fn expect_closed_http(
    target: &TestHarness,
    node: usize,
    alice: &TargetUser,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    partition_id: u32,
) {
    let http = target.all_servers()[node]
        .http_client()
        .expect("http client")
        .connect()
        .await
        .expect("connect");
    http.login_user(&alice.username, &alice.password)
        .await
        .expect("HTTP login");
    assert_eq!(
        http.poll_messages(
            stream,
            topic,
            partition_id,
            consumer,
            &PollingStrategy::first(),
            PollOptions::default()
        )
        .await
        .map(|messages| messages.messages.len()),
        Err(IggyError::ClusterImportClosed)
    );
    let partition = Some(partition_id);
    assert_eq!(
        http.get_consumer_offset(consumer, stream, topic, partition)
            .await
            .map(|offset| offset.is_some()),
        Err(IggyError::ClusterImportClosed)
    );
    assert_eq!(
        http.store_consumer_offset(consumer, stream, topic, partition, 1)
            .await,
        Err(IggyError::ClusterImportClosed)
    );
    assert_eq!(
        http.delete_consumer_offset(consumer, stream, topic, partition)
            .await,
        Err(IggyError::ClusterImportClosed)
    );
}

/// The source with sparse stream ids, a trimmed partition, consumer groups
/// whose highest one was deleted, stored offsets and users, and the mapping
/// of its users to the target.
async fn seed_source(client: &IggyClient) -> UserMapping {
    seed_catalog(client).await;
    seed_offsets(client).await;
    trim(client, 0, 8).await;
    trim(client, 1, 1).await;
    seed_users(client).await
}

/// Two streams around a deleted one, orders with two partitions, the
/// trimmed topic with small segments, and their messages.
async fn seed_catalog(client: &IggyClient) {
    let durable = TopicCreateOptions {
        replication_factor: Some(3),
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    };
    for name in [ALPHA, GAP, GAMMA] {
        client
            .create_stream(name, &StreamCreateOptions::default())
            .await
            .expect("create a stream");
    }
    client
        .delete_stream(&named(GAP))
        .await
        .expect("delete the middle stream");
    client
        .create_topic(
            &named(ALPHA),
            ORDERS,
            &TopicCreateOptions {
                partitions_count: Some(2),
                ..durable.clone()
            },
        )
        .await
        .expect("create orders");
    client
        .create_topic(
            &named(GAMMA),
            TRIMMED,
            &TopicCreateOptions {
                partitions_count: Some(2),
                segment_size: Some(IggyByteSize::from(SEGMENT_BYTES as u64)),
                messages_required_to_save: Some(1),
                ..durable
            },
        )
        .await
        .expect("create trimmed");
    send(
        client,
        ALPHA,
        ORDERS,
        0,
        (0..10).map(small_message).collect(),
    )
    .await;
    send(
        client,
        ALPHA,
        ORDERS,
        1,
        (10..13).map(small_message).collect(),
    )
    .await;
    for index in 0..12 {
        send(client, GAMMA, TRIMMED, 0, vec![large_message(index)]).await;
    }
    // One record fills the first segment, so deleting one segment removes only offset 0.
    let first = IggyMessage::from(vec![0; SEGMENT_BYTES]);
    send(client, GAMMA, TRIMMED, 1, vec![first]).await;
    send(client, GAMMA, TRIMMED, 1, vec![small_message(1)]).await;
}

/// Consumer groups whose highest one was deleted, and offsets of single
/// consumers and of a group.
async fn seed_offsets(client: &IggyClient) {
    let (orders_stream, orders_topic) = (named(ALPHA), named(ORDERS));
    for name in ["group-a", "group-b", "group-c"] {
        client
            .create_consumer_group(&orders_stream, &orders_topic, name)
            .await
            .expect("create a group");
    }
    client
        .delete_consumer_group(&orders_stream, &orders_topic, &named("group-c"))
        .await
        .expect("delete the highest group");
    store(client, Consumer::new(numeric(7)), ALPHA, ORDERS, 0, 4).await;
    store(
        client,
        Consumer::external_group(named("group-a")),
        ALPHA,
        ORDERS,
        0,
        42,
    )
    .await;
    store(client, Consumer::new(numeric(9)), ALPHA, ORDERS, 1, 1).await;
    let group = named("group-a");
    client
        .join_consumer_group(&orders_stream, &orders_topic, &group)
        .await
        .expect("join group-a");
    let _: ConsumerGroupDetails = wait_for_consumer_group_assignment(
        client,
        &orders_stream,
        &orders_topic,
        &group,
        1,
        MOVE_BUDGET,
    )
    .await;
    store(client, Consumer::group(group.clone()), ALPHA, ORDERS, 0, 6).await;
    client
        .leave_consumer_group(&orders_stream, &orders_topic, &group)
        .await
        .expect("leave group-a");
}

/// Users with a deleted one between them, and the mapping of the source's
/// users to the target.
async fn seed_users(client: &IggyClient) -> UserMapping {
    let alice_permissions = Permissions {
        global: GlobalPermissions {
            manage_streams: true,
            read_streams: true,
            manage_topics: true,
            read_topics: true,
            poll_messages: true,
            send_messages: true,
            ..GlobalPermissions::default()
        },
        streams: None,
    };
    for (name, status, permissions) in [
        ("alice", UserStatus::Active, Some(alice_permissions)),
        ("bob", UserStatus::Active, None),
        ("carol", UserStatus::Inactive, None),
    ] {
        client
            .create_user(
                name,
                "source-password",
                status,
                permissions,
                &UserCreateOptions::default(),
            )
            .await
            .expect("create a user");
    }
    client.delete_user(&named("bob")).await.expect("delete bob");
    let mut mapping = BTreeMap::from([(
        DEFAULT_ROOT_USERNAME.to_owned(),
        TargetUser {
            id: SOURCE_ROOT_TARGET_ID,
            username: "source-root".to_owned(),
            password: "source-root-target-password".to_owned(),
        },
    )]);
    for name in ["alice", "carol"] {
        let id = client
            .get_user(&named(name))
            .await
            .expect("read a user")
            .expect("the user exists")
            .id;
        let _: Option<TargetUser> = mapping.insert(
            name.to_owned(),
            TargetUser {
                id,
                username: name.to_owned(),
                password: format!("{name}-target-password"),
            },
        );
    }
    mapping
}

/// Delete the oldest segment of the trimmed partition below a stored
/// consumer offset and wait until a poll starts above offset zero.
async fn trim(client: &IggyClient, partition: u32, consumer_offset: u64) {
    store(
        client,
        Consumer::new(numeric(3)),
        GAMMA,
        TRIMMED,
        partition,
        consumer_offset,
    )
    .await;
    client
        .delete_segments(&named(GAMMA), &named(TRIMMED), partition, 1)
        .await
        .expect("delete the oldest segment");
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let polled = client
            .poll_messages(
                &named(GAMMA),
                &named(TRIMMED),
                partition,
                &Consumer::new(numeric(1)),
                &PollingStrategy::first(),
                PollOptions::default(),
            )
            .await
            .expect("poll the trimmed partition");
        if polled
            .messages
            .first()
            .is_some_and(|message| message.header.offset > 0)
        {
            return;
        }
        assert!(Instant::now() < deadline, "the oldest segment must go");
        sleep(POLL_INTERVAL).await;
    }
}

async fn migration_cluster(name: &str, key_path: &str) -> TestHarness {
    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "migration-import-test-secret-0123456789abcdef".to_owned(),
        ),
        (
            "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE".to_owned(),
            key_path.to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .test_name(name)
        .cluster_nodes(VOTERS.len())
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .expect("migration harness");
    harness.start().await.expect("start the voters");
    harness
}

/// A root client of the metadata primary once every voter bound its disk
/// and the release is active.
async fn cluster_uid(client: &IggyClient) -> ClusterUid {
    client
        .get_cluster_identity()
        .await
        .expect("cluster identity")
        .cluster_uid
        .expect("a serving cluster has a uid")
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

async fn await_phase(client: &IggyClient, operation_id: u64, phase: ClusterMigrationPhase) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await;
        let reached = operation.as_ref().is_ok_and(|operation| {
            operation
                .migration
                .is_some_and(|status| status.phase == phase)
        });
        if reached {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "migration {operation_id} did not reach {phase}: {operation:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn send(
    client: &IggyClient,
    stream: &str,
    topic: &str,
    partition_id: u32,
    mut messages: Vec<IggyMessage>,
) {
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        match client
            .send_messages(
                &named(stream),
                &named(topic),
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
        {
            Ok(_) => return,
            Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                sleep(POLL_INTERVAL).await;
            }
            Err(error) => panic!("send to {stream}/{topic}/{partition_id}: {error}"),
        }
    }
}

async fn store(
    client: &IggyClient,
    consumer: Consumer,
    stream: &str,
    topic: &str,
    partition_id: u32,
    offset: u64,
) {
    client
        .store_consumer_offset(
            &consumer,
            &named(stream),
            &named(topic),
            Some(partition_id),
            offset,
        )
        .await
        .expect("store an offset");
}

async fn try_send(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) -> Result<(), IggyError> {
    let mut messages = vec![small_message(99)];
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

fn small_message(index: u32) -> IggyMessage {
    let headers = BTreeMap::from([(
        HeaderKey::try_from("index").expect("header key"),
        HeaderValue::from(u64::from(index)),
    )]);
    IggyMessage::builder()
        .id(u128::from(index) + 1_000)
        .payload(Bytes::from(format!("import-{index}")))
        .user_headers(headers)
        .build()
        .expect("message")
}

fn large_message(index: u32) -> IggyMessage {
    IggyMessage::builder()
        .id(u128::from(index) + 2_000)
        .payload(Bytes::from(vec![
            u8::try_from(index).expect("small index");
            LARGE_PAYLOAD_BYTES
        ]))
        .build()
        .expect("message")
}

/// The first chunk of a partition with one payload changed.
fn altered_chunk(manifest: &Manifest, chunk: &MessageChunk) -> MessageChunk {
    let mut messages = chunk.messages.clone();
    let mut changed = messages[0].payload.to_vec();
    changed.push(b'!');
    messages[0].payload = changed.into();
    MessageChunk::new(
        manifest.digest,
        chunk.key,
        0,
        genesis(manifest.digest, chunk.key),
        messages,
    )
    .expect("an altered chunk")
}

// ReadEnd alone can report the physical start even if a voter cannot cover the metadata floor.
async fn expect_zero_coverage(link: &ClusterLink<'_>, descriptor: &PartitionDescriptor) {
    let key = descriptor.key;
    let request = ImportPartitionRequest {
        operation_id: link.binding().operation_id,
        generation: link.binding().generation.0,
        stream_id: key.stream.0,
        topic_id: key.topic.0,
        partition_id: key.partition.0,
        step: WireImportPartitionStep::ReadLocalRange,
    }
    .to_bytes();
    for voter in VOTERS {
        let bytes = link
            .client()
            .send_binary_request_to_replica_with_deadline(
                IMPORT_PARTITION_CODE,
                request.clone(),
                voter,
                (Instant::now() + MOVE_BUDGET).into_std(),
            )
            .await
            .unwrap_or_else(|error| panic!("read local range on voter {voter}: {error}"));
        assert_eq!(
            ImportPartitionResponse::decode_from(&bytes).expect("local range"),
            ImportPartitionResponse::End {
                start_offset: 1,
                next_offset: 2,
                deleted_up_to_offset: 0,
            },
            "local range on voter {voter}"
        );
    }
}

fn assert_trimmed_range(trimmed: &PartitionDescriptor) {
    let RetainedRange::Messages(interval) = trimmed.retained else {
        panic!("the trimmed partition keeps its newer segments");
    };
    assert!(trimmed.deleted_up_to_offset > 0);
    assert_eq!(interval.first.0, trimmed.deleted_up_to_offset + 1);
}

fn trimmed_partition(manifest: &Manifest, partition: u32) -> &PartitionDescriptor {
    let gamma = manifest
        .catalog
        .streams
        .iter()
        .find(|stream| stream.name == GAMMA)
        .expect("gamma is exported");
    manifest
        .partitions
        .iter()
        .find(|descriptor| {
            descriptor.key.stream == gamma.id && descriptor.key.partition.0 == partition
        })
        .expect("the trimmed partition is exported")
}

const fn binding(operation_id: u64) -> MigrationBinding {
    MigrationBinding {
        operation_id,
        generation: PlanGeneration(GENERATION),
    }
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("name")
}

fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("id")
}
