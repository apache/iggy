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

use super::admission::{
    FIRST_CLIENT, metadata_capped_over, primary_with_clients, users_holding_token,
};
use super::placement::placement_request;
use super::topic_options::prepare_topic_with;
use super::*;
use crate::impls::metadata::placement_admission::pending_headers;
use iggy_binary_protocol::ConsensusHeader;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ManageClusterResolvedRequest, WireImportCatalog, WireImportStep,
    WireImportUsers,
};

#[test]
fn given_create_user_when_building_prepare_should_not_store_body_hash_as_request_identifier() {
    let body = CreateUserRequest {
        username: WireName::new("alice").expect("valid username"),
        password: "guessable-password".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    }
    .to_bytes();
    let client =
        RequestHeader::for_request(CREATE_USER_CODE, 7, 1, 3, &body).expect("request header");
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let routed = RoutedRequestHeader {
        request_checksum: client.request_checksum,
        ..RoutedRequestHeader::default()
    };
    let prepare = build_prepare_message(&consensus, &routed, Operation::CreateUser, &body);
    assert_ne!(prepare.header().request_checksum, 0);
    assert_eq!(prepare.header().request_checksum, client.request_checksum);
    assert_ne!(
        prepare.header().request_checksum,
        u128::from(iggy_common::calculate_checksum(&body))
    );
}

#[test]
fn given_a_grown_metadata_group_when_admitting_a_membership_change_should_name_the_configured_roster()
 {
    let consensus = VsrConsensus::with_members(
        1,
        0,
        consensus::ReplicaSet::new(&[0, 1, 2, 3, 4]).expect("members"),
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        consensus::ConsensusClock::system(),
    );
    consensus.init();
    let metadata: IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> =
        IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(1, 0, [0x5a; 32], register_reply(1, 1))
        .expect("register");
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    metadata.set_static_roster(3);
    let request = ManageClusterRequest {
        request_id: 4,
        expected_revision: 10,
        action: WireClusterAction::CancelAdmission { operation_id: 12 },
    };

    let prepare = metadata
        .prepare_request(pat_request(
            1,
            1,
            Operation::ManageCluster,
            &request.to_bytes(),
        ))
        .expect("a membership change prepares");

    assert_eq!(
        ManageClusterResolvedRequest::decode_from(prepare.body())
            .expect("resolved")
            .static_roster,
        0b111
    );
}

#[test]
fn given_no_manage_servers_when_preparing_cluster_actions_should_deny_before_checking_state() {
    let metadata = placement_metadata();
    metadata
        .client_table
        .borrow_mut()
        .commit_register(4, 42, [0x5a; 32], register_reply(4, 1))
        .unwrap();
    metadata.set_pinned_slots(Some(0b111));
    let pending = metadata
        .prepare_request(placement_request(1, "pending", 1))
        .unwrap();
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &pending);
    for action in [
        WireClusterAction::MovePartition(WireMovePartition {
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            target_nodes: vec![0, 1, 3],
            primary_node: 3,
        }),
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
        WireClusterAction::CancelAdmission { operation_id: 12 },
    ] {
        let request = ManageClusterRequest {
            request_id: 4,
            expected_revision: 10,
            action,
        };
        let result = metadata.prepare_request(pat_request(
            4,
            1,
            Operation::ManageCluster,
            &request.to_bytes(),
        ));
        assert!(
            matches!(result, Err(IggyError::Unauthorized)),
            "{:?} returned {:?}",
            request.action,
            result.err()
        );
    }
}

#[test]
fn given_an_import_when_preparing_should_enforce_root_before_catalog_decoding() {
    let metadata = placement_metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    metadata
        .client_table
        .borrow_mut()
        .commit_register(4, 42, [0x5a; 32], register_reply(4, 1))
        .unwrap();
    let request = ManageClusterRequest {
        request_id: 4,
        expected_revision: 10,
        action: WireClusterAction::ImportCatalog(WireImportCatalog {
            operation_id: 1,
            generation: 1,
            step: WireImportStep::Users(WireImportUsers { users: Vec::new() }),
        }),
    }
    .to_bytes();
    for body in [request.as_ref(), &request[..request.len() - 1]] {
        let denied = metadata.prepare_request(pat_request(4, 1, Operation::ManageCluster, body));
        assert_eq!(denied.err(), Some(IggyError::Unauthorized));
    }
    let invalid = metadata.prepare_request(pat_request(
        1,
        1,
        Operation::ManageCluster,
        &request[..request.len() - 1],
    ));
    assert_eq!(invalid.err(), Some(IggyError::InvalidCommand));
}

#[test]
fn given_pinned_voter_certificates_when_promoting_an_unpinned_slot_should_refuse() {
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata: IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> =
        IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(1, 0, [0x5a; 32], register_reply(1, 1))
        .expect("register");
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    metadata.set_pinned_slots(Some(0b1_0111));
    let promote = |request_id: u64, nodes: Vec<u8>| {
        let request = ManageClusterRequest {
            request_id: u128::from(request_id),
            expected_revision: 10,
            action: WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                nodes,
                primary_node: 0,
            }),
        };
        metadata.prepare_request(pat_request(
            1,
            request_id,
            Operation::ManageCluster,
            &request.to_bytes(),
        ))
    };

    assert!(matches!(
        promote(1, vec![3, 4]),
        Err(IggyError::ClusterVoterCertificateUnpinned)
    ));
    assert!(promote(2, vec![4]).is_ok(), "slot 4 has a pin");
}

#[test]
fn given_a_membership_change_when_resolving_should_keep_the_request_and_name_the_static_roster() {
    let request = ManageClusterRequest {
        request_id: 4,
        expected_revision: 10,
        action: WireClusterAction::CancelAdmission { operation_id: 12 },
    };

    let resolved = resolve_manage_cluster(request.clone(), 3);

    assert_eq!(
        resolved,
        ManageClusterResolvedRequest {
            static_roster: 0b111,
            request,
        }
    );
    assert_eq!(
        resolve_manage_cluster(resolved.request, 1).static_roster,
        0b1
    );
}

#[test]
fn given_a_partition_move_when_resolving_should_keep_the_request_through_the_resolved_bytes() {
    let request = ManageClusterRequest {
        request_id: 5,
        expected_revision: 11,
        action: WireClusterAction::MovePartition(WireMovePartition {
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            target_nodes: vec![0, 1, 3],
            primary_node: 3,
        }),
    };

    let resolved = resolve_manage_cluster(request.clone(), 3);
    let decoded = ManageClusterResolvedRequest::decode_from(&resolved.to_bytes()).unwrap();

    assert_eq!(
        decoded,
        ManageClusterResolvedRequest {
            static_roster: 0b111,
            request,
        }
    );
}

#[test]
fn given_topic_patch_when_resolving_should_extract_name_and_resolve_reset_defaults() {
    let patch = TopicUpdateOptions {
        name: Some("renamed".to_owned()),
        message_expiry: Some(IggyExpiry::from(9_000_000u64)),
        reset: BTreeSet::from([OptionKey::MaxTopicSize]),
        ..TopicUpdateOptions::default()
    }
    .to_patch()
    .unwrap();
    let request = UpdateResourceRequest {
        target: ResourceTarget::Topic {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::named("orders").unwrap(),
        },
        reset: patch.reset,
        options: patch.set,
    };

    let (operation, body) = resolve_update_resource(&request, false).unwrap();

    assert_eq!(operation, Operation::UpdateTopicResolved);
    let resolved = UpdateTopicResolvedRequest::decode_from(&body).unwrap();
    let mut explicit = ResourceOptions::new();
    explicit.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(IggyExpiry::from(9_000_000u64).encode().unwrap()),
    );
    let mut derived = ResourceOptions::new();
    derived.insert(
        HeaderKey::from(OptionKey::MaxTopicSize),
        OptionValue::derived(
            OptionKey::MaxTopicSize
                .descriptor()
                .default_value()
                .unwrap()
                .unwrap(),
        ),
    );
    assert_eq!(
        resolved,
        UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::named("orders").unwrap(),
            name: Some(WireName::new("renamed").unwrap()),
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: resource_options_to_wire(&derived, OptionsProvenance::All).unwrap(),
        }
    );
}

#[test]
fn given_default_sentinel_when_resolving_patch_should_leave_the_key_unchanged() {
    let patch = TopicUpdateOptions {
        name: Some("renamed".to_owned()),
        raw: BTreeMap::from([(
            OptionKey::MessageExpiry.to_string(),
            "server_default".to_owned(),
        )]),
        ..TopicUpdateOptions::default()
    }
    .to_patch()
    .unwrap();
    let request = UpdateResourceRequest {
        target: ResourceTarget::Topic {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(2),
        },
        reset: patch.reset,
        options: patch.set,
    };

    let (_, body) = resolve_update_resource(&request, false).unwrap();

    let resolved = UpdateTopicResolvedRequest::decode_from(&body).unwrap();
    assert_eq!(resolved.name, Some(WireName::new("renamed").unwrap()));
    assert!(resolved.explicit_options.is_empty());
    assert!(resolved.derived_options.is_empty());
}

#[test]
fn given_create_only_or_foreign_key_when_resolving_patch_should_refuse_before_replication() {
    let topic = ResourceTarget::Topic {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
    };
    let stream = ResourceTarget::Stream {
        stream_id: WireIdentifier::numeric(1),
    };
    let raw = |key: OptionKey, value: &str| TopicUpdateOptions {
        raw: BTreeMap::from([(key.to_string(), value.to_owned())]),
        ..TopicUpdateOptions::default()
    };
    let cases = [
        (
            topic.clone(),
            raw(OptionKey::PartitionResizePolicy, "fixed"),
            IggyError::OptionNotUpdatable(OptionKey::PartitionResizePolicy.to_string()),
        ),
        (
            topic,
            raw(OptionKey::EncryptionKeySource, "stream"),
            IggyError::UnsupportedOptionKey(OptionKey::EncryptionKeySource.to_string()),
        ),
        (
            stream,
            raw(OptionKey::MessageExpiry, "1000"),
            IggyError::UnsupportedOptionKey(OptionKey::MessageExpiry.to_string()),
        ),
    ];
    for (target, options, expected) in cases {
        let patch = options.to_patch().unwrap();
        let request = UpdateResourceRequest {
            target,
            reset: patch.reset,
            options: patch.set,
        };
        assert_eq!(
            resolve_update_resource(&request, false)
                .unwrap_err()
                .as_code(),
            expected.as_code()
        );
    }
}

#[test]
fn given_user_patch_when_resolving_should_carry_username_and_status_columns() {
    let patch = UserUpdateOptions {
        username: Some("alicia".to_owned()),
        status: Some(UserStatus::Inactive),
        ..UserUpdateOptions::default()
    }
    .to_patch()
    .unwrap();
    let request = UpdateResourceRequest {
        target: ResourceTarget::User {
            user_id: WireIdentifier::numeric(3),
        },
        reset: patch.reset,
        options: patch.set,
    };

    let (operation, body) = resolve_update_resource(&request, false).unwrap();

    assert_eq!(operation, Operation::UpdateUserResolved);
    assert_eq!(
        UpdateUserResolvedRequest::decode_from(&body).unwrap(),
        UpdateUserResolvedRequest {
            user_id: WireIdentifier::numeric(3),
            username: Some(WireName::new("alicia").unwrap()),
            status: Some(UserStatus::Inactive.as_code()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
    );
}

/// The self-ack of a prepare leaves once, right after its append. When it
/// is lost, only the repair sweep re-acks the durable op, or it never
/// reaches its quorum and pins every later commit.
#[compio::test]
async fn given_a_lost_self_ack_when_repairing_should_commit_the_durable_op() {
    let dir = tempfile::tempdir().unwrap();
    let (md, _jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    md.on_replicate(primary_prepare(&md, 1)).await;
    let mut lost = Vec::new();
    consensus.drain_loopback_into(&mut lost);
    assert_eq!(lost.len(), 1, "the append emits one self-ack");

    md.repair_primary_self_acks().await;

    assert_eq!((consensus.commit_max(), consensus.commit_min()), (1, 1));
}

/// A primary that waits for a state transfer leaves its stranded commits
/// alone, since the transfer replaces the state they would apply to.
#[compio::test]
async fn given_a_transferring_primary_when_resuming_stranded_commits_should_wait_for_the_transfer_to_end()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, _jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    md.on_replicate(primary_prepare(&md, 1)).await;
    consensus.advance_commit_max(1);
    consensus.begin_state_transfer_await();

    md.resume_stranded_commits().await;
    assert_eq!(consensus.commit_min(), 0, "applied during the transfer");

    consensus.set_state_transfer_stage(StateTransferStage::Idle);
    md.resume_stranded_commits().await;
    assert_eq!(consensus.commit_min(), 1);
}

/// The WAL read of a missing summary awaits, and each check after it must
/// hold for the summary to come back. Every row breaks one of them: the
/// entry's body is damaged, a commit lands, or the create is unwound.
#[compio::test]
async fn given_a_wal_entry_that_fails_a_recheck_when_refreshing_placement_should_not_restore_its_summary()
 {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Broken {
        Nothing,
        BodyIntegrity,
        CaughtUp,
        InPipeline,
    }
    const NAME: &str = "inherited";
    for broken in [
        Broken::Nothing,
        Broken::BodyIntegrity,
        Broken::CaughtUp,
        Broken::InPipeline,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut metadata = placement_metadata();
        metadata.journal = Some(
            PrepareJournal::open(&directory.path().join("journal.wal"), 0)
                .await
                .unwrap(),
        );
        let inherited = placement_metadata()
            .prepare_request(placement_request(1, NAME, 2))
            .unwrap();
        let assigned = PersistedCreateTopicRequest::decode_from(inherited.body())
            .unwrap()
            .partitions
            .iter()
            .map(|partition| partition.consensus_group_id)
            .max()
            .unwrap();
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.pipeline_message(PlaneKind::Metadata, &inherited);
        let mut journaled = inherited.clone();
        if broken == Broken::BodyIntegrity {
            let at = journaled
                .as_slice()
                .windows(NAME.len())
                .position(|window| window == NAME.as_bytes())
                .unwrap();
            journaled.as_mut_slice()[at] = b'j';
        }
        metadata
            .journal
            .as_ref()
            .unwrap()
            .handle()
            .append(journaled)
            .await
            .unwrap();

        let mut refresh = std::pin::pin!(metadata.refresh_placement());
        assert!(
            futures::poll!(refresh.as_mut()).is_pending(),
            "{broken:?}: the refresh must park on the WAL read"
        );
        match broken {
            Broken::CaughtUp => consensus.advance_commit_max(inherited.header().op),
            Broken::InPipeline => assert_eq!(
                consensus.rollback_pipelined_prepare(inherited.header()),
                PrepareRollback::Unwound
            ),
            Broken::Nothing | Broken::BodyIntegrity => {}
        }
        refresh.await;

        let expected = if broken == Broken::Nothing {
            assigned
        } else {
            0
        };
        assert_eq!(metadata.allocator.highest(), expected, "{broken:?}");
    }
}

/// Adding partitions counts against `[metadata] partitions_max` as a new
/// topic does.
#[test]
fn given_partitions_at_the_cap_when_adding_partitions_should_refuse_with_the_cap_error() {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    let add_one = pat_request(
        1,
        1,
        Operation::CreatePartitions,
        &WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        }
        .to_bytes(),
    );

    metadata.set_partitions_max(1);
    assert!(matches!(
        metadata.admit_partitions(&add_one),
        Err(IggyError::PartitionsLimitReached)
    ));
    metadata.set_partitions_max(2);
    assert!(metadata.admit_partitions(&add_one).is_ok());
}

/// `max_tokens_per_user = 0` means no cap, so a user who holds tokens can
/// create one more.
#[test]
fn given_no_token_cap_when_admitting_a_token_create_should_admit_it() {
    let metadata = metadata_capped_over(users_holding_token());
    let create = pat_request(
        FIRST_CLIENT,
        1,
        Operation::CreatePersonalAccessToken,
        &token_create("next").to_bytes(),
    );
    assert!(matches!(
        metadata.admit_personal_access_token(&create),
        Err(IggyError::PersonalAccessTokensLimitReached(..))
    ));

    metadata.set_max_tokens_per_user(0);
    assert!(metadata.admit_personal_access_token(&create).is_ok());
}

/// The cap counts the user's own token creates in flight, not the token
/// creates of other users or the user's other ops.
#[test]
fn given_other_ops_in_flight_when_admitting_a_token_create_should_count_only_the_users_creates() {
    const OWNER_CLIENT: u128 = FIRST_CLIENT;
    const OTHER_CLIENT: u128 = FIRST_CLIENT + 1;
    const OTHER_USER: u32 = TOKEN_OWNER + 1;
    // The owner holds one token, so one slot is free.
    const TOKENS_MAX: u32 = 2;
    let other_users_create = CreatePersonalAccessTokenRequest {
        user_id: OTHER_USER,
        ..token_create("other")
    }
    .to_bytes();
    let owners_stream = CreateStreamRequest {
        name: WireName::new("owned").unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let owners_create = token_create("pending").to_bytes();
    for (row, client, operation, body, admitted) in [
        (
            "another user's token create",
            OTHER_CLIENT,
            Operation::CreatePersonalAccessToken,
            &other_users_create,
            true,
        ),
        (
            "the owner's stream create",
            OWNER_CLIENT,
            Operation::CreateStream,
            &owners_stream,
            true,
        ),
        (
            "the owner's token create",
            OWNER_CLIENT,
            Operation::CreatePersonalAccessToken,
            &owners_create,
            false,
        ),
    ] {
        let metadata = primary_with_clients(
            NoopBus,
            users_holding_token().into(),
            StreamsInner::new(),
            TOKEN_OWNER,
            [OWNER_CLIENT],
        );
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                OTHER_CLIENT,
                OTHER_USER,
                [0x5a; 32],
                register_reply(OTHER_CLIENT, 1),
            )
            .unwrap();
        metadata.set_max_tokens_per_user(TOKENS_MAX);
        let in_flight = metadata
            .prepare_request(pat_request(client, 1, operation, body))
            .unwrap();
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &in_flight);

        let next = metadata.prepare_request(pat_request(
            OWNER_CLIENT,
            2,
            Operation::CreatePersonalAccessToken,
            &token_create("next").to_bytes(),
        ));
        if admitted {
            assert!(next.is_ok(), "{row}: {:?}", next.err());
        } else {
            assert!(
                matches!(next, Err(IggyError::TransientNotAccepted)),
                "{row}: {:?}",
                next.err()
            );
        }
    }
}

/// The partition shard turns a client's `DeleteSegments` into a truncate
/// that keeps the client's request identity, so its commit deduplicates a
/// retry and its rejection answers that request. Routed to the metadata
/// group, it passes admission although no client may send the operation.
#[test]
fn given_a_client_truncate_when_built_and_prepared_should_keep_the_clients_request() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    let template = RoutedRequestHeader {
        cluster: 3,
        view: 4,
        release: 5,
        client: CLIENT + 10,
        session: SESSION + 10,
        request: 6,
        request_checksum: 7,
        ..RoutedRequestHeader::default()
    };
    let request = TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::named("orders").unwrap(),
        partition_id: 2,
        up_to_offset: 9,
        delete_first_offset: false,
        expected_history: None,
    };
    let metadata = placement_metadata();

    for message in [
        build_truncate_partition_client_message(&template, CLIENT, SESSION, &request),
        build_truncate_partition_client_message_with_identifiers(
            &template,
            CLIENT,
            SESSION,
            request.stream_id.clone(),
            request.topic_id.clone(),
            request.partition_id,
            request.up_to_offset,
        ),
    ] {
        let header = *message.header();
        assert!(header.validate().is_ok());
        assert_eq!(header.size as usize, message.as_slice().len());
        assert_eq!(header.operation, Operation::TruncatePartition);
        assert_eq!(header.group, server_common::sharding::METADATA_GROUP);
        assert_eq!(
            (header.client, header.session),
            (CLIENT, SESSION),
            "the truncate runs under the caller's session"
        );
        assert_eq!(
            (
                header.cluster,
                header.view,
                header.release,
                header.request,
                header.request_checksum
            ),
            (3, 4, 5, 6, 7),
            "the truncate answers the template's request"
        );
        let body = TruncatePartitionRequest::decode_from(message.body()).unwrap();
        assert_eq!(
            (
                body.stream_id,
                body.topic_id,
                body.partition_id,
                body.up_to_offset,
                body.expected_history
            ),
            (
                request.stream_id.clone(),
                request.topic_id.clone(),
                request.partition_id,
                request.up_to_offset,
                None
            )
        );

        let prepare = metadata.prepare_request(message).unwrap();
        let prepared = prepare.header();
        assert_eq!(prepared.operation, Operation::TruncatePartition);
        assert_eq!(
            (
                prepared.client,
                prepared.session,
                prepared.request,
                prepared.request_checksum
            ),
            (CLIENT, SESSION, 6, 7)
        );
    }
}

#[test]
fn given_a_topic_cap_around_one_segment_when_preparing_create_topic_should_refuse_only_a_smaller_cap()
 {
    let segment = iggy_common::MIN_TOPIC_SEGMENT_SIZE;
    let with_cap = |cap: u64| {
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            segment_size: Some(iggy_common::IggyByteSize::from(segment)),
            max_topic_size: Some(iggy_common::MaxTopicSize::from(cap)),
            ..Default::default()
        })
    };

    assert!(
        with_cap(segment).is_ok(),
        "a cap of exactly one segment holds that segment"
    );
    assert_eq!(
        with_cap(segment - 1).err(),
        Some(IggyError::InvalidOptionValue("max_topic_size".to_owned()))
    );
}

/// Apply must not read node configuration, so the primary resolves the
/// static roster into the replicated membership change.
#[test]
fn given_a_membership_change_when_preparing_should_replicate_it_with_the_static_roster() {
    let request = ManageClusterRequest {
        request_id: 4,
        expected_revision: 10,
        action: WireClusterAction::CancelAdmission { operation_id: 12 },
    };
    let metadata = placement_metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");

    let prepare = metadata
        .prepare_request(pat_request(
            1,
            1,
            Operation::ManageCluster,
            &request.to_bytes(),
        ))
        .unwrap();

    assert_eq!(prepare.header().operation, Operation::ManageClusterResolved);
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &prepare);
    assert_eq!(
        metadata
            .prepare_request(placement_request(2, "topic", 1))
            .err(),
        Some(IggyError::TransientNotAccepted)
    );
    let expected = ManageClusterRequest {
        action: WireClusterAction::CancelOperation { operation_id: 12 },
        ..request
    };
    assert_eq!(
        ManageClusterResolvedRequest::decode_from(prepare.body()).unwrap(),
        ManageClusterResolvedRequest {
            static_roster: 0b111,
            request: expected,
        }
    );
}

/// A backup learns the consensus group ids of a create when it journals
/// it, before the commit, so as the next primary it never hands one out
/// again. Fresh allocators hand out ids 1 and 2 to two partitions.
#[compio::test]
async fn given_a_journaled_create_when_a_backup_replicates_it_should_reserve_its_group_ids() {
    const HIGHEST_ASSIGNED: u64 = 2;
    let add_partitions = WireCreatePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitions_count: 2,
    }
    .to_bytes();
    for request in [
        placement_request(1, "topic", 2),
        pat_request(1, 1, Operation::CreatePartitions, &add_partitions),
    ] {
        let prepare = placement_metadata().prepare_request(request).unwrap();
        let operation = prepare.header().operation;
        let dir = tempfile::tempdir().unwrap();
        let (backup, _jobs) = job_metadata(dir.path(), 1, 3, None).await;

        backup.on_replicate(prepare).await;

        assert!(journaled(&backup, 1), "{operation:?}");
        assert_eq!(
            backup.allocator.highest(),
            HIGHEST_ASSIGNED,
            "{operation:?}"
        );
    }
}

/// In-process requests skip the wire decode, so their builders must still
/// produce headers that pass the request checks of the wire.
#[test]
fn given_in_process_register_and_completion_requests_when_validated_should_pass_as_client_requests()
{
    const CLIENT: u128 = 9;
    const USER: u32 = 7;
    const COMPLETION_REQUEST: u64 = 1;
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();

    let register = build_register_request_message(
        consensus,
        CLIENT,
        USER,
        RegisterRequest {
            credential: CredentialProof::token(1, 1),
            bind_verifier: [0x5a; 32],
        },
    );
    let header = register.header();
    assert!(header.validate().is_ok(), "{:?}", header.validate());
    assert_eq!(
        (header.operation, header.client, header.user_id),
        (Operation::Register, CLIENT, USER)
    );

    let completion = build_partition_completion_request_message(
        consensus,
        Operation::CompleteLifecycle,
        CLIENT,
        COMPLETION_REQUEST,
        &lifecycle_completion().to_bytes(),
    );
    let header = completion.header();
    assert!(header.validate().is_ok(), "{:?}", header.validate());
    assert_eq!(
        (header.operation, header.client, header.request),
        (Operation::CompleteLifecycle, CLIENT, COMPLETION_REQUEST)
    );
}

#[test]
fn given_replication_factors_around_the_cluster_size_when_resolving_should_admit_one_to_nodes() {
    const NODES: u8 = 3;
    const DEFAULT: u8 = 2;
    for (explicit, expected) in [
        (0, Err(IggyError::InvalidReplicationFactor)),
        (1, Ok(1)),
        (u32::from(NODES), Ok(NODES)),
        (
            u32::from(NODES) + 1,
            Err(IggyError::InvalidReplicationFactor),
        ),
    ] {
        assert_eq!(
            resolve_replication_factor(Some(explicit), DEFAULT, NODES, &mut ResourceOptions::new()),
            expected,
            "factor {explicit}"
        );
    }
}

/// A rewritten prepare is stamped as `Project::project` stamps one: the
/// replica that built it, the commit point backups catch up to, the
/// request's release and a body seal that the WAL scan checks.
#[test]
fn given_a_rewritten_prepare_when_built_should_stamp_origin_commit_release_and_body_seal() {
    const REPLICA: u8 = 1;
    const COMMIT: u64 = 2;
    const RELEASE: u32 = 5;
    let consensus = VsrConsensus::new(
        1,
        REPLICA,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.advance_commit_max(COMMIT);
    let request = RoutedRequestHeader {
        release: RELEASE,
        ..RoutedRequestHeader::default()
    };

    let prepare = build_prepare_message(
        &consensus,
        &request,
        Operation::CreateStream,
        b"rewritten body",
    );

    let header = prepare.header();
    assert_eq!(
        (header.replica, header.commit, header.release),
        (REPLICA, COMMIT, RELEASE)
    );
    assert!(verify_prepare_integrity(header, prepare.as_slice()).is_ok());
    let mut damaged = prepare.as_slice().to_vec();
    damaged[header.size as usize - 1] ^= 1;
    assert!(
        verify_prepare_integrity(header, &damaged).is_err(),
        "a damaged body must fail the check"
    );
}

/// A committed receipt the client table cannot keep leaves this replica
/// unable to answer a replay of the request, so the process stops.
#[test]
fn given_a_receipt_without_a_table_entry_when_committing_should_stop_the_process() {
    const CHILD_ENV: &str = "IGGY_METADATA_LOST_RECEIPT_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        log_commit_reply_outcome(CommitReply::NoEntry, 1, 1);
        return;
    }
    log_commit_reply_outcome(CommitReply::Cached, 1, 1);

    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "impls::metadata::tests::prepares::given_a_receipt_without_a_table_entry_when_committing_should_stop_the_process",
        ])
        .env(CHILD_ENV, "1")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();

    assert_eq!(
        child.status.code(),
        Some(i32::from(
            FatalReason::UnreconcilableLogFrontier.exit_status()
        )),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
}

/// Apply and replay both ask this question, so a client id and an operation
/// must get one answer on both paths. The two completions never cache a
/// receipt, whatever the client id.
#[test]
fn given_each_client_kind_when_choosing_to_cache_a_reply_should_skip_server_ids_and_two_completions()
 {
    let cases = [
        (message_bus::RESERVED_CLIENT_ID, ClientKind::Reserved, false),
        (1, ClientKind::External, true),
        (
            message_bus::server_internal_client_id(0),
            ClientKind::Completion,
            true,
        ),
        (
            message_bus::AUTO_COMMIT_CLIENT_ID,
            ClientKind::Shared,
            false,
        ),
    ];

    for (client_id, kind, caches_ordinary_operation) in cases {
        assert_eq!(ClientKind::of(client_id), kind, "client id {client_id:#x}");
        assert_eq!(
            caches_commit_reply(client_id, Operation::CreateStream),
            caches_ordinary_operation,
            "{kind:?} with an ordinary operation"
        );
        for operation in [
            Operation::CompleteConsumerGroupRevocation,
            Operation::CompleteLifecycle,
        ] {
            assert!(
                !caches_commit_reply(client_id, operation),
                "{kind:?} with {operation:?}"
            );
        }
    }
}

/// A replay that still carries the hash stored for its token comes from a
/// sender that holds the committed secret, so it gets the cached success.
/// Any other hash would splice a secret that authenticates nothing.
#[compio::test]
async fn given_a_replayed_token_create_when_submitted_should_serve_the_cache_only_for_the_committed_hash()
 {
    const CLIENT: u128 = 1;
    let mut metadata = metadata_plane();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_holding_token().into(),
        (StreamsInner::new().into(), ()),
    )));
    metadata
        .client_table
        .borrow_mut()
        .commit_register(CLIENT, TOKEN_OWNER, [0x5a; 32], register_reply(CLIENT, 1))
        .unwrap();
    metadata.client_table.borrow_mut().commit_reply(
        CLIENT,
        TOKEN_OWNER,
        committed_reply(CLIENT, 1, Operation::CreatePersonalAccessToken, 0),
    );
    let committed_hash = token_create(TOKEN_NAME).token_hash;
    let name_taken = IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code();

    for (token_hash, expected) in [
        (committed_hash, 0),
        ([b'b'; PAT_TOKEN_HASH_BYTES], name_taken),
    ] {
        let replay = CreatePersonalAccessTokenRequest {
            token_hash,
            ..token_create(TOKEN_NAME)
        };
        let reply = metadata
            .submit_request_in_process(pat_request(
                CLIENT,
                1,
                Operation::CreatePersonalAccessToken,
                &replay.to_bytes(),
            ))
            .await
            .unwrap();
        assert_eq!(
            iggy_binary_protocol::result_code(&reply.as_slice()[size_of::<ReplyHeader>()..]),
            Some(expected),
            "hash {:?}",
            token_hash[0]
        );
    }
}

/// A pipeline holds at most its prepare queue, so a full one is still a
/// window with no op missing.
#[test]
fn given_a_full_pipeline_when_listing_pending_headers_should_return_every_entry() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let mut request = 0;
    while !consensus.pipeline_is_full() {
        request += 1;
        let prepare = metadata
            .prepare_request(create_stream_request(1, request, &format!("s{request}")))
            .unwrap();
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    }
    let held = consensus.with_pipeline(Pipeline::prepare_queue_max);

    assert_eq!(
        pending_headers(consensus, |_| true).map(|headers| headers.len()),
        Ok(held)
    );
}

/// [`metadata_plane`] over `streams`, with a WAL, so a submit commits.
async fn metadata_plane_with_journal(
    directory: &Path,
    streams: StreamsInner,
) -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let mut metadata = metadata_plane();
    metadata.journal = Some(
        PrepareJournal::open(&directory.join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    metadata.mux_stm = Rc::new(TestMux::new((
        UsersInner::new().into(),
        (streams.into(), ()),
    )));
    metadata
}

#[compio::test]
async fn given_token_sweeps_when_submitted_in_process_should_return_each_commit_op() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = metadata_plane_with_journal(directory.path(), StreamsInner::new()).await;

    for op in [1, 2] {
        assert_eq!(
            metadata
                .submit_delete_personal_access_token_in_process(
                    TOKEN_OWNER,
                    WireName::new(TOKEN_NAME).unwrap()
                )
                .await,
            Ok(op)
        );
    }
}

/// Retention reads the result as whether the truncation applied. A target
/// that is gone still commits, as a rejection.
#[compio::test]
async fn given_retention_truncates_when_submitted_in_process_should_report_whether_each_applied() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = metadata_plane_with_journal(directory.path(), stream_with_one_partition()).await;

    for (stream_id, applied) in [(0, true), (1, false)] {
        let request = TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: 5,
            delete_first_offset: false,
            expected_history: None,
        };
        assert_eq!(
            metadata
                .submit_truncate_partition_in_process(&request)
                .await,
            Ok(applied),
            "stream {stream_id}"
        );
    }
    assert_eq!(metadata.consensus.as_ref().unwrap().commit_min(), 2);
}

#[test]
fn given_begin_migration_without_verifier_or_root_when_projecting_should_refuse_new_requests() {
    let metadata = placement_metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    let without_verifier = ManageClusterRequest {
        request_id: 71,
        expected_revision: 0,
        action: WireClusterAction::BeginMigration {
            verifier: None,
            migration_id: 1,
            generation: 1,
            target_cluster: 2,
        },
    };
    assert_eq!(
        metadata
            .prepare_request(pat_request(
                1,
                1,
                Operation::ManageCluster,
                &without_verifier.to_bytes(),
            ))
            .unwrap_err(),
        IggyError::InvalidCommand
    );

    let with_verifier = ManageClusterRequest {
        request_id: 72,
        expected_revision: 0,
        action: WireClusterAction::BeginMigration {
            verifier: Some([0x11; 32]),
            migration_id: 1,
            generation: 1,
            target_cluster: 2,
        },
    };
    assert!(
        metadata
            .prepare_request(pat_request(
                1,
                2,
                Operation::ManageCluster,
                &with_verifier.to_bytes(),
            ))
            .is_ok()
    );

    // Non-root user with ManageServers permission is still refused at projection.
    metadata
        .client_table
        .borrow_mut()
        .commit_register(9, 42, [0x77; 32], register_reply(9, 1))
        .unwrap();
    let non_root_prepare = metadata.prepare_request(pat_request(
        9,
        1,
        Operation::ManageCluster,
        &with_verifier.to_bytes(),
    ));
    assert_eq!(non_root_prepare.unwrap_err(), IggyError::Unauthorized);
}

#[test]
fn given_a_new_begin_migration_when_projecting_should_commit_the_untrimmed_kind() {
    let metadata = placement_metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    let unverified = ManageClusterRequest {
        request_id: 73,
        expected_revision: 0,
        action: WireClusterAction::BeginUntrimmedMigration {
            verifier: None,
            migration_id: 1,
            generation: 1,
            target_cluster: 2,
        },
    };
    assert_eq!(
        metadata
            .prepare_request(pat_request(
                1,
                1,
                Operation::ManageCluster,
                &unverified.to_bytes(),
            ))
            .unwrap_err(),
        IggyError::InvalidCommand
    );

    let begin = ManageClusterRequest {
        request_id: 74,
        expected_revision: 0,
        action: WireClusterAction::BeginMigration {
            verifier: Some([0x11; 32]),
            migration_id: 1,
            generation: 1,
            target_cluster: 2,
        },
    };
    let prepare = metadata
        .prepare_request(pat_request(
            1,
            2,
            Operation::ManageCluster,
            &begin.to_bytes(),
        ))
        .expect("a verified begin prepares");
    assert_eq!(
        ManageClusterResolvedRequest::decode_from(prepare.body())
            .expect("resolved")
            .request,
        ManageClusterRequest {
            action: WireClusterAction::BeginUntrimmedMigration {
                verifier: Some([0x11; 32]),
                migration_id: 1,
                generation: 1,
                target_cluster: 2,
            },
            ..begin
        }
    );
}

#[test]
fn given_removed_voter_admission_refusal_when_checking_classification_should_reply_not_evict() {
    for refusal in [
        IggyError::ClusterMetadataVoterRemoved,
        IggyError::ClusterStoreObjectsHeld,
        IggyError::ClusterOriginRecoveryPending,
    ] {
        assert!(super::super::is_admission_refusal(&refusal), "{refusal}");
    }
}
