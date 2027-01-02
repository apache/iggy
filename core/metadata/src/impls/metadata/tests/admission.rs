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

use super::*;
use crate::stm::cluster::tests::{
    EXPIRES_US, START_US, admission_request, apply_at, client, learner_fixture, movable, partition,
    remove_voter, reply, report, resolved_request,
};
use crate::stm::cluster::{BootstrapPhase, ClusterHistoryLimit, NodeBinding};
use crate::stm::store_duties::StoreClaim;
use crate::stm::store_duties::tests::{dead_heir, inherit_objects};
use iggy_binary_protocol::requests::cluster::{WirePlacementStep, WireStoreDuty};
use iggy_binary_protocol::responses::cluster::ManageClusterResponse;
use iggy_common::StorageIncarnation;
use message_bus::RESERVED_CLIENT_ID;

/// A view change or a boot re-pipeline rebuilds a pending expired-token
/// delete without its in-process sender. Committing it must not send a
/// reply to the reserved client id, which no connection owns.
#[compio::test]
async fn given_repipelined_server_operations_when_committed_should_send_no_client_reply() {
    const USER: u32 = 7;
    const TOKEN: &str = "expired";

    let dir = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        ClientSendSpyBus::default(),
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, PrepareJournal, (), TestMux> = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        TestMux::default(),
        None,
    );
    let consensus = md.consensus.as_ref().unwrap();

    let body = DeletePersonalAccessTokenRequest {
        user_id: USER,
        name: WireName::new(TOKEN).unwrap(),
        only_if_expired: true,
    }
    .to_bytes();
    let header = RoutedRequestHeader {
        client: RESERVED_CLIENT_ID,
        group: server_common::sharding::METADATA_GROUP,
        ..RoutedRequestHeader::default()
    };
    let prepare = consensus::seal_prepare_capacity(
        build_prepare_message(
            consensus,
            &header,
            Operation::DeletePersonalAccessToken,
            &body,
        ),
        consensus.retry_capacity(&md.client_table.borrow()),
    );
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    md.on_replicate(prepare).await;
    let mut loopback = Vec::new();
    consensus.drain_loopback_into(&mut loopback);
    let ack = loopback
        .pop()
        .expect("one self-ack per prepare")
        .try_into_typed::<PrepareOkHeader>()
        .expect("loopback holds self PrepareOks");
    md.on_ack(ack).await;

    assert_eq!(consensus.commit_min(), 1, "the delete must commit");
    assert!(
        consensus.message_bus().client_sends.borrow().is_empty(),
        "no connection owns the reserved client id, so nothing may be sent to it"
    );

    let body = CompleteLifecycleRequest::new(
        1,
        1,
        vec![LifecycleCompletion {
            topic_id: 1,
            partition_id: 0,
            partition_op: 1,
        }],
    )
    .unwrap()
    .to_bytes();
    let header = RoutedRequestHeader {
        client: message_bus::server_internal_client_id(server_common::sharding::METADATA_GROUP),
        ..header
    };
    let prepare = consensus::seal_prepare_capacity(
        build_prepare_message(consensus, &header, Operation::CompleteLifecycle, &body),
        consensus.retry_capacity(&md.client_table.borrow()),
    );
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    md.on_replicate(prepare).await;
    consensus.drain_loopback_into(&mut loopback);
    let ack = loopback
        .pop()
        .unwrap()
        .try_into_typed::<PrepareOkHeader>()
        .unwrap();
    md.on_ack(ack).await;
    assert_eq!(consensus.commit_min(), 2, "the completion must commit");
    assert!(
        consensus.message_bus().client_sends.borrow().is_empty(),
        "a completion without its in-process sender must never send a wire reply"
    );
}

/// A replayed `CreatePersonalAccessToken` must be refused, not served from
/// the dedup cache: the committed secret is unrecoverable (never
/// replicated) and the rewrite has already minted a fresh one whose hash
/// never reached consensus, so replaying would hand back a credential that
/// authenticates against nothing. The refusal keeps the committed header,
/// so the client can still prove that the original create committed. A
/// cached REJECTION still replays -- it carries no secret.
#[compio::test]
async fn replayed_pat_create_is_refused_but_other_replays_pass_through() {
    const CLIENT: u128 = 1;
    const USER: u32 = 7;
    const PAT_OP: u64 = 2;
    const PAT_REQUEST_CHECKSUM: u128 = 0x2a;

    let dir = tempfile::tempdir().unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            None,
        );
    md.client_table
        .borrow_mut()
        .commit_register(CLIENT, USER, [0x5a; 32], register_reply(CLIENT, 1))
        .unwrap();

    // Cache a committed SUCCESS for request 1 under the PAT operation,
    // exactly as the commit path would (empty apply body + result section).
    let pat_success = build_reply_message(
        &PrepareHeader {
            client: CLIENT,
            request: 1,
            request_checksum: PAT_REQUEST_CHECKSUM,
            operation: Operation::CreatePersonalAccessToken,
            op: PAT_OP,
            user_id: USER,
            ..PrepareHeader::default()
        },
        &bytes::Bytes::copy_from_slice(&0u32.to_le_bytes()),
    );
    let committed = *pat_success.header();
    md.client_table
        .borrow_mut()
        .commit_reply(CLIENT, USER, pat_success);

    // Replaying request 1 as a PAT create must NOT return the cached
    // success; it must refuse with the name-taken code.
    let refusal = md
        .submit_request_in_process(pat_request(
            CLIENT,
            1,
            Operation::CreatePersonalAccessToken,
            &[],
        ))
        .await
        .expect("refusal is a reply, not a submit error")
        .try_into_typed::<ReplyHeader>()
        .unwrap();
    assert_eq!(
        iggy_binary_protocol::result_code(refusal.body()),
        Some(IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code()),
        "a replayed PAT create must be refused, never answered from cache"
    );
    let header = refusal.header();
    assert!(
        header.has_committed_result(),
        "the refusal must prove that the original create committed"
    );
    assert_eq!((header.op, header.commit), (PAT_OP, PAT_OP));
    let expected = ReplyHeader {
        size: header.size,
        ..committed
    };
    assert_eq!(
        bytemuck::bytes_of(header),
        bytemuck::bytes_of(&expected),
        "the refusal must keep the committed client, request, request checksum and operation"
    );

    // A cached REJECTION for the same operation carries no secret, so it
    // replays untouched.
    let rejected_code = IggyError::InvalidPersonalAccessTokenExpiry.as_code();
    let pat_rejection = committed_reply(
        CLIENT,
        2,
        Operation::CreatePersonalAccessToken,
        rejected_code,
    );
    md.client_table
        .borrow_mut()
        .commit_reply(CLIENT, USER, pat_rejection);
    let reply = md
        .submit_request_in_process(pat_request(
            CLIENT,
            2,
            Operation::CreatePersonalAccessToken,
            &[],
        ))
        .await
        .expect("cached rejection replays");
    let body = &reply.as_slice()[size_of::<ReplyHeader>()..];
    assert_eq!(
        iggy_binary_protocol::result_code(body),
        Some(rejected_code),
        "a cached PAT rejection is safe to replay verbatim"
    );
}

/// A same-id replay of a `CreateTopic` that already committed must get its
/// cached reply at the partitions cap. Admitting it again would count the
/// committed topic's own partitions a second time and deny an op that
/// succeeded.
#[compio::test]
async fn given_committed_create_topic_at_partitions_cap_when_replayed_should_serve_cached_reply() {
    const CLIENT: u128 = 1;
    const USER: u32 = TOPIC_MANAGER;
    let mut metadata = metadata_plane();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    metadata.set_partitions_max(1);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(CLIENT, USER, [0x5a; 32], register_reply(CLIENT, 1))
        .unwrap();
    // The commit that created the topic above cached its success.
    metadata.client_table.borrow_mut().commit_reply(
        CLIENT,
        USER,
        committed_reply(CLIENT, 1, Operation::CreateTopicWithAssignments, 0),
    );

    let replay = metadata
        .submit_request_in_process(create_topic_request(CLIENT, USER))
        .await
        .expect("a replay is a reply, not a submit error");
    assert_eq!(
        iggy_binary_protocol::result_code(&replay.as_slice()[size_of::<ReplyHeader>()..]),
        Some(0),
        "the replay must get the cached success, not a cap denial"
    );

    let mut fresh = create_topic_request(CLIENT, USER);
    bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(
        &mut fresh.as_mut_slice()[..size_of::<RoutedRequestHeader>()],
    )
    .request = 2;
    let denied = metadata
        .submit_request_in_process(fresh)
        .await
        .expect("a denial is a reply, not a submit error");
    assert_eq!(
        iggy_binary_protocol::result_code(&denied.as_slice()[size_of::<ReplyHeader>()..]),
        Some(IggyError::PartitionsLimitReached.as_code()),
        "a new create past the cap must be denied"
    );
}

/// A normal backup names the primary of its view as the place to retry,
/// and a backup in transfer cannot. Neither admits the mutation.
#[compio::test]
async fn given_backup_when_mutation_is_submitted_should_refuse_by_role() {
    const CLIENT: u128 = 1;
    const USER: u32 = TOPIC_MANAGER;
    const BACKUP_REPLICA: u8 = 1;
    const REPLICA_COUNT: u8 = 3;
    for (transferring, expected) in [
        (false, IggyError::NotPrimary),
        (true, IggyError::TransientNotAccepted),
    ] {
        let consensus = VsrConsensus::new(
            1,
            BACKUP_REPLICA,
            REPLICA_COUNT,
            server_common::sharding::METADATA_GROUP,
            NoopBus,
            LocalPipeline::new(),
        );
        consensus.init();
        if transferring {
            consensus.begin_state_transfer_await();
        }
        let metadata: IggyMetadata<_, PrepareJournal, (), TestMux> = IggyMetadata::new(
            Some(consensus),
            None,
            None,
            None,
            TestMux::new((
                users_with_topic_manager(),
                (stream_with_one_partition().into(), ()),
            )),
            None,
        );
        metadata
            .client_table
            .borrow_mut()
            .commit_register(CLIENT, USER, [0x5a; 32], register_reply(CLIENT, 1))
            .unwrap();

        let reply = metadata
            .submit_request_in_process(create_topic_request(CLIENT, USER))
            .await
            .expect("a refusal is a reply, not a submit error");
        assert_eq!(
            iggy_binary_protocol::result_code(&reply.as_slice()[size_of::<ReplyHeader>()..]),
            Some(expected.as_code()),
            "transferring {transferring}"
        );
        assert_eq!(
            metadata.consensus.as_ref().unwrap().pipeline_len(),
            0,
            "a backup must not prepare the mutation"
        );
    }
}

#[test]
fn given_no_partitions_cap_when_admitting_create_topic_should_admit() {
    let mut metadata = metadata_plane();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));

    assert!(
        metadata
            .admit_partitions(&create_topic_request(1, TOPIC_MANAGER))
            .is_ok(),
        "a zero partitions_max must admit a create on a node with partitions"
    );
}

/// The gated apply answers a create from a user without the grant, for a
/// stream that does not exist, or of a topic name in use, with
/// `Unauthorized`, `NotFound` or `TopicNameAlreadyExists`. The cap must not
/// answer first, or that user could probe the cap state, and a client that
/// creates a topic only when it is missing would get the wrong error.
#[test]
fn given_create_topic_past_partitions_cap_when_apply_would_refuse_should_leave_it_to_apply() {
    const UNGRANTED_CLIENT: u128 = 1;
    const MANAGER_CLIENT: u128 = 2;
    let mut metadata = metadata_plane();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    metadata.set_partitions_max(1);

    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            UNGRANTED_CLIENT,
            UNGRANTED,
            [0x5a; 32],
            register_reply(UNGRANTED_CLIENT, 1),
        )
        .unwrap();
    assert!(
        metadata
            .admit_partitions(&create_topic_request(UNGRANTED_CLIENT, UNGRANTED))
            .is_ok(),
        "a user without create_topic must get Unauthorized from apply"
    );

    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            MANAGER_CLIENT,
            TOPIC_MANAGER,
            [0x5a; 32],
            register_reply(MANAGER_CLIENT, 1),
        )
        .unwrap();
    let missing_stream = create_named_topic_request(
        MANAGER_CLIENT,
        TOPIC_MANAGER,
        WireIdentifier::numeric(9),
        "t",
    );
    assert!(
        metadata.admit_partitions(&missing_stream).is_ok(),
        "a create for a missing stream must get NotFound from apply"
    );

    let taken_name = create_named_topic_request(
        MANAGER_CLIENT,
        TOPIC_MANAGER,
        WireIdentifier::numeric(0),
        "existing",
    );
    assert!(
        metadata.admit_partitions(&taken_name).is_ok(),
        "a create of a topic name in use must get TopicNameAlreadyExists from apply"
    );

    assert!(
        matches!(
            metadata.admit_partitions(&create_topic_request(MANAGER_CLIENT, TOPIC_MANAGER)),
            Err(IggyError::PartitionsLimitReached)
        ),
        "a create that apply would carry out is denied at the cap"
    );
}

/// The cap is graded before the apply grades the name, so a create at the
/// cap reports the cap even when its name is taken, as the legacy server
/// did.
#[test]
fn given_at_limit_duplicate_name_when_admitting_should_report_limit_not_duplicate() {
    let metadata = metadata_capped_over(users_holding_token());

    let error = metadata
        .admit_personal_access_token(&pat_request(
            1,
            1,
            Operation::CreatePersonalAccessToken,
            &token_create(TOKEN_NAME).to_bytes(),
        ))
        .expect_err("a create at the cap must be denied even for a taken name");

    assert!(
        matches!(
            error,
            IggyError::PersonalAccessTokensLimitReached(TOKEN_OWNER, TOKEN_CAP)
        ),
        "expected the cap error before the name grading, got {error:?}"
    );
}

/// A delete is how a user at the cap frees a slot, so capping it too
/// would lock the account at the cap.
#[test]
fn given_user_at_token_cap_when_deleting_should_admit() {
    let metadata = metadata_capped_over(users_holding_token());

    assert!(
        metadata
            .admit_personal_access_token(&pat_request(
                1,
                1,
                Operation::DeletePersonalAccessToken,
                &token_delete().to_bytes(),
            ))
            .is_ok()
    );
}

#[test]
fn given_deletion_freed_a_slot_when_admitting_should_admit_the_next_create() {
    let mut users = users_holding_token();
    let deleted = StateHandler::apply(&token_delete(), &mut users, IggyTimestamp::now());
    assert_eq!(deleted.code, 0, "the fixture token must be deleted");
    let metadata = metadata_capped_over(users);

    let admitted = metadata.admit_personal_access_token(&pat_request(
        1,
        1,
        Operation::CreatePersonalAccessToken,
        &token_create("replacement").to_bytes(),
    ));

    assert!(
        admitted.is_ok(),
        "a freed slot must admit the next create, got {admitted:?}"
    );
}

/// The cap counts the creates in flight, not only the committed tokens, so
/// creates pipelined at the boundary never take a user past it. A create
/// in flight holds its slot until it leaves the pipeline: the apply
/// refuses it, it commits as a token, or a view change drops it. Only the
/// committed tokens prove that a create cannot fit, so until then a create
/// waits instead of getting the cap's error.
#[test]
fn given_token_creates_in_flight_when_admitting_at_cap_should_count_them_until_they_leave_the_pipeline()
 {
    const TOKENS_MAX: u32 = 3;
    let metadata = primary_with_clients(
        NoopBus,
        users_holding_token().into(),
        StreamsInner::new(),
        TOKEN_OWNER,
        FIRST_CLIENT..=FIRST_CLIENT + 4,
    );
    metadata.set_max_tokens_per_user(TOKENS_MAX);
    let consensus = metadata.consensus.as_ref().unwrap();
    let create = |client: u128, name: &str| {
        metadata.prepare_request(pat_request(
            client,
            1,
            Operation::CreatePersonalAccessToken,
            &token_create(name).to_bytes(),
        ))
    };
    let assert_deferred = |client: u128, name: &str| {
        let refused = create(client, name);
        assert!(
            matches!(refused, Err(IggyError::TransientNotAccepted)),
            "{name} must wait for the creates in flight, got {:?}",
            refused.err()
        );
    };
    // Committed the way `on_ack` commits the pipeline head.
    let commit_head = |prepare: Message<PrepareHeader>| {
        let op = prepare.header().op;
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.pop().unwrap();
        });
        let reply = metadata.apply_prepare(prepare);
        consensus.advance_commit_max(op);
        consensus.advance_commit_min(op);
        iggy_binary_protocol::result_code(reply.body())
    };

    // The committed token leaves two slots. The first create reuses its
    // name, so the apply will refuse it.
    let mut in_flight = Vec::new();
    for (client, name) in (FIRST_CLIENT..).zip([TOKEN_NAME, "second", "third", "fourth"]) {
        if let Ok(prepare) = create(client, name) {
            consensus.pipeline_message(PlaneKind::Metadata, &prepare);
            in_flight.push(prepare);
        }
    }
    assert_eq!(in_flight.len(), 2, "two slots admit two creates in flight");
    assert_deferred(FIRST_CLIENT + 2, "third");

    assert_ne!(
        commit_head(in_flight.remove(0)),
        Some(0),
        "the apply must refuse the taken name"
    );
    let third = create(FIRST_CLIENT + 2, "third").expect("the refused create freed its slot");
    consensus.pipeline_message(PlaneKind::Metadata, &third);
    assert_deferred(FIRST_CLIENT + 3, "fourth");

    assert_eq!(commit_head(in_flight.remove(0)), Some(0));
    assert_deferred(FIRST_CLIENT + 3, "fourth");

    drop_uncommitted_suffix(consensus);
    let fourth = create(FIRST_CLIENT + 3, "fourth").expect("a dropped create must free its slot");
    consensus.pipeline_message(PlaneKind::Metadata, &fourth);
    assert_eq!(commit_head(fourth), Some(0));
    let refused = create(FIRST_CLIENT + 4, "fifth");
    assert!(
        matches!(
            refused,
            Err(IggyError::PersonalAccessTokensLimitReached(
                TOKEN_OWNER,
                TOKENS_MAX
            ))
        ),
        "a create past the cap on committed tokens keeps the cap error, got {:?}",
        refused.err()
    );
}

/// `partitions_max` counts the partitions of the creates in flight the
/// same way, and frees them when a view change drops those creates.
#[test]
fn given_topic_creates_in_flight_when_admitting_at_cap_should_count_them_until_they_leave_the_pipeline()
 {
    const PARTITIONS_MAX: u32 = 4;
    let metadata = primary_with_clients(
        NoopBus,
        users_with_topic_manager(),
        stream_with_one_partition(),
        TOPIC_MANAGER,
        FIRST_CLIENT..=FIRST_CLIENT + 4,
    );
    metadata.set_partitions_max(PARTITIONS_MAX);
    let consensus = metadata.consensus.as_ref().unwrap();
    let create = |client: u128, name: &str| {
        metadata.prepare_request(create_named_topic_request(
            client,
            TOPIC_MANAGER,
            WireIdentifier::numeric(0),
            name,
        ))
    };

    // The committed partition leaves room for three one-partition topics.
    let mut in_flight = 0;
    for (client, name) in (FIRST_CLIENT..).zip(["a", "b", "c", "d", "e"]) {
        match create(client, name) {
            Ok(prepare) => {
                consensus.pipeline_message(PlaneKind::Metadata, &prepare);
                in_flight += 1;
            }
            Err(error) => assert!(
                matches!(error, IggyError::TransientNotAccepted),
                "{name} must wait for the creates in flight, got {error:?}"
            ),
        }
    }
    assert_eq!(in_flight, 3, "three free partitions admit three creates");

    drop_uncommitted_suffix(consensus);
    assert!(
        create(FIRST_CLIENT + 3, "d").is_ok(),
        "a dropped create must free its partitions"
    );
}

/// A create in flight that its apply refuses holds a reservation until it
/// commits. A valid create that fits once that reservation is freed must
/// not get the terminal cap error before then.
#[test]
fn given_refused_create_in_flight_when_a_valid_create_fits_committed_partitions_should_defer_it() {
    const PARTITIONS_MAX: u32 = 3;
    let metadata = primary_with_clients(
        NoopBus,
        users_with_topic_manager(),
        stream_with_one_partition(),
        TOPIC_MANAGER,
        FIRST_CLIENT..=FIRST_CLIENT + 2,
    );
    metadata.set_partitions_max(PARTITIONS_MAX);
    let consensus = metadata.consensus.as_ref().unwrap();
    let create = |client: u128, name: &str, partitions_count: u32| {
        metadata.prepare_request(create_topic_request_with_count(
            client,
            TOPIC_MANAGER,
            WireIdentifier::numeric(0),
            name,
            partitions_count,
        ))
    };

    let taken_name = create(FIRST_CLIENT, "existing", 2).unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &taken_name);
    assert!(
        matches!(
            create(FIRST_CLIENT + 1, "fresh", 1),
            Err(IggyError::TransientNotAccepted)
        ),
        "a create that fits the committed partitions must wait"
    );
    assert!(
        matches!(
            create(FIRST_CLIENT + 2, "large", PARTITIONS_MAX),
            Err(IggyError::PartitionsLimitReached)
        ),
        "a create past the cap on committed partitions keeps the cap error"
    );

    let op = taken_name.header().op;
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.pop().unwrap();
    });
    let reply = metadata.apply_prepare(taken_name);
    assert_ne!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    consensus.advance_commit_max(op);
    consensus.advance_commit_min(op);
    assert!(
        create(FIRST_CLIENT + 1, "fresh", 1).is_ok(),
        "the refused create must free its reservation"
    );
}

/// The gate that lets a create past the cap reach its own apply error reads
/// the committed state, and an op in flight can change its verdict before
/// the create applies: here it creates the create's stream. Such a create
/// must not take the node past the cap.
#[test]
fn given_create_behind_its_uncommitted_stream_when_past_partitions_cap_should_not_pass_the_cap() {
    const PARTITIONS_MAX: u32 = 2;
    const STREAM: &str = "pending";
    const ROOT_CLIENT: u128 = 1;
    let metadata = primary_with_clients(
        NoopBus,
        users_with_topic_manager(),
        stream_with_one_partition(),
        TOPIC_MANAGER,
        [],
    );
    metadata.set_partitions_max(PARTITIONS_MAX);
    let consensus = metadata.consensus.as_ref().unwrap();
    let create = || {
        metadata.prepare_request(create_topic_request_with_count(
            ROOT_CLIENT + 1,
            0,
            WireIdentifier::named(STREAM).unwrap(),
            "topic",
            PARTITIONS_MAX,
        ))
    };
    let mut in_flight = vec![
        metadata
            .prepare_request(create_stream_request(ROOT_CLIENT, 1, STREAM))
            .unwrap(),
    ];
    consensus.pipeline_message(PlaneKind::Metadata, &in_flight[0]);

    let behind = create();
    if let Ok(prepare) = &behind {
        consensus.pipeline_message(PlaneKind::Metadata, prepare);
        in_flight.push(prepare.clone());
    }
    for prepare in in_flight {
        let op = prepare.header().op;
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.pop().unwrap();
        });
        metadata.apply_prepare(prepare);
        consensus.advance_commit_max(op);
        consensus.advance_commit_min(op);
    }
    let partitions = metadata.mux_stm.streams().partition_count();
    assert!(
        partitions <= PARTITIONS_MAX as usize,
        "{partitions} partitions committed past the cap of {PARTITIONS_MAX}"
    );
    assert!(
        matches!(behind, Err(IggyError::TransientNotAccepted)),
        "a create whose gate an op in flight can change must wait, got {:?}",
        behind.err()
    );
    assert!(
        matches!(create(), Err(IggyError::PartitionsLimitReached)),
        "once its stream committed, the create must get the cap's error"
    );
}

/// A cap refusal answers a well-formed request: the wire ingress and the
/// promotion of a queued create reply with the cap's code and keep the
/// session.
#[compio::test]
async fn given_create_past_token_cap_when_wire_or_queue_submits_should_reply_52_without_eviction() {
    const WIRE_CLIENT: u128 = FIRST_CLIENT;
    const QUEUED_CLIENT: u128 = FIRST_CLIENT + 1;
    let metadata = primary_with_clients(
        ClientSendSpyBus::default(),
        users_holding_token().into(),
        StreamsInner::new(),
        TOKEN_OWNER,
        WIRE_CLIENT..=QUEUED_CLIENT,
    );
    metadata.set_max_tokens_per_user(TOKEN_CAP);
    let consensus = metadata.consensus.as_ref().unwrap();
    let create = |client: u128| {
        pat_request(
            client,
            1,
            Operation::CreatePersonalAccessToken,
            &token_create("next").to_bytes(),
        )
    };
    let cap_code = IggyError::PersonalAccessTokensLimitReached(TOKEN_OWNER, TOKEN_CAP).as_code();

    metadata.on_request(create(WIRE_CLIENT)).await;
    {
        let replies = consensus.message_bus().client_replies.borrow();
        assert_eq!(replies.len(), 1, "the wire ingress must answer the refusal");
        let frame = replies[0].first();
        let header =
            bytemuck::checked::from_bytes::<ReplyHeader>(&frame[..size_of::<ReplyHeader>()]);
        assert_eq!(
            header.command,
            Command::Reply,
            "a cap refusal must not evict"
        );
        assert_eq!(
            iggy_binary_protocol::result_code(&frame[size_of::<ReplyHeader>()..]),
            Some(cap_code)
        );
    }

    let (queued, mut receiver) = consensus::RequestEntry::with_subscriber(create(QUEUED_CLIENT));
    assert!(consensus.push_queued_request(queued).is_ok());
    metadata.drain_request_queue_into_prepares().await;
    let std::task::Poll::Ready(Ok(reply)) = futures::poll!(&mut receiver) else {
        panic!("the promotion must answer a queued create past the cap");
    };
    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(cap_code)
    );
    assert_eq!(
        consensus.pipeline_len(),
        0,
        "a create past the cap must not be prepared"
    );
}

/// A new primary holds the cut its predecessor prepared in the journal
/// before its pipeline holds it, and nothing may land after the cut.
#[compio::test]
async fn given_an_uncommitted_metadata_cut_in_the_journal_when_submitting_should_refuse_client_and_in_process_requests()
 {
    let directory = tempfile::tempdir().expect("directory");
    let mut streams = StreamsInner::new();
    streams
        .cluster
        .metadata_transitions
        .insert(20, staging_metadata_transition());
    let mut metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        streams,
        0,
        [FIRST_CLIENT],
    );
    metadata.journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .expect("journal"),
    );
    let consensus = metadata.consensus.as_ref().expect("consensus");
    let cut = build_prepare_message(
        consensus,
        &RoutedRequestHeader::default(),
        Operation::ReportClusterTransition,
        &ReportClusterTransitionRequest::MetadataCut {
            operation_id: 20,
            source_epoch: 0,
            target_digest: 0,
            cut_view: 0,
        }
        .to_bytes(),
    );
    consensus.sequencer().set_sequence(cut.header().op);
    metadata
        .journal
        .as_ref()
        .expect("journal")
        .handle()
        .append(cut)
        .await
        .expect("append the cut");

    metadata
        .on_request(create_stream_request(FIRST_CLIENT, 1, "after"))
        .await;
    assert_eq!(
        consensus.pipeline_len(),
        0,
        "a client request must not be prepared after the cut"
    );
    assert!(
        consensus.pop_queued_request().is_some(),
        "the client request waits in the queue"
    );
    let staged = ReportClusterTransitionRequest::MetadataStaged {
        operation_id: 20,
        node: 3,
        incarnation: 0x13,
    };
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&staged)
            .await,
        Err(MetadataSubmitError::PipelineFull)
    );
    assert_eq!(consensus.pipeline_len(), 0);
}

#[test]
fn given_an_empty_metadata_journal_when_a_static_disk_reports_should_reserve_op_one_for_root() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().expect("metadata group");
    let report = ReportClusterTransitionRequest::BindStaticDisk {
        slot: 0,
        incarnation: 1,
    };
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&report)
            .now_or_never(),
        Some(Err(MetadataSubmitError::NotCaughtUp))
    );
    assert_eq!(consensus.sequencer().current_sequence(), 0);
}

#[test]
fn given_an_open_voter_removal_when_a_store_duty_reaches_the_departing_voter_should_refuse_it_and_the_cut()
 {
    for (holds_claim, duty) in [
        (false, Some(WireStoreDuty::TransferClaim)),
        (false, Some(WireStoreDuty::Claimed)),
        (true, None),
        (false, None),
    ] {
        let mut streams = movable();
        let _: ManageClusterResponse = reply(&remove_voter(&mut streams, 20, 3, 1));
        if holds_claim {
            streams.cluster.store.claim = Some(StoreClaim {
                node: 3,
                incarnation: StorageIncarnation::from(0x13),
                successor: None,
                revision: 21,
            });
        }
        let record = &streams.cluster.metadata_transitions[&20];
        let report = duty.map_or_else(
            || ReportClusterTransitionRequest::MetadataCut {
                operation_id: 20,
                source_epoch: record.source.epoch,
                target_digest: record.target_digest(),
                cut_view: 0,
            },
            |duty| ReportClusterTransitionRequest::StoreDuty { node: 3, duty },
        );
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            1,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        let consensus = metadata.consensus.as_ref().expect("metadata group");
        consensus.sequencer().set_sequence(1);
        consensus.restore_commit_state(1, 1);

        let submitted = metadata
            .submit_report_cluster_transition_in_process(&report)
            .now_or_never();

        if holds_claim || duty.is_some() {
            assert_eq!(
                submitted,
                Some(Err(MetadataSubmitError::DepartingVoterDuty(3)))
            );
            assert_eq!(consensus.pipeline_len(), 0);
        } else {
            assert_eq!(submitted, None, "a cut without a duty waits for its commit");
            assert_eq!(consensus.pipeline_len(), 1);
        }
    }
}

#[test]
fn given_a_pending_topic_create_when_cutting_a_voter_removal_should_wait_for_the_create() {
    let mut streams = movable();
    let _: ManageClusterResponse = reply(&remove_voter(&mut streams, 20, 3, 1));
    let record = &streams.cluster.metadata_transitions[&20];
    let cut = ReportClusterTransitionRequest::MetadataCut {
        operation_id: 20,
        source_epoch: record.source.epoch,
        target_digest: record.target_digest(),
        cut_view: 0,
    };
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        streams,
        1,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    leave_pending(consensus, Operation::CreateTopicWithAssignments);
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&cut)
            .now_or_never(),
        Some(Err(MetadataSubmitError::NotCaughtUp))
    );
    assert_eq!(consensus.pipeline_len(), 1);
    drop_uncommitted_suffix(consensus);
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&cut)
            .now_or_never(),
        None
    );
    assert_eq!(consensus.pipeline_len(), 1);
}

#[test]
fn given_a_dead_heir_when_releasing_it_should_wait_only_for_pending_ops_that_can_move_its_fence() {
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        dead_heir(),
        1,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    let release = ReportClusterTransitionRequest::StoreDuty {
        node: 1,
        duty: WireStoreDuty::FencedOwnerReleased {
            successor: Some(2),
            incarnation: 0x11,
        },
    };
    let settled = ReportClusterTransitionRequest::StoreDuty {
        node: 1,
        duty: WireStoreDuty::ObjectsSettled { successor: Some(2) },
    };
    for operation in [
        Operation::UpdateTopicResolved,
        Operation::CreateTopicWithAssignments,
        Operation::DeletePartitions,
        Operation::ManageClusterResolved,
        Operation::BindClusterNode,
        Operation::ReportClusterTransition,
    ] {
        leave_pending(consensus, operation);
        assert_eq!(
            metadata
                .submit_report_cluster_transition_in_process(&release)
                .now_or_never(),
            Some(Err(MetadataSubmitError::NotCaughtUp)),
            "{operation:?}"
        );
        assert_eq!(consensus.pipeline_len(), 1);
        drop_uncommitted_suffix(consensus);
    }

    leave_pending(consensus, Operation::CreateStream);
    let expected = build_prepare_message(
        consensus,
        &RoutedRequestHeader::default(),
        Operation::ReportClusterTransition,
        &settled.to_bytes(),
    );
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&release)
            .now_or_never(),
        None,
        "a new stream cannot move the fence"
    );
    assert_eq!(consensus.pipeline_len(), 2);
    let submitted = consensus.with_pipeline(|pipeline| {
        pipeline
            .entry_by_op(expected.header().op)
            .expect("the settlement")
            .header
    });
    assert_eq!(
        (submitted.operation, submitted.checksum_body),
        (
            Operation::ReportClusterTransition,
            expected.header().checksum_body
        )
    );
}

#[test]
fn given_a_pending_cluster_change_when_a_report_names_a_duty_holder_should_wait_for_it() {
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        movable(),
        1,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    let submit = |node, duty| {
        metadata
            .submit_report_cluster_transition_in_process(
                &ReportClusterTransitionRequest::StoreDuty { node, duty },
            )
            .now_or_never()
    };
    let names_a_holder = [
        (1, WireStoreDuty::ObjectsSettled { successor: Some(3) }),
        (3, WireStoreDuty::Claimed),
        (3, WireStoreDuty::TransferClaim),
        (3, WireStoreDuty::ReplaceClaimSuccessor),
    ];

    for (node, duty) in names_a_holder {
        leave_pending(consensus, Operation::ManageClusterResolved);
        assert_eq!(
            submit(node, duty),
            Some(Err(MetadataSubmitError::NotCaughtUp)),
            "the pending change can remove voter 3: {duty:?}"
        );
        assert_eq!(consensus.pipeline_len(), 1);
        drop_uncommitted_suffix(consensus);

        leave_pending(consensus, Operation::ReportClusterTransition);
        assert_eq!(submit(node, duty), None, "{duty:?}");
        assert_eq!(consensus.pipeline_len(), 2);
        drop_uncommitted_suffix(consensus);
    }
    leave_pending(consensus, Operation::ManageClusterResolved);
    assert_eq!(
        submit(1, WireStoreDuty::ObjectsSettled { successor: None }),
        None,
        "nobody takes a duty over"
    );
}

#[test]
fn given_a_settlement_that_closes_a_release_cycle_when_submitted_should_refuse_it() {
    let mut streams = movable();
    inherit_objects(&mut streams);
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        streams,
        1,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    for (successor, expected, pipelined) in [(0, Some(Ok(false)), 0), (2, None, 1)] {
        let settled = ReportClusterTransitionRequest::StoreDuty {
            node: 1,
            duty: WireStoreDuty::ObjectsSettled {
                successor: Some(successor),
            },
        };
        assert_eq!(
            metadata
                .submit_report_cluster_transition_in_process(&settled)
                .now_or_never(),
            expected,
            "successor {successor}"
        );
        assert_eq!(consensus.pipeline_len(), pipelined);
    }
}

#[test]
fn given_a_pending_topic_create_when_admitting_a_voter_removal_should_ask_for_a_retry() {
    let streams = movable();
    let removal = voter_removal(streams.cluster.revision, 3);
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        streams,
        0,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    leave_pending(consensus, Operation::CreateTopicWithAssignments);
    let admitted = || {
        metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &removal,
            ))
            .map(|prepare| prepare.header().operation)
    };

    assert_eq!(admitted(), Err(IggyError::TransientNotAccepted));
    drop_uncommitted_suffix(consensus);
    assert_eq!(admitted(), Ok(Operation::ManageClusterResolved));
}

#[test]
fn given_a_voter_that_sweeps_for_another_node_when_admitting_its_removal_should_refuse() {
    for (inherits, expected) in [
        (true, Err(IggyError::ClusterStoreObjectsHeld)),
        (false, Ok(Operation::ManageClusterResolved)),
    ] {
        let mut streams = movable();
        if inherits {
            inherit_objects(&mut streams);
        }
        let removal = voter_removal(streams.cluster.revision, 1);
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata.mux_stm.users().ensure_root_user("root", "hash");

        let admitted = metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &removal,
            ))
            .map(|prepare| prepare.header().operation);

        assert_eq!(admitted, expected, "inherits objects: {inherits}");
    }
}

#[test]
fn given_a_full_transition_history_when_admitting_a_voter_removal_should_wait_for_its_cleanup() {
    let _limit = ClusterHistoryLimit::new(1);
    let mut streams = movable();
    let _: ManageClusterResponse = reply(&remove_voter(&mut streams, 20, 3, 1));
    let cancelled = resolved_request(
        21,
        streams.cluster.revision,
        WireClusterAction::CancelOperation { operation_id: 20 },
    );
    let _: ManageClusterResponse = reply(&apply_at(&mut streams, &cancelled, client(21)));
    for (pruned, expected) in [
        (false, Err(IggyError::TransientNotAccepted)),
        (true, Ok(Operation::ManageClusterResolved)),
    ] {
        let mut streams = streams.clone();
        if pruned {
            let cleanup = streams.cluster_cleanup().expect("a record to prune");
            assert_eq!(report(&mut streams, cleanup, 22).code, 0);
        }
        let removal = voter_removal(streams.cluster.revision, 3);
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata.mux_stm.users().ensure_root_user("root", "hash");

        let admitted = metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &removal,
            ))
            .map(|prepare| prepare.header().operation);

        assert_eq!(admitted, expected, "pruned: {pruned}");
    }
}

#[test]
fn given_a_released_disk_without_a_receipt_when_binding_its_old_slot_should_refuse() {
    for (disk, refused) in [(0x13_u128, true), (0x23, false)] {
        let mut streams = learner_fixture();
        let evacuation = resolved_request(
            20,
            streams.cluster.revision,
            WireClusterAction::EvacuateNode { node: 3 },
        );
        let _: ManageClusterResponse = reply(&apply_at(&mut streams, &evacuation, client(20)));
        streams
            .advance_placement(20, 20, WirePlacementStep::Settle, 21, START_US)
            .expect("the evacuation completes");
        let admission = admission_request(22, 21, Some(3), EXPIRES_US);
        let _: ManageClusterResponse = reply(&apply_at(&mut streams, &admission, client(22)));
        streams.cluster.placements.clear();
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            1,
            [FIRST_CLIENT],
        );

        let bound = metadata
            .submit_bind_node_in_process(22, StorageIncarnation::from(disk), None)
            .now_or_never();

        assert_eq!(
            matches!(
                bound,
                Some(Ok(NodeBinding::Refused(IggyError::ClusterAdmissionRefused)))
            ),
            refused,
            "disk {disk:#x}: {bound:?}"
        );
        let consensus = metadata.consensus.as_ref().expect("metadata group");
        assert_eq!(consensus.pipeline_len(), usize::from(!refused));
    }
}

#[test]
fn given_a_pending_origin_recovery_when_admitting_a_cluster_change_should_refuse_it() {
    let refused = [
        WireClusterAction::RemoveMetadataVoter {
            node: 3,
            primary_node: 2,
        },
        WireClusterAction::MaintainNode { node: 1 },
        WireClusterAction::EvacuateNode { node: 3 },
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
        WireClusterAction::ReplaceNode { node: 2, spare: 3 },
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![3],
            primary_node: 0,
        }),
    ];
    for (index, action) in refused.into_iter().enumerate() {
        let admitted = admit_during_recovery(movable(), &action, true);
        assert_eq!(
            admitted,
            Err(IggyError::ClusterOriginRecoveryPending),
            "{action:?}"
        );
        if index < 3 {
            assert_eq!(
                admit_during_recovery(movable(), &action, false),
                Ok(Operation::ManageClusterResolved),
                "{action:?} without a recovery"
            );
        }
    }
}

#[test]
fn given_a_pending_origin_recovery_when_admitting_a_cancel_or_a_retry_should_pass_it() {
    let maintenance = WireClusterAction::MaintainNode { node: 1 };
    let mut retried = movable();
    let opening = resolved_request(40, retried.cluster.revision, maintenance.clone());
    let _opened: ManageClusterResponse = reply(&apply_at(&mut retried, &opening, client(20)));
    let cancel = WireClusterAction::CancelOperation { operation_id: 20 };

    assert_eq!(
        admit_during_recovery(retried.clone(), &cancel, true),
        Ok(Operation::ManageClusterResolved)
    );
    assert_eq!(
        admit_during_recovery(retried, &maintenance, true),
        Ok(Operation::ManageClusterResolved),
        "a retry of request 40"
    );
}

/// Node 0 leads while the open removal of node 0 makes node 1 the claimer,
/// which runs the recovery, so node 0 lets through a window of its own and
/// the removal of node 1 while node 1 owes no claim.
#[test]
fn given_a_pending_origin_recovery_when_the_claimer_does_not_lead_should_admit_its_removal() {
    let removing_zero = || {
        let mut streams = movable();
        let mut target = streams.cluster.metadata_configuration.clone().unwrap();
        target.members.retain(|node| *node != 0);
        target.incarnations.remove(0);
        for partition_id in 0..2 {
            let namespace = IggyNamespace::new(0, 0, partition_id);
            let incarnation = partition(&streams, partition_id).created_revision;
            streams.reconfigure_partition(namespace, incarnation, &target, 1, None);
        }
        reply(&remove_voter(&mut streams, 20, 0, 1));
        streams
    };
    let refusal = |streams: StreamsInner, action: WireClusterAction| {
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata
            .applied_frontier()
            .set_origin_recovery_pending(true);
        metadata.refuse_during_origin_recovery(&ManageClusterRequest {
            request_id: 40,
            expected_revision: 0,
            action,
        })
    };

    for action in [
        WireClusterAction::RemoveMetadataVoter {
            node: 1,
            primary_node: 2,
        },
        WireClusterAction::EvacuateNode { node: 1 },
        WireClusterAction::MaintainNode { node: 0 },
    ] {
        assert_eq!(
            refusal(removing_zero(), action.clone()),
            Ok(()),
            "{action:?}"
        );
        assert_eq!(
            refusal(movable(), action.clone()),
            Err(IggyError::ClusterOriginRecoveryPending),
            "node 0 claims, so it refuses {action:?}"
        );
    }
    assert_eq!(
        refusal(removing_zero(), WireClusterAction::MaintainNode { node: 2 }),
        Err(IggyError::ClusterOriginRecoveryPending)
    );
    assert_eq!(
        admit_during_recovery(
            removing_zero(),
            &WireClusterAction::MaintainNode { node: 0 },
            true
        ),
        Ok(Operation::ManageClusterResolved)
    );
}

/// Admit `action` as request 40 on the primary node 0 over `streams`, with
/// an origin recovery `pending` or not.
fn admit_during_recovery(
    streams: StreamsInner,
    action: &WireClusterAction,
    pending: bool,
) -> Result<Operation, IggyError> {
    let change = ManageClusterRequest {
        request_id: 40,
        expected_revision: streams.cluster.revision,
        action: action.clone(),
    }
    .to_bytes();
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        streams,
        0,
        [FIRST_CLIENT],
    );
    metadata.set_static_roster(3);
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    metadata
        .applied_frontier()
        .set_origin_recovery_pending(pending);
    metadata
        .prepare_request(pat_request(
            FIRST_CLIENT,
            1,
            Operation::ManageCluster,
            &change,
        ))
        .map(|prepare| prepare.header().operation)
}

#[test]
fn given_a_placement_waiting_for_its_voter_change_when_admitting_its_cancel_should_cancel_the_change()
 {
    let mut streams = learner_fixture();
    let redistribution = resolved_request(
        20,
        streams.cluster.revision,
        WireClusterAction::RedistributeNodes { nodes: vec![3] },
    );
    let _started: ManageClusterResponse =
        reply(&apply_at(&mut streams, &redistribution, client(20)));
    let cancellation = ManageClusterRequest {
        request_id: 40,
        expected_revision: streams.cluster.revision,
        action: WireClusterAction::CancelOperation { operation_id: 20 },
    }
    .to_bytes();
    let mut promoting = streams.clone();
    promoting
        .advance_placement(
            20,
            20,
            WirePlacementStep::MetadataVoters { primary: 0 },
            21,
            START_US,
        )
        .expect("the promotion starts");
    for (streams, pending, expected) in [
        (streams.clone(), None, Ok(20)),
        (
            streams.clone(),
            Some(Operation::ReportClusterTransition),
            Err(IggyError::TransientNotAccepted),
        ),
        (streams, Some(Operation::CreateStream), Ok(20)),
        (promoting.clone(), None, Ok(21)),
        (
            promoting,
            Some(Operation::ReportClusterTransition),
            Err(IggyError::TransientNotAccepted),
        ),
    ] {
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata.mux_stm.users().ensure_root_user("root", "hash");
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.sequencer().set_sequence(1);
        consensus.restore_commit_state(1, 1);
        if let Some(operation) = pending {
            leave_pending(consensus, operation);
        }

        let cancelled = metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &cancellation,
            ))
            .map(|prepare| {
                let resolved = ManageClusterResolvedRequest::decode_from(prepare.body())
                    .expect("a resolved request");
                let WireClusterAction::CancelOperation { operation_id } = resolved.request.action
                else {
                    panic!("not a cancel: {:?}", resolved.request.action);
                };
                operation_id
            });

        assert_eq!(cancelled, expected, "pending: {pending:?}");
    }
}

#[test]
fn given_an_uncommitted_cluster_change_when_asking_for_one_should_report_it_until_it_leaves_the_pipeline()
 {
    let metadata = primary_with_clients(
        NoopBus,
        UsersInner::new().into(),
        movable(),
        0,
        [FIRST_CLIENT],
    );
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    assert!(!metadata.has_pending_cluster_change());

    leave_pending(consensus, Operation::CreateStream);
    assert!(!metadata.has_pending_cluster_change());
    leave_pending(consensus, Operation::ManageClusterResolved);
    assert!(metadata.has_pending_cluster_change());

    drop_uncommitted_suffix(consensus);
    assert!(!metadata.has_pending_cluster_change());
}

/// Prepare `operation` after the last op and leave it uncommitted.
fn leave_pending(consensus: &VsrConsensus<NoopBus>, operation: Operation) {
    let pending = build_prepare_message(consensus, &RoutedRequestHeader::default(), operation, &[]);
    consensus.sequencer().set_sequence(pending.header().op);
    consensus.pipeline_message(PlaneKind::Metadata, &pending);
}

fn voter_removal(expected_revision: u64, node: u8) -> Vec<u8> {
    ManageClusterRequest {
        request_id: 40,
        expected_revision,
        action: WireClusterAction::RemoveMetadataVoter {
            node,
            primary_node: 2,
        },
    }
    .to_bytes()
    .to_vec()
}

/// The metadata group of nodes 0 to 2 growing to node 3, which staged.
fn staging_metadata_transition() -> MetadataTransitionRecord {
    MetadataTransitionRecord {
        operation_id: 20,
        request_id: 1,
        source: StoredConfiguration {
            epoch: 0,
            members: vec![0, 1, 2],
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: vec![0, 1, 2, 3],
            incarnations: [0x10, 0x11, 0x12, 0x13]
                .map(StorageIncarnation::from)
                .to_vec(),
        },
        primary_node: 0,
        staged_nodes: 1 << 3,
        phase: BootstrapPhase::Authorized,
        created_at_us: 0,
        updated_op: 0,
    }
}

/// Clients the cap tests register, above those `placement_metadata`
/// registers as root.
pub(super) const FIRST_CLIENT: u128 = 11;

/// A primary of three replicas, so its prepares wait in the pipeline, over
/// `users` and `streams`, with `clients` registered as `user_id`.
pub(super) fn primary_with_clients<B: MessageBus>(
    bus: B,
    users: Users,
    streams: StreamsInner,
    user_id: u32,
    clients: impl IntoIterator<Item = u128>,
) -> IggyMetadata<VsrConsensus<B>, PrepareJournal, (), TestMux> {
    let mut metadata = placement_metadata_with_bus(bus);
    metadata.mux_stm = Rc::new(TestMux::new((users, (streams.into(), ()))));
    for client in clients {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client, user_id, [0x5a; 32], register_reply(client, 1))
            .unwrap();
    }
    metadata
}

/// What a view change that truncates the uncommitted suffix leaves on the
/// old primary: `handle_start_view` clears the pipeline and moves the head
/// to the announced op, here the commit.
fn drop_uncommitted_suffix<B: MessageBus>(consensus: &VsrConsensus<B>) {
    consensus.clear_pipeline();
    consensus.sequencer().set_sequence(consensus.commit_min());
}

const TOKEN_CAP: u32 = 1;

fn token_delete() -> DeletePersonalAccessTokenRequest {
    DeletePersonalAccessTokenRequest {
        user_id: TOKEN_OWNER,
        name: WireName::new(TOKEN_NAME).unwrap(),
        only_if_expired: false,
    }
}

/// `TOKEN_OWNER` holding `TOKEN_NAME`, which fills `TOKEN_CAP`.
pub(super) fn users_holding_token() -> UsersInner {
    let mut users = UsersInner::new();
    let created = StateHandler::apply(&token_create(TOKEN_NAME), &mut users, IggyTimestamp::now());
    assert_eq!(created.code, 0, "the fixture token must be created");
    users
}

/// A plane over `users` that caps each user at `TOKEN_CAP` tokens.
pub(super) fn metadata_capped_over(
    users: UsersInner,
) -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let mut metadata = metadata_plane();
    metadata.mux_stm = Rc::new(TestMux::new((
        users.into(),
        (StreamsInner::new().into(), ()),
    )));
    metadata.set_max_tokens_per_user(TOKEN_CAP);
    metadata
}

#[test]
fn given_zero_partitions_create_past_partitions_cap_when_validating_should_admit() {
    assert!(validate_partitions_limit(10, 0, 12).is_ok());
}

#[test]
fn given_create_reaching_partitions_cap_when_validating_should_admit() {
    assert!(validate_partitions_limit(10, 4, 6).is_ok());
}

#[test]
fn given_create_past_partitions_cap_when_validating_should_deny() {
    assert!(matches!(
        validate_partitions_limit(10, 5, 6),
        Err(IggyError::PartitionsLimitReached)
    ));
    assert!(matches!(
        validate_partitions_limit(10, 1, 10),
        Err(IggyError::PartitionsLimitReached)
    ));
}

#[test]
fn given_removed_metadata_voter_when_checking_applied_settled_primary_should_return_false() {
    let mut metadata = placement_metadata();
    assert!(metadata.is_applied_settled_primary());

    let mut streams = StreamsInner::new();
    let _: Option<MetadataTransitionRecord> = streams.cluster.metadata_transitions.insert(
        21,
        MetadataTransitionRecord {
            operation_id: 21,
            request_id: 1,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![1, 2, 3],
                incarnations: Vec::new(),
            },
            primary_node: 1,
            staged_nodes: 0,
            phase: BootstrapPhase::Confirmed {
                cut_op: 21,
                target_view: 1,
                confirm_op: 22,
            },
            created_at_us: 0,
            updated_op: 0,
        },
    );
    metadata.mux_stm = Rc::new(TestMux::new((
        UsersInner::new().into(),
        (streams.into(), ()),
    )));

    assert!(
        !metadata.is_applied_settled_primary(),
        "a removed metadata voter must not report applied settled primary"
    );
}

#[test]
fn given_retained_source_primary_when_transition_cuts_or_confirms_should_reject_until_target_epoch()
{
    let mut metadata = placement_metadata();
    let authorized = staging_metadata_transition();

    let set_transition =
        |metadata: &mut IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>,
         record: MetadataTransitionRecord| {
            let mut streams = StreamsInner::new();
            let _: Option<MetadataTransitionRecord> =
                streams.cluster.metadata_transitions.insert(20, record);
            metadata.mux_stm = Rc::new(TestMux::new((
                UsersInner::new().into(),
                (streams.into(), ()),
            )));
        };

    // Before the cut applies, the source primary stays active.
    set_transition(&mut metadata, authorized.clone());
    assert!(metadata.is_applied_settled_primary());
    assert!(metadata.applied_frontier().applied_settled_primary_hint());

    // Once the cut applies, a retained source primary running at epoch 0 is sealed.
    let cut = MetadataTransitionRecord {
        phase: BootstrapPhase::Cut {
            cut_op: 21,
            cut_view: 0,
            target_view: 4,
        },
        ..authorized.clone()
    };
    set_transition(&mut metadata, cut.clone());
    assert!(
        !metadata.is_applied_settled_primary(),
        "a source primary behind a cut transition must not report applied settled primary"
    );
    assert!(!metadata.applied_frontier().applied_settled_primary_hint());

    // Same if the transition is already confirmed while this node still runs the source epoch.
    let confirmed = MetadataTransitionRecord {
        phase: BootstrapPhase::Confirmed {
            cut_op: 21,
            target_view: 4,
            confirm_op: 22,
        },
        ..authorized
    };
    set_transition(&mut metadata, confirmed);
    assert!(
        !metadata.is_applied_settled_primary(),
        "a source primary behind a confirmed transition must not report applied settled primary"
    );
    assert!(!metadata.applied_frontier().applied_settled_primary_hint());

    // Entering the target epoch as the target primary (node 0 at view 4 over 4 members) restores it.
    let target = consensus::GroupConfiguration::try_from(&cut.target).expect("target config");
    let consensus = metadata.consensus.as_ref().expect("consensus");
    consensus
        .enter_configuration_in_place(target, 4)
        .expect("enters target epoch");
    assert!(
        !metadata.is_applied_settled_primary(),
        "the superblock does not hold the target epoch yet"
    );
    let state = consensus.vsr_state(0, 0);
    consensus.mark_superblock_durable(state.view, state.log_view);
    consensus.mark_adopted_view_durable(state.adopted_view.as_ref());
    consensus.mark_storage_recovery_durable(state.storage_recovering);
    consensus.mark_history_certificate_durable(state.history_certificate());
    assert!(metadata.is_applied_settled_primary());
    assert!(metadata.applied_frontier().applied_settled_primary_hint());
}

#[test]
fn given_a_confirmed_transition_when_the_node_runs_the_source_epoch_should_seal_the_source() {
    let mut metadata = placement_metadata();
    let authorized = staging_metadata_transition();
    let confirmed = MetadataTransitionRecord {
        phase: BootstrapPhase::Confirmed {
            cut_op: 21,
            target_view: 4,
            confirm_op: 22,
        },
        ..authorized.clone()
    };
    let mut streams = StreamsInner::new();
    let _: Option<MetadataTransitionRecord> =
        streams.cluster.metadata_transitions.insert(20, confirmed);
    metadata.mux_stm = Rc::new(TestMux::new((
        UsersInner::new().into(),
        (streams.into(), ()),
    )));
    let consensus = metadata.consensus.as_ref().expect("consensus");
    assert!(
        metadata.source_sealed_by_cut(consensus),
        "a node below a confirmed target must not prepare in the source epoch"
    );

    let target =
        consensus::GroupConfiguration::try_from(&authorized.target).expect("target config");
    consensus
        .enter_configuration_in_place(target, 4)
        .expect("enters target epoch");
    assert!(!metadata.source_sealed_by_cut(consensus));
}

#[compio::test]
async fn given_pending_membership_changes_when_checking_maintain_voter_step_and_recovery_should_defer()
 {
    // `has_pending_cluster_change` must see `ReportClusterTransition` too.
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().expect("consensus");
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    assert!(!metadata.has_pending_cluster_change());
    leave_pending(consensus, Operation::ReportClusterTransition);
    assert!(metadata.has_pending_cluster_change());

    // `MaintainNode` defers on pending membership ops, not unrelated stream DDL.
    let maintain = ManageClusterRequest {
        request_id: 41,
        expected_revision: 0,
        action: WireClusterAction::MaintainNode { node: 0 },
    }
    .to_bytes();
    for (pending, expected) in [
        (
            Operation::ReportClusterTransition,
            Err(IggyError::TransientNotAccepted),
        ),
        (
            Operation::ManageClusterResolved,
            Err(IggyError::TransientNotAccepted),
        ),
        (
            Operation::CreateStream,
            Ok(Operation::ManageClusterResolved),
        ),
    ] {
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            StreamsInner::new(),
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata.mux_stm.users().ensure_root_user("root", "hash");
        let consensus = metadata.consensus.as_ref().expect("consensus");
        consensus.sequencer().set_sequence(1);
        consensus.restore_commit_state(1, 1);
        leave_pending(consensus, pending);
        let result = metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &maintain,
            ))
            .map(|prepare| prepare.header().operation);
        assert_eq!(result, expected, "pending={pending:?}");
    }

    // `AdvancePlacement(MetadataVoters)` defers on pending membership ops too.
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().expect("consensus");
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    leave_pending(consensus, Operation::ManageClusterResolved);
    let voter_step = ReportClusterTransitionRequest::AdvancePlacement {
        operation_id: 20,
        expected_revision: 20,
        step: WirePlacementStep::MetadataVoters { primary: 0 },
    };
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&voter_step)
            .await,
        Err(MetadataSubmitError::InProgress)
    );
}

#[test]
fn given_a_pending_origin_recovery_when_checking_refusal_silently_should_log_no_warning() {
    let metadata = placement_metadata();
    metadata.set_static_roster(3);
    metadata
        .applied_frontier()
        .set_origin_recovery_pending(true);
    let request = ManageClusterRequest {
        request_id: 55,
        expected_revision: 0,
        action: WireClusterAction::MaintainNode { node: 0 },
    };

    let silent_events = server_common::tracing_capture::logged_events(|| {
        assert!(metadata.is_refused_during_origin_recovery(&request));
    });
    assert_eq!(silent_events.len(), 0);

    let refusal_events = server_common::tracing_capture::logged_events(|| {
        assert_eq!(
            metadata.refuse_during_origin_recovery(&request),
            Err(IggyError::ClusterOriginRecoveryPending)
        );
    });
    assert_eq!(refusal_events.len(), 1);
}
