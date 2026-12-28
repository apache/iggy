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
    clippy::let_underscore_untyped,
    clippy::let_underscore_must_use,
    reason = "test code discards the results that it does not assert on, reuses names for \
              each step, and ignores the outcome of setup steps"
)]

#[cfg(feature = "simulator")]
use super::segments::merge_listed_segment;
use super::*;
use crate::impls::recovery::{RecoveryError, ReplicaIdentity, recover};
use crate::stm::StateHandler;
use crate::stm::authz::GatedApply;

use crate::stm::cluster::tests::{learner_fixture, movable};
use crate::stm::cluster::{MetadataTransitionRecord, StoredConfiguration};

use crate::stm::consumer_group::JoinConsumerGroupRequest;
use crate::stm::lifecycle::{
    CompleteLifecycleRequest, LifecycleCompletion, apply_with_lifecycle_completion,
};
#[cfg(feature = "simulator")]
use crate::stm::segment::SegmentMerge;
#[cfg(feature = "simulator")]
use crate::stm::segment::tests::{
    DROPS_REMOVED, KEEPS_REMOVED, OPAQUE_FILE_BYTES_MAX, OPAQUE_STEP_BYTES, add_in_steps,
    assert_opaque_outputs, end_in_steps, merged, opaque_inputs, removed_streams,
};
use crate::stm::segment::tests::{
    create_stream, create_topic, delete_stream, encode_files, every_stream, one_record,
};
use crate::stm::segment::{
    FULL_MERGE_ENTRY_RATIO, first_merge_input, segment_entries, segment_file_name,
};
use crate::stm::shadow::{ShadowStream, ShadowTopicRequest, ShadowTopicTarget};
use crate::stm::snapshot::tests::{FORMAT_TWENTY_ONE, encode_as_earlier_format};
use crate::stm::snapshot::{RestoreSnapshot, SNAPSHOT_FORMAT_VERSION, peek_format_version};
use crate::stm::stream::tests::populated_catalog;
use crate::stm::stream::{Streams, StreamsInner, StreamsSnapshot};
use crate::stm::user::{DeletePersonalAccessTokenRequest, PAT_TOKEN_HASH_BYTES, Users, UsersInner};
use consensus::{
    Consensus, EXPIRED_SESSION_REQUEST_ID, HistoryRecovery, LocalPipeline, Plane, PlaneKind,
    StateTransferStage, Status, is_caught_up_primary, verify_prepare_integrity,
};
use server_common::tracing_capture::{LoggedEvent, logged_events, logged_events_while};

use futures::FutureExt;

use super::segments::listed_segment_payload;
use iggy_binary_protocol::codes::CREATE_USER_CODE;
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChangeKind, WireMetadataChangeStatus,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::permissions::{
    WireGlobalPermissions, WirePermissions, WireStreamPermissions,
};

use iggy_binary_protocol::requests::cluster::{
    WireClusterAction, WireMovePartition, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest as WireCreatePartitionsRequest,
    CreatePartitionsWithAssignmentsRequest as PersistedCreatePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, DeleteStreamRequest};
use iggy_binary_protocol::requests::system::RetirementDebt;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest as WireCreateTopicRequest, CreateTopicRequest,
    CreateTopicWithAssignmentsRequest as PersistedCreateTopicRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::requests::users::{CreateUserRequest, DeleteUserRequest};
use iggy_binary_protocol::{
    PrepareOkHeader, RequestHeader, StartViewChangeHeader, StartViewHeader, WireOptions,
};
use iggy_common::wire_conversions::resource_options_from_wire;
use iggy_common::{
    Durability, GeoMode, HeaderValue, IggyExpiry, IggyTimestamp, MetadataChangeGroup, OptionKey,
    OptionStorage, OptionValueCodec, PartitionResizePolicy, ServerKeyContext, StreamEncryptionKey,
    StreamKeyOrigin, TopicCreateOptions, TopicResolvedOptions, TopicType, TopicUpdateOptions,
    UserStatus, UserUpdateOptions, WrapSet, check_critical_options, critical_keys_marker,
    descriptors_for, stream_wrap_set, variadic,
};
use journal::prepare_journal::{DEFAULT_SLOT_COUNT, PrepareJournal};
use journal::superblock::SuperblockContents;
use message_bus::{BusMessage, ConnectionLostFn, JoinHandle, ReplicaForwardFn, SendError};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Frozen;
use server_common::sharding::{IggyNamespace, MAX_STREAMS};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::rc::Rc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

mod admission;
mod checkpoint_jobs;
mod commit_walk;
mod durable_appends;
mod logouts;
mod placement;
mod prepares;
mod segment_checkpoints;
mod segment_merges;
mod segment_roots;
mod segment_transfers;
mod sessions;
mod snapshots;
mod stale_receivers;
mod topic_options;
mod transfers;

type TestMux = MuxStateMachine<variadic!(Users, Streams)>;

#[derive(Default)]
struct CheckpointSuperblock {
    fail: Cell<bool>,
    writes: Cell<usize>,
    /// Each write stays pending for one poll, as on a slow disk.
    park: Cell<bool>,
}

impl SuperblockStore for CheckpointSuperblock {
    async fn write(&self, _payload: &[u8]) -> io::Result<()> {
        self.writes.set(self.writes.get() + 1);
        if self.park.get() {
            yield_now().await;
        }
        if self.fail.get() {
            Err(io::Error::other("injected checkpoint superblock failure"))
        } else {
            Ok(())
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the fake superblock stores nothing to read, so it answers at once"
    )]
    async fn read_latest(&self) -> io::Result<SuperblockContents> {
        Ok(SuperblockContents::Empty)
    }
}

/// Build a peer-shard-style `IggyMetadata` with `consensus`,
/// `journal`, and `snapshot` all `None`. Enough to test the
/// commit-notifier slot without standing up VSR / WAL infrastructure:
/// the test picks `()` for `C` / `J` / `S` since no notifier code path
/// touches their methods.
fn peer_metadata() -> IggyMetadata<(), (), (), TestMux> {
    IggyMetadata::new(None, None, None, None, TestMux::default(), None)
}

fn register_reply(client: u128, session: u64) -> Message<ReplyHeader> {
    build_reply_message(
        &PrepareHeader {
            client,
            op: session,
            operation: Operation::Register,
            ..Default::default()
        },
        &bytes::Bytes::new(),
    )
}

/// No-op bus: `prepare_request` builds a prepare without ever sending, so
/// every method is an unused stub.
#[derive(Debug, Default, Clone)]
struct NoopBus;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the stub accepts every send at once and never waits"
)]
impl MessageBus for NoopBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn monotonic_micros(&self) -> u64 {
        0
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

/// Single-node metadata plane whose `prepare_request` is callable. `J` is
/// `PrepareJournal` in name only (the value is `None`) to satisfy the
/// impl-block bound; no journal or snapshot is constructed.
fn metadata_plane() -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None)
}

/// Replica 1 of three in view 0: a normal backup that is not transferring.
fn backup_plane() -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None)
}

fn lifecycle_completion() -> CompleteLifecycleRequest {
    CompleteLifecycleRequest::new(
        1,
        0,
        vec![LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op: 1,
        }],
    )
    .unwrap()
}

/// A normal backup and a transferring primary both send the caller to the
/// primary of the view, so neither may queue or prepare the op.
#[compio::test]
async fn given_a_backup_or_a_transferring_primary_when_submitting_should_refuse_as_not_primary() {
    const CLIENT: u128 = 1;
    const USER: u32 = 1;
    const SESSION: u64 = 1;
    let transferring = metadata_plane();
    transferring
        .consensus
        .as_ref()
        .unwrap()
        .begin_state_transfer_await();
    for (role, metadata) in [("backup", backup_plane()), ("transferring", transferring)] {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(CLIENT, USER, [0x5a; 32], register_reply(CLIENT, SESSION))
            .unwrap();
        let registration = RegisterRequest {
            credential: CredentialProof::token(1, 1),
            bind_verifier: [0x5a; 32],
        };
        let mut register =
            std::pin::pin!(metadata.submit_register_in_process(CLIENT + 1, USER, registration));
        assert!(
            matches!(
                futures::poll!(register.as_mut()),
                std::task::Poll::Ready(Err(MetadataSubmitError::NotPrimary))
            ),
            "{role}"
        );
        assert_eq!(
            metadata.submit_logout_in_process(CLIENT, SESSION, 2).await,
            Err(MetadataSubmitError::NotPrimary),
            "{role}"
        );
        assert_eq!(
            metadata
                .submit_expired_logout_in_process(CLIENT, Some(SESSION))
                .await,
            Err(MetadataSubmitError::NotPrimary),
            "{role}"
        );
        assert_eq!(
            metadata
                .submit_complete_lifecycle_in_process(lifecycle_completion(), 0)
                .await,
            Err(MetadataSubmitError::NotPrimary),
            "{role}"
        );
        assert_eq!(
            metadata
                .submit_delete_personal_access_token_in_process(
                    USER,
                    WireName::new("expired").unwrap()
                )
                .await,
            Err(MetadataSubmitError::NotPrimary),
            "{role}"
        );
        assert_eq!(
            metadata
                .submit_shadow_topic_in_process(
                    ShadowTopicRequest::RemoveStream {
                        stream_id: 0,
                        source: ShadowStream {
                            origin: "peer".to_owned(),
                            cluster_uid: 1,
                            stream_id: 0,
                        },
                    },
                    usize::MAX,
                )
                .await,
            Err(MetadataSubmitError::NotPrimary),
            "{role}"
        );
        assert!(metadata.consensus.as_ref().unwrap().pipeline_is_empty());
    }
}

/// A primary with a committed op still to apply retries the completion on
/// its next tick, unlike a node that is not the primary.
#[compio::test]
async fn given_a_lagging_primary_when_submitting_a_completion_should_refuse_as_not_caught_up() {
    let metadata = metadata_plane();
    metadata.consensus.as_ref().unwrap().advance_commit_max(1);

    assert_eq!(
        metadata
            .submit_complete_lifecycle_in_process(lifecycle_completion(), 0)
            .await,
        Err(MetadataSubmitError::NotCaughtUp)
    );
}

/// Each reporter shard submits as a client of its own, so a batch of one
/// shard waits only behind that shard's batch in flight.
#[compio::test]
async fn given_a_completion_in_flight_when_another_reporter_submits_should_prepare_it() {
    const FIRST_REPORTER: u16 = 1;
    const SECOND_REPORTER: u16 = 2;
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let mut first = std::pin::pin!(
        metadata.submit_complete_lifecycle_in_process(lifecycle_completion(), FIRST_REPORTER)
    );
    assert!(futures::poll!(first.as_mut()).is_pending());

    let mut second = std::pin::pin!(
        metadata.submit_complete_lifecycle_in_process(lifecycle_completion(), SECOND_REPORTER)
    );
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(consensus.pipeline_len(), 2);
    assert_eq!(
        metadata
            .submit_complete_lifecycle_in_process(lifecycle_completion(), FIRST_REPORTER)
            .await,
        Err(MetadataSubmitError::InProgress)
    );
}

/// The barrier holds every logout until `commit_max` reaches the recovered
/// head. A stale session then resolves without a prepare, which shows that
/// the logout passed the gate.
#[compio::test]
async fn given_a_recovery_barrier_when_logging_out_should_wait_only_until_commit_max_reaches_it() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const STALE_SESSION: u64 = SESSION + 1;
    let metadata = metadata_plane();
    let consensus = metadata.consensus.as_ref().unwrap();
    metadata
        .client_table
        .borrow_mut()
        .commit_register(CLIENT, 1, [0x5a; 32], register_reply(CLIENT, SESSION))
        .unwrap();

    for (barrier, expected) in [
        (
            consensus.commit_max() + 1,
            Err(MetadataSubmitError::NotCaughtUp),
        ),
        (consensus.commit_max(), Ok(consensus.commit_min())),
    ] {
        consensus.set_recovery_barrier(barrier);
        assert_eq!(
            metadata
                .submit_logout_in_process(CLIENT, STALE_SESSION, 2)
                .await,
            expected,
            "barrier {barrier}"
        );
    }
    assert!(consensus.pipeline_is_empty());
}

/// A transferred table can already hold the end markers of the revoking op,
/// next to markers of other users and of earlier ops. The replay of one
/// revocation reports exactly the sessions it ends.
#[test]
fn given_end_markers_in_a_transferred_table_when_replaying_a_revocation_should_report_only_its_sessions()
 {
    const USER: u32 = 1;
    const OTHER_USER: u32 = 2;
    const TOKEN: u64 = 5;
    const OTHER_TOKEN: u64 = 6;
    const OP: u64 = 10;
    const SESSION: u64 = OTHER_TOKEN + 1;
    const PLAIN: u128 = 1;
    const WITH_TOKEN: u128 = 2;
    const KEPT: u128 = 3;
    const OTHER_USERS: u128 = 4;
    const EARLIER: u128 = 5;
    let user = WireUserKey {
        user_id: USER,
        user_created_at: 0,
    };
    let metadata = metadata_plane();
    {
        let mut table = metadata.client_table.borrow_mut();
        for (client, user_id, token_id) in [
            (PLAIN, USER, 0),
            (WITH_TOKEN, USER, TOKEN),
            (KEPT, USER, OTHER_TOKEN),
            (OTHER_USERS, OTHER_USER, TOKEN),
            (EARLIER, USER, TOKEN),
        ] {
            let registration = RegisterRequest {
                credential: CredentialProof::token(0, token_id),
                bind_verifier: [0x5a; 32],
            };
            table
                .commit_registration(
                    client,
                    user_id,
                    &registration,
                    register_reply(client, SESSION),
                )
                .unwrap();
        }
        assert!(table.end_session(EARLIER, USER, SESSION, OP - 1));
        assert_eq!(table.end_user_sessions(USER, OP).len(), 3);
        assert_eq!(table.end_user_sessions(OTHER_USER, OP).len(), 1);
    }
    let header = PrepareHeader {
        op: OP,
        ..Default::default()
    };

    for (revocation, expected) in [
        (Revocation::User(user), vec![PLAIN, WITH_TOKEN, KEPT]),
        (
            Revocation::OtherSessions {
                user,
                kept_client: KEPT,
            },
            vec![PLAIN, WITH_TOKEN],
        ),
        (
            Revocation::Token(RevokedToken {
                user,
                token_id: TOKEN,
            }),
            vec![WITH_TOKEN],
        ),
    ] {
        let changes = apply_user_revocation(
            &*metadata.mux_stm,
            &metadata.client_table,
            false,
            revocation,
            &header,
        );
        let expected: Vec<_> = expected
            .into_iter()
            .map(|client| session_revoked(user, client, SESSION, None))
            .collect();
        assert_eq!(changes, expected, "{revocation:?}");
    }
}

fn create_topic_request(client: u128, wire_user_id: u32) -> Message<RoutedRequestHeader> {
    create_named_topic_request(client, wire_user_id, WireIdentifier::numeric(0), "t")
}

fn create_named_topic_request(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
) -> Message<RoutedRequestHeader> {
    create_topic_request_with_count(client, wire_user_id, stream_id, name, 1)
}

fn create_topic_request_with_count(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
    partitions_count: u32,
) -> Message<RoutedRequestHeader> {
    create_topic_request_with_options(
        client,
        wire_user_id,
        stream_id,
        name,
        partitions_count,
        WireOptions::empty(),
    )
}

fn create_topic_request_with_options(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
    partitions_count: u32,
    options: WireOptions,
) -> Message<RoutedRequestHeader> {
    let body = CreateTopicRequest {
        stream_id,
        partitions_count,
        name: WireName::new(name).unwrap(),
        options,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::CreateTopic,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request: 1,
            user_id: wire_user_id,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

/// Grant a fresh heartbeat quorum lease to a multi-voter metadata primary fixture.
fn grant_metadata_quorum_lease<B: MessageBus>(consensus: &VsrConsensus<B>) {
    if consensus.replica_count() <= 1 || !consensus.is_primary() {
        return;
    }
    for _ in 0..16 {
        consensus.tick_clock().advance();
        for action in consensus.tick(consensus::PlaneKind::Metadata) {
            if let consensus::VsrAction::SendCommit {
                view,
                group,
                timestamp_monotonic,
                ..
            } = action
            {
                for peer in (0..consensus.replica_count()).filter(|&r| r != consensus.replica()) {
                    consensus.handle_commit_reply(&iggy_binary_protocol::CommitReplyEntry::new(
                        group,
                        consensus.partition_incarnation(),
                        view,
                        timestamp_monotonic,
                        peer,
                        consensus.configuration_epoch(),
                    ));
                }
            }
        }
        if consensus.has_quorum_lease() {
            return;
        }
    }
    panic!("backup heartbeat replies must establish a fresh quorum lease");
}

fn placement_metadata() -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    placement_metadata_with_bus(NoopBus)
}

fn placement_metadata_with_bus<B: MessageBus>(
    bus: B,
) -> IggyMetadata<VsrConsensus<B>, PrepareJournal, (), TestMux> {
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        server_common::sharding::METADATA_GROUP,
        bus,
        LocalPipeline::new(),
    );
    consensus.init();
    grant_metadata_quorum_lease(&consensus);
    let metadata = IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None);
    for client in 1..=3 {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client, 0, [0x5a; 32], register_reply(client, 1))
            .unwrap();
    }
    metadata
}

/// Bus that records the client id of every `send_to_client`.
#[derive(Debug, Default)]
struct ClientSendSpyBus {
    client_sends: RefCell<Vec<u128>>,
    client_replies: RefCell<Vec<BusMessage>>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the spy records client sends in memory and never waits"
)]
impl MessageBus for ClientSendSpyBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        client_id: u128,
        data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        self.client_sends.borrow_mut().push(client_id);
        self.client_replies.borrow_mut().push(data.into());
        Ok(())
    }
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn monotonic_micros(&self) -> u64 {
        0
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

const TOKEN_OWNER: u32 = 7;

const TOKEN_NAME: &str = "token";

fn token_create(name: &str) -> CreatePersonalAccessTokenRequest {
    CreatePersonalAccessTokenRequest {
        user_id: TOKEN_OWNER,
        name: WireName::new(name).unwrap(),
        expiry: 0,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
}

/// Slab ids of `users_with_topic_manager`: root takes 0.
const TOPIC_MANAGER: u32 = 1;

const UNGRANTED: u32 = 2;

/// Root, then `TOPIC_MANAGER` with `manage_topics` on stream 0, then
/// `UNGRANTED` with no permissions.
fn users_with_topic_manager() -> Users {
    let mut inner = UsersInner::new();
    let timestamp = IggyTimestamp::now();
    let no_grants = WireGlobalPermissions {
        manage_servers: false,
        read_servers: false,
        manage_users: false,
        read_users: false,
        manage_streams: false,
        read_streams: false,
        manage_topics: false,
        read_topics: false,
        poll_messages: false,
        send_messages: false,
    };
    for (username, streams) in [
        ("iggy", Vec::new()),
        (
            "manager",
            vec![WireStreamPermissions {
                stream_id: 0,
                manage_stream: false,
                read_stream: false,
                manage_topics: true,
                read_topics: false,
                poll_messages: false,
                send_messages: false,
                topics: Vec::new(),
            }],
        ),
        ("ungranted", Vec::new()),
    ] {
        let reply = StateHandler::apply(
            &CreateUserRequest {
                username: WireName::new(username).unwrap(),
                password: "hash".to_string(),
                status: UserStatus::Active.as_code(),
                permissions: Some(WirePermissions {
                    global: no_grants.clone(),
                    streams,
                }),
                options: WireOptions::empty(),
            },
            &mut inner,
            timestamp,
        );
        assert_eq!(reply.code, 0, "fixture user {username} must be created");
    }
    inner.into()
}

/// Stream 0 holding one topic with one partition.
fn stream_with_one_partition() -> StreamsInner {
    stream_with_one_partition_in_view(0)
}

fn stream_with_one_partition_in_view(view: u32) -> StreamsInner {
    let mut inner = StreamsInner::new();
    let _ = StateHandler::apply(
        &CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    create_topic_in_view(&mut inner, view);
    inner
}

/// Topic "existing" in stream 0, with one partition created in `view`.
fn create_topic_in_view(inner: &mut StreamsInner, view: u32) {
    let _ = StateHandler::apply(
        &PersistedCreateTopicRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("existing").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: view,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        },
        inner,
        IggyTimestamp::now(),
    );
}

/// Committed-reply fixture shaped like the commit path's output: a result
/// section carrying `code`, no payload.
fn committed_reply(
    client: u128,
    request: u64,
    operation: Operation,
    code: u32,
) -> Message<ReplyHeader> {
    let mut body = bytes::BytesMut::new();
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&code.to_le_bytes());
    let header_size = size_of::<ReplyHeader>();
    let total = header_size + body.len();
    let mut reply = Message::<ReplyHeader>::new(total);
    {
        let slice = reply.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header = bytemuck::checked::from_bytes_mut::<ReplyHeader>(&mut slice[..header_size]);
        *header = ReplyHeader {
            client,
            request,
            commit: request,
            size: u32::try_from(total).unwrap(),
            command: Command::Reply,
            operation,
            ..Default::default()
        };
    }
    reply
}

fn pat_request(
    client: u128,
    request: u64,
    operation: Operation,
    body: &[u8],
) -> Message<RoutedRequestHeader> {
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

fn create_stream_request(client: u128, request: u64, name: &str) -> Message<RoutedRequestHeader> {
    create_stream_request_with(client, request, name, WireOptions::empty())
}

fn create_stream_request_with(
    client: u128,
    request: u64,
    name: &str,
    options: WireOptions,
) -> Message<RoutedRequestHeader> {
    let body = iggy_binary_protocol::requests::streams::CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::CreateStream,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request,
            user_id: 0,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

type JobMetadata =
    IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux, CheckpointSuperblock>;

type JobHandles = Rc<RefCell<Vec<compio::runtime::JoinHandle<()>>>>;

/// Journal slots of the checkpoint job tests: a job starts at
/// [`JOB_TRIGGER_OP`] committed ops, the margin path at [`JOB_MARGIN_OP`]
/// journaled ones.
const JOB_SLOTS: usize = 256;

const JOB_TRIGGER_OP: u64 = JOB_SLOTS as u64 / CHECKPOINT_JOB_TRIGGER_DIVISOR;

const JOB_MARGIN_OP: u64 = (JOB_SLOTS - SnapshotCoordinator::<()>::CHECKPOINT_MARGIN) as u64;

const JOB_CLIENT: u128 = 1;

/// Replica `replica` of `replica_count` on a [`JOB_SLOTS`] journal, with a
/// session for [`JOB_CLIENT`] and a spawner that keeps each job's task so the
/// test can await it.
async fn job_metadata(
    dir: &Path,
    replica: u8,
    replica_count: u8,
    superblock: Option<Rc<CheckpointSuperblock>>,
) -> (Rc<JobMetadata>, JobHandles) {
    let metadata_dir = dir.join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open_with_slots(&metadata_dir.join("journal.wal"), 0, JOB_SLOTS)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        replica,
        replica_count,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    grant_metadata_quorum_lease(&consensus);
    let md = Rc::new(IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        superblock,
        TestMux::default(),
        Some(dir.to_path_buf()),
    ));
    md.client_table
        .borrow_mut()
        .commit_register(JOB_CLIENT, 0, [0x5a; 32], register_reply(JOB_CLIENT, 1))
        .unwrap();
    let jobs = JobHandles::default();
    let spawned = Rc::clone(&jobs);
    let weak = Rc::downgrade(&md);
    md.set_checkpoint_spawner(Some(Rc::new(move |job| {
        let weak = weak.clone();
        spawned
            .borrow_mut()
            .push(compio::runtime::spawn(async move {
                if let Some(md) = weak.upgrade() {
                    md.run_checkpoint_job(job).await;
                }
            }));
    })));
    COMPLETED_CHECKPOINTS.set(0);
    LAST_COMPLETED_CHECKPOINT.set(None);
    LAST_COMPLETED_SIZES.set(None);
    (md, jobs)
}

fn job_prepare(md: &JobMetadata, op: u64) -> Message<PrepareHeader> {
    md.prepare_request(create_stream_request(JOB_CLIENT, op, &format!("s{op}")))
        .unwrap()
}

fn primary_prepare(md: &JobMetadata, op: u64) -> Message<PrepareHeader> {
    let prepare = job_prepare(md, op);
    md.consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &prepare);
    prepare
}

async fn ack_self(md: &JobMetadata) {
    let mut loopback = Vec::new();
    md.consensus
        .as_ref()
        .unwrap()
        .drain_loopback_into(&mut loopback);
    for message in loopback {
        md.on_ack(message.try_into_typed::<PrepareOkHeader>().unwrap())
            .await;
    }
}

/// Replicate and commit `ops` one by one on a single-replica primary.
async fn commit_on_primary(md: &JobMetadata, ops: std::ops::RangeInclusive<u64>) {
    for op in ops {
        md.on_replicate(primary_prepare(md, op)).await;
        ack_self(md).await;
    }
}

fn journal_floor(md: &JobMetadata) -> u64 {
    md.journal.as_ref().unwrap().handle().snapshot_op()
}

fn journaled(md: &JobMetadata, op: u64) -> bool {
    md.journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(op).unwrap())
        .is_some()
}

/// `checkpoint_op`, `origin` and `trimmed_by` of each checkpoint completion
/// in `events`, as the operator reads them.
fn completed_checkpoint_logs(events: &[LoggedEvent]) -> Vec<[Option<&str>; 3]> {
    events
        .iter()
        .filter(|event| {
            event.target == "iggy.metadata.diag"
                && event.level == tracing::Level::INFO
                && event.field("message") == Some("forced checkpoint completed")
        })
        .map(|event| ["checkpoint_op", "origin", "trimmed_by"].map(|name| event.field(name)))
        .collect()
}

fn session_users() -> Users {
    const LAST_USER: u32 = 9;
    let mut users = UsersInner::new();
    // Created at op 1, the access revision the sessions below prove.
    users.apply_context.metadata_op = 1;
    for user_id in 0..=LAST_USER {
        let created = StateHandler::apply(
            &CreateUserRequest {
                username: WireName::new(format!("session-user-{user_id}")).unwrap(),
                password: "hash".to_owned(),
                status: UserStatus::Active.as_code(),
                permissions: None,
                options: WireOptions::empty(),
            },
            &mut users,
            IggyTimestamp::from(1),
        );
        assert_eq!(created.code, 0);
    }
    users.into()
}

const CERTIFIED_VIEW: u32 = 0;

/// The transferred snapshot's op, below the certified head.
const TRANSFER_FLOOR: u64 = 2;

/// Above every op of the catalog, which a load validates.
const SEGMENTED_CHECKPOINT_OP: u64 = 1_000;

/// The first record of a file reaches this limit, so it ends the file.
const ONE_RECORD_A_FILE: u64 = 1;

const FIRST_SEGMENT_ID: u64 = 0x1f;
/// A format that this build reads and does not write.
const EARLIER_FORMAT: u32 = SNAPSHOT_FORMAT_VERSION - 1;
const SEGMENT_FILE_LENGTH_DIFFERS: &str = "a segment file is not as long as its root lists";

/// The replica that [`recover_checkpoint`] boots.
const SEGMENTED_REPLICA: ReplicaIdentity = ReplicaIdentity {
    cluster: 1,
    replica_id: 0,
    replica_count: 1,
};

/// The extension of the temporary file of a snapshot file write.
const TEMPORARY_EXTENSION: &str = "bin.tmp";

const NO_SEGMENT_IDS: [u64; 0] = [];

/// A checkpoint whose root lists its streams in segment files, with the
/// snapshot of the same state that holds every stream inline.
struct SegmentedCheckpoint {
    directory: tempfile::TempDir,
    inline: IggySnapshot,
    /// What the root lists, oldest first.
    segments: Vec<StreamSegmentRef>,
    /// The payload of each listed file.
    payloads: Vec<Vec<u8>>,
    /// The checksum of the bytes of the root.
    root_checksum: u128,
}

impl SegmentedCheckpoint {
    /// Writes the files of a checkpoint of [`populated_catalog`] and of a
    /// second one, then the root that lists them all. The second one
    /// changed a stream, removed one and added one.
    async fn write() -> Self {
        Self::write_in_format(SNAPSHOT_FORMAT_VERSION).await
    }

    /// As [`Self::write`], with a root that carries `format_version`.
    async fn write_in_format(format_version: u32) -> Self {
        let mut checkpoint = Self::without_root();
        checkpoint.inline.snapshot.version = format_version;
        checkpoint.root_checksum = checkpoint.write_root(checkpoint.segments.clone()).await;
        checkpoint
    }

    fn without_root() -> Self {
        let mut streams = populated_catalog();
        let base = encode_files(every_stream(&streams), ONE_RECORD_A_FILE, usize::MAX);
        let floor = streams.apply_context.metadata_op;
        create_topic(&mut streams, 0, "more", 2);
        create_stream(&mut streams, "added");
        delete_stream(&mut streams, 1);
        let changes = streams.written_after(floor);
        assert_eq!(
            changes
                .iter()
                .map(|(stream_id, stream)| (*stream_id, stream.is_some()))
                .collect::<Vec<_>>(),
            [(0, true), (1, false), (3, true)]
        );
        let delta = encode_files(changes, ONE_RECORD_A_FILE, usize::MAX);
        assert!(base.len() > 1 && delta.len() > 1, "one file a checkpoint");

        let users = Users::default();
        users.ensure_root_user("root", "hash");
        let mut inline = IggySnapshot::create(
            &TestMux::new((users, (Streams::from(streams), ()))),
            SEGMENTED_CHECKPOINT_OP,
            1,
        )
        .unwrap();
        inline.snapshot.client_table = Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());

        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
        let mut checkpoint = Self {
            directory,
            inline,
            segments: Vec::new(),
            payloads: Vec::new(),
            root_checksum: 0,
        };
        for files in [base, delta] {
            let run = checkpoint.next_segment_id();
            for payload in files {
                checkpoint.write_segment_file(run, payload);
            }
        }
        checkpoint
    }

    fn next_segment_id(&self) -> u64 {
        FIRST_SEGMENT_ID + self.segments.len() as u64
    }

    /// Writes `payload` as the next segment file, the newest one, and
    /// keeps what a root lists for it.
    fn write_segment_file(&mut self, run: u64, payload: Vec<u8>) {
        let checksum = checkpoint_checksum(&payload);
        let file = [payload.as_slice(), &snapshot_trailer(checksum)].concat();
        let segment = StreamSegmentRef {
            id: self.next_segment_id(),
            run,
            len: file.len() as u64,
            checksum,
        };
        self.segments.push(segment);
        self.payloads.push(payload);
        std::fs::write(self.segment_path(self.segments.len() - 1), file).unwrap();
    }

    fn root_path(&self) -> PathBuf {
        self.directory
            .path()
            .join(crate::impls::METADATA_DIR)
            .join(crate::impls::SNAPSHOT_FILE_NAME)
    }

    fn segment_path(&self, position: usize) -> PathBuf {
        self.root_path()
            .with_file_name(self.segments[position].file_name())
    }

    /// Replaces the root with one that lists `segments` in place of its
    /// streams, and returns the checksum of its bytes.
    async fn write_root(&self, segments: Vec<StreamSegmentRef>) -> u128 {
        IggySnapshot::write_durably(&self.root_path(), self.root_bytes(segments))
            .await
            .unwrap()
            .checksum
    }

    /// The bytes of the root that lists `segments` in place of its
    /// streams.
    fn root_bytes(&self, segments: Vec<StreamSegmentRef>) -> Vec<u8> {
        let mut root = self.inline.clone();
        let streams = root.snapshot.streams.as_mut().unwrap();
        streams.items.clear();
        streams.segments = segments;
        root.encode().unwrap()
    }

    /// The files of this checkpoint at `op` with no root: what a peer
    /// serves in a state transfer.
    fn transferred_at(op: u64) -> Self {
        let mut checkpoint = Self::without_root();
        checkpoint.inline.snapshot.sequence_number = op;
        checkpoint
    }

    /// Installs this checkpoint on `receiver` as a state transfer of its
    /// root with `payloads`.
    async fn install_on(
        &self,
        receiver: &ConsensusMetadata,
        payloads: Vec<Vec<u8>>,
    ) -> Result<InstallOutcome, SnapshotError> {
        let op = self.inline.sequence_number();
        receiver
            .install_state_transfer(
                &self.root_bytes(self.segments.clone()),
                payloads,
                ClientTable::new(CLIENTS_TABLE_MAX),
                op,
                op,
                0,
            )
            .await
    }

    /// The state machines that a restore of this checkpoint builds.
    fn restored(&self) -> TestMux {
        TestMux::restore_snapshot(self.inline.snapshot()).unwrap()
    }

    /// Loads the root once for each listed file, with that file alone
    /// replaced by what `damage` makes of it, or removed for `None`.
    /// Returns each refusal, in list order.
    fn refusals(&self, damage: impl Fn(&[u8]) -> Option<Vec<u8>>) -> Vec<SnapshotError> {
        (0..self.segments.len())
            .map(|position| {
                let path = self.segment_path(position);
                let file = std::fs::read(&path).unwrap();
                match damage(&file) {
                    Some(damaged) => std::fs::write(&path, damaged).unwrap(),
                    None => std::fs::remove_file(&path).unwrap(),
                }
                let loaded = IggySnapshot::load(&self.root_path());
                std::fs::write(&path, file).unwrap();
                loaded.expect_err("a root loaded over a damaged segment file")
            })
            .collect()
    }

    fn segment_ids(&self) -> Vec<u64> {
        self.segments.iter().map(|segment| segment.id).collect()
    }

    /// The ids of the listed segments whose file exists.
    fn segment_ids_on_disk(&self) -> Vec<u64> {
        (0..self.segments.len())
            .filter(|position| self.segment_path(*position).exists())
            .map(|position| self.segments[position].id)
            .collect()
    }

    /// Each file of the metadata directory: its name and its bytes.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        directory_files(self.root_path().parent().unwrap())
    }

    /// Writes what a checkpoint leaves when it stops before its root, and
    /// returns the names. The files are a segment file that no root lists
    /// and the temporary file of the next one.
    fn write_unlisted_files(&self) -> [String; 2] {
        let segment = segment_file_name(self.next_segment_id());
        let temporary = Path::new(&segment_file_name(self.next_segment_id() + 1))
            .with_extension(TEMPORARY_EXTENSION)
            .into_os_string()
            .into_string()
            .unwrap();
        for name in [&segment, &temporary] {
            std::fs::write(self.root_path().with_file_name(name), &self.payloads[0]).unwrap();
        }
        [segment, temporary]
    }

    /// Writes the superblock of [`SEGMENTED_REPLICA`] with this checkpoint
    /// pairing.
    async fn pair(&self, checkpoint_op: u64, checkpoint_checksum: u128) {
        write_checkpoint_pair(
            self.root_path().parent().unwrap(),
            checkpoint_op,
            checkpoint_checksum,
        )
        .await;
    }

    /// The metadata of a replica that booted from the root: the state of
    /// the root, and the checkpoint reference that the boot seeds.
    fn booted(&self) -> SegmentedMetadata {
        let (snapshot, checksum) = IggySnapshot::load(&self.root_path()).unwrap();
        let metadata = IggyMetadata::new(
            None,
            None,
            None,
            None,
            TestMux::restore_snapshot(snapshot.snapshot()).unwrap(),
            Some(self.directory.path().to_path_buf()),
        );
        metadata.seed_checkpoint_ref(&snapshot, checksum);
        metadata
    }

    /// Fails unless the root on disk restores `state` from the files that
    /// are left.
    async fn assert_recovers(&self, state: &TestMux) {
        let recovered = recover_checkpoint(self.directory.path()).await.unwrap();
        assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(state));
    }
}

/// Writes the superblock of [`SEGMENTED_REPLICA`] in `metadata_dir` with
/// this checkpoint pairing.
async fn write_checkpoint_pair(metadata_dir: &Path, checkpoint_op: u64, checkpoint_checksum: u128) {
    let consensus = VsrConsensus::new(
        SEGMENTED_REPLICA.cluster,
        SEGMENTED_REPLICA.replica_id,
        SEGMENTED_REPLICA.replica_count,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let state = consensus.vsr_state(checkpoint_op, checkpoint_checksum);
    PingPongSuperblock::open(metadata_dir)
        .await
        .unwrap()
        .write(&state.to_bytes())
        .await
        .unwrap();
}

type SegmentedMetadata = IggyMetadata<(), (), (), TestMux>;

type ConsensusMetadata = IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>;

/// Each file of `directory`: its name and its bytes.
fn directory_files(directory: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

/// The names in the directory of `root` that start as a segment file: the
/// segment files and the temporary files of their writes.
fn segment_file_names(root: &Path) -> BTreeSet<String> {
    directory_files(root.parent().unwrap())
        .into_keys()
        .filter(|name| name.starts_with(SEGMENT_FILE_PREFIX))
        .collect()
}

/// The names of the files that `segments` lists.
fn listed_file_names(segments: &[StreamSegmentRef]) -> BTreeSet<String> {
    segments.iter().map(StreamSegmentRef::file_name).collect()
}

/// Writes the checkpoint of `metadata` at `op`, as the durable part of a
/// checkpoint does before its superblock write.
async fn checkpoint_at<C, J, S>(
    metadata: &IggyMetadata<C, J, S, TestMux>,
    op: u64,
) -> Result<u128, SnapshotError> {
    let capture = capture_at(metadata, op);
    let coordinator = metadata.coordinator.as_ref().unwrap();
    Box::pin(coordinator.persist_capture(capture, false))
        .await
        .map(|(checksum, _)| checksum)
}

/// The capture of `metadata` at `op`, against its last checkpoint.
fn capture_at<C, J, S>(metadata: &IggyMetadata<C, J, S, TestMux>, op: u64) -> MetadataCapture {
    let coordinator = metadata.coordinator.as_ref().unwrap();
    coordinator
        .capture(
            &metadata.mux_stm,
            op,
            1,
            Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot()),
            ChangeLogSnapshot::default(),
        )
        .unwrap()
}

/// The bytes of a state transfer snapshot at `op`, and its client table.
fn transfer_snapshot(op: u64) -> (Vec<u8>, ClientTable) {
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let state = TestMux::default();
    state.users().ensure_root_user("restored", "hash");
    let mut snapshot = IggySnapshot::create(&state, op, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
    (snapshot.encode().unwrap(), table)
}

/// A snapshot at [`SEGMENTED_CHECKPOINT_OP`] whose root listed `segments`,
/// as a load returns it. No file is read, so its counts are zero.
fn snapshot_listing(segments: &[StreamSegmentRef]) -> IggySnapshot {
    IggySnapshot {
        segments: segments.to_vec(),
        ..IggySnapshot::new(SEGMENTED_CHECKPOINT_OP)
    }
}

/// A state transfer receiver in the directory of `checkpoint`, with the
/// checkpoint reference of a boot from its root.
async fn segmented_receiver(
    checkpoint: &SegmentedCheckpoint,
) -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let receiver = transfer_receiver(checkpoint.directory.path(), true).await;
    receiver.seed_checkpoint_ref(
        &snapshot_listing(&checkpoint.segments),
        checkpoint.root_checksum,
    );
    receiver
}

/// What the snapshot of `mux` encodes as, with every stream inline.
fn state_bytes(mux: &TestMux) -> Vec<u8> {
    IggySnapshot::create(mux, SEGMENTED_CHECKPOINT_OP, 1)
        .unwrap()
        .encode()
        .unwrap()
}

async fn recover_checkpoint(
    data_dir: &Path,
) -> Result<crate::impls::recovery::RecoveredMetadata<TestMux>, RecoveryError> {
    recover::<TestMux>(
        data_dir,
        SEGMENTED_REPLICA,
        DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
}

const CATALOG_STREAMS: [&str; 4] = ["first", "second", "third", "fourth"];

/// The op of the last commit of [`commit_catalog`].
const CATALOG_OP: u64 = CATALOG_STREAMS.len() as u64;

/// Above the consensus groups of the other fixtures.
const CATALOG_FIRST_GROUP: u64 = 10_000;

type BootedMetadata = IggyMetadata<(), PrepareJournal, IggySnapshot, TestMux>;

/// A replica without consensus over a new data directory, with no
/// checkpoint.
fn catalog_replica() -> (tempfile::TempDir, SegmentedMetadata) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let metadata = IggyMetadata::new(
        None,
        None,
        None,
        None,
        TestMux::default(),
        Some(directory.path().to_path_buf()),
    );
    (directory, metadata)
}

/// Boots `data_dir` as the server does: recovers it, then seeds the
/// checkpoint reference with the root that the recovery loaded.
async fn boot(data_dir: &Path) -> BootedMetadata {
    let recovered = recover_checkpoint(data_dir).await.unwrap();
    let metadata = IggyMetadata::new(
        None,
        Some(recovered.journal),
        recovered.snapshot,
        Some(Rc::new(recovered.superblock)),
        recovered.mux_stm,
        Some(data_dir.to_path_buf()),
    );
    if let Some(snapshot) = metadata.snapshot.as_ref() {
        metadata.seed_checkpoint_ref(snapshot, recovered.snapshot_checkpoint.1);
    }
    metadata
}

/// Applies the committed prepare of `operation` with `body` at `op` to
/// `mux`. Each stream that it writes gets `op` as its stamp.
fn commit_at(mux: &TestMux, op: u64, operation: Operation, body: &[u8]) {
    let header_size = size_of::<PrepareHeader>();
    let size = header_size + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    let bytes = prepare.as_mut_slice();
    bytes[header_size..size].copy_from_slice(body);
    *bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut bytes[..header_size]) =
        PrepareHeader {
            command: Command::Prepare,
            size: u32::try_from(size).unwrap(),
            op,
            timestamp: op,
            operation,
            ..PrepareHeader::default()
        };
    let reply = mux.update(prepare).unwrap();
    assert_eq!(reply.code, 0, "{operation:?} at op {op}");
}

/// Commits streams [`CATALOG_STREAMS`] under ids 0 to 3, at ops 1 to
/// [`CATALOG_OP`].
fn commit_catalog(mux: &TestMux) {
    for (op, name) in (1..).zip(CATALOG_STREAMS) {
        commit_stream(mux, op, name);
    }
}

fn commit_stream(mux: &TestMux, op: u64, name: &str) {
    let request = CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    };
    commit_at(mux, op, Operation::CreateStream, &request.to_bytes());
}

/// Removes a stream that holds no topic. Such a removal needs no later
/// commit to end.
fn commit_stream_removal(mux: &TestMux, op: u64, stream_id: u32) {
    let request = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(stream_id),
    };
    commit_at(mux, op, Operation::DeleteStream, &request.to_bytes());
}

fn commit_topic(mux: &TestMux, op: u64, stream_id: u32, name: &str) {
    let request = PersistedCreateTopicRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: 1,
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: CATALOG_FIRST_GROUP + op,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    commit_at(
        mux,
        op,
        Operation::CreateTopicWithAssignments,
        &request.to_bytes(),
    );
}

fn commit_user(mux: &TestMux, op: u64, username: &str) {
    let request = CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    commit_at(mux, op, Operation::CreateUser, &request.to_bytes());
}

/// What the state that `root` and its segment files load to encodes as.
fn loaded_state_bytes(root: &Path) -> Vec<u8> {
    let (loaded, _) = IggySnapshot::load(root).unwrap();
    state_bytes(&TestMux::restore_snapshot(loaded.snapshot()).unwrap())
}

/// The entries of the files of `segments`, in list order: each stream id,
/// with whether its file holds a record of it. Fails for a file that is
/// not what its root lists.
fn listed_entries(root: &Path, segments: &[StreamSegmentRef]) -> Vec<(usize, bool)> {
    segments
        .iter()
        .flat_map(|segment| {
            let file = std::fs::read(root.with_file_name(segment.file_name())).unwrap();
            let (payload, trailer) = file.split_at(file.len() - SNAPSHOT_TRAILER_LEN);
            assert_eq!(
                (file.len() as u64, checkpoint_checksum(payload)),
                (segment.len, segment.checksum)
            );
            assert_eq!(trailer, snapshot_trailer(segment.checksum));
            segment_entries(payload)
                .unwrap()
                .iter()
                .map(|entry| (entry.stream_id, !entry.record.is_empty()))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The op of the checkpoint that [`booted_with_two_changes`] is ready for.
const NEXT_CHECKPOINT_OP: u64 = SEGMENTED_CHECKPOINT_OP + 2;

/// The replica id in the log lines of the merges of the tests.
const MERGE_REPLICA: u8 = SEGMENTED_REPLICA.replica_id;

/// The op of the last checkpoint of [`checkpoint_three_runs`].
const THREE_RUNS_OP: u64 = CATALOG_OP + 3;

/// Writes three checkpoints of `metadata`, one record a file: the catalog,
/// then a topic in stream 0 and the removal of stream 3, then a topic in
/// stream 1. Returns the list, which a merge reads whole.
async fn checkpoint_three_runs<C, J, S>(
    metadata: &IggyMetadata<C, J, S, TestMux>,
) -> Vec<StreamSegmentRef> {
    let coordinator = metadata.coordinator.as_ref().unwrap();
    coordinator.set_segment_bytes_max(ONE_RECORD_A_FILE);
    let mux = &metadata.mux_stm;
    commit_catalog(mux);
    checkpoint_at(metadata, CATALOG_OP).await.unwrap();
    commit_topic(mux, CATALOG_OP + 1, 0, "topic");
    commit_stream_removal(mux, CATALOG_OP + 2, 3);
    checkpoint_at(metadata, CATALOG_OP + 2).await.unwrap();
    commit_topic(mux, THREE_RUNS_OP, 1, "topic");
    checkpoint_at(metadata, THREE_RUNS_OP).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        first_merge_input(&listed),
        Some(0),
        "the merge must read every listed file"
    );
    listed
}

/// A metadata plane with a coordinator over a new data directory, so it
/// can offer its checkpoints.
fn offering_replica() -> (tempfile::TempDir, ConsensusMetadata) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut replica = metadata_plane();
    replica.coordinator = Some(SnapshotCoordinator::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    (directory, replica)
}

/// Polls `future` to its end. Returns its output and its pending polls.
/// Synchronous I/O never suspends, so each of them is a yield.
#[cfg(feature = "simulator")]
async fn counting_yields<F: Future>(future: F) -> (F::Output, usize) {
    let mut future = std::pin::pin!(future);
    let mut yields = 0;
    loop {
        match futures::poll!(&mut future) {
            Poll::Ready(output) => return (output, yields),
            Poll::Pending => yields += 1,
        }
    }
}

/// What happens to a listed segment file outside this process.
#[derive(Debug, Clone, Copy)]
enum ListedFileFault {
    /// A bit of its payload flips, so its checksum is another one.
    Damaged,
    /// The file is gone, so its read ends with `NotFound`.
    Removed,
}

/// The bits that [`break_listed_file`] flips in the first byte of a file.
const DAMAGE_MASK: u8 = 1;

/// The position, in the list of [`checkpoint_three_runs`], of the file of
/// stream 2. No other file of that list holds the stream.
const ONLY_FILE_OF_ITS_STREAM: usize = 2;

/// Applies `fault` to the file of `segment` in the directory of `root`.
fn break_listed_file(root: &Path, segment: &StreamSegmentRef, fault: ListedFileFault) {
    let path = root.with_file_name(segment.file_name());
    match fault {
        ListedFileFault::Damaged => {
            let mut file = std::fs::read(&path).unwrap();
            file[0] ^= DAMAGE_MASK;
            std::fs::write(&path, file).unwrap();
        }
        ListedFileFault::Removed => std::fs::remove_file(&path).unwrap(),
    }
}

/// Runs a merge of `coordinator` that must end at a listed input that
/// does not read.
async fn merge_into_a_broken_input(coordinator: &SnapshotCoordinator<TestMux>) {
    let errors = DAMAGED_MERGE_INPUTS.get();
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    assert_eq!(
        DAMAGED_MERGE_INPUTS.get(),
        errors + 1,
        "the merge did not read the broken file"
    );
}

/// Fails unless the root at `root` loads to the state of `mux`, and its
/// directory holds the segment files of `listed` and no other.
#[track_caller]
fn assert_root_loads_the_state(root: &Path, mux: &TestMux, listed: &[StreamSegmentRef]) {
    let loaded = IggySnapshot::load(root);
    assert!(
        loaded.is_ok(),
        "the root lists a file that does not read: {:?}",
        loaded.err()
    );
    assert_eq!(loaded_state_bytes(root), state_bytes(mux));
    assert_eq!(segment_file_names(root), listed_file_names(listed));
}

/// A primary in the directory of `checkpoint` that committed through its
/// op, with the checkpoint reference of a boot from its root.
fn segmented_source(checkpoint: &SegmentedCheckpoint) -> ConsensusMetadata {
    let mut source = metadata_plane();
    source.coordinator = Some(SnapshotCoordinator::new(
        checkpoint.directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(SEGMENTED_CHECKPOINT_OP, SEGMENTED_CHECKPOINT_OP);
    source.seed_checkpoint_ref(
        &snapshot_listing(&checkpoint.segments),
        checkpoint.root_checksum,
    );
    source
}

/// Installs `offer` on `receiver`, as the shard does once it fetched every
/// artifact.
async fn install_offer(
    receiver: &ConsensusMetadata,
    offer: &StateTransferOffer,
) -> Result<InstallOutcome, SnapshotError> {
    let (table_entry, table) = &offer.artifacts[TABLE_ARTIFACT];
    receiver
        .install_state_transfer(
            offer.payload(SNAPSHOT_ARTIFACT).unwrap(),
            offer.artifacts[FIRST_SEGMENT_ARTIFACT..]
                .iter()
                .map(|(_, payload)| payload.to_vec())
                .collect(),
            ClientTable::decode(table).unwrap(),
            table_entry.frontier,
            offer.commit_op,
            0,
        )
        .await
}

/// The reference of `coordinator`: the checkpoint, its list, the leftover
/// ids and the id of the next segment file.
fn checkpoint_reference(
    coordinator: &SnapshotCoordinator<TestMux>,
) -> ((u64, u128), Vec<StreamSegmentRef>, BTreeSet<u64>, u64) {
    (
        coordinator.last_checkpoint(),
        coordinator.checkpoint_segments.borrow().clone(),
        coordinator.leftover_segments.borrow().clone(),
        coordinator.next_segment_id.get(),
    )
}

/// The positions of an offer's artifacts.
const SNAPSHOT_ARTIFACT: usize = 0;

const TABLE_ARTIFACT: usize = 1;

const FIRST_SEGMENT_ARTIFACT: usize = 2;

const JOB_RETRY_OPS: u64 = JOB_SLOTS as u64 / CHECKPOINT_JOB_RETRY_DIVISOR;

/// Await every job started so far and return how many there were.
async fn await_jobs(jobs: &JobHandles) -> usize {
    let started: Vec<_> = jobs.borrow_mut().drain(..).collect();
    let count = started.len();
    for job in started {
        job.await.unwrap();
    }
    count
}

/// The snapshot file holds the live state at its op, with the client table and
/// change log of that commit. Call it before anything commits past the op.
fn assert_snapshot_holds_live_state(md: &JobMetadata) {
    let path = md.coordinator.as_ref().unwrap().snapshot_path();
    let (loaded, _) = IggySnapshot::load(&path).unwrap();
    assert_eq!(
        loaded.sequence_number(),
        md.consensus.as_ref().unwrap().commit_min()
    );
    let mut expected =
        IggySnapshot::create(&*md.mux_stm, loaded.sequence_number(), loaded.created_at()).unwrap();
    expected.snapshot.client_table = Some(md.client_table.borrow().to_snapshot());
    expected.snapshot.change_log = md.change_log.snapshot();
    assert_eq!(
        loaded.encode().unwrap(),
        expected.encode().unwrap(),
        "the job captured a state other than its commit's"
    );
}

/// Records the root on disk as the checkpoint reference, as a boot does.
/// An offer serves the root only while it is the recorded one.
fn seed_checkpoint_ref_from_disk<C, J, S, SB>(metadata: &IggyMetadata<C, J, S, TestMux, SB>) {
    let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
    let (snapshot, checksum) = IggySnapshot::load(&path).unwrap();
    metadata.seed_checkpoint_ref(&snapshot, checksum);
}

/// The replica [`transfer_receiver`] builds: replica 0 of a 3-node cluster.
const TRANSFER_RECEIVER: ReplicaIdentity = ReplicaIdentity {
    cluster: 1,
    replica_id: 0,
    replica_count: 3,
};

/// The receiver's WAL head, which its certificate is bound to.
const TRANSFER_RECEIVER_HEAD: u64 = 4;

/// Recorded but never proven, so a restart proves the WAL through the
/// certificate rather than through the recorded view.
const ADOPTED_VIEW: u32 = 1;

/// A state transfer receiver whose superblock records [`ADOPTED_VIEW`] and a
/// certificate for [`CERTIFIED_VIEW`] bound to op [`TRANSFER_RECEIVER_HEAD`].
/// `coordinated` gives it a snapshot coordinator. A simulator replica has none,
/// so its superblock pairs no checkpoint.
async fn transfer_receiver(
    data_dir: &Path,
    coordinated: bool,
) -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    let metadata_dir = data_dir.join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
        .await
        .unwrap();
    let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let consensus = VsrConsensus::new(
        TRANSFER_RECEIVER.cluster,
        TRANSFER_RECEIVER.replica_id,
        TRANSFER_RECEIVER.replica_count,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let mut md = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        Some(Rc::new(superblock)),
        TestMux::default(),
        coordinated.then(|| data_dir.to_path_buf()),
    );
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();
    {
        let consensus = md.consensus.as_ref().unwrap();
        for request in 1..=TRANSFER_RECEIVER_HEAD {
            let prepare = md
                .prepare_request(create_stream_request(
                    CLIENT,
                    request,
                    &format!("s{request}"),
                ))
                .expect("CreateStream is client-allowed");
            consensus.pipeline_message(PlaneKind::Metadata, &prepare);
            let (op, checksum) = (prepare.header().op, prepare.header().checksum);
            md.journal
                .as_ref()
                .unwrap()
                .handle()
                .append(prepare)
                .await
                .unwrap();
            consensus.extend_history_certificate(op, checksum);
        }
    }
    let consensus = md.consensus.as_mut().unwrap();
    consensus.set_view(ADOPTED_VIEW);
    consensus.set_log_view(ADOPTED_VIEW);
    assert!(
        md.persist_superblock_if_needed(md.consensus.as_ref().unwrap())
            .await
    );
    md
}

/// The metadata directory as a crash at this instant leaves it.
fn crash_image(data_dir: &Path) -> tempfile::TempDir {
    let image = tempfile::tempdir().unwrap();
    let image_dir = image.path().join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&image_dir).unwrap();
    for entry in std::fs::read_dir(data_dir.join(crate::impls::METADATA_DIR)).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(entry.path(), image_dir.join(entry.file_name())).unwrap();
        }
    }
    image
}
