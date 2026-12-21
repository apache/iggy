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
use crate::MuxStateMachine;
use crate::change_log::{ChangeLogCapacities, CurrentState, MetadataChangeLog, current_page};
use crate::impls::metadata::{StreamsFrontend, apply_committed_prepare};
use crate::stm::cluster::tests::{EXPIRES_US, GRANT_VERIFIER, admission_request};
use crate::stm::consumer_group::{
    CompleteConsumerGroupRevocationRequest, JoinConsumerGroupRequest, LeaveConsumerGroupRequest,
};
use crate::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use crate::stm::shadow::{ShadowRetention, ShadowStream, ShadowTopicRequest, ShadowTopicTarget};
use crate::stm::stream::Streams;
use crate::stm::user::{
    ChangePasswordRequest, CreatePersonalAccessTokenRequest, DeletePersonalAccessTokenRequest,
    PAT_TOKEN_HASH_BYTES, ROOT_USER_ACCESS_REVISION, ROOT_USER_CREATED_AT_MICROS, Users,
};
use consensus::{CLIENTS_TABLE_MAX, ClientTable, EXPIRED_SESSION_REQUEST_ID};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireConsumerGroupCreatedBody, WireConsumerGroupDeletedBody, WireMemberJoinedBody,
    WireMemberLeftReason, WireMetadataChangeGroup, WireMetadataChangeStatus,
    WireMetadataCurrentItem, WireMetadataCurrentPageToken, WirePartitionHandedOverBody,
    WirePartitionsChangedBody, WirePermissionsUpdatedReason, WireSessionBody,
    WireSessionClosedBody, WireSessionClosedReason, WireStreamDeletedBody, WireStreamKey,
    WireTokenBody, WireTokenDeletedBody, WireTokenDeletedReason, WireTopicDeletedBody,
    WireTopicKey, WireUserIdentityBody, WireUserPermissionsBody,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::permissions::{
    WireGlobalPermissions, WirePermissions, WireStreamPermissions, WireTopicPermissions,
};
use iggy_binary_protocol::requests::cluster::BindClusterNodeRequest;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{
    CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeyEntry, RewrapStreamKeysRequest,
    UpdateStreamResolvedRequest,
};
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
    UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::requests::users::login_register::{CredentialProof, RegisterRequest};
use iggy_binary_protocol::requests::users::{
    CreateUserRequest, DeleteUserRequest, UpdatePermissionsRequest, UpdateUserResolvedRequest,
};
use iggy_binary_protocol::responses::system::{GetMetadataChangesResponse, WireMetadataItem};
use iggy_binary_protocol::{Command, Operation, PrepareHeader, WireEncode, WireIdentifier};
use iggy_binary_protocol::{WireName, WireOptions};
use iggy_common::wire_conversions::resource_options_to_wire;
use iggy_common::{
    GeoMode, HeaderKey, HeaderValue, MetadataChangeGroup, MetadataChangeGroups, OptionKey,
    OptionStorage, OptionValue, OptionVisibility, OptionsProvenance, ServerKeyContext,
    StreamEncryptionKey, StreamKeyOrigin, UserStatus, WrapSet, descriptors_for, variadic,
};
use server_common::Message;
use server_common::iobuf::Owned;
use std::cell::{Cell, RefCell};

mod credentials;
mod groups;
mod paging;
mod sessions;
mod streams;
mod topics;
mod users;

const HEADER_SIZE: usize = size_of::<PrepareHeader>();
const ROOT: u32 = 0;
const ROOT_CLIENT: u128 = 7;
const ALICE: u32 = 1;
const BOB: u32 = 2;
const CLIENT_A: u128 = 101;
const CLIENT_B: u128 = 102;
const NO_CHANGES: [AppliedChange; 0] = [];

#[derive(Clone, Copy)]
struct Caller {
    client: u128,
    user_id: u32,
    session: u64,
}

const ROOT_CALLER: Caller = Caller {
    client: ROOT_CLIENT,
    user_id: ROOT,
    session: 0,
};

const SERVER: Caller = Caller {
    client: 0,
    user_id: ROOT,
    session: 0,
};

struct Harness {
    mux: MuxStateMachine<variadic!(Users, Streams)>,
    client_table: RefCell<ClientTable>,
    change_log: MetadataChangeLog,
    op: Cell<u64>,
}

impl Harness {
    fn new() -> Self {
        Self::with_capacities(ChangeLogCapacities::default())
    }

    fn with_capacities(capacities: ChangeLogCapacities) -> Self {
        let users = Users::default();
        users.ensure_root_user("iggy", "hash");
        let streams = Streams::default();
        let harness = Self {
            mux: MuxStateMachine::new(variadic!(users, streams)),
            client_table: RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX)),
            change_log: MetadataChangeLog::new(capacities),
            op: Cell::new(0),
        };
        // A client commit without a session is a fatal receipt error.
        harness.register(ROOT_CLIENT, ROOT);
        harness
    }

    /// A stream with a topic of `partitions` partitions and one group on it.
    fn with_group(partitions: u32) -> Self {
        let harness = Self::new();
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream("orders"),
        );
        harness.commit(
            ROOT_CALLER,
            Operation::CreateTopicWithAssignments,
            &create_topic("events", partitions),
        );
        harness.commit(
            ROOT_CALLER,
            Operation::CreateConsumerGroup,
            &create_group("billing"),
        );
        harness
    }

    fn last_op(&self) -> u64 {
        self.op.get()
    }

    /// The op that created the live token `token` of `user_id`.
    fn token_id(&self, user_id: u32, token: &str) -> u64 {
        self.mux
            .users()
            .read(|users| users.token_id_of(user_id, token))
            .expect("live token")
    }

    fn commit(
        &self,
        caller: Caller,
        operation: Operation,
        request: &impl WireEncode,
    ) -> Vec<AppliedChange> {
        self.commit_bytes(caller, operation, &request.to_bytes(), |_| {})
    }

    fn commit_bytes(
        &self,
        caller: Caller,
        operation: Operation,
        body: &[u8],
        adjust: impl FnOnce(&mut PrepareHeader),
    ) -> Vec<AppliedChange> {
        let op = self.op.get() + 1;
        self.op.set(op);
        let total = HEADER_SIZE + body.len();
        let mut buffer = Owned::<4096>::zeroed(total);
        {
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut buffer.as_mut_slice()[..HEADER_SIZE],
            );
            header.command = Command::Prepare;
            header.operation = operation;
            header.op = op;
            header.commit = op - 1;
            header.timestamp = op * 1_000;
            header.client = caller.client;
            header.user_id = caller.user_id;
            header.session = caller.session;
            header.request = if operation == Operation::Register {
                0
            } else {
                op
            };
            header.retry_capacity = u32::try_from(CLIENTS_TABLE_MAX).expect("capacity");
            header.size = u32::try_from(total).expect("size");
            adjust(header);
        }
        buffer.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
        let prepare: Message<PrepareHeader> = Message::try_from(buffer).expect("valid prepare");
        let header = *prepare.header();
        let changes =
            apply_committed_prepare(&self.mux, &self.client_table, true, |_| {}, prepare).changes;
        self.change_log
            .append(&header, changes.clone())
            .expect("committed ops append in order");
        changes
    }

    /// One current state page over the applied state of this harness.
    fn current(
        &self,
        groups: &[MetadataChangeGroup],
        token: Option<&WireMetadataCurrentPageToken>,
        limit: u32,
        sessions_aligned: bool,
    ) -> GetMetadataChangesResponse {
        let table = self.client_table.borrow();
        self.mux.streams().read(|streams| {
            self.mux.users().read(|users| {
                self.change_log
                    .read(|log| {
                        current_page(
                            log,
                            self.last_op(),
                            MetadataChangeGroups::requested(groups),
                            token,
                            limit,
                            &CurrentState {
                                streams,
                                users,
                                sessions: sessions_aligned.then_some(&*table),
                            },
                        )
                    })
                    .expect("readable")
                    .expect("valid page")
            })
        })
    }

    /// Every item of a scan, page by page.
    fn scan(&self, groups: &[MetadataChangeGroup], limit: u32) -> Vec<WireMetadataCurrentItem> {
        let mut items = Vec::new();
        let mut token = None;
        loop {
            let page = self.current(groups, token.as_ref(), limit, true);
            assert_eq!(page.status, WireMetadataChangeStatus::Ok);
            assert!(page.items.len() <= limit as usize);
            items.extend(page.items.iter().map(decoded_item));
            match page.current_page_token {
                Some(next) => token = Some(next),
                None => return items,
            }
        }
    }

    fn commit_register(
        &self,
        client: u128,
        user_id: u32,
        credential: CredentialProof,
    ) -> Vec<AppliedChange> {
        self.commit(
            Caller {
                client,
                user_id,
                session: 0,
            },
            Operation::Register,
            &RegisterRequest {
                credential,
                bind_verifier: [0x5a; 32],
            },
        )
    }

    /// Registers `client` for `user_id` with a password proof and returns its
    /// session epoch.
    fn register(&self, client: u128, user_id: u32) -> u64 {
        let user = self.user(user_id);
        self.commit_register(
            client,
            user_id,
            CredentialProof::account(user.created_at.as_micros(), user.access_revision),
        );
        self.client_table
            .borrow()
            .get_epoch(client)
            .expect("registration commits")
    }

    fn join(&self, client: u128, session: u64) -> Vec<AppliedChange> {
        self.join_group(client, session, 0)
    }

    fn join_group(&self, client: u128, session: u64, group_id: u32) -> Vec<AppliedChange> {
        self.commit(
            ROOT_CALLER,
            Operation::JoinConsumerGroup,
            &JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(group_id),
                client_id: client,
                session,
            },
        )
    }

    /// Reports the fences of `partitions` of the intent at `intent_op` as
    /// installed, from a server-internal client.
    fn complete_lifecycle(&self, intent_op: u64, partitions: &[u32]) -> Vec<AppliedChange> {
        let completions = partitions
            .iter()
            .map(|&partition_id| LifecycleCompletion {
                topic_id: 0,
                partition_id,
                partition_op: 1,
            })
            .collect();
        self.commit(
            Caller {
                client: message_bus::server_internal_client_id(intent_op),
                user_id: ROOT,
                session: 0,
            },
            Operation::CompleteLifecycle,
            &CompleteLifecycleRequest::new(intent_op, 0, completions).expect("valid batch"),
        )
    }

    fn stream(&self, stream_id: usize) -> Stream {
        self.mux
            .streams()
            .read(|streams| {
                streams
                    .items
                    .get(stream_id)
                    .map(|stream| stream.as_ref().clone())
            })
            .expect("stream exists")
    }

    fn user(&self, user_id: u32) -> User {
        self.mux
            .users()
            .read(|users| users.items.get(user_id as usize).cloned())
            .expect("user exists")
    }

    fn topic_key(&self) -> WireTopicKey {
        let stream = self.stream(0);
        stream.topic_key(&stream.topics[0])
    }
}

fn decoded(changes: &[AppliedChange]) -> Vec<WireMetadataChange> {
    changes
        .iter()
        .map(|change| {
            WireMetadataChange::decode(change.group().as_u8(), change.kind.as_u8(), &change.body)
                .expect("valid body")
                .expect("known kind")
        })
        .collect()
}

fn decoded_item(item: &WireMetadataItem) -> WireMetadataCurrentItem {
    WireMetadataCurrentItem::decode(item.group, &item.body)
        .expect("valid item")
        .expect("known group")
}

fn actors(changes: &[AppliedChange]) -> Vec<Option<u32>> {
    changes.iter().map(|change| change.actor_user_id).collect()
}

#[test]
fn given_lost_kept_and_gained_partitions_when_listing_handovers_should_name_only_the_moved_ones() {
    let topic = WireTopicKey {
        stream: WireStreamKey {
            stream_id: 0,
            stream_created_op: 1,
        },
        topic_id: 0,
        topic_created_op: 2,
    };
    let handover = |partition_id, member_id| WirePartitionHandedOverBody {
        topic,
        group_id: 4,
        partition_id,
        member_id,
    };

    assert_eq!(
        installed_partition_changes(topic, 4, 9, &[5, 1, 2], &[3, 2]),
        [handover(1, None), handover(3, Some(9)), handover(5, None)],
        "partition 2 stays with member 9, 1 and 5 leave it and 3 joins it"
    );
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn name(value: &str) -> WireName {
    WireName::new(value).expect("valid name")
}

/// The option blocks the read routes return for `stored`.
fn read_projection(scope: OptionsScope, stored: &ResourceOptions) -> WireChangeOptions {
    let (explicit, derived) =
        resource_options_to_wire_split(&public_options(scope, stored).expect("readable"))
            .expect("encodable");
    WireChangeOptions::Readable { explicit, derived }
}

fn create_stream(stream_name: &str) -> CreateStreamRequest {
    CreateStreamRequest {
        name: name(stream_name),
        options: WireOptions::empty(),
    }
}

fn create_topic(topic_name: &str, partitions: u32) -> CreateTopicWithAssignmentsRequest {
    CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: partitions,
            name: name(topic_name),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: assignments(partitions, 1),
        initial_segments_count: 1,
    }
}

fn assignments(count: u32, first_group: u64) -> Vec<CreatedPartitionAssignment> {
    (0..count)
        .map(|partition_id| CreatedPartitionAssignment {
            partition_id,
            consensus_group_id: first_group + u64::from(partition_id),
            initial_view: 0,
            members: Vec::new(),
        })
        .collect()
}

fn create_group(group_name: &str) -> CreateConsumerGroupRequest {
    CreateConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: name(group_name),
    }
}

fn create_user(username: &str, permissions: Option<WirePermissions>) -> CreateUserRequest {
    CreateUserRequest {
        username: name(username),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions,
        options: WireOptions::empty(),
    }
}

fn no_global() -> WireGlobalPermissions {
    WireGlobalPermissions {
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
    }
}

fn stream_grants(stream_ids: &[u32]) -> WirePermissions {
    WirePermissions {
        global: no_global(),
        streams: stream_ids
            .iter()
            .map(|&stream_id| WireStreamPermissions {
                stream_id,
                manage_stream: false,
                read_stream: true,
                manage_topics: false,
                read_topics: false,
                poll_messages: true,
                send_messages: false,
                topics: Vec::new(),
            })
            .collect(),
    }
}
