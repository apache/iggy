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

use crate::WireError;
use crate::codec::{
    WireDecode, WireEncode, bounded_capacity, read_bytes, read_u8, read_u32_le, read_u64_le,
};
use crate::primitives::identifier::WireName;
use crate::primitives::options::{WireOptions, decode_options_prefixed};
use crate::primitives::partition_assignment::{
    CreatedPartitionAssignment, decode_members, encode_members, members_encoded_size,
};
use crate::requests::topics::CreateTopicRequest;
use crate::requests::users::CreateUserRequest;
use bytes::{BufMut, BytesMut};

/// The most vacant slots an imported stream or user may leave below its id.
pub const MAX_IMPORT_SLOT_GAP: usize = 65_536;
/// The most consumer groups one step installs.
pub const MAX_IMPORTED_CONSUMER_GROUPS: usize = 4096;
/// The most users one step installs.
pub const MAX_IMPORTED_USERS: usize = 2;

const HEAD_SIZE: usize = 8 + 8 + 1;
const STREAM_KIND: u8 = 1;
const TOPIC_KIND: u8 = 2;
const CONSUMER_GROUPS_KIND: u8 = 3;
const USERS_KIND: u8 = 4;
const GROUP_MIN_SIZE: usize = 4 + 2;
const USER_MIN_SIZE: usize = 4 + 4;

/// One step of an imported catalog, bound to the import operation and its
/// generation: a stream, a topic with its partitions, or the consumer groups
/// of a topic, each at the id the source gave it.
///
/// ```text
/// [operation_id:8][generation:8][kind:1] then by kind
///   1 Stream:         [stream_id:4][created_at_us:8][name][options_len:4][options]
///   2 Topic:          [topic_id:4][created_at_us:8][body_len:4]
///                     [request_len:4][request][derived_len:4][derived]
///                     [watermarks:4] watermarks x [deleted_up_to_offset:8]
///                     [count:4] count x assignment, then the member lists
///   3 ConsumerGroups: [stream_id:4][topic_id:4][next_group_id:8][count:4]
///                     count x [group_id:4][name]
///   4 Users:          [count:4] count x [user_id:4][create_len:4][create]
/// ```
///
/// A client sends a topic without assignments, and the metadata primary
/// assigns its partitions as it does for a topic create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportCatalog {
    /// The import operation that `BeginImport` opened.
    pub operation_id: u64,
    /// The generation of the migration the step belongs to.
    pub generation: u64,
    /// What the step installs.
    pub step: WireImportStep,
}

/// What one import step installs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireImportStep {
    /// Kind 1: a stream with no topics.
    Stream(WireImportStream),
    /// Kind 2: a topic with all its partitions.
    Topic(WireImportTopic),
    /// Kind 3: the consumer groups of a topic and its group counter.
    ConsumerGroups(WireImportConsumerGroups),
    /// Kind 4: users at the ids the transfer maps them to.
    Users(WireImportUsers),
}

/// A stream at the source's id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportStream {
    /// The stream id.
    pub stream_id: u32,
    /// When the source created the stream, in microseconds.
    pub created_at_us: u64,
    /// The stream name.
    pub name: WireName,
    /// The stored options, with their provenance.
    pub options: WireOptions,
}

/// A topic at the source's id with every partition it had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportTopic {
    /// The topic id within its stream.
    pub topic_id: u32,
    /// When the source created the topic, in microseconds.
    pub created_at_us: u64,
    /// Numeric stream id, name, the options the source's client set, and
    /// the partition count.
    pub request: CreateTopicRequest,
    /// The options the source derived for the keys its client did not set.
    pub derived_options: WireOptions,
    /// Inclusive delete watermarks in partition ID order. Zero means no deletion.
    pub deleted_up_to_offsets: Vec<u64>,
    /// Empty from a client. One per partition once the primary assigned them.
    pub partitions: Vec<CreatedPartitionAssignment>,
}

impl WireImportTopic {
    fn body_size(&self) -> usize {
        4 + self.request.encoded_size()
            + 4
            + self.derived_options.encoded_size()
            + 4
            + self.deleted_up_to_offsets.len() * size_of::<u64>()
            + 4
            + self.partitions.len() * CreatedPartitionAssignment::ENCODED_SIZE
            + members_encoded_size(&self.partitions)
    }
}

/// The live consumer groups of a topic and the id its next create takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportConsumerGroups {
    /// The stream of the topic.
    pub stream_id: u32,
    /// The topic.
    pub topic_id: u32,
    /// The id the next group create takes.
    pub next_consumer_group_id: u64,
    /// The live groups, ascending by id.
    pub groups: Vec<WireImportConsumerGroup>,
}

/// One live consumer group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportConsumerGroup {
    /// The group id within its topic.
    pub group_id: u32,
    /// The group name.
    pub name: WireName,
}

/// Users at their target ids. Requests carry plaintext passwords and must be refused until the server can hash them before replication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportUsers {
    /// The users, ascending by id.
    pub users: Vec<WireImportUser>,
}

/// One user at its target id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportUser {
    /// The id the user takes, never the bootstrap root slot.
    pub user_id: u32,
    /// Username, password, status and permissions. The options stay empty.
    pub user: CreateUserRequest,
}

impl WireImportCatalog {
    /// The partitions the step creates.
    #[must_use]
    pub const fn partitions_count(&self) -> u32 {
        match &self.step {
            WireImportStep::Topic(topic) => topic.request.partitions_count,
            WireImportStep::Stream(_)
            | WireImportStep::ConsumerGroups(_)
            | WireImportStep::Users(_) => 0,
        }
    }
}

impl WireEncode for WireImportCatalog {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE
            + match &self.step {
                WireImportStep::Stream(stream) => {
                    4 + 8 + stream.name.encoded_size() + 4 + stream.options.encoded_size()
                }
                WireImportStep::Topic(topic) => 4 + 8 + 4 + topic.body_size(),
                WireImportStep::ConsumerGroups(groups) => {
                    4 + 4
                        + 8
                        + 4
                        + groups
                            .groups
                            .iter()
                            .map(|group| 4 + group.name.encoded_size())
                            .sum::<usize>()
                }
                WireImportStep::Users(users) => {
                    4 + users
                        .users
                        .iter()
                        .map(|user| 4 + 4 + user.user.encoded_size())
                        .sum::<usize>()
                }
            }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "options are capped far below `u32::MAX`, a topic step fits one prepare, a \
                  step holds at most `MAX_IMPORTED_CONSUMER_GROUPS` groups or \
                  `MAX_IMPORTED_USERS` users, and a user fits one prepare"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u64_le(self.generation);
        match &self.step {
            WireImportStep::Stream(stream) => {
                buf.put_u8(STREAM_KIND);
                buf.put_u32_le(stream.stream_id);
                buf.put_u64_le(stream.created_at_us);
                stream.name.encode(buf);
                buf.put_u32_le(stream.options.encoded_size() as u32);
                stream.options.encode(buf);
            }
            WireImportStep::Topic(topic) => {
                buf.put_u8(TOPIC_KIND);
                buf.put_u32_le(topic.topic_id);
                buf.put_u64_le(topic.created_at_us);
                buf.put_u32_le(topic.body_size() as u32);
                buf.put_u32_le(topic.request.encoded_size() as u32);
                topic.request.encode(buf);
                buf.put_u32_le(topic.derived_options.encoded_size() as u32);
                topic.derived_options.encode(buf);
                buf.put_u32_le(topic.deleted_up_to_offsets.len() as u32);
                for &watermark in &topic.deleted_up_to_offsets {
                    buf.put_u64_le(watermark);
                }
                buf.put_u32_le(topic.partitions.len() as u32);
                for partition in &topic.partitions {
                    partition.encode(buf);
                }
                encode_members(&topic.partitions, buf);
            }
            WireImportStep::ConsumerGroups(groups) => {
                buf.put_u8(CONSUMER_GROUPS_KIND);
                buf.put_u32_le(groups.stream_id);
                buf.put_u32_le(groups.topic_id);
                buf.put_u64_le(groups.next_consumer_group_id);
                buf.put_u32_le(groups.groups.len() as u32);
                for group in &groups.groups {
                    buf.put_u32_le(group.group_id);
                    group.name.encode(buf);
                }
            }
            WireImportStep::Users(users) => {
                buf.put_u8(USERS_KIND);
                buf.put_u32_le(users.users.len() as u32);
                for user in &users.users {
                    buf.put_u32_le(user.user_id);
                    buf.put_u32_le(user.user.encoded_size() as u32);
                    user.user.encode(buf);
                }
            }
        }
    }
}

impl WireDecode for WireImportCatalog {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let operation_id = read_u64_le(buf, 0)?;
        let generation = read_u64_le(buf, 8)?;
        let kind = read_u8(buf, 16)?;
        let (step, consumed) = match kind {
            STREAM_KIND => decode_stream(buf, HEAD_SIZE)?,
            TOPIC_KIND => decode_topic(buf, HEAD_SIZE)?,
            CONSUMER_GROUPS_KIND => decode_consumer_groups(buf, HEAD_SIZE)?,
            USERS_KIND => decode_users(buf, HEAD_SIZE)?,
            value => {
                return Err(WireError::UnknownDiscriminant {
                    type_name: "WireImportStep",
                    value,
                    offset: 16,
                });
            }
        };
        Ok((
            Self {
                operation_id,
                generation,
                step,
            },
            HEAD_SIZE + consumed,
        ))
    }
}

fn decode_stream(buf: &[u8], start: usize) -> Result<(WireImportStep, usize), WireError> {
    let stream_id = read_u32_le(buf, start)?;
    let created_at_us = read_u64_le(buf, start + 4)?;
    let name_at = start + 12;
    let (name, name_size) = WireName::decode(buf.get(name_at..).unwrap_or_default())?;
    let (options, options_size) = decode_options_prefixed(buf, name_at + name_size)?;
    Ok((
        WireImportStep::Stream(WireImportStream {
            stream_id,
            created_at_us,
            name,
            options,
        }),
        12 + name_size + options_size,
    ))
}

fn decode_topic(buf: &[u8], start: usize) -> Result<(WireImportStep, usize), WireError> {
    let topic_id = read_u32_le(buf, start)?;
    let created_at_us = read_u64_le(buf, start + 4)?;
    let body_size = read_u32_le(buf, start + 12)? as usize;
    let body = read_bytes(buf, start + 16, body_size)?;
    let request_size = read_u32_le(body, 0)? as usize;
    let request = CreateTopicRequest::decode_from(read_bytes(body, 4, request_size)?)?;
    if request.stream_id.as_u32().is_none() {
        return Err(WireError::Validation(
            "imported topic requires a numeric stream id".into(),
        ));
    }
    let (derived_options, derived_size) = decode_options_prefixed(body, 4 + request_size)?;
    let watermarks_at = 4 + request_size + derived_size;
    let watermarks = read_u32_le(body, watermarks_at)?;
    if watermarks != request.partitions_count || watermarks > crate::MAX_PARTITIONS_PER_REQUEST {
        return Err(WireError::Validation(
            "invalid imported watermark count".into(),
        ));
    }
    let mut count_at = watermarks_at + 4;
    let mut deleted_up_to_offsets = Vec::with_capacity(bounded_capacity(
        watermarks as usize,
        body.len().saturating_sub(count_at),
        size_of::<u64>(),
    ));
    for _ in 0..watermarks {
        let watermark = read_u64_le(body, count_at)?;
        if watermark == u64::MAX {
            return Err(WireError::Validation(
                "invalid imported delete watermark".into(),
            ));
        }
        deleted_up_to_offsets.push(watermark);
        count_at += size_of::<u64>();
    }
    let count = read_u32_le(body, count_at)? as usize;
    if count != 0 && count != request.partitions_count as usize {
        return Err(WireError::Validation(
            "imported topic assignment count mismatch".into(),
        ));
    }
    let mut offset = count_at + 4;
    let mut partitions = Vec::with_capacity(bounded_capacity(
        count,
        body.len().saturating_sub(offset),
        CreatedPartitionAssignment::ENCODED_SIZE,
    ));
    for _ in 0..count {
        let (partition, size) = CreatedPartitionAssignment::decode(&body[offset..])?;
        offset += size;
        partitions.push(partition);
    }
    offset += decode_members(body, offset, &mut partitions)?;
    if offset != body.len() {
        return Err(WireError::Validation(
            "trailing imported topic bytes".into(),
        ));
    }
    Ok((
        WireImportStep::Topic(WireImportTopic {
            topic_id,
            created_at_us,
            request,
            derived_options,
            deleted_up_to_offsets,
            partitions,
        }),
        16 + body_size,
    ))
}

fn decode_consumer_groups(buf: &[u8], start: usize) -> Result<(WireImportStep, usize), WireError> {
    let stream_id = read_u32_le(buf, start)?;
    let topic_id = read_u32_le(buf, start + 4)?;
    let next_consumer_group_id = read_u64_le(buf, start + 8)?;
    let count = read_u32_le(buf, start + 16)? as usize;
    if count > MAX_IMPORTED_CONSUMER_GROUPS {
        return Err(WireError::Validation(
            "too many imported consumer groups".into(),
        ));
    }
    let mut offset = start + 20;
    let mut groups = Vec::with_capacity(bounded_capacity(
        count,
        buf.len().saturating_sub(offset),
        GROUP_MIN_SIZE,
    ));
    for _ in 0..count {
        let group_id = read_u32_le(buf, offset)?;
        if groups
            .last()
            .is_some_and(|group: &WireImportConsumerGroup| group.group_id >= group_id)
        {
            return Err(WireError::Validation(
                "imported group ids must increase".into(),
            ));
        }
        let (name, name_size) = WireName::decode(buf.get(offset + 4..).unwrap_or_default())?;
        offset += 4 + name_size;
        groups.push(WireImportConsumerGroup { group_id, name });
    }
    if next_consumer_group_id > u64::from(u32::MAX) + 1
        || groups
            .last()
            .is_some_and(|group| u64::from(group.group_id) >= next_consumer_group_id)
    {
        return Err(WireError::Validation(
            "invalid imported group counter".into(),
        ));
    }
    Ok((
        WireImportStep::ConsumerGroups(WireImportConsumerGroups {
            stream_id,
            topic_id,
            next_consumer_group_id,
            groups,
        }),
        offset - start,
    ))
}

fn decode_users(buf: &[u8], start: usize) -> Result<(WireImportStep, usize), WireError> {
    let count = read_u32_le(buf, start)? as usize;
    if count > MAX_IMPORTED_USERS {
        return Err(WireError::Validation("too many imported users".into()));
    }
    let mut offset = start + 4;
    let mut users = Vec::with_capacity(bounded_capacity(
        count,
        buf.len().saturating_sub(offset),
        USER_MIN_SIZE,
    ));
    for _ in 0..count {
        let user_id = read_u32_le(buf, offset)?;
        if user_id == 0
            || users
                .last()
                .is_some_and(|user: &WireImportUser| user.user_id >= user_id)
        {
            return Err(WireError::Validation(
                "imported user ids must increase and exclude root".into(),
            ));
        }
        let size = read_u32_le(buf, offset + 4)? as usize;
        let user = CreateUserRequest::decode_from(read_bytes(buf, offset + 8, size)?)?;
        if !user.options.is_empty() {
            return Err(WireError::Validation(
                "imported user options must be empty".into(),
            ));
        }
        offset += 8 + size;
        users.push(WireImportUser { user_id, user });
    }
    Ok((
        WireImportStep::Users(WireImportUsers { users }),
        offset - start,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::permissions::{WireGlobalPermissions, WirePermissions};
    use crate::primitives::user_headers::encode_user_headers;
    use crate::requests::cluster::{
        ManageClusterRequest, ManageClusterResolvedRequest, WireClusterAction,
    };
    use crate::{WireIdentifier, WireName};

    #[test]
    fn given_every_step_when_round_tripping_should_decode_what_was_encoded() {
        for step in steps() {
            let bytes = step.to_bytes();
            assert_eq!(bytes.len(), step.encoded_size());
            assert_eq!(WireImportCatalog::decode_from(&bytes), Ok(step));
        }
    }

    #[test]
    fn given_a_step_in_a_resolved_cluster_request_when_round_tripping_should_keep_it() {
        for step in steps() {
            let resolved = ManageClusterResolvedRequest {
                static_roster: 0b111,
                request: ManageClusterRequest {
                    request_id: 9,
                    expected_revision: 0,
                    action: WireClusterAction::ImportCatalog(step),
                },
            };

            let bytes = resolved.to_bytes();

            assert_eq!(bytes.len(), resolved.encoded_size());
            assert_eq!(
                ManageClusterResolvedRequest::decode_from(&bytes),
                Ok(resolved)
            );
        }
    }

    #[test]
    fn given_imported_user_options_when_decoding_should_reject_the_step() {
        let mut catalog = steps().pop().unwrap();
        let WireImportStep::Users(step) = &mut catalog.step else {
            panic!("expected users");
        };
        let mut encoded = BytesMut::new();
        encode_user_headers(&[(2, b"key", 2, b"value")], &mut encoded);
        step.users[0].user.options = WireOptions::from_bytes(encoded.freeze()).unwrap();
        assert!(WireImportCatalog::decode_from(&catalog.to_bytes()).is_err());
    }

    #[test]
    fn given_a_step_cut_short_when_decoding_should_refuse_it() {
        for step in steps() {
            let bytes = step.to_bytes();
            for length in [0, HEAD_SIZE, bytes.len() - 1] {
                assert!(
                    WireImportCatalog::decode_from(&bytes[..length]).is_err(),
                    "{length} of {} bytes",
                    bytes.len()
                );
            }
        }
    }

    #[test]
    fn given_an_unknown_kind_when_decoding_should_refuse_it() {
        let mut bytes = steps()[0].to_bytes().to_vec();
        bytes[16] = 9;

        assert!(matches!(
            WireImportCatalog::decode_from(&bytes),
            Err(WireError::UnknownDiscriminant { value: 9, .. })
        ));
    }

    #[test]
    fn given_an_imported_topic_when_the_stream_is_named_should_refuse_it() {
        let mut topic = topic(Vec::new());
        topic.request.stream_id = WireIdentifier::named("source").unwrap();
        let request = WireImportCatalog {
            operation_id: 1,
            generation: 1,
            step: WireImportStep::Topic(topic),
        };
        assert!(WireImportCatalog::decode_from(&request.to_bytes()).is_err());
    }

    #[test]
    fn given_an_unassigned_topic_when_decoding_should_bound_its_partition_count() {
        let mut topic = topic(Vec::new());
        for count in [
            0,
            crate::MAX_PARTITIONS_PER_REQUEST,
            crate::MAX_PARTITIONS_PER_REQUEST + 1,
            u32::MAX,
        ] {
            topic.request.partitions_count = count;
            if count <= crate::MAX_PARTITIONS_PER_REQUEST {
                topic.deleted_up_to_offsets.resize(count as usize, 0);
            }
            let input = WireImportCatalog {
                operation_id: 1,
                generation: 1,
                step: WireImportStep::Topic(topic.clone()),
            };
            let decoded = WireImportCatalog::decode_from(&input.to_bytes());
            if count <= crate::MAX_PARTITIONS_PER_REQUEST {
                assert_eq!(decoded, Ok(input));
            } else {
                assert!(decoded.is_err());
            }
        }
    }

    #[test]
    fn given_incomplete_or_impossible_delete_watermarks_when_importing_should_refuse_the_topic() {
        for offsets in [vec![0], vec![0, 1, 2], vec![0, u64::MAX]] {
            let mut step = topic(Vec::new());
            step.deleted_up_to_offsets = offsets;
            let request = WireImportCatalog {
                operation_id: 1,
                generation: 1,
                step: WireImportStep::Topic(step),
            };
            assert!(WireImportCatalog::decode_from(&request.to_bytes()).is_err());
        }
    }

    #[test]
    fn given_unordered_duplicate_or_reserved_ids_when_decoding_should_refuse_the_step() {
        for id in [0, 3, 2] {
            let mut input = steps().pop().expect("users step");
            let WireImportStep::Users(users) = &mut input.step else {
                panic!("users")
            };
            users.users[1].user_id = id;
            assert!(WireImportCatalog::decode_from(&input.to_bytes()).is_err());
        }
        for (id, next) in [(3, 12), (1, 12), (11, 11), (11, u64::MAX)] {
            let mut input = steps().remove(3);
            let WireImportStep::ConsumerGroups(groups) = &mut input.step else {
                panic!("groups")
            };
            groups.groups[1].group_id = id;
            groups.next_consumer_group_id = next;
            assert!(WireImportCatalog::decode_from(&input.to_bytes()).is_err());
        }
    }

    fn steps() -> Vec<WireImportCatalog> {
        let step = |step| WireImportCatalog {
            operation_id: 7,
            generation: 2,
            step,
        };
        vec![
            step(WireImportStep::Stream(WireImportStream {
                stream_id: 4,
                created_at_us: 1_700_000_000_000_000,
                name: name("sales"),
                options: WireOptions::empty(),
            })),
            step(WireImportStep::Topic(topic(Vec::new()))),
            step(WireImportStep::Topic(topic(
                (0..2)
                    .map(|partition_id| CreatedPartitionAssignment {
                        partition_id,
                        consensus_group_id: 10 + u64::from(partition_id),
                        initial_view: 0,
                        members: vec![0, 1, 2],
                    })
                    .collect(),
            ))),
            step(WireImportStep::ConsumerGroups(WireImportConsumerGroups {
                stream_id: 4,
                topic_id: 9,
                next_consumer_group_id: 12,
                groups: vec![
                    WireImportConsumerGroup {
                        group_id: 3,
                        name: name("billing"),
                    },
                    WireImportConsumerGroup {
                        group_id: 11,
                        name: name("audit"),
                    },
                ],
            })),
            step(WireImportStep::Users(WireImportUsers {
                users: vec![
                    WireImportUser {
                        user_id: 3,
                        user: user("auditor", None),
                    },
                    WireImportUser {
                        user_id: 8,
                        user: user(
                            "operator",
                            Some(WirePermissions {
                                global: WireGlobalPermissions {
                                    manage_servers: false,
                                    read_servers: false,
                                    manage_users: false,
                                    read_users: false,
                                    manage_streams: false,
                                    read_streams: true,
                                    manage_topics: false,
                                    read_topics: true,
                                    poll_messages: true,
                                    send_messages: false,
                                },
                                streams: Vec::new(),
                            }),
                        ),
                    },
                ],
            })),
        ]
    }

    fn user(username: &str, permissions: Option<WirePermissions>) -> CreateUserRequest {
        CreateUserRequest {
            username: name(username),
            password: "secret-password".to_owned(),
            status: 1,
            permissions,
            options: WireOptions::empty(),
        }
    }

    fn name(value: &str) -> WireName {
        WireName::new(value).expect("valid name")
    }

    fn topic(partitions: Vec<CreatedPartitionAssignment>) -> WireImportTopic {
        WireImportTopic {
            topic_id: 9,
            created_at_us: 1_700_000_000_000_001,
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(4),
                partitions_count: 2,
                name: name("orders"),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            deleted_up_to_offsets: vec![0, 27],
            partitions,
        }
    }
}
