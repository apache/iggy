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

use crate::change_log::query::{CursorCheck, LogView, MAX_PAGE_BYTES, MAX_SCANNED_ENTRIES};
use crate::change_log::store::ChangeLog;
use crate::change_log::{change_options, stream_body, user_body};
use crate::stm::stream::StreamsInner;
use crate::stm::user::UsersInner;
use bytes::{BufMut, Bytes, BytesMut};
use consensus::ClientTable;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codec::{WireDecode, WireEncode, read_u32_le, read_u64_le};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireConsumerGroupItemBody, WireMemberItemBody, WireMetadataChangeGroup,
    WireMetadataChangePhase, WireMetadataChangeStatus, WireMetadataCurrentItem,
    WireMetadataCurrentPageToken, WirePartitionsItemBody, WireSessionBody, WireTokenBody,
    WireTopicItemBody, WireUserKey,
};
use iggy_binary_protocol::responses::system::{GetMetadataChangesResponse, WireMetadataItem};
use iggy_common::{IggyError, MetadataChangeGroup, MetadataChangeGroups, OptionsScope};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;

/// A resume key id past every id of its level, since wire ids are `u32`.
const PAST_EVERY_ID: usize = u32::MAX as usize;

/// The applied state a current page projects, all of one image.
pub struct CurrentState<'a> {
    /// The stream catalog: streams, topics, partitions and consumer groups.
    pub streams: &'a StreamsInner,
    /// The users and their personal access tokens.
    pub users: &'a UsersInner,
    /// The client table aligned with the applied state, `None` while the
    /// protection table runs ahead of it.
    pub sessions: Option<&'a ClientTable>,
}

/// One current state page: the projected items after the token's key, in
/// group order then key order.
///
/// # Errors
/// `InvalidCommand` for a last key that does not fit its group, which the
/// token decode refuses first.
pub fn current_page(
    log: &ChangeLog,
    head_op: u64,
    groups: MetadataChangeGroups,
    token: Option<&WireMetadataCurrentPageToken>,
    limit: u32,
    state: &CurrentState<'_>,
) -> Result<GetMetadataChangesResponse, IggyError> {
    current_page_within(
        log,
        head_op,
        groups,
        token,
        limit,
        state,
        MAX_SCANNED_ENTRIES,
    )
}

/// [`current_page`] that walks at most `scan_budget` streams and topics, so a
/// catalog with few items to emit still ends the page.
fn current_page_within(
    log: &ChangeLog,
    head_op: u64,
    groups: MetadataChangeGroups,
    token: Option<&WireMetadataCurrentPageToken>,
    limit: u32,
    state: &CurrentState<'_>,
    scan_budget: usize,
) -> Result<GetMetadataChangesResponse, IggyError> {
    let view = LogView::new(log, groups, head_op);
    let answer = |status, next| GetMetadataChangesResponse {
        phase: WireMetadataChangePhase::Current,
        ..view.answer(status, next)
    };
    let behind = || GetMetadataChangesResponse {
        current_page_token: token.cloned(),
        ..answer(
            WireMetadataChangeStatus::Behind,
            token.map(|token| token.anchor),
        )
    };
    let Some(log_id) = view.log().log_id() else {
        return Ok(behind());
    };
    let anchor = match token {
        None => view.latest_cursor(log_id),
        Some(token) if token.anchor.log_id != log_id => {
            return Ok(answer(WireMetadataChangeStatus::Reset, None));
        }
        Some(token) if view.head_op() < token.required_head => return Ok(behind()),
        Some(token) => match view.check(token.anchor) {
            CursorCheck::Valid(_) => token.anchor,
            CursorCheck::Behind => return Ok(behind()),
            CursorCheck::Expired => {
                return Ok(answer(WireMetadataChangeStatus::Expired, None));
            }
            CursorCheck::Reset => {
                return Ok(answer(WireMetadataChangeStatus::Reset, None));
            }
        },
    };
    if groups.contains(MetadataChangeGroup::Sessions) && state.sessions.is_none() {
        return Ok(behind());
    }

    let mut projection = Projection {
        state,
        limit: limit as usize,
        items: Vec::new(),
        bytes: 0,
        examined: 0,
        scan_budget,
        last: None,
        more: false,
    };
    let resume = token.map(|token| (MetadataChangeGroup::from(token.group), &token.last_key[..]));
    for group in groups.iter() {
        let after = match resume {
            Some((resume_group, _)) if group < resume_group => continue,
            Some((resume_group, last_key)) if group == resume_group => Some(last_key),
            _ => None,
        };
        if !projection.project(group, after)? {
            break;
        }
    }
    let current_page_token =
        projection
            .more
            .then_some(projection.last)
            .flatten()
            .map(|(group, last_key)| WireMetadataCurrentPageToken {
                anchor,
                required_head: view.head_op(),
                groups_mask: groups.mask(),
                group,
                last_key,
            });
    Ok(GetMetadataChangesResponse {
        has_more: current_page_token.is_some(),
        items: projection.items,
        current_page_token,
        ..answer(WireMetadataChangeStatus::Ok, Some(anchor))
    })
}

struct Projection<'a> {
    state: &'a CurrentState<'a>,
    limit: usize,
    items: Vec<WireMetadataItem>,
    bytes: usize,
    examined: usize,
    scan_budget: usize,
    last: Option<(WireMetadataChangeGroup, Bytes)>,
    more: bool,
}

impl Projection<'_> {
    /// Projects `group` after `last_key`, `false` once the page is full.
    fn project(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        match group {
            MetadataChangeGroup::Streams => self.project_streams(group, last_key),
            MetadataChangeGroup::Topics | MetadataChangeGroup::Partitions => {
                self.project_topics(group, last_key)
            }
            MetadataChangeGroup::ConsumerGroups | MetadataChangeGroup::ConsumerGroupMembers => {
                self.project_consumer_groups(group, last_key)
            }
            MetadataChangeGroup::Users => self.project_users(group, last_key),
            MetadataChangeGroup::PersonalAccessTokens => self.project_tokens(group, last_key),
            MetadataChangeGroup::Sessions => self.project_sessions(group, last_key),
        }
    }

    /// Projects the streams after the stream id of `last_key`.
    fn project_streams(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let streams = self.state.streams;
        let from = resume_id(last_key, 0)?.map_or(0, |stream_id| stream_id + 1);
        for (stream_id, stream) in streams.items.iter_from(from) {
            let Some(body) = stream_body(stream) else {
                continue;
            };
            if !self.push(group, &[stream_id], &WireMetadataCurrentItem::Stream(body)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Projects the topics or the partition counts after the stream and topic ids
    /// of `last_key`.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, so a topic holds \
                  at most that many partitions, which fits `u32`"
    )]
    fn project_topics(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let streams = self.state.streams;
        let (after_stream, after_topic) = (resume_id(last_key, 0)?, resume_id(last_key, 1)?);
        for (stream_id, stream) in streams.items.iter_from(after_stream.unwrap_or(0)) {
            let from = after_topic
                .filter(|_| after_stream == Some(stream_id))
                .map_or(0, |topic_id| topic_id + 1);
            for (topic_id, topic) in stream.topics.iter_from(from) {
                let key = stream.topic_key(topic);
                let item = if group == MetadataChangeGroup::Topics {
                    let Ok(name) = WireName::new(topic.name.as_ref()) else {
                        continue;
                    };
                    WireMetadataCurrentItem::Topic(WireTopicItemBody {
                        key,
                        created_at: topic.created_at.as_micros(),
                        name,
                        options: change_options(OptionsScope::Topic, &topic.options),
                    })
                } else {
                    WireMetadataCurrentItem::Partitions(WirePartitionsItemBody {
                        topic: key,
                        partitions_count: topic.partitions.len() as u32,
                    })
                };
                if !self.push(group, &[stream_id, topic_id], &item) {
                    return Ok(false);
                }
            }
            if !self.examine(group, &[stream_id, PAST_EVERY_ID]) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Projects the consumer groups, or their members, after the ids of
    /// `last_key`. Members continue inside the group of the key.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "partition ids stay below `MAX_PARTITIONS`, a member id is the lowest free key \
                  of an `IdSlab` and passes `u32::MAX` only with more than 4 billion members held \
                  at once, and a group id passes `u32::MAX` only after about 4 billion creates on \
                  one topic, which `Topic::next_consumer_group_id` calls unreachable in practice"
    )]
    fn project_consumer_groups(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let streams = self.state.streams;
        let (after_stream, after_topic, after_group) = (
            resume_id(last_key, 0)?,
            resume_id(last_key, 1)?,
            resume_id(last_key, 2)?,
        );
        let (after_member, width) = if group == MetadataChangeGroup::ConsumerGroupMembers {
            (resume_id(last_key, 3)?, 4)
        } else {
            (None, 3)
        };
        for (stream_id, stream) in streams.items.iter_from(after_stream.unwrap_or(0)) {
            let same_stream = after_stream == Some(stream_id);
            let topic_from = after_topic.filter(|_| same_stream).unwrap_or(0);
            for (topic_id, topic) in stream.topics.iter_from(topic_from) {
                let same_topic = same_stream && after_topic == Some(topic_id);
                // Members continue inside the group of the cursor, groups after it.
                let group_from = match after_group.filter(|_| same_topic) {
                    None => Bound::Unbounded,
                    Some(after) if group == MetadataChangeGroup::ConsumerGroupMembers => {
                        Bound::Included(after as u64)
                    }
                    Some(after) => Bound::Excluded(after as u64),
                };
                for (&group_id, consumer_group) in
                    topic.consumer_groups.range((group_from, Bound::Unbounded))
                {
                    let wire_group_id = group_id as u32;
                    if group == MetadataChangeGroup::ConsumerGroups {
                        let Ok(name) = WireName::new(consumer_group.name.as_ref()) else {
                            continue;
                        };
                        let item =
                            WireMetadataCurrentItem::ConsumerGroup(WireConsumerGroupItemBody {
                                topic: stream.topic_key(topic),
                                group_id: wire_group_id,
                                name,
                            });
                        if !self.push(group, &[stream_id, topic_id, group_id as usize], &item) {
                            return Ok(false);
                        }
                        continue;
                    }
                    let member_from = after_member
                        .filter(|_| same_topic && after_group == Some(group_id as usize))
                        .map_or(0, |member_id| member_id + 1);
                    for (member_id, member) in consumer_group.members.iter_from(member_from) {
                        let mut partition_ids: Vec<u32> = member
                            .partitions
                            .iter()
                            .map(|&partition_id| partition_id as u32)
                            .collect();
                        partition_ids.sort_unstable();
                        let item =
                            WireMetadataCurrentItem::ConsumerGroupMember(WireMemberItemBody {
                                topic: stream.topic_key(topic),
                                group_id: wire_group_id,
                                member_id: member_id as u32,
                                client_id: member.client_id,
                                partition_ids,
                            });
                        if !self.push(
                            group,
                            &[stream_id, topic_id, group_id as usize, member_id],
                            &item,
                        ) {
                            return Ok(false);
                        }
                    }
                }
                let past_topic = [stream_id, topic_id, PAST_EVERY_ID, PAST_EVERY_ID];
                if !self.examine(group, &past_topic[..width]) {
                    return Ok(false);
                }
            }
            let past_stream = [stream_id, PAST_EVERY_ID, PAST_EVERY_ID, PAST_EVERY_ID];
            if !self.examine(group, &past_stream[..width]) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Projects the users after the user id of `last_key`.
    fn project_users(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let users = self.state.users;
        let from = resume_id(last_key, 0)?.map_or(0, |user_id| user_id + 1);
        for (user_id, user) in users.items.iter_from(from) {
            let Some(body) = user_body(user) else {
                continue;
            };
            if !self.push(group, &[user_id], &WireMetadataCurrentItem::User(body)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Projects the personal access tokens after the user id and token name of
    /// `last_key`.
    fn project_tokens(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let users = self.state.users;
        let lower = match last_key {
            Some(key) => {
                let user_id = read_u32_le(key, 0).map_err(|_| IggyError::InvalidCommand)?;
                let (name, _) =
                    WireName::decode(&key[4..]).map_err(|_| IggyError::InvalidCommand)?;
                Bound::Excluded((user_id, Arc::from(name.as_str())))
            }
            None => Bound::Unbounded,
        };
        for (user_id, name) in users
            .personal_access_token_name_index
            .range((lower, Bound::Unbounded))
            .map(|(key, _)| key)
        {
            let (Some(user), Some(token), Ok(wire_name)) = (
                users.items.get(*user_id as usize),
                users
                    .personal_access_tokens
                    .get(user_id)
                    .and_then(|tokens| tokens.get(name)),
                WireName::new(name.as_ref()),
            ) else {
                continue;
            };
            let mut key = BytesMut::with_capacity(4 + wire_name.encoded_size());
            key.put_u32_le(*user_id);
            wire_name.encode(&mut key);
            let item = WireMetadataCurrentItem::PersonalAccessToken(WireTokenBody {
                user: WireUserKey::from(user),
                name: wire_name,
                expiry: token.expiry_at.map_or(0, |expiry_at| expiry_at.as_micros()),
            });
            if !self.push_keyed(group, key.freeze(), &item) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Projects the active sessions after the session epoch of `last_key`, oldest
    /// epoch first.
    fn project_sessions(
        &mut self,
        group: MetadataChangeGroup,
        last_key: Option<&[u8]>,
    ) -> Result<bool, IggyError> {
        let users = self.state.users;
        let Some(table) = self.state.sessions else {
            return Ok(true);
        };
        let after = last_key
            .map(|key| read_u64_le(key, 0).map_err(|_| IggyError::InvalidCommand))
            .transpose()?;
        // A heap pops only what the page takes, a full sort would order every session.
        let mut sessions: BinaryHeap<Reverse<(u64, u128, u32)>> = table
            .active_sessions()
            .filter(|(_, _, epoch)| after.is_none_or(|after| *epoch > after))
            .map(|(client_id, user_id, epoch)| Reverse((epoch, client_id, user_id)))
            .collect();
        while let Some(Reverse((epoch, client_id, user_id))) = sessions.pop() {
            let Some(user) = users.items.get(user_id as usize) else {
                continue;
            };
            let item = WireMetadataCurrentItem::Session(WireSessionBody {
                user: WireUserKey::from(user),
                client_id,
                session: epoch,
            });
            if !self.push_keyed(group, Bytes::copy_from_slice(&epoch.to_le_bytes()), &item) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Adds an item keyed by little-endian `u32` ids, `false` when the page
    /// was already full.
    fn push(
        &mut self,
        group: MetadataChangeGroup,
        ids: &[usize],
        item: &WireMetadataCurrentItem,
    ) -> bool {
        self.push_keyed(group, id_key(ids), item)
    }

    /// Counts a walked stream or topic, `false` once the page walked its budget. The
    /// next page then continues after `resume`.
    fn examine(&mut self, group: MetadataChangeGroup, resume: &[usize]) -> bool {
        self.examined += 1;
        if self.examined < self.scan_budget {
            return true;
        }
        self.more = true;
        self.last = Some((WireMetadataChangeGroup::from(group), id_key(resume)));
        false
    }

    fn push_keyed(
        &mut self,
        group: MetadataChangeGroup,
        key: Bytes,
        item: &WireMetadataCurrentItem,
    ) -> bool {
        let group = WireMetadataChangeGroup::from(group);
        let item = WireMetadataItem {
            group: group.as_u8(),
            body: item.body_bytes(),
        };
        let bytes = self.bytes + item.encoded_size();
        if self.items.len() == self.limit || (!self.items.is_empty() && bytes > MAX_PAGE_BYTES) {
            self.more = true;
            return false;
        }
        self.bytes = bytes;
        self.items.push(item);
        self.last = Some((group, key));
        true
    }
}

/// The id at `index` of a key of little-endian `u32` ids, `None` without a key.
///
/// # Errors
/// `InvalidCommand` for a key too short to hold that id.
fn resume_id(last_key: Option<&[u8]>, index: usize) -> Result<Option<usize>, IggyError> {
    last_key
        .map(|key| {
            read_u32_le(key, index * 4)
                .map(|id| id as usize)
                .map_err(|_| IggyError::InvalidCommand)
        })
        .transpose()
}

/// A key of little-endian `u32` ids.
#[expect(
    clippy::cast_possible_truncation,
    reason = "each id is `PAST_EVERY_ID`, which is `u32::MAX`, a stream or topic id below \
              `MAX_STREAMS` or `MAX_TOPICS`, a user or member id, the lowest free key of an \
              `IdSlab`, which passes `u32::MAX` only with more than 4 billion held at once, or a \
              group id, which passes it only after about 4 billion creates on one topic"
)]
fn id_key(ids: &[usize]) -> Bytes {
    let mut key = BytesMut::with_capacity(ids.len() * 4);
    for id in ids {
        key.put_u32_le(*id as u32);
    }
    key.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change_log::{ChangeLogCapacities, MetadataChangeLog};
    use crate::stm::StateHandler;
    use crate::stm::consumer_group::{
        CreateConsumerGroupRequest as ReplicatedCreateConsumerGroupRequest,
        JoinConsumerGroupRequest,
    };
    use crate::stm::stream::StreamsInner;
    use crate::stm::user::UsersInner;
    use iggy_binary_protocol::primitives::metadata_changes::{WireStreamKey, WireTopicKey};
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
    use iggy_binary_protocol::requests::streams::CreateStreamRequest;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{PrepareHeader, WireIdentifier, WireOptions};
    use iggy_common::IggyTimestamp;

    const HEAD_OP: u64 = 9;
    /// The encoded size of a member item with no partition: group 1, body
    /// length 4, topic key 24, group id 4, member id 4, client id 16 and
    /// partition count 4. Each partition id adds 4.
    const EMPTY_MEMBER_ITEM_SIZE: usize = 57;
    const ONE_MIB: usize = 1_048_576;

    #[test]
    fn given_sparse_catalog_when_paging_with_small_scan_budget_should_return_every_item_once() {
        let mut streams = StreamsInner::new();
        for name in ["empty", "orders", "audit"] {
            create_stream(&mut streams, name);
        }
        create_topic(&mut streams, 1, "events", 1);
        create_topic(&mut streams, 1, "alerts", 2);
        create_group(&mut streams, 1, 1, "shipping");
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let log = log_from_first_op();
        let groups = MetadataChangeGroups::requested(&[
            MetadataChangeGroup::Streams,
            MetadataChangeGroup::Topics,
            MetadataChangeGroup::Partitions,
            MetadataChangeGroup::ConsumerGroups,
            MetadataChangeGroup::ConsumerGroupMembers,
        ]);
        let page = |token: Option<&WireMetadataCurrentPageToken>, scan_budget| {
            log.read(|log| current_page_within(log, 1, groups, token, 1000, &state, scan_budget))
                .expect("readable")
                .expect("page")
        };

        let whole = page(None, usize::MAX);
        let mut items = Vec::new();
        let mut token = None;
        let mut pages = 0;
        loop {
            let answer = page(token.as_ref(), 2);
            pages += 1;
            items.extend(answer.items);
            match answer.current_page_token {
                Some(next) => token = Some(next),
                None => break,
            }
        }

        assert_eq!(whole.current_page_token, None);
        assert_eq!(whole.items.len(), 8);
        assert!(pages > 1, "a scan budget of 2 ends a page early");
        assert_eq!(items, whole.items);
    }

    #[test]
    fn given_a_full_current_page_when_continuing_should_need_its_head_and_its_log() {
        let mut streams = StreamsInner::new();
        for name in ["first", "second", "third"] {
            create_stream(&mut streams, name);
        }
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let log = log_from_first_op();
        let groups = MetadataChangeGroups::requested(&[MetadataChangeGroup::Streams]);
        let page = |head_op, token: Option<&WireMetadataCurrentPageToken>| {
            log.read(|log| current_page(log, head_op, groups, token, 2, &state))
                .expect("readable")
                .expect("page")
        };

        let first = page(HEAD_OP, None);
        assert_eq!(first.status, WireMetadataChangeStatus::Ok);
        assert_eq!(first.phase, WireMetadataChangePhase::Current);
        assert_eq!(first.items.len(), 2);
        assert!(first.has_more);
        let token = first.current_page_token.expect("a full page continues");
        assert_eq!(token.required_head, HEAD_OP);

        let behind = page(HEAD_OP - 1, Some(&token));
        assert_eq!(behind.status, WireMetadataChangeStatus::Behind);
        assert_eq!(behind.phase, WireMetadataChangePhase::Current);
        assert_eq!(behind.current_page_token.as_ref(), Some(&token));

        let last = page(HEAD_OP, Some(&token));
        assert_eq!(last.status, WireMetadataChangeStatus::Ok);
        assert_eq!(last.items.len(), 1);
        assert!(!last.has_more);
        assert_eq!(last.current_page_token, None);

        let mut foreign = token;
        foreign.anchor.log_id += 1;
        foreign.required_head = HEAD_OP + 1;
        let reset = page(HEAD_OP, Some(&foreign));
        assert_eq!(
            reset.status,
            WireMetadataChangeStatus::Reset,
            "a token of another log resets before its head is checked"
        );
        assert_eq!(reset.phase, WireMetadataChangePhase::Current);
    }

    #[test]
    fn given_a_scan_budget_when_projecting_should_stop_after_exactly_that_many_walks() {
        let mut streams = StreamsInner::new();
        for name in ["first", "second", "third"] {
            create_stream(&mut streams, name);
        }
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let log = log_from_first_op();
        let topics = MetadataChangeGroups::requested(&[MetadataChangeGroup::Topics]);

        let page = log
            .read(|log| current_page_within(log, HEAD_OP, topics, None, 1000, &state, 2))
            .expect("readable")
            .expect("page");

        assert_eq!(page.items, []);
        let token = page.current_page_token.expect("the budget ends the page");
        assert_eq!(
            &token.last_key[..],
            [1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff],
            "the second walk was stream 1, so the next page starts past its topics"
        );
    }

    #[test]
    fn given_members_of_two_groups_when_paging_two_at_a_time_should_list_each_member_once() {
        let mut streams = StreamsInner::new();
        create_stream(&mut streams, "orders");
        create_topic(&mut streams, 0, "events", 1);
        for (group_id, name) in [(0, "billing"), (1, "shipping")] {
            create_group(&mut streams, 0, 0, name);
            for client_id in 1..=3 {
                let join = JoinConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    group_id: WireIdentifier::numeric(group_id),
                    client_id,
                    session: 1,
                };
                assert_eq!(
                    StateHandler::apply(&join, &mut streams, IggyTimestamp::now()).code,
                    0
                );
            }
        }
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let log = log_from_first_op();
        let members = MetadataChangeGroups::requested(&[MetadataChangeGroup::ConsumerGroupMembers]);
        let page = |token: Option<&WireMetadataCurrentPageToken>, limit| {
            log.read(|log| current_page(log, HEAD_OP, members, token, limit, &state))
                .expect("readable")
                .expect("page")
        };

        let whole = page(None, 1000);
        let mut items = Vec::new();
        let mut token = None;
        let mut shape = Vec::new();
        for _ in 0..3 {
            let answer = page(token.as_ref(), 2);
            shape.push((answer.items.len(), answer.current_page_token.is_some()));
            items.extend(answer.items);
            token = answer.current_page_token;
        }

        assert_eq!(whole.items.len(), 6);
        assert_eq!(
            shape,
            [(2, true), (2, true), (2, false)],
            "three full pages, and only the last one ends the listing"
        );
        assert_eq!(
            items, whole.items,
            "a page that resumes inside the first group lists the second from its first member"
        );
    }

    #[test]
    fn given_items_past_the_byte_budget_when_projecting_should_stop_before_the_overflow() {
        let streams = StreamsInner::new();
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let mut projection = projection(&state);
        let group = MetadataChangeGroup::ConsumerGroupMembers;

        assert!(
            projection.push(group, &[0, 0, 0, 0], &member(0, MAX_PAGE_BYTES / 4)),
            "an item larger than the budget still makes progress"
        );
        assert!(!projection.push(group, &[0, 0, 0, 1], &member(1, 0)));

        assert_eq!(projection.items.len(), 1);
        assert!(projection.more);
        assert_eq!(
            projection.last,
            Some((
                WireMetadataChangeGroup::ConsumerGroupMembers,
                Bytes::from_static(&[0; 16])
            ))
        );
    }

    #[test]
    fn given_items_filling_the_byte_budget_exactly_when_projecting_should_keep_the_last_one() {
        let streams = StreamsInner::new();
        let users = UsersInner::new();
        let state = CurrentState {
            streams: &streams,
            users: &users,
            sessions: None,
        };
        let group = MetadataChangeGroup::ConsumerGroupMembers;
        // Four items of 57 bytes plus 4 per partition fill one MiB exactly
        // with 262_087 partitions between them.
        let partitions = [65_522, 65_522, 65_522, 65_521];
        assert_eq!(
            partitions.len() * EMPTY_MEMBER_ITEM_SIZE + partitions.iter().sum::<usize>() * 4,
            ONE_MIB
        );
        for (last_partitions, fits) in [(65_521, true), (65_522, false)] {
            let mut projection = projection(&state);
            for (member_id, count) in (0u32..).zip(&partitions[..3]) {
                assert!(projection.push(
                    group,
                    &[0, 0, 0, member_id as usize],
                    &member(member_id, *count)
                ));
            }
            assert_eq!(
                projection.push(group, &[0, 0, 0, 3], &member(3, last_partitions)),
                fits,
                "{last_partitions} partitions in the last item"
            );
            assert_eq!(projection.items.len(), if fits { 4 } else { 3 });
            assert_eq!(projection.more, !fits);
        }
    }

    fn create_stream(streams: &mut StreamsInner, name: &str) {
        let request = CreateStreamRequest {
            name: WireName::new(name).expect("name"),
            options: WireOptions::empty(),
        };
        assert_eq!(
            StateHandler::apply(&request, streams, IggyTimestamp::now()).code,
            0
        );
    }

    fn create_topic(streams: &mut StreamsInner, stream_id: u32, name: &str, partition_group: u64) {
        let request = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: 1,
                name: WireName::new(name).expect("name"),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: partition_group,
                initial_view: 0,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        };
        assert_eq!(
            StateHandler::apply(&request, streams, IggyTimestamp::now()).code,
            0
        );
    }

    fn create_group(streams: &mut StreamsInner, stream_id: u32, topic_id: u32, name: &str) {
        let request = ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(topic_id),
                name: WireName::new(name).expect("name"),
            },
            created_revision: None,
        };
        assert_eq!(
            StateHandler::apply(&request, streams, IggyTimestamp::now()).code,
            0
        );
    }

    /// A log whose identity is set by op 1.
    fn log_from_first_op() -> MetadataChangeLog {
        let log = MetadataChangeLog::new(ChangeLogCapacities::default());
        let first_op = PrepareHeader {
            op: 1,
            checksum: 7,
            ..PrepareHeader::default()
        };
        log.append(&first_op, Vec::new()).expect("append");
        log
    }

    fn projection<'a>(state: &'a CurrentState<'a>) -> Projection<'a> {
        Projection {
            state,
            limit: 1000,
            items: Vec::new(),
            bytes: 0,
            examined: 0,
            scan_budget: MAX_SCANNED_ENTRIES,
            last: None,
            more: false,
        }
    }

    fn member(member_id: u32, partitions: usize) -> WireMetadataCurrentItem {
        WireMetadataCurrentItem::ConsumerGroupMember(WireMemberItemBody {
            topic: WireTopicKey {
                stream: WireStreamKey {
                    stream_id: 0,
                    stream_created_op: 1,
                },
                topic_id: 0,
                topic_created_op: 2,
            },
            group_id: 0,
            member_id,
            client_id: 7,
            partition_ids: vec![0; partitions],
        })
    }
}
