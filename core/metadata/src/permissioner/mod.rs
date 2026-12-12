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

mod permissioner_rules;

use std::collections::BTreeMap;

use crate::stm::result::DeletedResource;
use crate::stm::stream::StreamsInner;
use crate::stm::walk::{Directed, range_after};
use ahash::{AHashMap, AHashSet};
use iggy_common::{GlobalPermissions, Permissions, StreamPermissions, TopicPermissions, UserId};

/// The grants of one user that the read gates check: its global grants and
/// its grants on one stream.
pub struct ReadGrants<'a> {
    global: Option<&'a GlobalPermissions>,
    stream: Option<&'a StreamPermissions>,
}

impl<'a> ReadGrants<'a> {
    /// The global grants of `permissions`, and its grants on `stream_id` when
    /// that is set and granted.
    #[must_use]
    pub fn for_stream(permissions: Option<&'a Permissions>, stream_id: Option<usize>) -> Self {
        Self {
            global: permissions.map(|permissions| &permissions.global),
            stream: permissions
                .and_then(|permissions| permissions.streams.as_ref()?.get(&stream_id?)),
        }
    }

    /// The streams `permissions` read through stream grants after the id cursor, or
    /// `None` when a global grant reads every stream.
    #[must_use]
    pub fn granted_streams(
        permissions: &'a Permissions,
        after: Option<usize>,
        descending: bool,
    ) -> Option<impl Iterator<Item = usize> + 'a> {
        if Self::for_stream(Some(permissions), None).reads_stream() {
            return None;
        }
        Some(
            permissions
                .streams
                .as_ref()
                .into_iter()
                .flat_map(move |streams| {
                    Directed::new(
                        streams.range(range_after(after.as_ref(), descending)),
                        descending,
                    )
                })
                .filter(|(_, stream)| {
                    Self {
                        global: None,
                        stream: Some(stream),
                    }
                    .reads_stream()
                })
                .map(|(&stream_id, _)| stream_id),
        )
    }

    /// Whether the grants read the stream: the global `read_streams` or
    /// `manage_streams`, or the stream `read_stream` or `manage_stream`.
    #[must_use]
    pub fn reads_stream(&self) -> bool {
        self.global
            .is_some_and(|global| global.read_streams || global.manage_streams)
            || self
                .stream
                .is_some_and(|stream| stream.read_stream || stream.manage_stream)
    }

    /// Whether the global grants read every topic of every stream:
    /// `read_streams`, `manage_streams`, `manage_topics` or `read_topics`.
    #[must_use]
    pub fn reads_topics_globally(&self) -> bool {
        self.global.is_some_and(|global| {
            global.read_streams
                || global.manage_streams
                || global.manage_topics
                || global.read_topics
        })
    }

    /// Whether the grants read the topic `topic_id` of the stream: they read
    /// every topic of it, or the topic grant has `read_topic` or
    /// `manage_topic`.
    #[must_use]
    pub fn reads_topic(&self, topic_id: usize) -> bool {
        self.reads_every_topic()
            || self
                .stream
                .and_then(|stream| stream.topics.as_ref()?.get(&topic_id))
                .is_some_and(Self::reads_topic_grant)
    }

    /// The topics the topic grants read after the id cursor, or `None` when the grants
    /// read every topic of the stream.
    #[must_use]
    pub fn granted_topics(
        &self,
        after: Option<usize>,
        descending: bool,
    ) -> Option<impl Iterator<Item = usize> + 'a> {
        if self.reads_every_topic() {
            return None;
        }
        Some(
            self.stream
                .and_then(|stream| stream.topics.as_ref())
                .into_iter()
                .flat_map(move |topics| {
                    Directed::new(
                        topics.range(range_after(after.as_ref(), descending)),
                        descending,
                    )
                })
                .filter(|(_, grant)| Self::reads_topic_grant(grant))
                .map(|(&topic_id, _)| topic_id),
        )
    }

    /// Whether the grants read every topic of the stream: they read every
    /// topic globally, or the stream grant has `manage_stream`, `read_stream`,
    /// `manage_topics` or `read_topics`.
    #[must_use]
    pub fn reads_every_topic(&self) -> bool {
        self.reads_topics_globally()
            || self.stream.is_some_and(|stream| {
                stream.manage_stream
                    || stream.read_stream
                    || stream.manage_topics
                    || stream.read_topics
            })
    }

    const fn reads_topic_grant(grant: &TopicPermissions) -> bool {
        grant.read_topic || grant.manage_topic
    }
}

/// The streams and topics that stream and topic grants read, in creation
/// order, for the listings of a user whose grants do not read everything.
#[derive(Debug, Default, Clone)]
pub struct GrantsByCreation {
    /// `(created_at, stream_id)` of each stream that a stream grant reads,
    /// ascending. Empty when a global grant reads every stream.
    pub streams: Vec<(u64, usize)>,
    /// By stream id, `(created_at, topic_id)` of each topic that a topic grant
    /// reads, ascending. A stream whose grants read every topic has no entry.
    pub topics: BTreeMap<usize, Vec<(u64, usize)>>,
}

impl GrantsByCreation {
    /// The grants of `permissions`, ordered by the creation times in
    /// `streams`. A grant on a stream or topic that does not exist is left out.
    #[must_use]
    pub fn from_catalog(permissions: &Permissions, streams: &StreamsInner) -> Self {
        Self::from_grants(
            permissions,
            |id| Some(streams.items.get(id)?.created_at.as_micros()),
            |id, topic| {
                Some(
                    streams
                        .items
                        .get(id)?
                        .topics
                        .get(topic)?
                        .created_at
                        .as_micros(),
                )
            },
        )
    }

    pub(crate) fn from_grants(
        permissions: &Permissions,
        stream_time: impl Fn(usize) -> Option<u64>,
        topic_time: impl Fn(usize, usize) -> Option<u64>,
    ) -> Self {
        let mut ordered = Self::default();
        if let Some(granted) = ReadGrants::granted_streams(permissions, None, false) {
            ordered.streams = granted
                .filter_map(|id| Some((stream_time(id)?, id)))
                .collect();
            ordered.streams.sort_unstable();
        }
        for &stream_id in permissions
            .streams
            .iter()
            .flat_map(|streams| streams.keys())
        {
            let grants = ReadGrants::for_stream(Some(permissions), Some(stream_id));
            if let Some(granted) = grants.granted_topics(None, false) {
                let mut keys: Vec<_> = granted
                    .filter_map(|id| Some((topic_time(stream_id, id)?, id)))
                    .collect();
                if !keys.is_empty() {
                    keys.sort_unstable();
                    let _: Option<Vec<(u64, usize)>> = ordered.topics.insert(stream_id, keys);
                }
            }
        }
        ordered
    }

    pub(crate) fn remove(&mut self, deleted: DeletedResource) {
        match deleted {
            DeletedResource::Stream(id) => {
                self.streams.retain(|key| key.1 != id);
                let _: Option<Vec<(u64, usize)>> = self.topics.remove(&id);
            }
            DeletedResource::Topic {
                stream_id,
                topic_id,
            } => {
                if let Some(keys) = self.topics.get_mut(&stream_id) {
                    keys.retain(|key| key.1 != topic_id);
                    if keys.is_empty() {
                        let _: Option<Vec<(u64, usize)>> = self.topics.remove(&stream_id);
                    }
                }
            }
        }
    }
}

/// The grants of every user, indexed for the permission checks of the
/// server. The users state machine keeps it in step with the users.
#[derive(Debug, Default, Clone)]
pub struct Permissioner {
    /// The global grants of each user.
    pub users_permissions: AHashMap<UserId, GlobalPermissions>,
    /// The grants of each user on each stream it has a stream grant on.
    pub users_streams_permissions: AHashMap<(UserId, usize), StreamPermissions>,
    /// The users with the global `poll_messages` grant.
    pub users_that_can_poll_messages_from_all_streams: AHashSet<UserId>,
    /// The users with the global `send_messages` grant.
    pub users_that_can_send_messages_to_all_streams: AHashSet<UserId>,
    /// The `(user, stream)` pairs with the stream `poll_messages` grant.
    pub users_that_can_poll_messages_from_specific_streams: AHashSet<(UserId, usize)>,
    /// The `(user, stream)` pairs with the stream `send_messages` grant.
    pub users_that_can_send_messages_to_specific_streams: AHashSet<(UserId, usize)>,
}

impl Permissioner {
    /// A permissioner that holds no grant, so every check refuses.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Indexes the grants of `permissions` for `user_id`, a user with no
    /// grants indexed yet. `None` indexes nothing.
    pub fn init_permissions_for_user(&mut self, user_id: UserId, permissions: Option<Permissions>) {
        let Some(permissions) = permissions else {
            return;
        };
        if permissions.global.poll_messages {
            let _: bool = self
                .users_that_can_poll_messages_from_all_streams
                .insert(user_id);
        }

        if permissions.global.send_messages {
            let _: bool = self
                .users_that_can_send_messages_to_all_streams
                .insert(user_id);
        }

        let _: Option<GlobalPermissions> =
            self.users_permissions.insert(user_id, permissions.global);
        let Some(streams) = permissions.streams else {
            return;
        };
        for (stream_id, stream) in streams {
            if stream.poll_messages {
                let _: bool = self
                    .users_that_can_poll_messages_from_specific_streams
                    .insert((user_id, stream_id));
            }

            if stream.send_messages {
                let _: bool = self
                    .users_that_can_send_messages_to_specific_streams
                    .insert((user_id, stream_id));
            }

            let _: Option<StreamPermissions> = self
                .users_streams_permissions
                .insert((user_id, stream_id), stream);
        }
    }

    pub(crate) fn update_permissions_for_user(
        &mut self,
        user_id: UserId,
        permissions: Option<Permissions>,
    ) {
        self.delete_permissions_for_user(user_id);
        self.init_permissions_for_user(user_id, permissions);
    }

    pub(crate) fn delete_permissions_for_user(&mut self, user_id: UserId) {
        let _: Option<GlobalPermissions> = self.users_permissions.remove(&user_id);
        let _: bool = self
            .users_that_can_poll_messages_from_all_streams
            .remove(&user_id);
        let _: bool = self
            .users_that_can_send_messages_to_all_streams
            .remove(&user_id);
        self.users_streams_permissions
            .retain(|(id, _), _| *id != user_id);
        self.users_that_can_poll_messages_from_specific_streams
            .retain(|(id, _)| *id != user_id);
        self.users_that_can_send_messages_to_specific_streams
            .retain(|(id, _)| *id != user_id);
    }

    fn read_grants(&self, user_id: UserId, stream_id: usize) -> ReadGrants<'_> {
        ReadGrants {
            global: self.users_permissions.get(&user_id),
            stream: self.users_streams_permissions.get(&(user_id, stream_id)),
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
mod tests {
    use super::*;
    use iggy_common::IggyError;

    const USER_ID: UserId = 7;
    const OTHER_USER_ID: UserId = 8;
    const STREAM_ID: usize = 3;
    const OTHER_STREAM_ID: usize = 4;
    const TOPIC_ID: usize = 5;
    const OTHER_TOPIC_ID: usize = 6;

    const READ_STREAM: Grants = &[
        "global.manage_streams",
        "global.read_streams",
        "stream.manage_stream",
        "stream.read_stream",
    ];
    const MANAGE_STREAM: Grants = &["global.manage_streams", "stream.manage_stream"];
    const CREATE_TOPIC: Grants = &[
        "global.manage_streams",
        "global.manage_topics",
        "stream.manage_stream",
        "stream.manage_topics",
    ];
    const READ_TOPICS_GLOBALLY: Grants = &[
        "global.manage_streams",
        "global.read_streams",
        "global.manage_topics",
        "global.read_topics",
    ];
    const READ_EVERY_TOPIC: Grants = &[
        "global.manage_streams",
        "global.read_streams",
        "global.manage_topics",
        "global.read_topics",
        "stream.manage_stream",
        "stream.read_stream",
        "stream.manage_topics",
        "stream.read_topics",
    ];
    const READ_TOPIC: Grants = &[
        "global.manage_streams",
        "global.read_streams",
        "global.manage_topics",
        "global.read_topics",
        "stream.manage_stream",
        "stream.read_stream",
        "stream.manage_topics",
        "stream.read_topics",
        "topic.manage_topic",
        "topic.read_topic",
    ];
    const MANAGE_TOPIC: Grants = &[
        "global.manage_streams",
        "global.manage_topics",
        "stream.manage_stream",
        "stream.manage_topics",
        "topic.manage_topic",
    ];
    const POLL_MESSAGES: Grants = &[
        "global.manage_streams",
        "global.read_streams",
        "global.manage_topics",
        "global.read_topics",
        "global.poll_messages",
        "stream.manage_stream",
        "stream.read_stream",
        "stream.manage_topics",
        "stream.read_topics",
        "stream.poll_messages",
        "topic.manage_topic",
        "topic.read_topic",
        "topic.poll_messages",
    ];
    const SEND_MESSAGES: Grants = &[
        "global.manage_streams",
        "global.manage_topics",
        "global.send_messages",
        "stream.manage_stream",
        "stream.manage_topics",
        "stream.send_messages",
        "topic.manage_topic",
        "topic.send_messages",
    ];
    const READ_USERS: Grants = &["global.manage_users", "global.read_users"];
    const MANAGE_USERS: Grants = &["global.manage_users"];
    const READ_SERVERS: Grants = &["global.manage_servers", "global.read_servers"];
    const MANAGE_SERVERS: Grants = &["global.manage_servers"];

    const RULES: [(&str, Rule, Grants); 38] = [
        (
            "get_stream",
            Rule::Stream(Permissioner::get_stream),
            READ_STREAM,
        ),
        (
            "create_stream",
            Rule::User(Permissioner::create_stream),
            &["global.manage_streams"],
        ),
        (
            "update_stream",
            Rule::Stream(Permissioner::update_stream),
            MANAGE_STREAM,
        ),
        (
            "delete_stream",
            Rule::Stream(Permissioner::delete_stream),
            MANAGE_STREAM,
        ),
        (
            "get_topic",
            Rule::Topic(Permissioner::get_topic),
            READ_TOPIC,
        ),
        (
            "create_topic",
            Rule::Stream(Permissioner::create_topic),
            CREATE_TOPIC,
        ),
        (
            "update_topic",
            Rule::Topic(Permissioner::update_topic),
            MANAGE_TOPIC,
        ),
        (
            "delete_topic",
            Rule::Topic(Permissioner::delete_topic),
            MANAGE_TOPIC,
        ),
        (
            "create_partitions",
            Rule::Topic(Permissioner::create_partitions),
            MANAGE_TOPIC,
        ),
        (
            "delete_partitions",
            Rule::Topic(Permissioner::delete_partitions),
            MANAGE_TOPIC,
        ),
        (
            "delete_segments",
            Rule::Topic(Permissioner::delete_segments),
            MANAGE_TOPIC,
        ),
        (
            "create_consumer_group",
            Rule::Topic(Permissioner::create_consumer_group),
            READ_TOPIC,
        ),
        (
            "delete_consumer_group",
            Rule::Topic(Permissioner::delete_consumer_group),
            READ_TOPIC,
        ),
        (
            "get_consumer_group",
            Rule::Topic(Permissioner::get_consumer_group),
            READ_TOPIC,
        ),
        (
            "get_consumer_groups",
            Rule::Topic(Permissioner::get_consumer_groups),
            READ_TOPIC,
        ),
        (
            "join_consumer_group",
            Rule::Topic(Permissioner::join_consumer_group),
            READ_TOPIC,
        ),
        (
            "leave_consumer_group",
            Rule::Topic(Permissioner::leave_consumer_group),
            READ_TOPIC,
        ),
        (
            "poll_messages",
            Rule::Topic(Permissioner::poll_messages),
            POLL_MESSAGES,
        ),
        (
            "get_consumer_offset",
            Rule::Topic(Permissioner::get_consumer_offset),
            POLL_MESSAGES,
        ),
        (
            "store_consumer_offset",
            Rule::Topic(Permissioner::store_consumer_offset),
            POLL_MESSAGES,
        ),
        (
            "delete_consumer_offset",
            Rule::Topic(Permissioner::delete_consumer_offset),
            POLL_MESSAGES,
        ),
        (
            "append_messages",
            Rule::Topic(Permissioner::append_messages),
            SEND_MESSAGES,
        ),
        ("get_user", Rule::User(Permissioner::get_user), READ_USERS),
        ("get_users", Rule::User(Permissioner::get_users), READ_USERS),
        (
            "create_user",
            Rule::User(Permissioner::create_user),
            MANAGE_USERS,
        ),
        (
            "delete_user",
            Rule::User(Permissioner::delete_user),
            MANAGE_USERS,
        ),
        (
            "update_user",
            Rule::User(Permissioner::update_user),
            MANAGE_USERS,
        ),
        (
            "update_permissions",
            Rule::User(Permissioner::update_permissions),
            MANAGE_USERS,
        ),
        (
            "change_password",
            Rule::User(Permissioner::change_password),
            MANAGE_USERS,
        ),
        (
            "get_stats",
            Rule::User(Permissioner::get_stats),
            READ_SERVERS,
        ),
        (
            "get_clients",
            Rule::User(Permissioner::get_clients),
            READ_SERVERS,
        ),
        (
            "get_client",
            Rule::User(Permissioner::get_client),
            READ_SERVERS,
        ),
        (
            "get_snapshot",
            Rule::User(Permissioner::get_snapshot),
            MANAGE_SERVERS,
        ),
        (
            "get_metadata_changes",
            Rule::User(Permissioner::get_metadata_changes),
            MANAGE_SERVERS,
        ),
        (
            "retire_geo_origin",
            Rule::User(Permissioner::retire_geo_origin),
            MANAGE_SERVERS,
        ),
        (
            "get_cluster_members",
            Rule::User(Permissioner::get_cluster_members),
            MANAGE_SERVERS,
        ),
        (
            "get_cluster_operation",
            Rule::User(Permissioner::get_cluster_operation),
            MANAGE_SERVERS,
        ),
        (
            "manage_cluster",
            Rule::User(Permissioner::manage_cluster),
            MANAGE_SERVERS,
        ),
    ];

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Scope {
        Global,
        Stream,
        Topic,
    }

    /// Permissions that hold exactly one flag, so a verdict names the one grant behind it.
    struct Grant {
        name: &'static str,
        scope: Scope,
        permissions: Permissions,
    }

    type Grants = &'static [&'static str];
    type Flag<T> = (&'static str, fn(&mut T));
    type UserRule = fn(&Permissioner, UserId) -> Result<(), IggyError>;
    type StreamRule = fn(&Permissioner, UserId, usize) -> Result<(), IggyError>;
    type TopicRule = fn(&Permissioner, UserId, usize, usize) -> Result<(), IggyError>;

    enum Rule {
        User(UserRule),
        Stream(StreamRule),
        Topic(TopicRule),
    }

    impl Rule {
        fn check(
            &self,
            permissioner: &Permissioner,
            user_id: UserId,
            stream_id: usize,
            topic_id: usize,
        ) -> Result<(), IggyError> {
            match self {
                Self::User(rule) => rule(permissioner, user_id),
                Self::Stream(rule) => rule(permissioner, user_id, stream_id),
                Self::Topic(rule) => rule(permissioner, user_id, stream_id, topic_id),
            }
        }
    }

    #[test]
    fn given_one_grant_when_checking_every_rule_should_allow_only_the_rules_that_grant_covers() {
        for grant in single_grants() {
            let mut permissioner = Permissioner::new();
            permissioner.init_permissions_for_user(USER_ID, Some(grant.permissions));
            for (rule_name, rule, allowed_by) in &RULES {
                let allowed = allowed_by.contains(&grant.name);
                let verdict = rule.check(&permissioner, USER_ID, STREAM_ID, TOPIC_ID);
                assert_eq!(
                    verdict.is_ok(),
                    allowed,
                    "{rule_name} with only {}",
                    grant.name
                );
                if !allowed {
                    assert!(
                        matches!(verdict, Err(IggyError::Unauthorized)),
                        "{rule_name} with only {} refuses as unauthorized",
                        grant.name
                    );
                }
                assert!(
                    rule.check(&permissioner, OTHER_USER_ID, STREAM_ID, TOPIC_ID)
                        .is_err(),
                    "{rule_name} lent {} to another user",
                    grant.name
                );
                assert_eq!(
                    rule.check(&permissioner, USER_ID, OTHER_STREAM_ID, TOPIC_ID)
                        .is_ok(),
                    allowed && grant.scope == Scope::Global,
                    "{rule_name} on another stream with only {}",
                    grant.name
                );
                assert_eq!(
                    rule.check(&permissioner, USER_ID, STREAM_ID, OTHER_TOPIC_ID)
                        .is_ok(),
                    allowed && grant.scope != Scope::Topic,
                    "{rule_name} on another topic with only {}",
                    grant.name
                );
            }
        }
    }

    #[test]
    fn given_one_grant_when_reading_through_read_grants_should_report_only_what_that_grant_reads() {
        for grant in single_grants() {
            let name = grant.name;
            let grants = ReadGrants::for_stream(Some(&grant.permissions), Some(STREAM_ID));
            let reads_every_topic = READ_EVERY_TOPIC.contains(&name);

            assert_eq!(grants.reads_stream(), READ_STREAM.contains(&name), "{name}");
            assert_eq!(
                grants.reads_topics_globally(),
                READ_TOPICS_GLOBALLY.contains(&name),
                "{name}"
            );
            assert_eq!(grants.reads_every_topic(), reads_every_topic, "{name}");
            assert_eq!(
                grants.reads_topic(TOPIC_ID),
                READ_TOPIC.contains(&name),
                "{name}"
            );

            let expected_topics = match name {
                _ if reads_every_topic => None,
                "topic.manage_topic" | "topic.read_topic" => Some(vec![TOPIC_ID]),
                _ => Some(Vec::new()),
            };
            assert_eq!(
                grants
                    .granted_topics(None, false)
                    .map(Iterator::collect::<Vec<_>>),
                expected_topics,
                "{name}"
            );

            let expected_streams = match name {
                "global.manage_streams" | "global.read_streams" => None,
                "stream.manage_stream" | "stream.read_stream" => Some(vec![STREAM_ID]),
                _ => Some(Vec::new()),
            };
            assert_eq!(
                ReadGrants::granted_streams(&grant.permissions, None, false)
                    .map(Iterator::collect::<Vec<_>>),
                expected_streams,
                "{name}"
            );
        }
    }

    #[test]
    fn given_topic_grants_when_listing_granted_topics_should_walk_only_reading_grants_past_the_cursor()
     {
        let reading = TopicPermissions {
            read_topic: true,
            ..TopicPermissions::default()
        };
        let topics = BTreeMap::from([
            (2, reading.clone()),
            (
                5,
                TopicPermissions {
                    manage_topic: true,
                    ..TopicPermissions::default()
                },
            ),
            (
                7,
                TopicPermissions {
                    poll_messages: true,
                    send_messages: true,
                    ..TopicPermissions::default()
                },
            ),
            (9, reading),
        ]);
        let permissions = Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                STREAM_ID,
                StreamPermissions {
                    topics: Some(topics),
                    ..StreamPermissions::default()
                },
            )])),
        };
        let grants = ReadGrants::for_stream(Some(&permissions), Some(STREAM_ID));
        let walk = |after, descending| {
            grants
                .granted_topics(after, descending)
                .map(Iterator::collect::<Vec<_>>)
        };

        assert_eq!(walk(None, false), Some(vec![2, 5, 9]));
        assert_eq!(walk(Some(2), false), Some(vec![5, 9]));
        assert_eq!(walk(None, true), Some(vec![9, 5, 2]));
        assert_eq!(walk(Some(9), true), Some(vec![5, 2]));
        assert!(!grants.reads_topic(7));
        assert!(
            ReadGrants::for_stream(Some(&permissions), Some(OTHER_STREAM_ID))
                .granted_topics(None, false)
                .is_some_and(|mut granted| granted.next().is_none())
        );
    }

    /// Every flag alone, at every scope, plus a user with no flag at all.
    fn single_grants() -> Vec<Grant> {
        let global: [Flag<GlobalPermissions>; 10] = [
            ("global.manage_servers", |grant| grant.manage_servers = true),
            ("global.read_servers", |grant| grant.read_servers = true),
            ("global.manage_users", |grant| grant.manage_users = true),
            ("global.read_users", |grant| grant.read_users = true),
            ("global.manage_streams", |grant| grant.manage_streams = true),
            ("global.read_streams", |grant| grant.read_streams = true),
            ("global.manage_topics", |grant| grant.manage_topics = true),
            ("global.read_topics", |grant| grant.read_topics = true),
            ("global.poll_messages", |grant| grant.poll_messages = true),
            ("global.send_messages", |grant| grant.send_messages = true),
        ];
        let stream: [Flag<StreamPermissions>; 6] = [
            ("stream.manage_stream", |grant| grant.manage_stream = true),
            ("stream.read_stream", |grant| grant.read_stream = true),
            ("stream.manage_topics", |grant| grant.manage_topics = true),
            ("stream.read_topics", |grant| grant.read_topics = true),
            ("stream.poll_messages", |grant| grant.poll_messages = true),
            ("stream.send_messages", |grant| grant.send_messages = true),
        ];
        let topic: [Flag<TopicPermissions>; 4] = [
            ("topic.manage_topic", |grant| grant.manage_topic = true),
            ("topic.read_topic", |grant| grant.read_topic = true),
            ("topic.poll_messages", |grant| grant.poll_messages = true),
            ("topic.send_messages", |grant| grant.send_messages = true),
        ];
        let on_stream = |stream: StreamPermissions| Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(STREAM_ID, stream)])),
        };

        let mut grants = vec![Grant {
            name: "none",
            scope: Scope::Global,
            permissions: Permissions::default(),
        }];
        for (name, set) in global {
            let mut permissions = Permissions::default();
            set(&mut permissions.global);
            grants.push(Grant {
                name,
                scope: Scope::Global,
                permissions,
            });
        }
        for (name, set) in stream {
            let mut grant = StreamPermissions::default();
            set(&mut grant);
            grants.push(Grant {
                name,
                scope: Scope::Stream,
                permissions: on_stream(grant),
            });
        }
        for (name, set) in topic {
            let mut grant = TopicPermissions::default();
            set(&mut grant);
            grants.push(Grant {
                name,
                scope: Scope::Topic,
                permissions: on_stream(StreamPermissions {
                    topics: Some(BTreeMap::from([(TOPIC_ID, grant)])),
                    ..StreamPermissions::default()
                }),
            });
        }
        grants
    }
}
