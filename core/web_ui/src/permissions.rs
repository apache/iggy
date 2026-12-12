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

//! The permissions a new user is created with, in the shape the server's
//! `Permissions` type expects.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

/// A permission's JSON field name, the label the form shows for it, and the
/// grants that already give it. The implications follow the server's
/// permissioner rules (`core/metadata/src/permissioner`).
#[derive(Debug, PartialEq, Eq)]
pub struct Flag {
    pub key: &'static str,
    pub label: &'static str,
    /// Global grants that give this permission everywhere.
    implied_by_global: &'static [&'static str],
    /// Grants on the same stream that give this permission.
    implied_by_stream: &'static [&'static str],
    /// Grants on the same topic that give this permission.
    implied_by_topic: &'static [&'static str],
}

impl Flag {
    const fn new(key: &'static str, label: &'static str) -> Self {
        Self {
            key,
            label,
            implied_by_global: &[],
            implied_by_stream: &[],
            implied_by_topic: &[],
        }
    }

    const fn implied_by(
        self,
        global: &'static [&'static str],
        stream: &'static [&'static str],
    ) -> Self {
        Self {
            implied_by_global: global,
            implied_by_stream: stream,
            ..self
        }
    }

    const fn implied_by_topic(self, topic: &'static [&'static str]) -> Self {
        Self {
            implied_by_topic: topic,
            ..self
        }
    }
}

const GLOBAL_READS: &[&str] = &[
    "manage_streams",
    "read_streams",
    "manage_topics",
    "read_topics",
];
const GLOBAL_MANAGES: &[&str] = &["manage_streams", "manage_topics"];
const STREAM_READS: &[&str] = &[
    "manage_stream",
    "read_stream",
    "manage_topics",
    "read_topics",
];
const STREAM_MANAGES: &[&str] = &["manage_stream", "manage_topics"];

pub static GLOBAL_FLAGS: [Flag; 10] = [
    Flag::new("manage_servers", "Manage servers"),
    Flag::new("read_servers", "Read servers").implied_by(&["manage_servers"], &[]),
    Flag::new("manage_users", "Manage users"),
    Flag::new("read_users", "Read users").implied_by(&["manage_users"], &[]),
    Flag::new("manage_streams", "Manage streams"),
    Flag::new("read_streams", "Read streams").implied_by(&["manage_streams"], &[]),
    Flag::new("manage_topics", "Manage topics").implied_by(&["manage_streams"], &[]),
    Flag::new("read_topics", "Read topics")
        .implied_by(&["manage_streams", "read_streams", "manage_topics"], &[]),
    Flag::new("poll_messages", "Poll messages").implied_by(GLOBAL_READS, &[]),
    Flag::new("send_messages", "Send messages").implied_by(GLOBAL_MANAGES, &[]),
];

pub static STREAM_FLAGS: [Flag; 6] = [
    Flag::new("manage_stream", "Manage stream").implied_by(&["manage_streams"], &[]),
    Flag::new("read_stream", "Read stream")
        .implied_by(&["manage_streams", "read_streams"], &["manage_stream"]),
    Flag::new("manage_topics", "Manage topics").implied_by(GLOBAL_MANAGES, &["manage_stream"]),
    Flag::new("read_topics", "Read topics").implied_by(
        GLOBAL_READS,
        &["manage_stream", "read_stream", "manage_topics"],
    ),
    Flag::new("poll_messages", "Poll messages").implied_by(
        &[
            "manage_streams",
            "read_streams",
            "manage_topics",
            "read_topics",
            "poll_messages",
        ],
        STREAM_READS,
    ),
    Flag::new("send_messages", "Send messages").implied_by(
        &["manage_streams", "manage_topics", "send_messages"],
        STREAM_MANAGES,
    ),
];

pub static TOPIC_FLAGS: [Flag; 4] = [
    Flag::new("manage_topic", "Manage topic").implied_by(GLOBAL_MANAGES, STREAM_MANAGES),
    Flag::new("read_topic", "Read topic")
        .implied_by(GLOBAL_READS, STREAM_READS)
        .implied_by_topic(&["manage_topic"]),
    Flag::new("poll_messages", "Poll messages")
        .implied_by(
            &[
                "manage_streams",
                "read_streams",
                "manage_topics",
                "read_topics",
                "poll_messages",
            ],
            &[
                "manage_stream",
                "read_stream",
                "manage_topics",
                "read_topics",
                "poll_messages",
            ],
        )
        .implied_by_topic(&["manage_topic", "read_topic"]),
    Flag::new("send_messages", "Send messages")
        .implied_by(
            &["manage_streams", "manage_topics", "send_messages"],
            &["manage_stream", "manage_topics", "send_messages"],
        )
        .implied_by_topic(&["manage_topic"]),
];

/// A stream or topic as the form listed it. The server reuses the IDs of
/// deleted streams and topics, so only the creation time tells a replacement
/// apart from the one the operator picked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Picked {
    pub id: u32,
    pub created_at: u64,
}

/// Where a flag is shown, which decides the grants that can imply it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Global,
    Stream(Picked),
    Topic { stream: Picked, topic: Picked },
}

/// The creation times of the streams and topics the server lists now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listed {
    pub streams: BTreeMap<u32, u64>,
    pub topics: BTreeMap<(u32, u32), u64>,
}

/// Granted permissions as sets of JSON field names. Anything not in a set is
/// denied.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PermissionsDraft {
    global: BTreeSet<&'static str>,
    streams: BTreeMap<u32, Grants>,
    topics: BTreeMap<(u32, u32), Grants>,
}

/// The grants on one stream or topic, and the creation time of the one they
/// were picked on.
#[derive(Debug, Clone, Default, PartialEq)]
struct Grants {
    created_at: u64,
    keys: BTreeSet<&'static str>,
}

impl Grants {
    fn of(&self, picked: Picked) -> Option<&BTreeSet<&'static str>> {
        (self.created_at == picked.created_at).then_some(&self.keys)
    }

    /// The grants of `picked`. Grants left from a stream or topic that had the
    /// same ID before are dropped, so they cannot pass to its replacement.
    fn for_picked(&mut self, picked: Picked) -> &mut BTreeSet<&'static str> {
        if self.created_at != picked.created_at {
            self.created_at = picked.created_at;
            self.keys.clear();
        }
        &mut self.keys
    }
}

impl PermissionsDraft {
    pub fn global_grants(&self, key: &str) -> bool {
        self.global.contains(key)
    }

    pub fn stream_grants(&self, stream: Picked, key: &str) -> bool {
        self.streams
            .get(&stream.id)
            .and_then(|grants| grants.of(stream))
            .is_some_and(|keys| keys.contains(key))
    }

    pub fn topic_grants(&self, stream_id: u32, topic: Picked, key: &str) -> bool {
        self.topics
            .get(&(stream_id, topic.id))
            .and_then(|grants| grants.of(topic))
            .is_some_and(|keys| keys.contains(key))
    }

    /// Whether a broader grant already gives `flag` in `scope`, so the form
    /// shows it as granted and locked.
    pub fn implies(&self, flag: &Flag, scope: Scope) -> bool {
        let global = flag
            .implied_by_global
            .iter()
            .any(|key| self.global.contains(key));
        let stream = |stream: Picked| {
            flag.implied_by_stream
                .iter()
                .any(|key| self.stream_grants(stream, key))
        };
        match scope {
            Scope::Global => global,
            Scope::Stream(picked) => global || stream(picked),
            Scope::Topic {
                stream: picked_stream,
                topic,
            } => {
                global
                    || stream(picked_stream)
                    || flag
                        .implied_by_topic
                        .iter()
                        .any(|key| self.topic_grants(picked_stream.id, topic, key))
            }
        }
    }

    pub fn set_global(&mut self, key: &'static str, granted: bool) {
        toggle(&mut self.global, key, granted);
    }

    pub fn set_stream(&mut self, stream: Picked, key: &'static str, granted: bool) {
        let keys = self
            .streams
            .entry(stream.id)
            .or_default()
            .for_picked(stream);
        toggle(keys, key, granted);
    }

    pub fn set_topic(&mut self, stream_id: u32, topic: Picked, key: &'static str, granted: bool) {
        let keys = self
            .topics
            .entry((stream_id, topic.id))
            .or_default()
            .for_picked(topic);
        toggle(keys, key, granted);
    }

    /// Streams with at least one stream or topic permission.
    pub fn customized_streams(&self) -> BTreeSet<u32> {
        let streams = self
            .streams
            .iter()
            .filter(|(_, grants)| !grants.keys.is_empty())
            .map(|(stream_id, _)| *stream_id);
        streams.chain(self.streams_with_topic_grants()).collect()
    }

    /// Streams with at least one topic permission.
    pub fn streams_with_topic_grants(&self) -> BTreeSet<u32> {
        self.topics
            .iter()
            .filter(|(_, grants)| !grants.keys.is_empty())
            .map(|((stream_id, _), _)| *stream_id)
            .collect()
    }

    /// Drops the grants on streams and topics that `listed` no longer shows as
    /// the ones the operator picked, because they were deleted or replaced.
    /// Returns whether any were dropped.
    pub fn drop_replaced(&mut self, listed: &Listed) -> bool {
        let mut dropped = false;
        for (stream_id, grants) in &mut self.streams {
            if !grants.keys.is_empty() && listed.streams.get(stream_id) != Some(&grants.created_at)
            {
                grants.keys.clear();
                dropped = true;
            }
        }
        for (topic_key, grants) in &mut self.topics {
            if !grants.keys.is_empty() && listed.topics.get(topic_key) != Some(&grants.created_at) {
                grants.keys.clear();
                dropped = true;
            }
        }
        dropped
    }

    /// Every flag is written out, and streams and topics without a grant are
    /// left out, as the server's `Permissions` type expects.
    pub fn to_json(&self) -> Value {
        let mut streams = Map::new();
        for stream_id in self.customized_streams() {
            let stream_keys = self.streams.get(&stream_id).map(|grants| &grants.keys);
            let mut stream = flags_json(&STREAM_FLAGS, stream_keys);
            let topics: Map<String, Value> = self
                .topics
                .range((stream_id, 0)..=(stream_id, u32::MAX))
                .filter(|(_, grants)| !grants.keys.is_empty())
                .map(|((_, topic_id), grants)| {
                    (
                        topic_id.to_string(),
                        Value::Object(flags_json(&TOPIC_FLAGS, Some(&grants.keys))),
                    )
                })
                .collect();
            if !topics.is_empty() {
                let _: Option<Value> = stream.insert("topics".to_owned(), Value::Object(topics));
            }
            let _: Option<Value> = streams.insert(stream_id.to_string(), Value::Object(stream));
        }
        json!({
            "global": flags_json(&GLOBAL_FLAGS, Some(&self.global)),
            "streams": if streams.is_empty() { Value::Null } else { Value::Object(streams) },
        })
    }
}

fn toggle(keys: &mut BTreeSet<&'static str>, key: &'static str, granted: bool) {
    if granted {
        let _: bool = keys.insert(key);
    } else {
        let _: bool = keys.remove(key);
    }
}

fn flags_json(flags: &[Flag], granted: Option<&BTreeSet<&'static str>>) -> Map<String, Value> {
    flags
        .iter()
        .map(|flag| {
            let on = granted.is_some_and(|keys| keys.contains(flag.key));
            (flag.key.to_owned(), Value::Bool(on))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const STREAM_ONE: Picked = Picked {
        id: 1,
        created_at: 100,
    };
    const STREAM_TWO: Picked = Picked {
        id: 2,
        created_at: 200,
    };

    fn topic(id: u32) -> Picked {
        Picked {
            id,
            created_at: 1_000 + u64::from(id),
        }
    }

    fn flag<'a>(flags: &'a [Flag], key: &str) -> &'a Flag {
        flags.iter().find(|flag| flag.key == key).unwrap()
    }

    #[test]
    fn given_no_grants_should_deny_everything_and_omit_streams() {
        let permissions = PermissionsDraft::default().to_json();
        assert_eq!(permissions["streams"], Value::Null);
        assert_eq!(permissions["global"].as_object().unwrap().len(), 10);
        assert!(
            permissions["global"]
                .as_object()
                .unwrap()
                .values()
                .all(|granted| granted == false)
        );
    }

    #[test]
    fn given_topic_grant_only_should_write_its_stream_with_all_flags_denied() {
        let mut draft = PermissionsDraft::default();
        draft.set_global("read_streams", true);
        draft.set_topic(2, topic(7), "poll_messages", true);

        let permissions = draft.to_json();

        assert_eq!(permissions["global"]["read_streams"], true);
        assert_eq!(permissions["streams"]["2"]["read_stream"], false);
        assert_eq!(
            permissions["streams"]["2"]["topics"]["7"]["poll_messages"],
            true
        );
        assert_eq!(
            permissions["streams"]["2"]["topics"]["7"]["send_messages"],
            false
        );
    }

    #[test]
    fn given_revoked_grants_should_drop_empty_streams_and_topics() {
        let mut draft = PermissionsDraft::default();
        draft.set_stream(STREAM_ONE, "send_messages", true);
        draft.set_topic(1, topic(3), "read_topic", true);
        draft.set_stream(STREAM_ONE, "send_messages", false);
        draft.set_topic(1, topic(3), "read_topic", false);

        assert!(draft.customized_streams().is_empty());
        assert_eq!(draft.to_json()["streams"], Value::Null);
    }

    #[test]
    fn given_topics_on_neighbouring_streams_should_keep_them_apart() {
        let mut draft = PermissionsDraft::default();
        draft.set_topic(1, topic(u32::MAX), "read_topic", true);
        draft.set_topic(2, topic(0), "manage_topic", true);

        let permissions = draft.to_json();

        let stream_one_topics = permissions["streams"]["1"]["topics"].as_object().unwrap();
        assert_eq!(stream_one_topics.len(), 1);
        assert!(stream_one_topics.contains_key(&u32::MAX.to_string()));
        assert_eq!(
            permissions["streams"]["2"]["topics"]["0"]["manage_topic"],
            true
        );
    }

    #[test]
    fn given_broader_grants_should_imply_narrower_flags() {
        let in_topic = |stream| Scope::Topic {
            stream,
            topic: topic(5),
        };
        let mut draft = PermissionsDraft::default();
        draft.set_stream(STREAM_ONE, "read_stream", true);
        assert!(draft.implies(flag(&TOPIC_FLAGS, "poll_messages"), in_topic(STREAM_ONE)));
        assert!(draft.implies(flag(&TOPIC_FLAGS, "read_topic"), in_topic(STREAM_ONE)));
        assert!(!draft.implies(flag(&TOPIC_FLAGS, "send_messages"), in_topic(STREAM_ONE)));
        assert!(!draft.implies(flag(&TOPIC_FLAGS, "poll_messages"), in_topic(STREAM_TWO)));

        draft.set_global("manage_topics", true);
        assert!(draft.implies(flag(&TOPIC_FLAGS, "send_messages"), in_topic(STREAM_TWO)));
        assert!(draft.implies(
            flag(&STREAM_FLAGS, "read_topics"),
            Scope::Stream(STREAM_TWO)
        ));
        assert!(!draft.implies(
            flag(&STREAM_FLAGS, "manage_stream"),
            Scope::Stream(STREAM_TWO)
        ));
    }

    #[test]
    fn given_manage_topic_should_imply_the_topics_read_poll_and_send() {
        let scope = Scope::Topic {
            stream: STREAM_ONE,
            topic: topic(5),
        };
        let mut draft = PermissionsDraft::default();
        draft.set_topic(1, topic(5), "manage_topic", true);
        for key in ["read_topic", "poll_messages", "send_messages"] {
            assert!(draft.implies(flag(&TOPIC_FLAGS, key), scope), "{key}");
        }
        let other_topic = Scope::Topic {
            stream: STREAM_ONE,
            topic: topic(6),
        };
        assert!(!draft.implies(flag(&TOPIC_FLAGS, "read_topic"), other_topic));

        let mut read_only = PermissionsDraft::default();
        read_only.set_topic(1, topic(5), "read_topic", true);
        assert!(read_only.implies(flag(&TOPIC_FLAGS, "poll_messages"), scope));
        assert!(!read_only.implies(flag(&TOPIC_FLAGS, "send_messages"), scope));
    }

    #[test]
    fn given_global_manage_grants_should_imply_their_reads() {
        let mut draft = PermissionsDraft::default();
        draft.set_global("manage_users", true);
        draft.set_global("manage_servers", true);
        assert!(draft.implies(flag(&GLOBAL_FLAGS, "read_users"), Scope::Global));
        assert!(draft.implies(flag(&GLOBAL_FLAGS, "read_servers"), Scope::Global));
        assert!(!draft.implies(flag(&GLOBAL_FLAGS, "read_streams"), Scope::Global));

        draft.set_global("manage_streams", true);
        for key in [
            "read_streams",
            "manage_topics",
            "read_topics",
            "poll_messages",
            "send_messages",
        ] {
            assert!(
                draft.implies(flag(&GLOBAL_FLAGS, key), Scope::Global),
                "{key}"
            );
        }
    }

    #[test]
    fn given_replacement_with_the_same_id_should_not_inherit_grants() {
        let replacement = Picked {
            id: STREAM_ONE.id,
            created_at: 999,
        };
        let mut draft = PermissionsDraft::default();
        draft.set_stream(STREAM_ONE, "manage_stream", true);
        assert!(!draft.stream_grants(replacement, "manage_stream"));
        assert!(!draft.implies(
            flag(&STREAM_FLAGS, "read_stream"),
            Scope::Stream(replacement)
        ));

        draft.set_stream(replacement, "read_stream", true);
        assert!(!draft.stream_grants(STREAM_ONE, "manage_stream"));
        assert_eq!(draft.to_json()["streams"]["1"]["manage_stream"], false);
    }

    #[test]
    fn given_listed_replacements_should_drop_their_grants() {
        let mut draft = PermissionsDraft::default();
        draft.set_stream(STREAM_ONE, "read_stream", true);
        draft.set_stream(STREAM_TWO, "read_stream", true);
        draft.set_topic(2, topic(5), "read_topic", true);
        draft.set_topic(2, topic(6), "read_topic", true);

        let unchanged = Listed {
            streams: BTreeMap::from([(1, 100), (2, 200)]),
            topics: BTreeMap::from([((2, 5), 1_005), ((2, 6), 1_006)]),
        };
        assert!(!draft.clone().drop_replaced(&unchanged));

        let replaced = Listed {
            streams: BTreeMap::from([(1, 101), (2, 200)]),
            topics: BTreeMap::from([((2, 5), 1_005)]),
        };
        assert!(draft.drop_replaced(&replaced));
        assert_eq!(draft.customized_streams(), BTreeSet::from([2]));
        assert!(draft.stream_grants(STREAM_TWO, "read_stream"));
        assert!(draft.topic_grants(2, topic(5), "read_topic"));
        assert!(!draft.topic_grants(2, topic(6), "read_topic"));
    }

    #[test]
    fn given_any_flag_should_only_be_implied_by_real_keys() {
        let keys = |flags: &[Flag]| flags.iter().map(|flag| flag.key).collect::<Vec<_>>();
        let (global, stream, topic) =
            (keys(&GLOBAL_FLAGS), keys(&STREAM_FLAGS), keys(&TOPIC_FLAGS));
        for flag in GLOBAL_FLAGS.iter().chain(&STREAM_FLAGS).chain(&TOPIC_FLAGS) {
            assert!(
                flag.implied_by_global
                    .iter()
                    .all(|key| global.contains(key))
            );
            assert!(
                flag.implied_by_stream
                    .iter()
                    .all(|key| stream.contains(key))
            );
            assert!(flag.implied_by_topic.iter().all(|key| topic.contains(key)));
        }
    }
}
