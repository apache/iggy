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

//! How a Kafka topic name maps to an Iggy stream and topic, the shadows of geo topics included.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde::Deserialize;

use crate::bridge::error::BridgeError;
use crate::bridge::iggy_bridge::cluster_id_stream;

/// Upper bound `Identifier::named` itself enforces (`identifier/mod.rs`). Checked here too so a
/// too-long name in the mapping file fails at config load with a message that names the file and
/// field at fault, instead of surfacing much later as an opaque `InvalidIdentifier` deep inside
/// `IggyBridge::ensure_stream`/`ensure_topic`.
const MAX_IDENTIFIER_LEN: usize = 255;

/// Kafka's own topic-name cap (`Topic.MAX_NAME_LENGTH` in Kafka's own source) - smaller than
/// [`MAX_IDENTIFIER_LEN`], so a Kafka-side name needs its own limit, not Iggy's.
const MAX_KAFKA_TOPIC_NAME_LEN: usize = 249;

/// Rejects an empty name, one with leading/trailing whitespace, or one over
/// [`MAX_IDENTIFIER_LEN`] bytes.
///
/// Whitespace is rejected outright rather than trimmed and stored: silently trimming here (or
/// adding that later) would change the resolved Iggy stream/topic name under an already-running
/// deployment without the operator changing anything they can see in their own config file.
///
/// `pub(crate)`: also used by `bridge::config` for `IGGY_KAFKA_IGGY_STREAM`, which feeds
/// `default_stream` through the same no-file path this module's own validation covers on the
/// TOML-file path. For a Kafka-side topic name (a TOML key, or a `kafka_topic` argument), use
/// [`validate_kafka_topic_name`] instead - Kafka's own limits and legal characters differ from
/// Iggy's.
pub(crate) fn validate_identifier_name(field: &str, value: &str) -> Result<(), BridgeError> {
    if value.is_empty() {
        return Err(BridgeError::InvalidConfig(format!(
            "{field} must not be empty"
        )));
    }
    if value.trim() != value {
        return Err(BridgeError::InvalidConfig(format!(
            "{field} must not have leading or trailing whitespace: {value:?}"
        )));
    }
    if value.len() > MAX_IDENTIFIER_LEN {
        return Err(BridgeError::InvalidConfig(format!(
            "{field} is {} bytes, over the {MAX_IDENTIFIER_LEN}-byte limit Identifier::named \
             enforces: {value:?}",
            value.len()
        )));
    }
    Ok(())
}

/// Rejects a Kafka topic name that fails Kafka's own naming rules: empty, leading/trailing
/// whitespace, over [`MAX_KAFKA_TOPIC_NAME_LEN`] bytes, or containing a byte outside
/// `[A-Za-z0-9._-]` (Kafka's own `Topic.legalChars`).
///
/// Used both for TOML mapping-file keys (`from_toml_str`) and for the `kafka_topic` argument
/// `IggyBridge::ensure_stream_and_topic`/`high_watermark` take directly - the two paths must agree,
/// or a name the config file would reject can still reach Iggy unvalidated through the second
/// path. A whitespace-padded key is the sharpest failure mode this catches: `resolve`'s lookup is
/// an exact `HashMap::get`, so a padded key parses out of the TOML file cleanly and then matches
/// nothing at runtime, silently falling through to the default stream instead of erroring - the
/// one place in this module that would otherwise fail silently instead of loudly.
///
/// `field` is `"topic mapping key"` or `"kafka_topic"` in current callers, not a generic template -
/// kept as a parameter (like [`validate_identifier_name`]) so the message names the actual site.
pub(crate) fn validate_kafka_topic_name(field: &str, value: &str) -> Result<(), BridgeError> {
    let Some(violation) = kafka_topic_name_violation(value) else {
        return Ok(());
    };
    let reason = match violation {
        KafkaTopicNameViolation::Empty => format!("{field} must not be empty"),
        KafkaTopicNameViolation::Padded => {
            format!("{field} must not have leading or trailing whitespace")
        }
        KafkaTopicNameViolation::TooLong => format!(
            "{field} is {} bytes, over Kafka's {MAX_KAFKA_TOPIC_NAME_LEN}-byte topic name limit",
            value.len()
        ),
        KafkaTopicNameViolation::DotName => format!("{field} cannot be \".\" or \"..\""),
        KafkaTopicNameViolation::IllegalByte(illegal) => format!(
            "{field} contains {:?}, outside Kafka's legal topic-name characters \
             (letters, digits, '.', '_', '-')",
            illegal as char
        ),
    };
    Err(BridgeError::InvalidKafkaTopicName {
        kafka_topic: value.to_string(),
        reason,
    })
}

/// Whether `value` passes [`validate_kafka_topic_name`], without building its error.
pub(crate) fn is_valid_kafka_topic_name(value: &str) -> bool {
    kafka_topic_name_violation(value).is_none()
}

/// The first of Kafka's topic-name rules `value` breaks.
enum KafkaTopicNameViolation {
    Empty,
    Padded,
    TooLong,
    DotName,
    IllegalByte(u8),
}

fn kafka_topic_name_violation(value: &str) -> Option<KafkaTopicNameViolation> {
    if value.is_empty() {
        return Some(KafkaTopicNameViolation::Empty);
    }
    if value.trim() != value {
        return Some(KafkaTopicNameViolation::Padded);
    }
    if value.len() > MAX_KAFKA_TOPIC_NAME_LEN {
        return Some(KafkaTopicNameViolation::TooLong);
    }
    // Kafka's own `Topic.validate` special-cases these two names as invalid even though every
    // byte in them is otherwise legal (`.` is itself an allowed character).
    if value == "." || value == ".." {
        return Some(KafkaTopicNameViolation::DotName);
    }
    value
        .bytes()
        .find(|b| !(b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')))
        .map(KafkaTopicNameViolation::IllegalByte)
}

/// The prefix of a shadow stream's name. Iggy names the stream that shadows stream `<stream>` of
/// datacenter `<origin>` `__shadow_<origin>_<stream>` (`core/metadata/src/stm/shadow.rs`).
pub(crate) const SHADOW_STREAM_PREFIX: &str = "__shadow_";

/// The longest datacenter name that Iggy takes as `[geo] origin`.
const MAX_ORIGIN_LEN: usize = 32;

/// The longest Kafka name of a geo topic, so `<origin>.<name>`, the name of each of its shadows,
/// fits Kafka's limit.
pub const MAX_GEO_KAFKA_TOPIC_NAME_LEN: usize = MAX_KAFKA_TOPIC_NAME_LEN - MAX_ORIGIN_LEN - 1;

/// Refuses a geo topic name too long for the names of its shadows.
///
/// # Errors
///
/// [`BridgeError::InvalidKafkaTopicName`] past [`MAX_GEO_KAFKA_TOPIC_NAME_LEN`] bytes.
pub fn validate_geo_kafka_topic_name(kafka_topic: &str) -> Result<(), BridgeError> {
    if kafka_topic.len() <= MAX_GEO_KAFKA_TOPIC_NAME_LEN {
        return Ok(());
    }
    Err(BridgeError::InvalidKafkaTopicName {
        kafka_topic: kafka_topic.to_string(),
        reason: format!(
            "a geo topic name is at most {MAX_GEO_KAFKA_TOPIC_NAME_LEN} bytes, so each \
             datacenter can name its shadow <origin>.<name>"
        ),
    })
}

/// Whether `origin` is a datacenter name that Iggy takes as `[geo] origin`: a lowercase letter,
/// then lowercase letters, digits and `-`, at most 32 bytes, not ending with `-`. Such a name holds
/// no `.` and no `_`, so a shadow's Kafka name and its stream's name both split at the first one.
fn is_origin_name(origin: &str) -> bool {
    origin.len() <= MAX_ORIGIN_LEN
        && origin.starts_with(|c: char| c.is_ascii_lowercase())
        && !origin.ends_with('-')
        && origin
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// The name of the stream that shadows stream `stream` of datacenter `origin`.
#[must_use]
pub fn shadow_stream_name(origin: &str, stream: &str) -> String {
    format!("{SHADOW_STREAM_PREFIX}{origin}_{stream}")
}

/// The stream that shadow stream `stream` of datacenter `origin` copies, when Iggy named it so.
fn shadow_base_stream<'a>(stream: &'a str, origin: &str) -> Option<&'a str> {
    let base = stream
        .strip_prefix(SHADOW_STREAM_PREFIX)?
        .strip_prefix(origin)?
        .strip_prefix('_')?;
    (!base.is_empty()).then_some(base)
}

/// The datacenter and the Kafka name in `<origin>.<kafka topic>`, or `None` for a name of
/// another form.
fn split_shadow_kafka_topic(kafka_topic: &str) -> Option<(&str, &str)> {
    let (origin, topic) = kafka_topic.split_once('.')?;
    (is_origin_name(origin) && is_valid_kafka_topic_name(topic)).then_some((origin, topic))
}

/// The shadow streams that Iggy holds, with their topics. A stream is a shadow when Iggy reports
/// its `shadow_origin`, whatever its name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shadows {
    streams: HashMap<String, ShadowStream>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ShadowStream {
    origin: String,
    topics: HashSet<String>,
}

impl Shadows {
    /// Adds shadow stream `stream` of datacenter `origin`, with its topics.
    pub fn insert(
        &mut self,
        stream: String,
        origin: String,
        topics: impl IntoIterator<Item = String>,
    ) {
        let topics = topics.into_iter().collect();
        let _: Option<ShadowStream> = self.streams.insert(stream, ShadowStream { origin, topics });
    }

    /// The datacenter of shadow stream `stream`, `None` for a stream of this datacenter.
    #[must_use]
    pub fn origin(&self, stream: &str) -> Option<&str> {
        self.streams.get(stream).map(|found| found.origin.as_str())
    }

    /// Each shadow stream, with its datacenter.
    pub fn streams(&self) -> impl Iterator<Item = (&str, &str)> {
        self.streams
            .iter()
            .map(|(stream, found)| (stream.as_str(), found.origin.as_str()))
    }

    /// Whether shadow stream `stream` of `origin` holds topic `topic`.
    fn holds(&self, stream: &str, origin: &str, topic: &str) -> bool {
        self.streams
            .get(stream)
            .is_some_and(|found| found.origin == origin && found.topics.contains(topic))
    }
}

/// The Iggy stream and topic of one Kafka topic name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IggyNames {
    pub(crate) stream: String,
    pub(crate) topic: String,
    /// The datacenter whose geo topic this topic copies, `None` for a topic of this datacenter.
    pub origin: Option<String>,
}

/// The shadow that a name `<origin>.<kafka topic>` would name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowCandidate<'a> {
    pub(crate) origin: &'a str,
    pub(crate) stream: String,
    pub(crate) topic: &'a str,
}

impl ShadowCandidate<'_> {
    #[must_use]
    pub(crate) fn names(&self) -> IggyNames {
        IggyNames {
            stream: self.stream.clone(),
            topic: self.topic.to_owned(),
            origin: Some(self.origin.to_owned()),
        }
    }
}

/// Explicit Kafka-topic → Iggy stream/topic override. Absent entries fall back to
/// [`TopicMapping::default_stream`] plus the Kafka topic name unchanged - see
/// [`TopicMapping::resolve`].
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TopicOverride {
    /// The Iggy stream of the Kafka topic.
    pub stream: String,
    /// The Iggy topic of the Kafka topic.
    pub topic: String,
}

/// Kafka topic name → Iggy stream/topic mapping.
///
/// Default rule (no override): the Iggy stream is [`default_stream`](Self::default_stream) and
/// the Iggy topic name is the Kafka topic name unchanged. A gateway that fronts a single Kafka
/// "cluster" for one Iggy stream never needs an override entry at all.
///
/// Fields are private and every value is validated (empty/whitespace/length/injectivity - see
/// [`new`](Self::new)) on the only two ways to build one: [`new`](Self::new) and
/// [`from_toml_str`](Self::from_toml_str) (which deserializes into a private, unchecked
/// `RawTopicMapping` first, then calls `new`). Public fields plus `#[derive(Deserialize)]`
/// directly on this type would let any caller construct or mutate one straight from TOML or a
/// literal, skipping every check below - which is exactly what happened before this type had a
/// checked constructor: `bridge::config`'s no-file path built one by hand and needed its own
/// separate validation call to make up for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMapping {
    default_stream: String,
    topics: HashMap<String, TopicOverride>,
    /// The stream of the cluster id: `default_stream` with `.meta` appended.
    meta_stream: String,
    /// Whether [`CONSUMER_OFFSETS_TOPIC`] resolves to [`CONSUMER_OFFSETS_IGGY_TOPIC`] in
    /// `meta_stream`. See [`Self::with_consumer_offsets`].
    consumer_offsets: bool,
}

/// Kafka's internal topic of group offset commits. See `IggyBridge::append_consumer_offsets`.
pub const CONSUMER_OFFSETS_TOPIC: &str = "__consumer_offsets";

/// The Iggy topic, in the stream of the cluster id, that serves [`CONSUMER_OFFSETS_TOPIC`].
pub const CONSUMER_OFFSETS_IGGY_TOPIC: &str = "consumer_offsets";

/// Unchecked shadow of [`TopicMapping`], `Deserialize`'s only target - never constructed by hand,
/// never exposed. `TopicMapping::from_toml_str` is the sole path from TOML to a validated
/// `TopicMapping`, by deserializing into this first and then calling
/// [`TopicMapping::new`](TopicMapping::new).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTopicMapping {
    default_stream: String,
    #[serde(default)]
    topics: HashMap<String, TopicOverride>,
}

impl TopicMapping {
    /// Builds a validated `TopicMapping` from already-parsed parts - the checked constructor the
    /// no-file `IGGY_KAFKA_IGGY_STREAM` path in `bridge::config` uses, and the sole validation
    /// gate `from_toml_str` also funnels through.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidConfig`] if `default_stream` or any override's `stream`/
    /// `topic` is empty, has leading/trailing whitespace, or exceeds `MAX_IDENTIFIER_LEN`; if any
    /// override key fails Kafka's own topic-naming rules (see
    /// `validate_kafka_topic_name`); if two override entries are not injective (see
    /// [`resolve`](Self::resolve)); if `default_stream` with `.meta` appended, the stream that
    /// holds the cluster id, exceeds `MAX_IDENTIFIER_LEN`; or if an override targets that
    /// stream.
    pub fn new(
        default_stream: String,
        topics: HashMap<String, TopicOverride>,
    ) -> Result<Self, BridgeError> {
        validate_identifier_name("topic mapping's default_stream", &default_stream)?;
        // The gateway keeps its cluster id in this stream. It is checked here so a default
        // stream too long to name it fails at config load, not at the first start against Iggy.
        let meta_stream = cluster_id_stream(&default_stream);
        validate_identifier_name(
            "topic mapping's default_stream with the `.meta` suffix of its cluster id stream",
            &meta_stream,
        )?;

        let mut targets = HashSet::with_capacity(topics.len());
        for (kafka_topic, over) in &topics {
            // `validate_kafka_topic_name` returns `InvalidKafkaTopicName` - the variant a live
            // Kafka request's own `kafka_topic` argument fails with, wire-mapped to
            // `INVALID_TOPIC_EXCEPTION` (17), "the client asked for a bad name." A mapping-file
            // key is not that: it is an operator's config, validated once at load time, long
            // before any Kafka client is involved. Rewrapped as `InvalidConfig` (wire-mapped to
            // -1) so a TOML typo reads as the bridge's own fault, not as if some Kafka client had
            // sent this exact malformed name - matching this function's own `# Errors` doc, which
            // promises `InvalidConfig` for a bad key.
            if let Err(BridgeError::InvalidKafkaTopicName { reason, .. }) =
                validate_kafka_topic_name("topic mapping key", kafka_topic)
            {
                return Err(BridgeError::InvalidConfig(format!(
                    "topic mapping key {kafka_topic:?}: {reason}"
                )));
            }
            validate_identifier_name(
                &format!("topic mapping override for '{kafka_topic}': its stream"),
                &over.stream,
            )?;
            validate_identifier_name(
                &format!("topic mapping override for '{kafka_topic}': its topic"),
                &over.topic,
            )?;

            // A Kafka client could then read or delete the topic that holds the cluster id.
            if over.stream == meta_stream {
                return Err(BridgeError::InvalidConfig(format!(
                    "topic mapping override for '{kafka_topic}' targets Iggy stream '{}', which \
                     holds this gateway's cluster id; target another stream",
                    over.stream
                )));
            }

            let target = (over.stream.clone(), over.topic.clone());
            if !targets.insert(target) {
                return Err(BridgeError::InvalidConfig(format!(
                    "topic mapping override for '{kafka_topic}' targets Iggy stream '{}' topic \
                     '{}', which another override already targets - two Kafka topics would \
                     silently merge into one Iggy topic",
                    over.stream, over.topic
                )));
            }
            // A Kafka topic named exactly `over.topic`, if it never gets its own override entry,
            // resolves via the default path to (default_stream, over.topic) - the same pair this
            // override targets, if the target stream is also the default one. Only the aliasing
            // direction that maps to the *default* stream is checkable at load time; an override
            // targeting some other, non-default stream can't collide with the default path.
            if over.stream == default_stream && !topics.contains_key(&over.topic) {
                return Err(BridgeError::InvalidConfig(format!(
                    "topic mapping override for '{kafka_topic}' targets Iggy stream '{}' topic \
                     '{}', which is also where an unmapped Kafka topic literally named '{}' \
                     would resolve to by default - the two would silently merge into one Iggy \
                     topic; target a different Iggy topic name for '{kafka_topic}', or add an \
                     explicit override that redirects a Kafka topic named '{}' elsewhere",
                    over.stream, over.topic, over.topic, over.topic
                )));
            }
        }
        Ok(Self {
            default_stream,
            topics,
            meta_stream,
            consumer_offsets: false,
        })
    }

    /// This mapping, with [`CONSUMER_OFFSETS_TOPIC`] resolving to [`CONSUMER_OFFSETS_IGGY_TOPIC`]
    /// in the stream of the cluster id, where no override can point.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] when an override maps [`CONSUMER_OFFSETS_TOPIC`], which the
    /// gateway then serves itself.
    pub fn with_consumer_offsets(mut self) -> Result<Self, BridgeError> {
        if self.topics.contains_key(CONSUMER_OFFSETS_TOPIC) {
            return Err(BridgeError::InvalidConfig(format!(
                "topic mapping overrides '{CONSUMER_OFFSETS_TOPIC}', which the gateway serves \
                 itself with IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC=true; remove the override or \
                 turn the topic off"
            )));
        }
        self.consumer_offsets = true;
        Ok(self)
    }

    /// Whether the gateway serves [`CONSUMER_OFFSETS_TOPIC`].
    #[must_use]
    pub const fn serves_consumer_offsets(&self) -> bool {
        self.consumer_offsets
    }

    /// Whether `kafka_topic` is [`CONSUMER_OFFSETS_TOPIC`] and the gateway serves it. Kafka
    /// clients only read it: a write to it is refused.
    #[must_use]
    pub fn is_consumer_offsets(&self, kafka_topic: &str) -> bool {
        self.consumer_offsets && kafka_topic == CONSUMER_OFFSETS_TOPIC
    }

    /// The stream of the cluster id, which holds the gateway's own topics.
    #[must_use]
    pub fn meta_stream(&self) -> &str {
        &self.meta_stream
    }

    /// The Iggy stream a Kafka topic with no explicit override resolves to.
    #[must_use]
    pub fn default_stream(&self) -> &str {
        &self.default_stream
    }

    /// Every configured `(kafka_topic, override)` pair, for callers that need to enumerate the
    /// mapping rather than resolve one name through it (`Metadata`'s "list all topics" case).
    pub fn overrides(&self) -> impl Iterator<Item = (&str, &TopicOverride)> {
        self.topics.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Resolves a Kafka topic name to `(iggy_stream, iggy_topic)`.
    ///
    /// Not injective: two distinct Kafka topics can resolve to the same Iggy stream/topic pair,
    /// merging their messages. `new` rejects the checkable cases (two overrides sharing a target,
    /// or an override's target aliasing the default-path resolution of its own topic name) at
    /// config load, but the space of *unlisted* Kafka topic names is unbounded, so a collision
    /// against one that never gets an override entry can't be ruled out ahead of time.
    #[must_use]
    pub fn resolve<'a>(&'a self, kafka_topic: &'a str) -> (&'a str, &'a str) {
        if self.is_consumer_offsets(kafka_topic) {
            return (self.meta_stream.as_str(), CONSUMER_OFFSETS_IGGY_TOPIC);
        }
        self.topics
            .get(kafka_topic)
            .map_or((self.default_stream.as_str(), kafka_topic), |over| {
                (over.stream.as_str(), over.topic.as_str())
            })
    }

    /// The Kafka name that lists Iggy topic `topic` of stream `stream`, by the rules of
    /// `IggyBridge::list_kafka_topics`: an override's key for its target, else the topic's own name
    /// in the default stream when no override claims that name and Kafka accepts it. `None` for a
    /// topic that no Kafka name lists.
    #[must_use]
    pub fn kafka_topic_of<'a>(&'a self, stream: &str, topic: &'a str) -> Option<&'a str> {
        if self.consumer_offsets
            && stream == self.meta_stream
            && topic == CONSUMER_OFFSETS_IGGY_TOPIC
        {
            return Some(CONSUMER_OFFSETS_TOPIC);
        }
        if let Some(kafka_topic) = self.override_of(stream, topic) {
            return Some(kafka_topic);
        }
        // A raw Iggy topic named `__consumer_offsets` loses the name to the gateway's own.
        (stream == self.default_stream
            && !self.topics.contains_key(topic)
            && !self.is_consumer_offsets(topic)
            && is_valid_kafka_topic_name(topic))
        .then_some(topic)
    }

    /// The key of the override that targets topic `topic` of stream `stream`.
    fn override_of(&self, stream: &str, topic: &str) -> Option<&str> {
        self.topics
            .iter()
            .find(|(_, over)| over.stream == stream && over.topic == topic)
            .map(|(kafka_topic, _)| kafka_topic.as_str())
    }

    /// Whether `kafka_topic` is no override's key yet resolves to the Iggy stream and topic an
    /// override targets, so writing through it would land in that override's data.
    #[must_use]
    pub fn aliases_an_override(&self, kafka_topic: &str) -> bool {
        if self.topics.contains_key(kafka_topic) {
            return false;
        }
        let target = self.resolve(kafka_topic);
        self.topics
            .values()
            .any(|over| (over.stream.as_str(), over.topic.as_str()) == target)
    }

    /// The shadow that `kafka_topic` names when it has the form `<origin>.<kafka topic>`: the
    /// topic that `<kafka topic>` resolves to, in the shadow of its stream. `MirrorMaker 2` names
    /// remote topics the same way.
    #[must_use]
    pub fn shadow_candidate<'a>(&'a self, kafka_topic: &'a str) -> Option<ShadowCandidate<'a>> {
        let (origin, origin_topic) = split_shadow_kafka_topic(kafka_topic)?;
        let (stream, topic) = self.resolve(origin_topic);
        Some(ShadowCandidate {
            origin,
            stream: shadow_stream_name(origin, stream),
            topic,
        })
    }

    /// Whether `kafka_topic` can name a shadow, so resolving it reads the shadows.
    #[must_use]
    pub fn needs_shadows(&self, kafka_topic: &str) -> bool {
        split_shadow_kafka_topic(kafka_topic).is_some()
            || self
                .resolve(kafka_topic)
                .0
                .starts_with(SHADOW_STREAM_PREFIX)
    }

    /// Resolves `kafka_topic` as [`Self::resolve`] does, except that a shadow in `shadows` takes
    /// its name `<origin>.<kafka topic>` from an override or a local topic.
    #[must_use]
    pub fn resolve_name(&self, kafka_topic: &str, shadows: &Shadows) -> IggyNames {
        if let Some(candidate) = self.shadow_candidate(kafka_topic)
            && shadows.holds(&candidate.stream, candidate.origin, candidate.topic)
        {
            return candidate.names();
        }
        let (stream, topic) = self.resolve(kafka_topic);
        IggyNames {
            stream: stream.to_owned(),
            topic: topic.to_owned(),
            origin: shadows.origin(stream).map(str::to_owned),
        }
    }

    /// Whether a Kafka name can list a topic of shadow stream `stream` of datacenter `origin`: an
    /// override targets the stream, or the stream it copies is the default stream or an override's.
    #[must_use]
    pub fn lists_shadow_stream(&self, stream: &str, origin: &str) -> bool {
        let targeted = |name: &str| self.topics.values().any(|over| over.stream == name);
        targeted(stream)
            || shadow_base_stream(stream, origin)
                .is_some_and(|base| base == self.default_stream || targeted(base))
    }

    /// The Kafka name of topic `topic` of shadow stream `stream` of datacenter `origin`: the key
    /// of an override that targets it, else `<origin>.<Kafka name of the geo topic>`. `None` when
    /// no valid Kafka name lists it.
    #[must_use]
    pub fn shadow_kafka_topic(&self, stream: &str, origin: &str, topic: &str) -> Option<String> {
        if let Some(kafka_topic) = self.override_of(stream, topic) {
            return Some(kafka_topic.to_owned());
        }
        let kafka_topic = self.kafka_topic_of(shadow_base_stream(stream, origin)?, topic)?;
        let name = format!("{origin}.{kafka_topic}");
        is_valid_kafka_topic_name(&name).then_some(name)
    }

    /// The Kafka name that lists Iggy topic `topic` of stream `stream` while Iggy holds `shadows`:
    /// as [`Self::shadow_kafka_topic`] in a shadow stream, else as [`Self::kafka_topic_of`]. `None`
    /// also for a topic whose name a shadow takes.
    #[must_use]
    pub fn listed_kafka_topic<'a>(
        &'a self,
        stream: &str,
        topic: &'a str,
        shadows: &Shadows,
    ) -> Option<Cow<'a, str>> {
        if let Some(origin) = shadows.origin(stream) {
            return self
                .shadow_kafka_topic(stream, origin, topic)
                .map(Cow::Owned);
        }
        let kafka_topic = self.kafka_topic_of(stream, topic)?;
        let shadowed = self.resolve_name(kafka_topic, shadows).origin.is_some();
        (!shadowed).then_some(Cow::Borrowed(kafka_topic))
    }

    /// Parses a `TopicMapping` from a TOML document.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidConfig`] if `raw` is not valid TOML for this shape (an
    /// unrecognized field - e.g. a `[topic.x]` typo for `[topics.x]` - is rejected here rather
    /// than silently parsing to an empty override map), or on the same conditions as
    /// [`new`](Self::new) - in every validation case, letting it through here would otherwise
    /// fail much later, deep in `IggyBridge::ensure_stream`/`ensure_topic`, with no link back to
    /// the config entry at fault.
    pub fn from_toml_str(raw: &str) -> Result<Self, BridgeError> {
        let raw_mapping: RawTopicMapping = toml::from_str(raw)
            .map_err(|e| BridgeError::InvalidConfig(format!("invalid topic mapping TOML: {e}")))?;
        Self::new(raw_mapping.default_stream, raw_mapping.topics)
    }

    /// Reads and parses a `TopicMapping` TOML file.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidConfig`] if the file cannot be read, or on the same
    /// conditions as [`from_toml_str`](Self::from_toml_str).
    pub fn from_file(path: &Path) -> Result<Self, BridgeError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            BridgeError::InvalidConfig(format!(
                "failed to read topic mapping file '{}': {e}",
                path.display()
            ))
        })?;
        Self::from_toml_str(&raw)
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code discards the results that it does not assert on and reuses names from one \
              step to the next"
)]
mod tests {
    use super::*;

    fn mapping_with(default_stream: &str, topics: HashMap<String, TopicOverride>) -> TopicMapping {
        TopicMapping::new(default_stream.to_string(), topics)
            .expect("valid mapping for this test's fixture data")
    }

    #[test]
    fn given_no_override_should_resolve_to_default_stream_and_same_topic_name() {
        let mapping = mapping_with("kafka", HashMap::new());
        assert_eq!(mapping.resolve("orders"), ("kafka", "orders"));
    }

    #[test]
    fn given_override_should_resolve_to_mapped_stream_and_topic() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders".to_string(),
            TopicOverride {
                stream: "billing".to_string(),
                topic: "orders_v2".to_string(),
            },
        );
        let mapping = mapping_with("kafka", topics);
        assert_eq!(mapping.resolve("orders"), ("billing", "orders_v2"));
        assert_eq!(mapping.resolve("payments"), ("kafka", "payments"));
    }

    #[test]
    fn from_toml_str_parses_default_stream_and_overrides() {
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let mapping = TopicMapping::from_toml_str(toml).unwrap();
        assert_eq!(mapping.default_stream(), "kafka");
        assert_eq!(mapping.resolve("orders"), ("billing", "orders_v2"));
    }

    #[test]
    fn from_toml_str_rejects_empty_default_stream() {
        let toml = r#"default_stream = """#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_empty_override_stream() {
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = ""
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_empty_override_topic() {
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = "billing"
            topic = ""
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn given_a_default_stream_whose_meta_stream_is_too_long_should_reject_it() {
        // A 250-byte name leaves its `.meta` stream at the 255-byte limit; one byte more crosses
        // it.
        let longest = "s".repeat(MAX_IDENTIFIER_LEN - ".meta".len());
        assert!(TopicMapping::new(longest.clone(), HashMap::new()).is_ok());
        let err = TopicMapping::new(format!("{longest}s"), HashMap::new()).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)), "got {err:?}");
    }

    #[test]
    fn given_an_override_into_the_cluster_id_stream_should_reject_it() {
        let toml = r#"
            default_stream = "kafka"

            [topics.ids]
            stream = "kafka.meta"
            topic = "cluster_id"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(
            matches!(&err, BridgeError::InvalidConfig(message) if message.contains("cluster id")),
            "got {err:?}"
        );
    }

    #[test]
    fn given_an_override_into_another_meta_stream_should_accept_it() {
        let toml = r#"
            default_stream = "kafka"

            [topics.ids]
            stream = "other.meta"
            topic = "ids"
        "#;
        assert!(TopicMapping::from_toml_str(toml).is_ok());
    }

    #[test]
    fn from_toml_str_rejects_malformed_toml() {
        let err = TopicMapping::from_toml_str("not valid toml {{{").unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_file_rejects_missing_file() {
        let err = TopicMapping::from_file(Path::new("/nonexistent/topic_map.toml")).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_a_typo_d_top_level_table_instead_of_silently_ignoring_it() {
        // "topic" (singular) for "topics" - without deny_unknown_fields this parses cleanly to
        // an empty override map, and every topic silently falls back to the default stream.
        let toml = r#"
            default_stream = "kafka"

            [topic.orders]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_default_stream_with_leading_or_trailing_whitespace() {
        let toml = r#"default_stream = " kafka ""#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_default_stream_over_the_identifier_length_limit() {
        let toml = format!(
            "default_stream = \"{}\"",
            "a".repeat(MAX_IDENTIFIER_LEN + 1)
        );
        let err = TopicMapping::from_toml_str(&toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_two_overrides_targeting_the_same_stream_and_topic() {
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = "billing"
            topic = "orders_v2"

            [topics.legacy_orders]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_an_override_that_aliases_an_unmapped_topics_default_resolution() {
        // orders_v2 has no override of its own, so it resolves to (kafka, orders_v2) by default -
        // the same pair this override targets.
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = "kafka"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_accepts_an_override_targeting_a_non_default_stream_with_the_same_topic_name() {
        // Targets "billing", not the default "kafka" stream, so there is no default-path
        // aliasing to catch regardless of what orders_v2 itself would resolve to.
        let toml = r#"
            default_stream = "kafka"

            [topics.orders]
            stream = "billing"
            topic = "orders_v2"
        "#;
        TopicMapping::from_toml_str(toml).expect("non-default-stream target is not an alias risk");
    }

    #[test]
    fn new_rejects_empty_default_stream() {
        // The bypass this closes: bridge::config's no-file path (and anyone else) used to be
        // able to hand-build a TopicMapping struct literal, skipping every check from_toml_str
        // ran. new() is now the only way in, TOML or not.
        let err = TopicMapping::new(String::new(), HashMap::new()).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn new_rejects_a_padded_override_target_stream() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders".to_string(),
            TopicOverride {
                stream: " billing".to_string(),
                topic: "orders_v2".to_string(),
            },
        );
        let err = TopicMapping::new("kafka".to_string(), topics).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_a_whitespace_padded_topic_mapping_key() {
        // The one silent-failure case this whole module exists to close: without key
        // validation, " orders " parses out of the TOML cleanly, then never matches
        // resolve()'s exact HashMap::get for the real Kafka topic "orders" - it just silently
        // falls through to the default stream instead of erroring.
        //
        // InvalidConfig, not InvalidKafkaTopicName: this is an operator's TOML typo, caught at
        // config load, not a live Kafka client sending a malformed topic name - InvalidConfig
        // wire-maps to -1 (the bridge's own fault), InvalidKafkaTopicName to 17 (the client's).
        let toml = r#"
            default_stream = "kafka"

            [topics." orders "]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_an_empty_topic_mapping_key() {
        let toml = r#"
            default_stream = "kafka"

            [topics.""]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_a_topic_mapping_key_over_kafkas_length_limit() {
        let toml = format!(
            "default_stream = \"kafka\"\n\n[topics.{:?}]\nstream = \"billing\"\ntopic = \"orders_v2\"\n",
            "a".repeat(MAX_KAFKA_TOPIC_NAME_LEN + 1)
        );
        let err = TopicMapping::from_toml_str(&toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn from_toml_str_rejects_a_topic_mapping_key_with_an_illegal_character() {
        // Kafka's own legal-character set has no '/' in it - a topic named this could never be
        // sent by a real Kafka client, so an override entry for it can never fire either.
        let toml = r#"
            default_stream = "kafka"

            [topics."orders/2024"]
            stream = "billing"
            topic = "orders_v2"
        "#;
        let err = TopicMapping::from_toml_str(toml).unwrap_err();
        assert!(matches!(err, BridgeError::InvalidConfig(_)));
    }

    #[test]
    fn validate_kafka_topic_name_rejects_dot_and_dotdot() {
        // Kafka's own Topic.validate special-cases exactly these two names as invalid, even
        // though '.' alone is a legal character in every other position.
        let err = validate_kafka_topic_name("kafka_topic", ".").unwrap_err();
        assert!(matches!(err, BridgeError::InvalidKafkaTopicName { .. }));
        let err = validate_kafka_topic_name("kafka_topic", "..").unwrap_err();
        assert!(matches!(err, BridgeError::InvalidKafkaTopicName { .. }));
        // A real Kafka application name containing dots (not equal to "." or "..") stays legal.
        validate_kafka_topic_name("kafka_topic", "org.apache.kafka.events").unwrap();
    }

    #[test]
    fn validate_kafka_topic_name_accepts_every_legal_character_class() {
        validate_kafka_topic_name("kafka_topic", "Order.Events_2024-v2").unwrap();
    }

    #[test]
    fn is_valid_kafka_topic_name_agrees_with_validate_kafka_topic_name() {
        let too_long = "a".repeat(MAX_KAFKA_TOPIC_NAME_LEN + 1);
        for name in [
            "orders",
            "Order.Events_2024-v2",
            "",
            " orders",
            ".",
            "..",
            "has a space",
            "orders/2024",
            too_long.as_str(),
        ] {
            assert_eq!(
                is_valid_kafka_topic_name(name),
                validate_kafka_topic_name("kafka_topic", name).is_ok(),
                "{name:?}"
            );
        }
    }

    #[test]
    fn given_an_override_key_or_an_unrelated_name_should_not_report_an_alias() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders".to_string(),
            TopicOverride {
                stream: "billing".to_string(),
                topic: "orders_v2".to_string(),
            },
        );
        let mapping = mapping_with("kafka", topics);
        assert!(!mapping.aliases_an_override("orders"));
        assert!(!mapping.aliases_an_override("orders_v2"));
        assert!(!mapping.aliases_an_override("payments"));
    }

    /// `new` refuses this shape, so the mapping is built by hand: the predicate must not rely on
    /// that check to keep a name from writing into an override's topic.
    #[test]
    fn given_a_name_resolving_onto_an_override_target_should_report_an_alias() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders".to_string(),
            TopicOverride {
                stream: "kafka".to_string(),
                topic: "orders_v2".to_string(),
            },
        );
        let mapping = TopicMapping {
            default_stream: "kafka".to_string(),
            topics,
            meta_stream: "kafka.meta".to_string(),
            consumer_offsets: false,
        };
        assert!(mapping.aliases_an_override("orders_v2"));

        assert!(!mapping.aliases_an_override("orders"));
    }

    #[test]
    fn given_consumer_offsets_when_served_should_resolve_it_in_the_meta_stream() {
        let mapping = TopicMapping::new("kafka".to_string(), HashMap::new()).expect("valid");
        assert!(!mapping.serves_consumer_offsets());
        assert!(!mapping.is_consumer_offsets(CONSUMER_OFFSETS_TOPIC));
        assert_eq!(
            mapping.resolve(CONSUMER_OFFSETS_TOPIC),
            ("kafka", CONSUMER_OFFSETS_TOPIC),
            "off, the name resolves as any other"
        );
        assert_eq!(
            mapping.kafka_topic_of("kafka.meta", CONSUMER_OFFSETS_IGGY_TOPIC),
            None
        );

        let mapping = mapping
            .with_consumer_offsets()
            .expect("no override takes the name");
        assert!(mapping.serves_consumer_offsets());
        assert!(mapping.is_consumer_offsets(CONSUMER_OFFSETS_TOPIC));
        assert!(!mapping.is_consumer_offsets("orders"));
        assert_eq!(
            mapping.resolve(CONSUMER_OFFSETS_TOPIC),
            ("kafka.meta", CONSUMER_OFFSETS_IGGY_TOPIC)
        );
        assert_eq!(mapping.resolve("orders"), ("kafka", "orders"));
        assert_eq!(
            mapping.kafka_topic_of("kafka.meta", CONSUMER_OFFSETS_IGGY_TOPIC),
            Some(CONSUMER_OFFSETS_TOPIC)
        );
        assert_eq!(
            mapping.kafka_topic_of("kafka", CONSUMER_OFFSETS_IGGY_TOPIC),
            Some("consumer_offsets")
        );
        assert_eq!(
            mapping.kafka_topic_of("kafka", CONSUMER_OFFSETS_TOPIC),
            None,
            "a raw Iggy topic of that name does not list under it"
        );
    }

    #[test]
    fn given_an_override_of_consumer_offsets_when_serving_it_should_refuse_the_mapping() {
        let mut topics = HashMap::new();
        topics.insert(
            CONSUMER_OFFSETS_TOPIC.to_string(),
            TopicOverride {
                stream: "billing".to_string(),
                topic: "offsets".to_string(),
            },
        );
        let mapping = TopicMapping::new("kafka".to_string(), topics).expect("valid");
        let refused = mapping.with_consumer_offsets();
        assert!(
            matches!(refused, Err(BridgeError::InvalidConfig(ref reason)) if reason.contains(CONSUMER_OFFSETS_TOPIC)),
            "{refused:?}"
        );
    }

    #[test]
    fn given_iggy_topics_should_name_the_kafka_topic_that_lists_each() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders".to_string(),
            TopicOverride {
                stream: "billing".to_string(),
                topic: "orders_v2".to_string(),
            },
        );
        topics.insert(
            "audit".to_string(),
            TopicOverride {
                stream: "kafka".to_string(),
                topic: "audit_log".to_string(),
            },
        );
        topics.insert(
            "audit_log".to_string(),
            TopicOverride {
                stream: "logs".to_string(),
                topic: "audit_log".to_string(),
            },
        );
        let mapping = mapping_with("kafka", topics);

        assert_eq!(
            mapping.kafka_topic_of("kafka", "payments"),
            Some("payments")
        );
        assert_eq!(
            mapping.kafka_topic_of("billing", "orders_v2"),
            Some("orders")
        );
        assert_eq!(mapping.kafka_topic_of("kafka", "audit_log"), Some("audit"));
        assert_eq!(
            mapping.kafka_topic_of("logs", "audit_log"),
            Some("audit_log")
        );
        assert_eq!(
            mapping.kafka_topic_of("kafka", "orders"),
            None,
            "an override's key in the default stream is not its topic"
        );
        assert_eq!(mapping.kafka_topic_of("billing", "payments"), None);
        assert_eq!(mapping.kafka_topic_of("kafka", "not kafka"), None);
    }

    /// `orders` of the default stream `kafka`, and `payments` mapped to `billing/payments_v2`.
    fn geo_mapping() -> TopicMapping {
        let mut topics = HashMap::new();
        topics.insert(
            "payments".to_string(),
            TopicOverride {
                stream: "billing".to_string(),
                topic: "payments_v2".to_string(),
            },
        );
        mapping_with("kafka", topics)
    }

    /// The shadows of `orders` and `payments_v2` of `dc-a`.
    fn geo_shadows() -> Shadows {
        let mut shadows = Shadows::default();
        shadows.insert(
            "__shadow_dc-a_kafka".to_string(),
            "dc-a".to_string(),
            ["orders".to_string()],
        );
        shadows.insert(
            "__shadow_dc-a_billing".to_string(),
            "dc-a".to_string(),
            ["payments_v2".to_string()],
        );
        shadows
    }

    fn names(stream: &str, topic: &str, origin: Option<&str>) -> IggyNames {
        IggyNames {
            stream: stream.to_string(),
            topic: topic.to_string(),
            origin: origin.map(str::to_string),
        }
    }

    #[test]
    fn given_the_name_of_a_shadow_that_iggy_holds_should_resolve_to_the_shadow() {
        let mapping = geo_mapping();
        let shadows = geo_shadows();

        assert_eq!(
            mapping.resolve_name("dc-a.orders", &shadows),
            names("__shadow_dc-a_kafka", "orders", Some("dc-a"))
        );
        assert_eq!(
            mapping.resolve_name("dc-a.payments", &shadows),
            names("__shadow_dc-a_billing", "payments_v2", Some("dc-a")),
            "the shadow of an override's topic resolves through the override"
        );
        assert_eq!(
            mapping.resolve_name("orders", &shadows),
            names("kafka", "orders", None)
        );
    }

    #[test]
    fn given_a_local_topic_with_the_form_of_a_shadow_name_when_no_shadow_has_its_name_should_keep_it()
     {
        let mapping = geo_mapping();
        let shadows = geo_shadows();

        assert_eq!(
            mapping.resolve_name("dc-a.invoices", &shadows),
            names("kafka", "dc-a.invoices", None),
            "dc-a has shadows, but none of `invoices`"
        );
        assert_eq!(
            mapping.resolve_name("dc-b.orders", &shadows),
            names("kafka", "dc-b.orders", None)
        );
        assert!(mapping.needs_shadows("dc-b.orders"));
        assert!(!mapping.needs_shadows("orders"));
        assert!(
            !mapping.needs_shadows("Dc.orders"),
            "no datacenter has an upper case name"
        );
    }

    #[test]
    fn given_a_stream_named_as_a_shadow_without_a_shadow_origin_should_resolve_to_a_local_topic() {
        let mapping = geo_mapping();
        let mut shadows = Shadows::default();
        shadows.insert(
            "__shadow_dc-a_kafka".to_string(),
            "dc-b".to_string(),
            ["orders".to_string()],
        );

        assert_eq!(
            mapping.resolve_name("dc-a.orders", &shadows),
            names("kafka", "dc-a.orders", None),
            "Iggy reports another origin for that stream"
        );
        assert_eq!(
            mapping.resolve_name("dc-a.orders", &Shadows::default()),
            names("kafka", "dc-a.orders", None)
        );
    }

    #[test]
    fn given_an_override_whose_key_is_the_name_of_a_shadow_should_give_the_shadow_that_name() {
        let mut topics = HashMap::new();
        topics.insert(
            "dc-a.orders".to_string(),
            TopicOverride {
                stream: "imports".to_string(),
                topic: "orders".to_string(),
            },
        );
        let mapping = mapping_with("kafka", topics);

        assert_eq!(
            mapping.resolve_name("dc-a.orders", &geo_shadows()),
            names("__shadow_dc-a_kafka", "orders", Some("dc-a"))
        );
        assert_eq!(
            mapping.resolve_name("dc-a.orders", &Shadows::default()),
            names("imports", "orders", None),
            "the override holds the name while no shadow takes it"
        );
        assert!(mapping.needs_shadows("dc-a.orders"));
    }

    #[test]
    fn given_an_override_that_targets_a_shadow_should_resolve_and_list_the_shadow_under_its_key() {
        let mut topics = HashMap::new();
        topics.insert(
            "orders-of-a".to_string(),
            TopicOverride {
                stream: "__shadow_dc-a_kafka".to_string(),
                topic: "orders".to_string(),
            },
        );
        let mapping = mapping_with("kafka", topics);

        assert!(mapping.needs_shadows("orders-of-a"));
        assert_eq!(
            mapping.resolve_name("orders-of-a", &geo_shadows()),
            names("__shadow_dc-a_kafka", "orders", Some("dc-a"))
        );
        assert_eq!(
            mapping
                .shadow_kafka_topic("__shadow_dc-a_kafka", "dc-a", "orders")
                .as_deref(),
            Some("orders-of-a")
        );
    }

    #[test]
    fn given_a_shadow_topic_should_list_it_as_its_origin_and_the_kafka_name_of_its_geo_topic() {
        let mapping = geo_mapping();

        assert_eq!(
            mapping
                .shadow_kafka_topic("__shadow_dc-a_kafka", "dc-a", "orders")
                .as_deref(),
            Some("dc-a.orders")
        );
        assert_eq!(
            mapping
                .shadow_kafka_topic("__shadow_dc-a_billing", "dc-a", "payments_v2")
                .as_deref(),
            Some("dc-a.payments")
        );
        assert_eq!(
            mapping.shadow_kafka_topic("__shadow_dc-a_other", "dc-a", "orders"),
            None,
            "no Kafka name lists `other/orders`"
        );
        assert_eq!(
            mapping.shadow_kafka_topic("imports", "dc-a", "orders"),
            None,
            "Iggy named the stream otherwise"
        );
        let long = "t".repeat(MAX_KAFKA_TOPIC_NAME_LEN);
        assert_eq!(
            mapping.shadow_kafka_topic("__shadow_dc-a_kafka", "dc-a", &long),
            None,
            "a name past Kafka's limit"
        );
    }

    #[test]
    fn given_a_listed_shadow_name_should_resolve_back_to_its_stream_and_topic() {
        let mapping = geo_mapping();
        for (stream, origin, topic) in [
            ("__shadow_dc-a_kafka", "dc-a", "orders"),
            ("__shadow_dc-a_kafka", "dc-a", "dc-b.orders"),
            ("__shadow_eu-1_billing", "eu-1", "payments_v2"),
        ] {
            let kafka_topic = mapping
                .shadow_kafka_topic(stream, origin, topic)
                .expect("a listed shadow");
            let mut shadows = Shadows::default();
            shadows.insert(stream.to_string(), origin.to_string(), [topic.to_string()]);

            assert_eq!(
                mapping.resolve_name(&kafka_topic, &shadows),
                names(stream, topic, Some(origin))
            );
        }
    }

    #[test]
    fn given_a_geo_topic_name_should_leave_room_for_the_origin_of_each_shadow() {
        let longest = "t".repeat(MAX_GEO_KAFKA_TOPIC_NAME_LEN);
        assert!(validate_geo_kafka_topic_name(&longest).is_ok());
        let longest_shadow = format!("{}.{longest}", "o".repeat(MAX_ORIGIN_LEN));
        assert!(is_valid_kafka_topic_name(&longest_shadow));

        let too_long = format!("{longest}t");
        assert!(matches!(
            validate_geo_kafka_topic_name(&too_long),
            Err(BridgeError::InvalidKafkaTopicName { .. })
        ));
    }
}
