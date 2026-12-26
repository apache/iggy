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

//! Stream and topic provisioning.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use iggy::prelude::{
    Identifier, IggyClient, IggyError, PartitionClient, ResourceOptions, StreamClient,
    StreamCreateOptions, StreamDetails, Topic, TopicClient, TopicCreateOptions, TopicDetails,
    TopicType,
};
use iggy_common::MAX_PARTITIONS_COUNT;
use kafka_protocol::protocol::StrBytes;
use tokio::time::{Instant, timeout_at};
use tracing::{debug, info, warn};

use super::shadows::list_shadows;
use super::{IggyBridge, REQUEST_TIMEOUT, TopicTarget, metadata_write_on, with_request_timeout};
use crate::bridge::error::BridgeError;
use crate::bridge::topic_map::{
    CONSUMER_OFFSETS_TOPIC, IggyNames, SHADOW_STREAM_PREFIX, ShadowCandidate, Shadows,
    validate_geo_kafka_topic_name, validate_kafka_topic_name,
};
use crate::bridge::topic_settings::{
    KafkaTopicSettings, TopicConfigSnapshot, TopicConfigUpdate, replication_factor_of,
};

/// Kafka's own `num.partitions` default: the partitions of a topic whose creator leaves the count
/// to the broker, while no operator set `IGGY_KAFKA_TOPIC_PARTITIONS`.
pub const DEFAULT_TOPIC_PARTITIONS: u32 = 1;

/// Iggy's own server-side cap on the partitions one create or one add names
/// (`IggyError::TooManyPartitions`). No gateway variable raises it.
///
/// Checked before a create so a count Iggy can never create is refused the same way on every
/// path, including `CreateTopics`' `validate_only`.
pub const MAX_TOPIC_PARTITIONS: u32 = MAX_PARTITIONS_COUNT;

/// How long one auto topic creation may take: a connect, `create_topic`, and for a missing stream
/// `create_stream` and `create_topic` again, each bounded by [`REQUEST_TIMEOUT`] on its own.
const AUTO_CREATE_LIMIT: std::time::Duration = REQUEST_TIMEOUT.saturating_mul(4);

/// Outcome of [`IggyBridge::create_kafka_topic`].
///
/// Distinguishes "this call is the one that created it" from "it already existed", so
/// `CreateTopics` can answer `TOPIC_ALREADY_EXISTS` correctly even when two requests for the same
/// new topic race each other. Unlike [`IggyBridge::ensure_stream_and_topic`]'s idempotent-success
/// contract, `CreateTopics` itself is not an upsert: real Kafka guarantees exactly one caller sees
/// a create succeed, every other concurrent caller for the same new name sees
/// `TOPIC_ALREADY_EXISTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicCreationOutcome {
    /// Created, with the replication factor Iggy stored, the server default included.
    Created {
        /// `None` when Iggy stored no replication factor.
        replication_factor: Option<u32>,
    },
    /// The topic existed before the call, whatever its settings.
    AlreadyExists,
}

/// One Kafka-visible topic, as reported by [`IggyBridge::list_kafka_topics`].
///
/// Deliberately narrower than the SDK's own `TopicDetails` - `Metadata`'s "all topics" listing
/// needs only the Kafka-side name and a partition count, not every Iggy-internal field.
/// [`IggyBridge::get_kafka_topic`] (a single named lookup) returns the full `TopicDetails`
/// instead; this type exists only because `list_kafka_topics` must carry a *resolved* Kafka-side
/// name for each entry, which `TopicDetails` alone (just the raw Iggy-side name) cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaTopicMetadata {
    /// The Kafka name of the topic.
    pub kafka_topic: String,
    /// The partitions of the topic in Iggy.
    pub partitions_count: u32,
    /// The replication factor Iggy stored, or `None` for a topic created before Iggy stored one.
    pub replication_factor: Option<u32>,
    /// A geo topic or a shadow. Another datacenter can move the offsets of its groups.
    pub geo: bool,
}

/// What [`IggyBridge::names_from_iggy`] found.
struct FreshNames {
    names: IggyNames,
    /// The datacenter of the shadow stream that the name's `<origin>.` points at, when Iggy holds
    /// that stream but not this topic in it. A create of the name is refused.
    reserved_by: Option<String>,
}

/// [`IggyBridge::list_kafka_topics`], with the override topics that it leaves out because the
/// bridge user may not read them.
pub(super) struct KafkaTopicListing {
    pub(super) topics: Vec<KafkaTopicMetadata>,
    /// The Kafka names of those override topics.
    pub(super) unreadable: Vec<String>,
}

impl IggyBridge {
    /// Ensures the Iggy stream and topic backing `kafka_topic` exist, creating either or both if
    /// missing. Resolves `kafka_topic` through the configured [`TopicMapping`](crate::bridge::topic_map::TopicMapping).
    ///
    /// Idempotent when repeated with the *same* `partition_count`: a `get` before each `create`
    /// means calling this twice for the same topic is a no-op the second time, and a
    /// `NameAlreadyExists` race from a concurrent caller creating the same stream/topic between
    /// this call's `get` and `create` is treated as success, not an error - the desired end state
    /// (it exists) is what idempotency actually promises, not that this call was the one that
    /// created it. A *different* `partition_count` against an already-existing topic is not
    /// idempotent - see [`BridgeError::PartitionCountMismatch`].
    ///
    /// Ensures the stream before the topic, so a topic-creation failure (a different
    /// `partition_count`, a transient error) can leave a stream that now exists with no topic in
    /// it yet - a retry heals this (idempotent on the stream half too), and no rollback is
    /// attempted: `TopicMapping::resolve` sends every *unmapped* Kafka topic to the same
    /// `default_stream`, so deleting a stream on a topic-creation failure risks deleting another
    /// topic's data that happens to share it, and this call has no way to tell whether it was the
    /// one that created the stream in the first place.
    ///
    /// `partition_count` is `u32`, so it cannot carry Kafka's own `CreateTopics` sentinel
    /// (`num_partitions == -1`, KIP-464 "use the broker default" - `protocol/responses.rs`
    /// already accepts that sentinel at the wire-validation layer). The caller with a real Kafka
    /// request (`Metadata` or `CreateTopics`) passes the broker default,
    /// [`TopicDefaults::partition_count`](crate::bridge::TopicDefaults::partition_count).
    ///
    /// No caching: every call pays a stream-create attempt (`ensure_stream`) and a
    /// `get_topic` (two round trips once both already exist), even for a topic this same bridge
    /// already confirmed a moment ago. A cache keyed on `kafka_topic` would remove that cost, but
    /// would also have to answer "how does a cache entry ever get invalidated" - the topic being
    /// deleted and recreated with a different partition count out from under a stale cache entry
    /// is exactly
    /// `ensure_topic_targets_the_streams_live_incarnation_after_a_delete_and_recreate`'s own
    /// scenario, and a naive cache breaks that guarantee to save two round trips. A caller must
    /// call it once per topic and remember that it did, not once per request. Produce does not
    /// call it: it creates nothing.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidKafkaTopicName`] if `kafka_topic` fails Kafka's own
    /// topic-naming rules. Returns [`BridgeError::Timeout`] if a call takes longer than
    /// `REQUEST_TIMEOUT`. Returns [`BridgeError::Iggy`] for connectivity/auth failures. Returns
    /// [`BridgeError::PartitionCountMismatch`] if the topic already exists with a different
    /// partition count than `partition_count`. Returns [`BridgeError::InvalidPartitionCount`] if
    /// `partition_count` is 0.
    pub async fn ensure_stream_and_topic(
        &self,
        kafka_topic: &str,
        partition_count: u32,
    ) -> Result<(), BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        if partition_count == 0 {
            return Err(BridgeError::InvalidPartitionCount {
                kafka_topic: kafka_topic.to_string(),
            });
        }
        self.refuse_internal(kafka_topic)?;
        let fresh = self.names_from_iggy(&self.client, kafka_topic).await?;
        if let Some(origin) = fresh.names.origin.or(fresh.reserved_by) {
            return Err(shadow_topic(kafka_topic, &origin));
        }
        let stream_id = ensure_stream(&self.client, &fresh.names.stream).await?;
        self.ensure_topic(&stream_id, &fresh.names.topic, kafka_topic, partition_count)
            .await?;
        Ok(())
    }

    /// Looks up (or creates) the topic named `topic_name` under `stream_id`.
    ///
    /// `Identifier::named`, not `Identifier::try_from` - the same numeric-name ambiguity
    /// [`ensure_stream`]'s doc comment describes for stream names applies to topic names.
    ///
    /// `partition_count == 0` is unreachable here: [`IggyBridge::ensure_stream_and_topic`] rejects
    /// it with [`BridgeError::InvalidPartitionCount`] before calling this method. The server
    /// itself allows 0 by design (`rewrite.rs`), so this is defense in depth against a future
    /// caller of this crate-private method skipping that check, not the primary guard.
    async fn ensure_topic(
        &self,
        stream_id: &Identifier,
        topic_name: &str,
        kafka_topic: &str,
        partition_count: u32,
    ) -> Result<(), BridgeError> {
        let identifier = Identifier::named(topic_name).map_err(BridgeError::Iggy)?;
        if let Some(existing) =
            with_request_timeout(self.client.get_topic(stream_id, &identifier)).await?
        {
            debug!("Iggy topic '{topic_name}' already exists");
            // ensure_topic's contract is "the topic has partition_count partitions afterward" -
            // a mismatch here means that's false. Returning Ok(()) anyway (even with a warn!)
            // would let two concurrent callers requesting different counts for the same topic
            // both believe they succeeded; growing partitions on the caller's behalf is also a
            // bigger decision (CreatePartitions has its own semantics) than this method should
            // make silently. Erring is the only response that keeps the postcondition honest.
            if existing.partitions_count != partition_count {
                return Err(BridgeError::PartitionCountMismatch {
                    // The Kafka-side name a caller actually asked about, not `topic_name` - see
                    // the identical note on `PartitionOutOfRange` in `high_watermark`.
                    topic: kafka_topic.to_string(),
                    existing: existing.partitions_count,
                    requested: partition_count,
                });
            }
            return Ok(());
        }

        let options = KafkaTopicSettings::default()
            .create_options(partition_count, &self.config.topic_defaults);
        match self
            .metadata_write(|| self.client.create_topic(stream_id, topic_name, &options))
            .await
        {
            Ok(created) => {
                info!("created Iggy topic '{topic_name}' with {partition_count} partitions");
                // Cheap: TopicDetails is already in hand, no extra round trip. `partitions_count`
                // is a hard argument to create_topic (Some(partition_count), never None), so the
                // server has no "resolve at admission" substitution to fall back on here - but
                // checking anyway, the same way the other two branches check their own
                // postcondition, means a future server-side clamp/cap fails loudly here instead
                // of this method silently reporting success under a broken contract.
                if created.partitions_count != partition_count {
                    return Err(BridgeError::PartitionCountMismatch {
                        topic: kafka_topic.to_string(),
                        existing: created.partitions_count,
                        requested: partition_count,
                    });
                }
                Ok(())
            }
            // Lost a create race - re-verify by name rather than trusting the race outcome alone.
            // The winner may have created it with a different partition count than this call
            // requested, so this needs the same mismatch check the existing-topic branch above
            // makes - skipping it here would let two concurrent ensure_topic(N) / ensure_topic(M)
            // calls for the same topic both return Ok(()).
            //
            // Untested: reaching this arm needs a real concurrent second caller mid-race, and
            // `IggyBridge` holds a concrete `IggyClient` with no seam for a fake that returns
            // `TopicNameAlreadyExists` on demand. A test that spins up two real concurrent callers
            // would hit it only sometimes - flaky, and passing wouldn't prove this arm ran. Left
            // as a known gap until something introduces a client seam.
            Err(BridgeError::Iggy(IggyError::TopicNameAlreadyExists(_, _))) => {
                let existing = with_request_timeout(self.client.get_topic(stream_id, &identifier))
                    .await?
                    .ok_or_else(|| {
                        BridgeError::Iggy(IggyError::TopicNameNotFound(
                            topic_name.to_string(),
                            stream_id.to_string(),
                        ))
                    })?;
                if existing.partitions_count != partition_count {
                    return Err(BridgeError::PartitionCountMismatch {
                        topic: kafka_topic.to_string(),
                        existing: existing.partitions_count,
                        requested: partition_count,
                    });
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Deletes the Iggy topic backing `kafka_topic`, resolved through the configured
    /// [`TopicMapping`](crate::bridge::topic_map::TopicMapping).
    ///
    /// Deliberately leaves the backing Iggy stream alone, even when this delete empties it out:
    /// `TopicMapping::resolve` sends every *unmapped* Kafka topic to the same `default_stream`
    /// (`ensure_stream_and_topic`'s own doc comment flags the same sharing risk for create), so a
    /// stream this call happens to empty may still be the live home for a different Kafka topic a
    /// moment later - this call has no way to tell the two cases apart, and real Kafka itself has
    /// no analogous container object for a `DeleteTopics` to clean up.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidKafkaTopicName`] if `kafka_topic` fails Kafka's own
    /// topic-naming rules. Returns [`BridgeError::Timeout`] if a call takes longer than
    /// `REQUEST_TIMEOUT`. Returns [`BridgeError::Iggy`] with `StreamIdNotFound` (1009) or
    /// `TopicIdNotFound` (2010) if the mapped stream or topic doesn't exist, or for
    /// connectivity/auth failures.
    pub async fn delete_kafka_topic(&self, kafka_topic: &str) -> Result<(), BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        // Iggy lets a client delete a shadow once its origin retires. Kafka still lists it
        // read-only, so the gateway refuses it itself.
        let names = self.writable_names(kafka_topic).await?;
        let stream_id = Identifier::named(&names.stream).map_err(BridgeError::Iggy)?;
        let topic_id = Identifier::named(&names.topic).map_err(BridgeError::Iggy)?;
        self.metadata_write(|| self.client.delete_topic(&stream_id, &topic_id))
            .await
    }

    /// Adds `partitions_count` partitions to the Iggy topic backing `kafka_topic`, resolved
    /// through the configured [`TopicMapping`](crate::bridge::topic_map::TopicMapping).
    ///
    /// Takes the number to add, as Iggy's own `create_partitions` does, not the number to reach
    /// that a Kafka `CreatePartitions` carries. The caller has already read the current count to
    /// check Kafka's grow-only rule, and the difference is what it asks for here. Iggy appends
    /// the new partitions after the current last index, so no existing Kafka partition index
    /// changes meaning.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidKafkaTopicName`] if `kafka_topic` fails Kafka's own
    /// topic-naming rules. Returns [`BridgeError::InvalidPartitionCount`] if `partitions_count`
    /// is 0, which Iggy would refuse as `TooManyPartitions`, a code whose text says the opposite.
    /// Returns [`BridgeError::Timeout`] if the call takes longer than `REQUEST_TIMEOUT`. Returns
    /// [`BridgeError::Iggy`] with `TopicIdNotFound` (2010) or `StreamIdNotFound` (1009) if the
    /// mapped topic or stream does not exist, `TooManyPartitions` above Iggy's per-call cap of
    /// 1000, `PartitionsLimitReached` when the node is at `metadata.partitions_max`,
    /// `PartitionResizeDisabled` for a topic created with a fixed partition count, or for
    /// connectivity/auth failures.
    pub async fn create_kafka_partitions(
        &self,
        kafka_topic: &str,
        partitions_count: u32,
    ) -> Result<(), BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        if partitions_count == 0 {
            return Err(BridgeError::InvalidPartitionCount {
                kafka_topic: kafka_topic.to_string(),
            });
        }
        let names = self.writable_names(kafka_topic).await?;
        let stream_id = Identifier::named(&names.stream).map_err(BridgeError::Iggy)?;
        let topic_id = Identifier::named(&names.topic).map_err(BridgeError::Iggy)?;
        self.metadata_write(|| {
            self.client
                .create_partitions(&stream_id, &topic_id, partitions_count)
        })
        .await?;
        info!(
            "added {partitions_count} partitions to Iggy topic '{}'",
            names.topic
        );
        Ok(())
    }

    /// Looks up `kafka_topic`, resolved through the configured
    /// [`TopicMapping`](crate::bridge::topic_map::TopicMapping), without creating it.
    ///
    /// Returns `Ok(None)` when either the mapped stream or the mapped topic doesn't exist -
    /// callers (`CreateTopics`' existence check, `Metadata`'s lookup) treat both the same way:
    /// nothing answers to this Kafka-side name yet.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidKafkaTopicName`] if `kafka_topic` fails Kafka's own
    /// topic-naming rules. Returns [`BridgeError::Timeout`] if a call takes longer than
    /// `REQUEST_TIMEOUT`. Returns [`BridgeError::Iggy`] for connectivity/auth failures.
    pub async fn get_kafka_topic(
        &self,
        kafka_topic: &str,
    ) -> Result<Option<TopicDetails>, BridgeError> {
        self.get_kafka_topic_on(&self.client, kafka_topic).await
    }

    /// [`Self::get_kafka_topic`] on `client`.
    pub(super) async fn get_kafka_topic_on(
        &self,
        client: &IggyClient,
        kafka_topic: &str,
    ) -> Result<Option<TopicDetails>, BridgeError> {
        Ok(self.read_kafka_topic_on(client, kafka_topic).await?.1)
    }

    /// [`Self::get_kafka_topic`], with the names it read. A shadow's carry its origin.
    ///
    /// # Errors
    ///
    /// As [`Self::get_kafka_topic`].
    pub async fn read_kafka_topic(
        &self,
        kafka_topic: &str,
    ) -> Result<(IggyNames, Option<TopicDetails>), BridgeError> {
        self.read_kafka_topic_on(&self.client, kafka_topic).await
    }

    async fn read_kafka_topic_on(
        &self,
        client: &IggyClient,
        kafka_topic: &str,
    ) -> Result<(IggyNames, Option<TopicDetails>), BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        let names = self.names_from_iggy(client, kafka_topic).await?.names;
        let topic = named_topic(client, &names).await?;
        Ok((names, topic))
    }

    /// Runs the checks of a create of `kafka_topic` with `settings` that need Iggy, and creates
    /// nothing. `true` when the topic exists, a shadow among them.
    ///
    /// # Errors
    ///
    /// [`BridgeError::ShadowTopic`] for the name of a shadow that Iggy does not hold.
    /// [`BridgeError::InvalidKafkaTopicName`] for a geo topic name too long for its shadows.
    /// `FeatureUnavailable` for a geo topic in an encrypted stream, as Iggy refuses it. Else as
    /// [`Self::get_kafka_topic`].
    pub async fn check_kafka_topic_create(
        &self,
        kafka_topic: &str,
        settings: &KafkaTopicSettings,
    ) -> Result<bool, BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        let geo = settings.topic_type == Some(TopicType::Geo);
        if geo {
            validate_geo_kafka_topic_name(kafka_topic)?;
        }
        let fresh = self.names_from_iggy(&self.client, kafka_topic).await?;
        if named_topic(&self.client, &fresh.names).await?.is_some() {
            return Ok(true);
        }
        if let Some(origin) = fresh.names.origin.or(fresh.reserved_by) {
            return Err(shadow_topic(kafka_topic, &origin));
        }
        if geo {
            let stream = named_stream(&self.client, &fresh.names.stream).await?;
            if stream.is_some_and(|stream| stream.encryption_key_fingerprint().is_some()) {
                return Err(BridgeError::Iggy(IggyError::FeatureUnavailable));
            }
        }
        Ok(false)
    }

    /// Writes `update` to the Iggy topic backing `kafka_topic`: the expiry, the size cap, or both,
    /// each set or reset to the Iggy default. An empty update writes nothing.
    ///
    /// Does not create the topic and does not rename it.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidKafkaTopicName`] if `kafka_topic` fails Kafka's own
    /// topic-naming rules. Returns [`BridgeError::Timeout`] if a call takes longer than
    /// `REQUEST_TIMEOUT`. Returns [`BridgeError::Iggy`] for connectivity, auth, or a
    /// missing topic.
    pub async fn update_kafka_topic_config(
        &self,
        kafka_topic: &str,
        update: &TopicConfigUpdate,
    ) -> Result<(), BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        if update.is_empty() {
            return Ok(());
        }
        let names = self.writable_names(kafka_topic).await?;
        let stream_id = Identifier::named(&names.stream).map_err(BridgeError::Iggy)?;
        let topic_id = Identifier::named(&names.topic).map_err(BridgeError::Iggy)?;
        let options = update.options();
        self.metadata_write(|| self.client.update_topic(&stream_id, &topic_id, &options))
            .await
    }

    async fn topics_in_stream(&self, stream_name: &str) -> Result<Vec<Topic>, BridgeError> {
        let stream_id = Identifier::named(stream_name).map_err(BridgeError::Iggy)?;
        // A missing stream lists as empty, the same fact `get_kafka_topics` relies on, so a
        // name that resolves here and is absent from the list is "no such topic".
        with_request_timeout(self.client.get_topics(&stream_id)).await
    }

    /// Resolves many Kafka-visible names at once, one entry per input in the same order.
    ///
    /// Batches by the Iggy stream each name resolves to, rather than paying one round trip per
    /// name: most requested names share the default stream, and override targets are a handful
    /// at most, so the real round-trip cost is the number of *distinct streams* involved, not the
    /// number of names. A caller with many requested names but few distinct target streams pays
    /// one `get_topics` call per stream - this is what makes it safe to resolve an unbounded
    /// number of names in one call, unlike looping [`Self::get_kafka_topic`] per name, which pays
    /// one round trip per name regardless of how many share a stream and needs its own
    /// caller-side cap to keep that cost bounded.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::Timeout`] if a call takes longer than `REQUEST_TIMEOUT`. Returns
    /// [`BridgeError::Iggy`] for connectivity/auth failures.
    pub async fn get_kafka_topics(
        &self,
        kafka_topics: &[StrBytes],
    ) -> Result<Vec<(StrBytes, Option<KafkaTopicMetadata>)>, BridgeError> {
        let mut resolved: Vec<(StrBytes, IggyNames)> = Vec::with_capacity(kafka_topics.len());
        for kafka_topic in kafka_topics {
            let names = match self.iggy_names(kafka_topic.as_str()) {
                Ok(names) => names,
                Err(BridgeError::ShadowsLoading { .. }) => {
                    self.names_from_iggy(&self.client, kafka_topic.as_str())
                        .await?
                        .names
                }
                Err(error) => return Err(error),
            };
            resolved.push((kafka_topic.clone(), names));
        }

        let distinct_streams: HashSet<&str> = resolved
            .iter()
            .map(|(_, names)| names.stream.as_str())
            .collect();

        let mut topics_by_stream: HashMap<&str, HashMap<String, KafkaTopicMetadata>> =
            HashMap::with_capacity(distinct_streams.len());
        for stream_name in distinct_streams {
            let stream_id = Identifier::named(stream_name).map_err(BridgeError::Iggy)?;
            let topics = with_request_timeout(self.client.get_topics(&stream_id)).await?;
            let by_name = topics
                .into_iter()
                .map(|topic| {
                    let metadata = listed_topic(String::new(), &topic);
                    (topic.name, metadata)
                })
                .collect();
            let _: Option<HashMap<String, KafkaTopicMetadata>> =
                topics_by_stream.insert(stream_name, by_name);
        }

        Ok(resolved
            .iter()
            .map(|(kafka_topic, names)| {
                let metadata = topics_by_stream
                    .get(names.stream.as_str())
                    .and_then(|topics| topics.get(&names.topic))
                    .map(|found| KafkaTopicMetadata {
                        kafka_topic: kafka_topic.as_str().to_string(),
                        ..found.clone()
                    });
                (kafka_topic.clone(), metadata)
            })
            .collect())
    }

    /// Creates the Iggy stream/topic backing `kafka_topic`, or reports that it already exists.
    ///
    /// Atomic from this call's perspective, unlike a separate existence check
    /// ([`Self::get_kafka_topic`]) followed by [`Self::ensure_stream_and_topic`]: that sequence
    /// has a TOCTOU window between the two calls, and `ensure_stream_and_topic`'s own idempotent
    /// contract would then absorb a second concurrent caller's create into a silent `Ok`, so both
    /// callers see success for a `CreateTopics` request Kafka promises exactly one `NONE` for.
    /// Here, the create attempt itself is the existence check: no separate read precedes it, and
    /// [`TopicCreationOutcome::AlreadyExists`] comes from the server's own rejection of the write,
    /// not from an earlier read that could already be stale by the time this call's write lands.
    ///
    /// # Errors
    ///
    /// Same as [`Self::ensure_stream_and_topic`], except an already-existing topic is reported as
    /// [`TopicCreationOutcome::AlreadyExists`] rather than [`BridgeError::PartitionCountMismatch`].
    /// `CreateTopics` is not an upsert, so a pre-existing topic is never itself an error here,
    /// regardless of whether its partition count matches `partition_count`.
    pub async fn create_kafka_topic(
        &self,
        kafka_topic: &str,
        partition_count: u32,
    ) -> Result<TopicCreationOutcome, BridgeError> {
        self.create_kafka_topic_with(kafka_topic, partition_count, &KafkaTopicSettings::default())
            .await
    }

    /// [`Self::create_kafka_topic`] with the settings a `CreateTopics` request names. Each one it
    /// leaves out takes the gateway default.
    ///
    /// # Errors
    ///
    /// Same as [`Self::create_kafka_topic`].
    pub async fn create_kafka_topic_with(
        &self,
        kafka_topic: &str,
        partition_count: u32,
        settings: &KafkaTopicSettings,
    ) -> Result<TopicCreationOutcome, BridgeError> {
        self.create_kafka_topic_on(&self.client, kafka_topic, partition_count, settings)
            .await
    }

    /// [`Self::create_kafka_topic`] on a client of its own, for `Metadata`'s auto topic creation.
    ///
    /// Not the admin client: a creation is a metadata write, and the SDK runs one metadata write
    /// at a time per client, so creations queued behind a slow Iggy would hold every
    /// `CreateTopics` behind them. A call that times out drops this client, so the next creation
    /// dials a new one instead of waiting behind the write that is still pending.
    ///
    /// # Errors
    ///
    /// Same as [`Self::create_kafka_topic`].
    pub(crate) async fn auto_create_kafka_topic(
        &self,
        kafka_topic: &str,
        partition_count: u32,
    ) -> Result<TopicCreationOutcome, BridgeError> {
        let create = |connected: Arc<IggyClient>| async move {
            let settings = KafkaTopicSettings::default();
            self.create_kafka_topic_on(&connected, kafka_topic, partition_count, &settings)
                .await
        };
        self.auto_create_client
            .until(&self.config, Instant::now() + AUTO_CREATE_LIMIT, create)
            .await
    }

    /// [`Self::create_kafka_topic`] on `client`.
    ///
    /// Creates the topic first, and the stream only when Iggy reports it missing, which costs one
    /// refused `create_topic` for each stream that has to be created. Iggy refuses a
    /// `create_stream` of a stream that exists, or one the bridge user may not create, only after
    /// journaling and replicating it, so creating the stream first would cost every creation, and
    /// every retry of a refused one, a metadata write. It would also lock out a bridge user that
    /// holds `manage_topics` on the stream alone: `create_topic` accepts that grant, while
    /// `create_stream` needs the global `manage_streams`.
    async fn create_kafka_topic_on(
        &self,
        client: &IggyClient,
        kafka_topic: &str,
        partition_count: u32,
        settings: &KafkaTopicSettings,
    ) -> Result<TopicCreationOutcome, BridgeError> {
        validate_kafka_topic_name("kafka_topic", kafka_topic)?;
        if partition_count == 0 {
            return Err(BridgeError::InvalidPartitionCount {
                kafka_topic: kafka_topic.to_string(),
            });
        }
        if settings.topic_type == Some(TopicType::Geo) {
            validate_geo_kafka_topic_name(kafka_topic)?;
        }
        let fresh = self.names_from_iggy(client, kafka_topic).await?;
        if self.is_consumer_offsets(kafka_topic) {
            // The gateway alone creates it, at startup. Kafka answers a create of it that exists.
            return match named_topic(client, &fresh.names).await? {
                Some(_) => Ok(TopicCreationOutcome::AlreadyExists),
                None => Err(BridgeError::InternalTopic {
                    kafka_topic: kafka_topic.to_string(),
                }),
            };
        }
        if let Some(origin) = &fresh.names.origin {
            // Tools that make sure a topic exists take this answer for a shadow that Iggy holds.
            return match named_topic(client, &fresh.names).await? {
                Some(_) => Ok(TopicCreationOutcome::AlreadyExists),
                None => Err(shadow_topic(kafka_topic, origin)),
            };
        }
        if let Some(origin) = &fresh.reserved_by {
            return Err(shadow_topic(kafka_topic, origin));
        }
        let (stream_name, topic_name) = (fresh.names.stream.as_str(), fresh.names.topic.as_str());
        let stream_id = Identifier::named(stream_name).map_err(BridgeError::Iggy)?;

        let options = settings.create_options(partition_count, &self.config.topic_defaults);
        let create_topic = || {
            metadata_write_on(client, || {
                client.create_topic(&stream_id, topic_name, &options)
            })
        };
        let created = match create_topic().await {
            Err(BridgeError::Iggy(
                IggyError::StreamIdNotFound(_) | IggyError::StreamNameNotFound(_),
            )) => {
                let _: Identifier = ensure_stream(client, stream_name).await?;
                create_topic().await
            }
            created => created,
        };
        match created {
            Ok(created) => {
                info!("created Iggy topic '{topic_name}' with {partition_count} partitions");
                // Same postcondition check ensure_topic's own create branch makes: partitions_count
                // is a hard argument (Some(partition_count), never None), so a mismatch here means
                // a future server-side clamp/cap, not a client input problem - fails loudly instead
                // of silently reporting Created under a broken contract.
                if created.partitions_count != partition_count {
                    return Err(BridgeError::PartitionCountMismatch {
                        topic: kafka_topic.to_string(),
                        existing: created.partitions_count,
                        requested: partition_count,
                    });
                }
                Ok(TopicCreationOutcome::Created {
                    replication_factor: replication_factor_of(&created.options),
                })
            }
            Err(BridgeError::Iggy(IggyError::TopicNameAlreadyExists(_, _))) => {
                Ok(TopicCreationOutcome::AlreadyExists)
            }
            Err(err) => Err(err),
        }
    }

    /// Every Kafka-visible topic: the target of every configured
    /// [`TopicMapping`](crate::bridge::topic_map::TopicMapping) override that actually exists in
    /// Iggy, plus every topic in the default stream that isn't itself one of those override
    /// targets and isn't itself named the same as an override key - checked so an overridden
    /// topic is never listed twice, once under its Kafka-side name and once under its raw Iggy
    /// name, and so a raw default-stream topic never masquerades under a Kafka-side name an
    /// override has already claimed for different data. The second check matters for a chained
    /// override (`foo -> (kafka, bar)`, `bar -> (other, x)`): without it, a raw Iggy topic
    /// literally named `foo` sitting in the default stream would be reported a second time under
    /// the same `foo` name the override loop already emitted (backed by `kafka/bar`'s data), and
    /// that second `foo` would be unreachable by name anyway, since `get_kafka_topic("foo")`
    /// always resolves through the override to `kafka/bar`, never to the raw `kafka/foo`.
    ///
    /// An Iggy stream this bridge has no mapping rule pointing at (neither the default stream nor
    /// any override's target) holds data no Kafka client ever named - deliberately excluded, the
    /// same way a real Kafka broker never reports storage it doesn't own.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::Timeout`] if a call takes longer than `REQUEST_TIMEOUT`. Returns
    /// [`BridgeError::Iggy`] for connectivity/auth failures.
    pub async fn list_kafka_topics(&self) -> Result<Vec<KafkaTopicMetadata>, BridgeError> {
        self.list_kafka_topics_on(&self.client).await
    }

    /// [`Self::list_kafka_topics`] on `client`.
    pub(super) async fn list_kafka_topics_on(
        &self,
        client: &IggyClient,
    ) -> Result<Vec<KafkaTopicMetadata>, BridgeError> {
        Ok(self.kafka_topic_listing_on(client).await?.topics)
    }

    /// [`Self::list_kafka_topics_on`], with the override topics that it leaves out because the
    /// bridge user may not read them.
    pub(super) async fn kafka_topic_listing_on(
        &self,
        client: &IggyClient,
    ) -> Result<KafkaTopicListing, BridgeError> {
        let mapping = &self.config.topic_mapping;
        let shadows = self.shadows_on(client).await?;
        let default_stream = mapping.default_stream();
        let mut default_stream_override_targets: HashSet<&str> = HashSet::new();
        let mut override_keys: HashSet<&str> = HashSet::new();
        let mut listed: HashSet<String> = HashSet::new();
        let mut results = Vec::new();
        let mut unreadable = Vec::new();

        for (kafka_topic, over) in mapping.overrides() {
            let _: bool = override_keys.insert(kafka_topic);
            if over.stream == default_stream {
                let _: bool = default_stream_override_targets.insert(over.topic.as_str());
            }
            let names = mapping.resolve_name(kafka_topic, &shadows);
            if (names.stream.as_str(), names.topic.as_str()) != (&over.stream, &over.topic) {
                debug!("skipping override '{kafka_topic}' in Metadata: a shadow takes its name");
                continue;
            }
            match named_topic(client, &names).await {
                Ok(Some(details)) => {
                    let _: bool = listed.insert(kafka_topic.to_string());
                    results.push(listed_topic(kafka_topic.to_string(), &details));
                }
                Ok(None) => {}
                // One override naming a topic this caller (the bridge user) can't read must not
                // abort every other topic's listing - real Kafka's own DescribeTopics skips a
                // topic the caller lacks ACLs for rather than failing the whole response. Any
                // other error kind (timeout, connectivity) still propagates: those aren't
                // per-topic facts, they mean nothing in this response can be trusted.
                Err(BridgeError::Iggy(IggyError::Unauthorized)) => {
                    debug!(
                        "skipping override '{kafka_topic}' -> '{}/{}' in Metadata: caller is \
                         unauthorized to read it",
                        over.stream, over.topic
                    );
                    unreadable.push(kafka_topic.to_string());
                }
                Err(err) => return Err(err),
            }
        }

        let default_stream_id = Identifier::named(default_stream).map_err(BridgeError::Iggy)?;
        // No separate get_stream probe: get_topics already answers an empty list when the stream
        // itself is missing (server-side "legacy parity: a missing stream lists as empty, not
        // StreamNotFound"), so a probe first would pay a second round trip to learn something
        // this one call already tells us - and it costs an extra ACL check this caller might not
        // even have, when a user with only read_topics on the default stream (no read_streams)
        // should still see its topics listed.
        let topics = with_request_timeout(client.get_topics(&default_stream_id)).await?;
        for topic in topics {
            // The gateway's own `__consumer_offsets` takes the name, as an override does.
            if default_stream_override_targets.contains(topic.name.as_str())
                || override_keys.contains(topic.name.as_str())
                || mapping.is_consumer_offsets(&topic.name)
            {
                continue;
            }
            if let Err(reason) = validate_kafka_topic_name("kafka_topic", &topic.name) {
                // A raw Iggy topic name that isn't itself a legal Kafka topic name (e.g. contains
                // a space) would list under a name no named Metadata/CreateTopics lookup can ever
                // resolve back - `validate_kafka_topic_name` is the same gate every named path
                // already enforces, so this keeps "listed" and "reachable by name" the same set.
                debug!(
                    "skipping raw Iggy topic '{}' in Metadata: {reason}",
                    topic.name
                );
                continue;
            }
            if mapping.resolve_name(&topic.name, &shadows).origin.is_some() {
                debug!(
                    "skipping Iggy topic '{}' in Metadata: a shadow takes its name",
                    topic.name
                );
                continue;
            }
            let _: bool = listed.insert(topic.name.clone());
            results.push(listed_topic(topic.name.clone(), &topic));
        }
        self.list_shadow_topics(client, &shadows, &listed, &mut results)
            .await?;
        if mapping.serves_consumer_offsets() {
            let names = mapping.resolve_name(CONSUMER_OFFSETS_TOPIC, &shadows);
            match named_topic(client, &names).await {
                Ok(Some(details)) => {
                    results.push(listed_topic(CONSUMER_OFFSETS_TOPIC.to_string(), &details));
                }
                Ok(None) => {}
                // As an override the bridge user may not read.
                Err(BridgeError::Iggy(IggyError::Unauthorized)) => {
                    debug!(
                        "skipping {CONSUMER_OFFSETS_TOPIC} in Metadata: unauthorized to read it"
                    );
                    unreadable.push(CONSUMER_OFFSETS_TOPIC.to_string());
                }
                Err(error) => return Err(error),
            }
        }

        Ok(KafkaTopicListing {
            topics: results,
            unreadable,
        })
    }

    /// Adds to `results` each topic of a shadow stream that a Kafka name lists and `listed` does
    /// not hold yet: the copies of the geo topics that other datacenters write.
    async fn list_shadow_topics(
        &self,
        client: &IggyClient,
        shadows: &Shadows,
        listed: &HashSet<String>,
        results: &mut Vec<KafkaTopicMetadata>,
    ) -> Result<(), BridgeError> {
        let mapping = &self.config.topic_mapping;
        let mut streams: Vec<(&str, &str)> = shadows
            .streams()
            .filter(|(stream, origin)| mapping.lists_shadow_stream(stream, origin))
            .collect();
        streams.sort_unstable();
        for (stream, origin) in streams {
            let stream_id = Identifier::named(stream).map_err(BridgeError::Iggy)?;
            let topics = match with_request_timeout(client.get_topics(&stream_id)).await {
                Ok(topics) => topics,
                Err(BridgeError::Iggy(IggyError::Unauthorized)) => {
                    debug!(
                        "skipping shadow stream '{stream}' in Metadata: caller is unauthorized to read it"
                    );
                    continue;
                }
                Err(error) => return Err(error),
            };
            for topic in topics {
                let Some(kafka_topic) = mapping.shadow_kafka_topic(stream, origin, &topic.name)
                else {
                    debug!(
                        "skipping shadow '{stream}/{}' in Metadata: no valid Kafka name lists it",
                        topic.name
                    );
                    continue;
                };
                if !listed.contains(&kafka_topic) {
                    results.push(listed_topic(kafka_topic, &topic));
                }
            }
        }
        Ok(())
    }

    /// The Iggy names of `kafka_topic`, by the shadows that the bridge last saw.
    ///
    /// # Errors
    ///
    /// [`BridgeError::ShadowsLoading`] for a name that can name a shadow, before the bridge read
    /// the shadows.
    pub(crate) fn iggy_names(&self, kafka_topic: &str) -> Result<IggyNames, BridgeError> {
        let mapping = &self.config.topic_mapping;
        if !mapping.needs_shadows(kafka_topic) {
            return Ok(mapping.resolve_name(kafka_topic, &Shadows::default()));
        }
        let shadows = self
            .shadows
            .get()
            .ok_or_else(|| BridgeError::ShadowsLoading {
                kafka_topic: kafka_topic.to_string(),
            })?;
        Ok(mapping.resolve_name(kafka_topic, &shadows))
    }

    /// The Kafka name that lists `topic`, by the shadows that the bridge last saw. `None` when no
    /// Kafka name does.
    pub(super) fn kafka_topic_of(&self, topic: &TopicTarget) -> Option<String> {
        let stream = topic.stream_id.get_cow_str_value().ok()?;
        let name = topic.topic_id.get_cow_str_value().ok()?;
        let shadows = self.shadows.get().unwrap_or_default();
        self.config
            .topic_mapping
            .listed_kafka_topic(&stream, &name, &shadows)
            .map(Cow::into_owned)
    }

    /// The Iggy names of `kafka_topic` by what Iggy holds now, read on `client`. A write resolves
    /// with this, so it never acts on shadows that the bridge saw a while ago. Costs a call only
    /// for a name that can name a shadow.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Iggy`] or [`BridgeError::Timeout`] when a read fails. The write then fails
    /// too.
    async fn names_from_iggy(
        &self,
        client: &IggyClient,
        kafka_topic: &str,
    ) -> Result<FreshNames, BridgeError> {
        let mapping = &self.config.topic_mapping;
        if !mapping.needs_shadows(kafka_topic) {
            return Ok(FreshNames {
                names: mapping.resolve_name(kafka_topic, &Shadows::default()),
                reserved_by: None,
            });
        }
        let reserved_by = match mapping.shadow_candidate(kafka_topic) {
            Some(candidate) => match candidate_stream(client, &candidate).await? {
                Some(stream)
                    if stream
                        .topics
                        .iter()
                        .any(|topic| topic.name == candidate.topic) =>
                {
                    return Ok(FreshNames {
                        names: candidate.names(),
                        reserved_by: None,
                    });
                }
                Some(_) => Some(candidate.origin.to_string()),
                None => None,
            },
            None => None,
        };
        let (stream, topic) = mapping.resolve(kafka_topic);
        let origin = if stream.starts_with(SHADOW_STREAM_PREFIX) {
            named_stream(client, stream)
                .await?
                .and_then(|details| details.shadow_origin())
        } else {
            None
        };
        Ok(FreshNames {
            names: IggyNames {
                stream: stream.to_string(),
                topic: topic.to_string(),
                origin,
            },
            reserved_by,
        })
    }

    /// The Iggy names of `kafka_topic` for a write. Refuses a shadow.
    ///
    /// # Errors
    ///
    /// [`BridgeError::ShadowTopic`] for a shadow, else as [`Self::names_from_iggy`].
    async fn writable_names(&self, kafka_topic: &str) -> Result<IggyNames, BridgeError> {
        self.refuse_internal(kafka_topic)?;
        let names = self.names_from_iggy(&self.client, kafka_topic).await?.names;
        match &names.origin {
            Some(origin) => Err(shadow_topic(kafka_topic, origin)),
            None => Ok(names),
        }
    }

    /// Refuses a write to `__consumer_offsets` while the gateway serves it: deleting it,
    /// growing it, changing its settings or appending to it from a Kafka client.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InternalTopic`] for that topic.
    pub fn refuse_internal(&self, kafka_topic: &str) -> Result<(), BridgeError> {
        if self.is_consumer_offsets(kafka_topic) {
            return Err(BridgeError::InternalTopic {
                kafka_topic: kafka_topic.to_string(),
            });
        }
        Ok(())
    }

    /// [`Self::names_from_iggy`] on the admin client, by `deadline`.
    pub(crate) async fn names_by(
        &self,
        kafka_topic: &str,
        deadline: Instant,
    ) -> Result<IggyNames, BridgeError> {
        timeout_at(deadline, self.names_from_iggy(&self.client, kafka_topic))
            .await
            .map_err(|_elapsed| BridgeError::Timeout)?
            .map(|fresh| fresh.names)
    }

    /// The shadows that the bridge last saw, or a listing on `client` before it saw any. The
    /// listing stays out of name resolution: the bridge user may not see every shadow.
    async fn shadows_on(&self, client: &IggyClient) -> Result<Arc<Shadows>, BridgeError> {
        match self.shadows.get() {
            Some(shadows) => Ok(shadows),
            None => list_shadows(client).await.map(Arc::new),
        }
    }
}

/// The refusal of a write to a shadow, or of a create of a name that a shadow would take.
fn shadow_topic(kafka_topic: &str, origin: &str) -> BridgeError {
    BridgeError::ShadowTopic {
        kafka_topic: kafka_topic.to_string(),
        origin: origin.to_string(),
    }
}

/// `topic` as a listing names it, under `kafka_topic`.
fn listed_topic(kafka_topic: String, topic: &impl ListedTopic) -> KafkaTopicMetadata {
    KafkaTopicMetadata {
        kafka_topic,
        partitions_count: topic.partitions_count(),
        replication_factor: replication_factor_of(topic.options()),
        geo: TopicCreateOptions::from_resource_options(topic.options()).is_geo(),
    }
}

/// What a listing reads of a topic, from a list or from a lookup.
trait ListedTopic {
    fn partitions_count(&self) -> u32;
    fn options(&self) -> &ResourceOptions;
}

impl ListedTopic for Topic {
    fn partitions_count(&self) -> u32 {
        self.partitions_count
    }

    fn options(&self) -> &ResourceOptions {
        &self.options
    }
}

impl ListedTopic for TopicDetails {
    fn partitions_count(&self) -> u32 {
        self.partitions_count
    }

    fn options(&self) -> &ResourceOptions {
        &self.options
    }
}

/// Topic `names` on `client`. `None` when the topic or its stream is missing.
async fn named_topic(
    client: &IggyClient,
    names: &IggyNames,
) -> Result<Option<TopicDetails>, BridgeError> {
    let stream_id = Identifier::named(&names.stream).map_err(BridgeError::Iggy)?;
    let topic_id = Identifier::named(&names.topic).map_err(BridgeError::Iggy)?;
    // get_topic already answers Ok(None) when the stream itself is missing.
    with_request_timeout(client.get_topic(&stream_id, &topic_id)).await
}

/// The shadow stream that `candidate` names, with its topics. `None` when Iggy holds no shadow
/// of that origin under the name.
async fn candidate_stream(
    client: &IggyClient,
    candidate: &ShadowCandidate<'_>,
) -> Result<Option<StreamDetails>, BridgeError> {
    let stream = named_stream(client, &candidate.stream).await?;
    Ok(stream.filter(|stream| stream.shadow_origin().as_deref() == Some(candidate.origin)))
}

/// The stream named `name` on `client`, with its topics. `None` when it is missing.
async fn named_stream(
    client: &IggyClient,
    name: &str,
) -> Result<Option<StreamDetails>, BridgeError> {
    let stream_id = Identifier::named(name).map_err(BridgeError::Iggy)?;
    with_request_timeout(client.get_stream(&stream_id)).await
}

/// Ensures the stream named `stream_name` exists, creating it if missing.
///
/// `Identifier::named` - never `Identifier::try_from`/`FromStr` - because the latter parses
/// an all-digit string as a numeric Iggy ID rather than a name. A stream or topic named e.g.
/// `"42"` would otherwise resolve against the wrong resource on every call after the first:
/// the first `ensure_stream_and_topic("42", ...)` creates a stream *named* `"42"`, but a
/// second call would look it up *by ID* `42` instead, almost certainly finding nothing and
/// breaking the "idempotent on repeated calls" guarantee.
///
/// Returns the same *named* `Identifier` it was given, not the numeric id the SDK hands back
/// from `get`/`create` - streams are backed by a recycled slab (`core/metadata`'s
/// `stm/stream.rs`: freed keys are reused by the next created stream), so a numeric id
/// captured here could point at a *different* stream by the time `ensure_topic` uses it, if
/// this stream is deleted and recreated in between. The name has no such window.
///
/// Attempts the create directly rather than probing existence first: `get_stream` answers
/// with `StreamDetails`, which embeds every topic header in the stream (`iggy_common`'s
/// `StreamDetails.topics: Vec<Topic>`), not just the stream's own metadata - a probe paid on
/// every call, including the steady-state case where the stream (almost always) already
/// exists, could cost one full per-stream topic listing per topic in a `CreateTopics` batch
/// (up to 100 today). `StreamNameAlreadyExists` on the create attempt is exactly as
/// informative as a prior `get_stream` would have been - the stream exists either way - so
/// this pays one round trip in every case instead of up to two in the common one.
async fn ensure_stream(client: &IggyClient, stream_name: &str) -> Result<Identifier, BridgeError> {
    let identifier = Identifier::named(stream_name).map_err(BridgeError::Iggy)?;
    let options = StreamCreateOptions::default();
    stream_ensured(
        stream_name,
        metadata_write_on(client, || client.create_stream(stream_name, &options)).await,
    )?;
    Ok(identifier)
}

/// Whether a `create_stream` left the stream in place: it created it, another caller had, or the
/// SDK replayed a create that had already landed (`RequestAlreadyApplied`).
fn stream_ensured<T>(
    stream_name: &str,
    created: Result<T, BridgeError>,
) -> Result<(), BridgeError> {
    match created {
        Ok(_created) => {
            info!("created Iggy stream '{stream_name}'");
            Ok(())
        }
        Err(BridgeError::Iggy(
            IggyError::StreamNameAlreadyExists(_) | IggyError::RequestAlreadyApplied,
        )) => {
            debug!("Iggy stream '{stream_name}' already exists");
            Ok(())
        }
        Err(err) => Err(err),
    }
}

/// One stream's `get_topics` result, shared by every Kafka name that resolves there.
#[derive(Debug, Default)]
pub struct StreamTopicCache {
    streams: HashMap<String, StreamLoad>,
    /// The Kafka names whose Iggy topic the bridge could not resolve, with why.
    unresolved: HashMap<String, BridgeError>,
}

#[derive(Debug)]
enum StreamLoad {
    Ready(HashMap<String, TopicConfigSnapshot>),
    Failed(BridgeError),
    NotStarted,
    TimedOut,
}

/// What [`StreamTopicCache::lookup`] found for one Kafka topic name.
#[derive(Debug)]
pub enum TopicLoad<'a> {
    /// The settings of the topic, as the load of its stream read them.
    Found(&'a TopicConfigSnapshot),
    /// The stream loaded, and it holds no such topic.
    Missing,
    /// The name did not resolve, or the load of its stream failed.
    Failed(&'a BridgeError),
    /// The deadline passed before the load of its stream started, so the lookup did not call Iggy.
    NotStarted,
    /// The load of its stream ran past the deadline.
    TimedOut,
}

impl StreamTopicCache {
    /// The topic behind `kafka_topic`, loading its stream on the first name that needs it.
    ///
    /// Later names that resolve to a stream already loaded, failed, or skipped reuse that
    /// result. One `get_topics` call per distinct stream, including a stream that is missing.
    /// A stream whose first name arrives at or after `deadline` is [`TopicLoad::NotStarted`]
    /// and does not call Iggy. `api_name` is the handler in the deadline log line. A name that
    /// can name a shadow resolves by what Iggy holds now, before the deadline.
    ///
    /// # Panics
    ///
    /// Never, in practice: `stream` is inserted immediately above whenever it is not already a
    /// key, so the lookup right after always finds it.
    pub async fn lookup<'a>(
        &'a mut self,
        bridge: &IggyBridge,
        kafka_topic: &str,
        deadline: Instant,
        api_name: &str,
    ) -> TopicLoad<'a> {
        let resolved = if Instant::now() < deadline {
            bridge.names_by(kafka_topic, deadline).await
        } else {
            bridge.iggy_names(kafka_topic)
        };
        let (stream, iggy_topic) = match resolved {
            Ok(names) => (names.stream, names.topic),
            Err(error) => {
                let error = self
                    .unresolved
                    .entry(kafka_topic.to_string())
                    .or_insert(error);
                return TopicLoad::Failed(error);
            }
        };
        if !self.streams.contains_key(&stream) {
            let load = load_stream(bridge, kafka_topic, &stream, deadline, api_name).await;
            let _: Option<StreamLoad> = self.streams.insert(stream.clone(), load);
        }
        // The branch above guarantees `stream` is now a key, whether it was already cached or
        // just inserted - `None` is not a real outcome here, unlike the `StreamLoad` variants
        // below, so it is not given one of its own.
        #[expect(
            clippy::expect_used,
            reason = "the `if` above inserts `stream` whenever it is not a key, and nothing \
                      removes a key of `self.streams`"
        )]
        match self
            .streams
            .get(&stream)
            .expect("stream was just inserted, or was already present")
        {
            StreamLoad::Ready(topics) => topics
                .get(&iggy_topic)
                .map_or(TopicLoad::Missing, TopicLoad::Found),
            StreamLoad::Failed(error) => TopicLoad::Failed(error),
            StreamLoad::NotStarted => TopicLoad::NotStarted,
            StreamLoad::TimedOut => TopicLoad::TimedOut,
        }
    }
}

async fn load_stream(
    bridge: &IggyBridge,
    kafka_topic: &str,
    stream: &str,
    deadline: Instant,
    api_name: &str,
) -> StreamLoad {
    if Instant::now() >= deadline {
        warn!(
            resource = kafka_topic,
            "{api_name} deadline passed before the topic lookup"
        );
        return StreamLoad::NotStarted;
    }
    match timeout_at(deadline, bridge.topics_in_stream(stream)).await {
        Ok(Ok(topics)) => {
            // The snapshot keeps the few settings a config request reads, not the whole options
            // map of every topic in the stream, most of which no request names.
            let ready = topics
                .into_iter()
                .map(|topic| {
                    let snapshot = TopicConfigSnapshot::new(&topic.options, topic.partitions_count);
                    (topic.name, snapshot)
                })
                .collect();
            StreamLoad::Ready(ready)
        }
        Ok(Err(error)) => StreamLoad::Failed(error),
        Err(_elapsed) => {
            warn!(
                resource = kafka_topic,
                "{api_name}: this resource's bridge work exceeded the request deadline; \
                 answering retriable instead of blocking further"
            );
            StreamLoad::TimedOut
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_replayed_stream_create_that_already_landed_should_treat_the_stream_as_present() {
        assert!(stream_ensured("kafka", Ok(())).is_ok());
        let exists = IggyError::StreamNameAlreadyExists("kafka".to_string());
        assert!(stream_ensured::<()>("kafka", Err(BridgeError::Iggy(exists))).is_ok());
        let replayed = IggyError::RequestAlreadyApplied;
        assert!(stream_ensured::<()>("kafka", Err(BridgeError::Iggy(replayed))).is_ok());
        assert!(matches!(
            stream_ensured::<()>("kafka", Err(BridgeError::Timeout)),
            Err(BridgeError::Timeout)
        ));
    }

    /// `orders` of `dc-a`, in its shadow of the default stream.
    fn shadow_of_orders() -> Shadows {
        let mut shadows = Shadows::default();
        shadows.insert(
            "__shadow_dc-a_kafka".to_string(),
            "dc-a".to_string(),
            ["orders".to_string()],
        );
        shadows
    }

    fn target(stream: &str, topic: &str) -> super::super::TopicTarget {
        super::super::TopicTarget {
            stream_id: Identifier::named(stream).expect("a stream name"),
            topic_id: Identifier::named(topic).expect("a topic name"),
        }
    }

    #[test]
    fn given_a_cold_gateway_should_refuse_a_name_that_can_name_a_shadow_as_retriable() {
        let bridge = IggyBridge::offline();

        let error = bridge
            .topic_target("dc-a.orders")
            .expect_err("the shadows are not read yet");
        assert!(matches!(error, BridgeError::ShadowsLoading { .. }));
        assert!(error.is_retriable());
        assert_eq!(
            bridge.topic_target("orders").expect("no shadow takes it"),
            target("kafka", "orders")
        );
    }

    #[test]
    fn given_the_shadows_of_the_change_log_should_resolve_a_shadow_and_keep_other_local_names() {
        let bridge = IggyBridge::offline();
        bridge.shadows.show_change_log(shadow_of_orders());
        bridge.shadows.show_listing(Shadows::default());

        assert_eq!(
            bridge.topic_target("dc-a.orders").expect("a shadow"),
            target("__shadow_dc-a_kafka", "orders"),
            "a listing that the bridge user may not see all of erases nothing"
        );
        assert!(bridge.is_shadow("dc-a.orders"));
        for name in ["orders", "dc-a.orders"] {
            let target = bridge.topic_target(name).expect("a topic");
            assert_eq!(bridge.kafka_topic_of(&target).as_deref(), Some(name));
        }
        assert_eq!(
            bridge.kafka_topic_of(&target("kafka", "dc-a.orders")),
            None,
            "the shadow takes the name"
        );
        assert_eq!(
            bridge
                .topic_target("dc-a.invoices")
                .expect("no shadow takes it"),
            target("kafka", "dc-a.invoices")
        );
        assert!(!bridge.is_shadow("dc-a.invoices"));
    }
}
