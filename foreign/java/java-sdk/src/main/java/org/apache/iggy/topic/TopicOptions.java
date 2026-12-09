/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.topic;

import org.apache.iggy.message.HeaderValue;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * The options a topic is created with, one typed setter per catalog key.
 *
 * <p>Every key here is fixed at create except {@code message_expiry}, {@code max_topic_size},
 * {@code local_retention_age} and {@code local_retention_size}, which a {@link TopicUpdate} may change
 * later, {@code tiered_storage}, which it may turn on, and the six durations of a geo topic,
 * {@code read_cache_size} and {@code read_ahead}, which it may set again. A key left unset is resolved by
 * the server and reported in the topic's derived options, except those durations and sizes, which stay
 * unset for each node to apply its own server setting. {@code describeOptions} enumerates what a given
 * server accepts.
 *
 * <pre>{@code
 * var options = TopicOptions.builder()
 *         .messageExpiry(BigInteger.valueOf(604_800_000_000L))
 *         .segmentSize(BigInteger.valueOf(134_217_728))
 *         .durability(Durability.PERSISTED)
 *         .build();
 * topicsClient.createTopic(streamId, "orders", 1, options);
 * }</pre>
 */
public final class TopicOptions {

    private final Map<String, HeaderValue> entries;
    private final Set<String> rawKeys;

    private TopicOptions(Map<String, HeaderValue> entries, Set<String> rawKeys) {
        this.entries = entries;
        this.rawKeys = rawKeys;
    }

    public static Map<String, HeaderValue> withDurabilityDefaults(Map<String, HeaderValue> source) {
        Map<String, HeaderValue> resolved = new LinkedHashMap<>();
        if (source != null) {
            resolved.putAll(source);
        }
        for (String key : new String[] {"durability", "consumer_offset_durability"}) {
            var value = resolved.get(key);
            if (!resolved.containsKey(key)) {
                resolved.put(key, HeaderValue.fromString(Durability.REPLICATED.value()));
            } else if (value == null
                    || value.kind() != org.apache.iggy.message.HeaderKind.String
                    || !(value.toStringValue().equals("replicated")
                            || value.toStringValue().equals("persisted"))) {
                throw new IllegalArgumentException("Invalid " + key);
            }
        }
        return resolved;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Every option this value sends, keyed by option name. A typed setting wins over a raw entry of the
     * same key. The encoder writes them in ascending key order, so the order here carries no meaning.
     */
    public Map<String, HeaderValue> entries() {
        return entries;
    }

    /** Raw entries print by name only, because this build cannot tell which newer keys are secret. */
    @Override
    public String toString() {
        Map<String, HeaderValue> typed = new LinkedHashMap<>(entries);
        typed.keySet().removeAll(rawKeys);
        return "TopicOptions[options=" + typed + ", raw=" + rawKeys + "]";
    }

    public static final class Builder {

        private final Map<String, HeaderValue> typed = new LinkedHashMap<>();
        private final Map<String, HeaderValue> raw = new LinkedHashMap<>();

        private Builder() {
            durability(Durability.REPLICATED);
            consumerOffsetDurability(Durability.REPLICATED);
        }

        /** The stored compression label. The server never applies it to messages. */
        public Builder compressionAlgorithm(CompressionAlgorithm algorithm) {
            return set(
                    TopicOptionKey.COMPRESSION_ALGORITHM,
                    HeaderValue.fromString(TopicSettings.compressionName(algorithm)));
        }

        /**
         * Message expiry in microseconds, {@code 2^64 - 1} meaning never. Zero leaves the key to the server
         * default.
         */
        public Builder messageExpiry(BigInteger micros) {
            return setUnlessZero(TopicOptionKey.MESSAGE_EXPIRY, micros);
        }

        /**
         * Topic size cap in bytes, {@code 2^64 - 1} meaning unlimited. Zero leaves the key to the server
         * default.
         */
        public Builder maxTopicSize(BigInteger bytes) {
            return setUnlessZero(TopicOptionKey.MAX_TOPIC_SIZE, bytes);
        }

        /** Per-topic segment size in bytes: a 512-byte multiple within the server's bounds. */
        public Builder segmentSize(BigInteger bytes) {
            return set(TopicOptionKey.SEGMENT_SIZE, HeaderValue.fromUint64(bytes));
        }

        /** Message completion policy, independently defaulting to replicated. */
        public Builder durability(Durability durability) {
            return set(TopicOptionKey.DURABILITY, HeaderValue.fromString(durability.value()));
        }

        public Builder consumerOffsetDurability(Durability durability) {
            return set(TopicOptionKey.CONSUMER_OFFSET_DURABILITY, HeaderValue.fromString(durability.value()));
        }

        /** Whether the partition set may change after create. */
        public Builder partitionResizePolicy(PartitionResizePolicy policy) {
            return set(TopicOptionKey.PARTITION_RESIZE_POLICY, HeaderValue.fromString(policy.value()));
        }

        /** Flush the journal once it holds this many messages. Must be non-zero. */
        public Builder messagesRequiredToSave(long messages) {
            return set(TopicOptionKey.MESSAGES_REQUIRED_TO_SAVE, HeaderValue.fromUint32(messages));
        }

        /** Flush the journal once it holds this many bytes. */
        public Builder sizeOfMessagesRequiredToSave(BigInteger bytes) {
            return set(TopicOptionKey.SIZE_OF_MESSAGES_REQUIRED_TO_SAVE, HeaderValue.fromUint64(bytes));
        }

        /**
         * Reserve each segment's bytes up front where the filesystem supports it.
         *
         * <p>The reservation is real disk and runs inline on the owning shard, so the server caps
         * {@code segment_size * partitions_count} at admission.
         */
        public Builder preallocateSegments(boolean enabled) {
            return set(TopicOptionKey.PREALLOCATE_SEGMENTS, HeaderValue.fromBool(enabled));
        }

        /**
         * Number of nodes that store each partition, 1 to 32 and at most the cluster's node count. Left unset,
         * the server's {@code [cluster] default_replication_factor} applies: every node unless an operator set a
         * number.
         *
         * <p>Two replicas keep two copies but stop accepting writes while either node is down, like Kafka with
         * {@code min.insync.replicas=2}. The server refuses an out-of-range value with
         * {@code INVALID_REPLICATION_FACTOR}.
         */
        public Builder replicationFactor(long replicas) {
            return set(TopicOptionKey.REPLICATION_FACTOR, HeaderValue.fromUint32(replicas));
        }

        /**
         * Segment age roll in microseconds, {@code 2^64 - 1} meaning never: a batch stamped this long after the
         * active segment's first batch starts the next segment. Zero leaves the key to the server default.
         *
         * <p>The server refuses less than ten minutes, and any age together with {@code preallocate_segments}.
         */
        public Builder segmentMaxAge(BigInteger micros) {
            return setUnlessZero(TopicOptionKey.SEGMENT_MAX_AGE, micros);
        }

        /**
         * Move sealed segments to the object store and keep only the local retention on disk. An update can
         * turn it on later and never off, because the removed local segments cannot come back.
         *
         * <p>Needs an object store on every node of the cluster: while one is not ready, the server refuses
         * {@code true} with {@code FEATURE_UNAVAILABLE}.
         */
        public Builder tieredStorage(boolean enabled) {
            return set(TopicOptionKey.TIERED_STORAGE, HeaderValue.fromBool(enabled));
        }

        /**
         * How long a tiered topic keeps an uploaded segment on local disk in microseconds, {@code 2^64 - 1}
         * meaning never removed. Zero leaves the key to the server default.
         *
         * <p>The server refuses a value above a finite {@code message_expiry}. No effect without
         * {@code tiered_storage}.
         */
        public Builder localRetentionAge(BigInteger micros) {
            return setUnlessZero(TopicOptionKey.LOCAL_RETENTION_AGE, micros);
        }

        /**
         * Topic-wide cap in bytes on the uploaded segments a tiered topic keeps on local disk, {@code 2^64 - 1}
         * meaning unlimited. Zero leaves the key to the server default.
         *
         * <p>The server refuses a value above a finite {@code max_topic_size}. No effect without
         * {@code tiered_storage}.
         */
        public Builder localRetentionSize(BigInteger bytes) {
            return setUnlessZero(TopicOptionKey.LOCAL_RETENTION_SIZE, bytes);
        }

        /**
         * Normal or geo, fixed at create. Left unset, the topic is normal.
         *
         * <p>A geo topic needs an object store on every node of the cluster: while one is not ready, the
         * server refuses {@link TopicType#GEO} with {@code FEATURE_UNAVAILABLE}. A geo topic refuses an
         * encrypted stream and a {@code tiered_storage} other than what its mode fixes, keeps its name and
         * options, and can add partitions but never delete one.
         */
        public Builder topicType(TopicType type) {
            return set(TopicOptionKey.TOPIC_TYPE, HeaderValue.fromString(type.value()));
        }

        /**
         * How a geo topic writes its messages. Left unset, a geo topic uses {@link GeoMode#GEO}.
         *
         * <p>{@link GeoMode#GEO} uploads a batch to the object store before it commits. {@link GeoMode#GEO_TIERED}
         * replicates it first and writes it to the object store later. {@link GeoMode#GEO_LINK}
         * replicates it first and tiers sealed segments into the cluster's own store later, and the other
         * datacenters pull the committed messages over a link between the clusters. It needs a cluster with a
         * {@code [geo] origin}.
         *
         * <p>A {@link GeoMode#GEO_LINK} topic has {@code tiered_storage} fixed to {@code true} and both
         * durability keys fixed to {@code persisted}: the server refuses {@code tieredStorage(false)} with
         * {@code INVALID_OPTION_VALUE} and ignores the durability a create asks for. The other modes fix
         * {@code tiered_storage} to {@code false}.
         *
         * <p>A topic update switches a geo topic between {@link GeoMode#GEO} and {@link GeoMode#GEO_TIERED}, into
         * {@link GeoMode#GEO} only with both durability keys {@code persisted}. Every other change of mode is
         * refused with {@code INVALID_OPTION_VALUE}. A normal topic has no mode, so the server refuses one there
         * with {@code INVALID_OPTION_VALUE}.
         */
        public Builder geoMode(GeoMode mode) {
            return set(TopicOptionKey.GEO_MODE, HeaderValue.fromString(mode.value()));
        }

        /**
         * The longest time a send waits for the upload of its fresh object to start, in microseconds, at most ten
         * seconds. Zero uploads as soon as an upload slot is free. Overrides the server's
         * {@code [tiered_storage] fresh_upload_interval}.
         *
         * <p>This and the five durations below are only on a geo topic: the server refuses them on a normal
         * topic with {@code INVALID_OPTION_VALUE}. Zero is a value for them and is sent, unlike a zero
         * {@code message_expiry}. Left unset, each node applies its own server setting of the same name.
         */
        public Builder freshUploadInterval(BigInteger micros) {
            return set(TopicOptionKey.FRESH_UPLOAD_INTERVAL, HeaderValue.fromUint64(micros));
        }

        /**
         * The shortest time between two uploads of the positions that the offsets its consumer groups store
         * themselves wait for, in microseconds, at most one second. Zero answers such a store at its local commit.
         * Overrides the server's {@code [geo] consumer_offset_upload_interval}.
         */
        public Builder consumerOffsetUploadInterval(BigInteger micros) {
            return set(TopicOptionKey.CONSUMER_OFFSET_UPLOAD_INTERVAL, HeaderValue.fromUint64(micros));
        }

        /**
         * How often a node uploads the changed positions of the topic's consumer groups, in microseconds, more
         * than zero. Overrides the server's {@code [geo] positions_publish_interval}.
         */
        public Builder positionsPublishInterval(BigInteger micros) {
            return set(TopicOptionKey.POSITIONS_PUBLISH_INTERVAL, HeaderValue.fromUint64(micros));
        }

        /**
         * How long the tombstone and the objects of the deleted topic stay in the object store, in microseconds,
         * more than zero. Overrides the server's {@code [geo] tombstone_grace}.
         */
        public Builder tombstoneGrace(BigInteger micros) {
            return set(TopicOptionKey.TOMBSTONE_GRACE, HeaderValue.fromUint64(micros));
        }

        /**
         * How long, after a node starts, the group polls of the topic's partitions wait for the positions of the
         * geo peers, in microseconds. Zero does not wait. Overrides the server's
         * {@code [geo] positions_resume_timeout}.
         */
        public Builder positionsResumeTimeout(BigInteger micros) {
            return set(TopicOptionKey.POSITIONS_RESUME_TIMEOUT, HeaderValue.fromUint64(micros));
        }

        /**
         * The longest wait between two rewrites of a partition's committed messages into long-term segments, in
         * microseconds, at least one second. Overrides the server's {@code [geo] long_term_rewrite_max_interval}.
         */
        public Builder longTermRewriteMaxInterval(BigInteger micros) {
            return set(TopicOptionKey.LONG_TERM_REWRITE_MAX_INTERVAL, HeaderValue.fromUint64(micros));
        }

        /**
         * The memory in bytes that each node keeps for what the topic's reads fetch from the object store,
         * divided between its partitions. A partition's share is a limit within the read cache of its shard,
         * not a reservation. Zero keeps nothing that they fetch, any other value is at least 512 KiB. Overrides
         * the server's {@code [tiered_storage] read_cache_size}.
         *
         * <p>This and {@link #readAhead} are on a normal or a geo topic. Zero is a value for them and is sent,
         * unlike a zero {@code max_topic_size}. Left unset, each node applies its own server setting of the
         * same name.
         */
        public Builder readCacheSize(BigInteger bytes) {
            return set(TopicOptionKey.READ_CACHE_SIZE, HeaderValue.fromUint64(bytes));
        }

        /**
         * The most bytes that readahead fetches from the object store in front of a sequential reader of the
         * topic. Zero turns readahead off, any other value is at least 128 KiB. With a nonzero
         * {@link #readCacheSize}, the server refuses more than one eighth of it. Overrides the server's
         * {@code [tiered_storage] read_ahead}.
         */
        public Builder readAhead(BigInteger bytes) {
            return set(TopicOptionKey.READ_AHEAD, HeaderValue.fromUint64(bytes));
        }

        /** An option this build has no setter for. A typed setter wins on collision. */
        public Builder raw(String key, HeaderValue value) {
            raw.put(key, value);
            return this;
        }

        public TopicOptions build() {
            Map<String, HeaderValue> entries = new LinkedHashMap<>(raw);
            entries.putAll(typed);
            Set<String> rawKeys = new LinkedHashSet<>(raw.keySet());
            rawKeys.removeAll(typed.keySet());
            return new TopicOptions(Collections.unmodifiableMap(entries), Collections.unmodifiableSet(rawKeys));
        }

        private Builder set(TopicOptionKey key, HeaderValue value) {
            typed.put(key.value(), value);
            return this;
        }

        private Builder setUnlessZero(TopicOptionKey key, BigInteger value) {
            if (value.signum() == 0) {
                typed.remove(key.value());
                return this;
            }
            return set(key, HeaderValue.fromUint64(value));
        }
    }
}
