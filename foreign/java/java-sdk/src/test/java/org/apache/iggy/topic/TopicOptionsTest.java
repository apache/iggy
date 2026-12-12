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

import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.serde.BytesSerializer;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicOptionsTest {

    @Test
    void shouldEmitOnlyTheKeysThatWereSet() {
        var options =
                TopicOptions.builder().durability(Durability.PERSISTED).build().entries();

        assertThat(options).containsOnlyKeys("durability", "consumer_offset_durability");
        assertThat(options.get("durability").kind()).isEqualTo(HeaderKind.String);
        assertThat(options.get("durability").toStringValue()).isEqualTo("persisted");
    }

    @Test
    void shouldEncodeEveryKeyInItsCatalogKind() {
        var options = TopicOptions.builder()
                .segmentSize(BigInteger.valueOf(134_217_728))
                .durability(Durability.REPLICATED)
                .messagesRequiredToSave(1024)
                .sizeOfMessagesRequiredToSave(BigInteger.valueOf(1_048_576))
                .preallocateSegments(true)
                .replicationFactor(3)
                .segmentMaxAge(BigInteger.valueOf(3_600_000_000L))
                .tieredStorage(false)
                .localRetentionAge(BigInteger.valueOf(21_600_000_000L))
                .localRetentionSize(BigInteger.valueOf(10_737_418_240L))
                .topicType(TopicType.GEO)
                .geoMode(GeoMode.GEO_TIERED)
                .freshUploadInterval(BigInteger.valueOf(50_000))
                .consumerOffsetUploadInterval(BigInteger.valueOf(20_000))
                .positionsPublishInterval(BigInteger.valueOf(2_000_000))
                .tombstoneGrace(BigInteger.valueOf(3_600_000_000L))
                .positionsResumeTimeout(BigInteger.valueOf(30_000_000))
                .longTermRewriteMaxInterval(BigInteger.valueOf(20_000_000))
                .readCacheSize(BigInteger.valueOf(16_777_216))
                .readAhead(BigInteger.valueOf(1_048_576))
                .build()
                .entries();

        assertThat(options)
                .containsOnlyKeys(
                        "segment_size",
                        "durability",
                        "consumer_offset_durability",
                        "messages_required_to_save",
                        "size_of_messages_required_to_save",
                        "preallocate_segments",
                        "replication_factor",
                        "segment_max_age",
                        "tiered_storage",
                        "local_retention_age",
                        "local_retention_size",
                        "topic_type",
                        "geo_mode",
                        "fresh_upload_interval",
                        "consumer_offset_upload_interval",
                        "positions_publish_interval",
                        "tombstone_grace",
                        "positions_resume_timeout",
                        "long_term_rewrite_max_interval",
                        "read_cache_size",
                        "read_ahead");
        assertThat(options.get("fresh_upload_interval")).isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(50_000)));
        assertThat(options.get("consumer_offset_upload_interval"))
                .isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(20_000)));
        assertThat(options.get("positions_publish_interval"))
                .isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(2_000_000)));
        assertThat(options.get("tombstone_grace"))
                .isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(3_600_000_000L)));
        assertThat(options.get("positions_resume_timeout"))
                .isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(30_000_000)));
        assertThat(options.get("long_term_rewrite_max_interval"))
                .isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(20_000_000)));
        assertThat(options.get("read_cache_size")).isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(16_777_216)));
        assertThat(options.get("read_ahead")).isEqualTo(HeaderValue.fromUint64(BigInteger.valueOf(1_048_576)));
        assertThat(options.get("segment_size").kind()).isEqualTo(HeaderKind.Uint64);
        assertThat(options.get("messages_required_to_save").kind()).isEqualTo(HeaderKind.Uint32);
        assertThat(options.get("size_of_messages_required_to_save").kind()).isEqualTo(HeaderKind.Uint64);
        assertThat(options.get("preallocate_segments").kind()).isEqualTo(HeaderKind.Bool);
        assertThat(options.get("replication_factor").kind()).isEqualTo(HeaderKind.Uint32);
        assertThat(options.get("replication_factor").value()).containsExactly(3, 0, 0, 0);
        assertThat(options.get("segment_max_age").kind()).isEqualTo(HeaderKind.Uint64);
        assertThat(options.get("segment_max_age").asUint64()).isEqualTo(BigInteger.valueOf(3_600_000_000L));
        assertThat(options.get("tiered_storage").kind()).isEqualTo(HeaderKind.Bool);
        assertThat(options.get("tiered_storage").asBool()).isFalse();
        assertThat(options.get("local_retention_age").kind()).isEqualTo(HeaderKind.Uint64);
        assertThat(options.get("local_retention_age").asUint64()).isEqualTo(BigInteger.valueOf(21_600_000_000L));
        assertThat(options.get("local_retention_size").kind()).isEqualTo(HeaderKind.Uint64);
        assertThat(options.get("local_retention_size").asUint64()).isEqualTo(BigInteger.valueOf(10_737_418_240L));
        assertThat(options.get("topic_type").kind()).isEqualTo(HeaderKind.String);
        assertThat(options.get("topic_type").toStringValue()).isEqualTo("geo");
        assertThat(options.get("geo_mode").kind()).isEqualTo(HeaderKind.String);
        assertThat(options.get("geo_mode").toStringValue()).isEqualTo("geo_tiered");
        // Little-endian, so the low byte of 128 MiB leads and the high bytes are zero.
        assertThat(options.get("segment_size").value()).containsExactly(0, 0, 0, 8, 0, 0, 0, 0);
    }

    @Test
    void shouldSendTheGeoLinkModeAndTheTieredStorageItFixes() {
        var options = TopicOptions.builder()
                .topicType(TopicType.GEO)
                .geoMode(GeoMode.GEO_LINK)
                .tieredStorage(true)
                .build()
                .entries();

        assertThat(options)
                .containsOnlyKeys(
                        "durability", "consumer_offset_durability", "topic_type", "geo_mode", "tiered_storage");
        assertThat(options.get("geo_mode")).isEqualTo(HeaderValue.fromString("geo_link"));
        assertThat(options.get("tiered_storage")).isEqualTo(HeaderValue.fromBool(true));
    }

    @Test
    void shouldNameEveryGeoModeAsTheServerDoes() {
        assertThat(GeoMode.values()).extracting(GeoMode::value).containsExactly("geo", "geo_tiered", "geo_link");
        for (GeoMode mode : GeoMode.values()) {
            assertThat(GeoMode.fromValue(mode.value())).contains(mode);
        }
        assertThat(GeoMode.fromValue("geo_unknown")).isEmpty();
    }

    @Test
    void shouldSendAZeroDurationOfAGeoTopicAndLeaveAnUnsetOneOut() {
        var options = TopicOptions.builder()
                .topicType(TopicType.GEO)
                .freshUploadInterval(BigInteger.ZERO)
                .positionsResumeTimeout(BigInteger.ZERO)
                .messageExpiry(BigInteger.ZERO)
                .build()
                .entries();

        // A zero expiry leaves the key to the server default, while a zero duration of a geo topic is a value.
        assertThat(options)
                .containsOnlyKeys(
                        "durability",
                        "consumer_offset_durability",
                        "topic_type",
                        "fresh_upload_interval",
                        "positions_resume_timeout");
        assertThat(options.get("fresh_upload_interval")).isEqualTo(HeaderValue.fromUint64(BigInteger.ZERO));
        assertThat(options.get("positions_resume_timeout")).isEqualTo(HeaderValue.fromUint64(BigInteger.ZERO));
    }

    @Test
    void shouldSendAZeroReadCacheSizeAndLeaveAnUnsetOneOut() {
        var options = TopicOptions.builder()
                .readAhead(BigInteger.ZERO)
                .maxTopicSize(BigInteger.ZERO)
                .build()
                .entries();

        // A zero size cap leaves the key to the server default, while a zero read cache size is a value.
        assertThat(options).containsOnlyKeys("durability", "consumer_offset_durability", "read_ahead");
        assertThat(options.get("read_ahead")).isEqualTo(HeaderValue.fromUint64(BigInteger.ZERO));
    }

    @Test
    void shouldKeepTheOrderTheKeysWereSetIn() {
        var options = TopicOptions.builder()
                .preallocateSegments(true)
                .segmentSize(BigInteger.valueOf(134_217_728))
                .durability(Durability.REPLICATED)
                .build()
                .entries();

        assertThat(options.keySet())
                .containsExactly("durability", "consumer_offset_durability", "preallocate_segments", "segment_size");
    }

    @Test
    void shouldRejectAKeyPastTheFieldBound() {
        var options = new LinkedHashMap<HeaderKey, HeaderValue>();
        // The record's canonical constructor is public and unchecked, unlike `HeaderKey.fromString`.
        options.put(
                new HeaderKey(HeaderKind.String, "k".repeat(256).getBytes(StandardCharsets.UTF_8)),
                HeaderValue.fromBool(true));

        assertThatThrownBy(() -> BytesSerializer.toBytes(options))
                .isInstanceOf(IggyInvalidArgumentException.class)
                .hasMessageContaining("length: 256 bytes, must be between 1 and 255");
    }

    @Test
    void shouldRejectAnEmptyValue() {
        var options = new LinkedHashMap<HeaderKey, HeaderValue>();
        options.put(HeaderKey.fromString("segment_size"), new HeaderValue(HeaderKind.Raw, new byte[0]));

        assertThatThrownBy(() -> BytesSerializer.toBytes(options))
                .isInstanceOf(IggyInvalidArgumentException.class)
                .hasMessageContaining("value for key 'segment_size' length: 0 bytes");
    }

    @Test
    void shouldEncodeAKeyExactlyAtTheFieldBound() {
        Map<HeaderKey, HeaderValue> options = Map.of(HeaderKey.fromString("k".repeat(255)), HeaderValue.fromBool(true));

        var encoded = BytesSerializer.toBytes(options);

        assertThat(encoded.getIntLE(1)).isEqualTo(255);
    }
}
