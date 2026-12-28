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

package org.apache.iggy.serde;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.cluster.ClusterUid;
import org.apache.iggy.cluster.TransportEndpoints;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.stream.EncryptionKeySource;
import org.apache.iggy.system.CacheMetricsKey;
import org.apache.iggy.topic.GeoMode;
import org.apache.iggy.topic.TopicType;
import org.apache.iggy.user.UserStatus;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.apache.iggy.serde.BytesDeserializer.readClientInfo;
import static org.apache.iggy.serde.BytesDeserializer.readClientInfoDetails;
import static org.apache.iggy.serde.BytesDeserializer.readClusterIdentity;
import static org.apache.iggy.serde.BytesDeserializer.readClusterMetadata;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerGroup;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerGroupAssignment;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerGroupDetails;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerGroupInfo;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerGroupMember;
import static org.apache.iggy.serde.BytesDeserializer.readConsumerOffsetInfo;
import static org.apache.iggy.serde.BytesDeserializer.readFetchedMessages;
import static org.apache.iggy.serde.BytesDeserializer.readGlobalPermissions;
import static org.apache.iggy.serde.BytesDeserializer.readPartition;
import static org.apache.iggy.serde.BytesDeserializer.readPermissions;
import static org.apache.iggy.serde.BytesDeserializer.readPersonalAccessTokenInfo;
import static org.apache.iggy.serde.BytesDeserializer.readRawPersonalAccessToken;
import static org.apache.iggy.serde.BytesDeserializer.readSendMessagesResponse;
import static org.apache.iggy.serde.BytesDeserializer.readStats;
import static org.apache.iggy.serde.BytesDeserializer.readStreamBase;
import static org.apache.iggy.serde.BytesDeserializer.readStreamDetails;
import static org.apache.iggy.serde.BytesDeserializer.readStreamPermissions;
import static org.apache.iggy.serde.BytesDeserializer.readTopic;
import static org.apache.iggy.serde.BytesDeserializer.readTopicDetails;
import static org.apache.iggy.serde.BytesDeserializer.readTopicPermissions;
import static org.apache.iggy.serde.BytesDeserializer.readU64AsBigInteger;
import static org.apache.iggy.serde.BytesDeserializer.readUserInfo;
import static org.apache.iggy.serde.BytesDeserializer.readUserInfoDetails;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

class BytesDeserializerTest {

    // Helper methods for writing test data
    private static void writeU64(ByteBuf buffer, BigInteger value) {
        byte[] bytes = value.toByteArray();
        ArrayUtils.reverse(bytes);
        buffer.writeBytes(bytes, 0, Math.min(8, bytes.length));
        if (bytes.length < 8) {
            buffer.writeZero(8 - bytes.length);
        }
    }

    private static void writeTopicData(ByteBuf buffer) {
        writeTopicData(buffer, 4);
    }

    private static void writeTopicData(ByteBuf buffer, int partitionsCount) {
        writeTopicData(
                buffer,
                partitionsCount,
                Map.of(HeaderKey.fromString("max_topic_size"), HeaderValue.fromUint64(BigInteger.TEN)),
                Map.of(HeaderKey.fromString("segment_size"), HeaderValue.fromString("1 GiB")));
    }

    private static void writeTopicData(
            ByteBuf buffer,
            int partitionsCount,
            Map<HeaderKey, HeaderValue> options,
            Map<HeaderKey, HeaderValue> derivedOptions) {
        buffer.writeIntLE(10); // topic ID
        writeU64(buffer, BigInteger.valueOf(1000)); // created at
        buffer.writeIntLE(partitionsCount);
        writeU64(buffer, BigInteger.valueOf(500)); // size
        writeU64(buffer, BigInteger.valueOf(50)); // messages count
        buffer.writeByte(4); // name length
        buffer.writeBytes("test".getBytes());
        writeOptionsBlock(buffer, options);
        writeOptionsBlock(buffer, derivedOptions);
    }

    private static void writeTopicDataWithUnknownOptionKind(ByteBuf buffer) {
        buffer.writeIntLE(10);
        writeU64(buffer, BigInteger.valueOf(1000));
        buffer.writeIntLE(4);
        writeU64(buffer, BigInteger.valueOf(500));
        writeU64(buffer, BigInteger.valueOf(50));
        buffer.writeByte(4);
        buffer.writeBytes("test".getBytes());

        ByteBuf options = Unpooled.buffer();
        var known = BytesSerializer.toBytes(
                Map.of(HeaderKey.fromString("max_topic_size"), HeaderValue.fromUint64(BigInteger.TEN)));
        options.writeBytes(known);
        // Hand-rolled entry: a string key with a value kind no `HeaderKind` names.
        options.writeByte(HeaderKind.String.asCode());
        options.writeIntLE("from_the_future".length());
        options.writeBytes("from_the_future".getBytes());
        options.writeByte(200);
        options.writeIntLE(2);
        options.writeBytes(new byte[] {1, 2});
        buffer.writeIntLE(options.readableBytes());
        buffer.writeBytes(options);

        writeOptionsBlock(buffer, Map.of());
    }

    private static void writeOptionsBlock(ByteBuf buffer, Map<HeaderKey, HeaderValue> options) {
        var optionsTlv = BytesSerializer.toBytes(options);
        buffer.writeIntLE(optionsTlv.readableBytes());
        buffer.writeBytes(optionsTlv);
    }

    private static void writePartitionData(ByteBuf buffer) {
        writePartitionData(buffer, 1, List.of(), List.of());
    }

    private static void writePartitionData(
            ByteBuf buffer, int partitionId, List<Integer> members, List<Integer> inSyncMembers) {
        buffer.writeIntLE(partitionId);
        writeU64(buffer, BigInteger.valueOf(1000)); // created at
        buffer.writeIntLE(5); // segments count
        writeU64(buffer, BigInteger.valueOf(99)); // current offset
        writeU64(buffer, BigInteger.valueOf(200)); // size
        writeU64(buffer, BigInteger.valueOf(20)); // messages count
        buffer.writeZero(24);
        buffer.writeByte(members.size());
        members.forEach(buffer::writeByte);
        buffer.writeByte(inSyncMembers.size());
        inSyncMembers.forEach(buffer::writeByte);
    }

    @Nested
    class U64 {

        @Test
        void shouldDeserializeMaxValue() {
            // given
            long maxLong = 0xFFFF_FFFF_FFFF_FFFFL;
            ByteBuf buffer = Unpooled.copyLong(maxLong);
            var expectedMaxU64 = new BigInteger(Long.toUnsignedString(maxLong));

            // when
            BigInteger result = readU64AsBigInteger(buffer);

            // then
            assertThat(result).isEqualTo(expectedMaxU64);
        }

        @Test
        void shouldDeserializeZero() {
            // given
            ByteBuf buffer = Unpooled.buffer(8);
            buffer.writeZero(8);

            // when
            BigInteger result = readU64AsBigInteger(buffer);

            // then
            assertThat(result).isEqualTo(BigInteger.ZERO);
        }

        @Test
        void shouldDeserializeArbitraryValue() {
            // given
            byte[] bytes = HexFormat.of().parseHex("8000000000000000");
            var expected = new BigInteger(1, bytes);
            ArrayUtils.reverse(bytes);
            ByteBuf buffer = Unpooled.wrappedBuffer(bytes);

            // when
            BigInteger result = readU64AsBigInteger(buffer);

            // then
            assertThat(result).isEqualTo(expected);
        }
    }

    @Nested
    class StreamDeserialization {

        @Test
        void shouldDeserializeStreamBase() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1); // stream ID
            writeU64(buffer, BigInteger.valueOf(1000)); // createdAt
            buffer.writeIntLE(2); // topics count
            writeU64(buffer, BigInteger.valueOf(5000)); // size
            writeU64(buffer, BigInteger.valueOf(100)); // messages count
            buffer.writeByte(11); // name length
            buffer.writeBytes("test-stream".getBytes(StandardCharsets.UTF_8));
            writeOptionsBlock(buffer, Map.of());
            writeOptionsBlock(
                    buffer, Map.of(HeaderKey.fromString("encryption_key_source"), HeaderValue.fromString("server")));

            // when
            var stream = readStreamBase(buffer);

            // then
            assertThat(stream.id()).isEqualTo(1L);
            assertThat(stream.createdAt()).isEqualTo(BigInteger.valueOf(1000));
            assertThat(stream.topicsCount()).isEqualTo(2L);
            assertThat(stream.name()).isEqualTo("test-stream");
            assertThat(stream.options()).isEmpty();
            assertThat(stream.encryptionKeySource()).contains(EncryptionKeySource.SERVER);
        }

        @Test
        void shouldDeserializeStreamDetails() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            // Write stream base
            buffer.writeIntLE(1); // stream ID
            writeU64(buffer, BigInteger.valueOf(1000));
            buffer.writeIntLE(1); // topics count
            writeU64(buffer, BigInteger.valueOf(5000));
            writeU64(buffer, BigInteger.valueOf(100));
            buffer.writeByte(6);
            buffer.writeBytes("stream".getBytes());
            writeOptionsBlock(buffer, Map.of());
            writeOptionsBlock(buffer, Map.of());
            // Write one topic
            writeTopicData(buffer);

            // when
            var streamDetails = readStreamDetails(buffer);

            // then
            assertThat(streamDetails.id()).isEqualTo(1L);
            assertThat(streamDetails.topics()).hasSize(1);
        }
    }

    @Nested
    class TopicDeserialization {

        @Test
        void shouldDeserializeTopic() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(buffer);

            // when
            var topic = readTopic(buffer);

            // then
            assertThat(topic.id()).isEqualTo(10L);
            assertThat(topic.name()).isEqualTo("test");
            assertThat(topic.partitionsCount()).isEqualTo(4L);
            assertThat(topic.options()).containsOnlyKeys("max_topic_size");
            assertThat(topic.options().get("max_topic_size").kind()).isEqualTo(HeaderKind.Uint64);
            assertThat(topic.derivedOptions()).containsOnlyKeys("segment_size");
            assertThat(new String(topic.derivedOptions().get("segment_size").value()))
                    .isEqualTo("1 GiB");
        }

        @Test
        void shouldKeepReadableOptionsWhenOneValueKindIsUnknown() {
            // The wire contract forwards value kinds a client build has no name
            // for, so one of them must not cost the whole response.
            ByteBuf buffer = Unpooled.buffer();
            writeTopicDataWithUnknownOptionKind(buffer);

            var topic = readTopic(buffer);

            assertThat(topic.options()).containsOnlyKeys("max_topic_size");
        }

        @Test
        void shouldReadTheTypeAndModeOfAGeoTopic() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(
                    buffer,
                    1,
                    Map.of(HeaderKey.fromString("topic_type"), HeaderValue.fromString("geo")),
                    Map.of(HeaderKey.fromString("geo_mode"), HeaderValue.fromString("geo_tiered")));
            writePartitionData(buffer);
            ByteBuf topicOnly = buffer.copy();

            var topic = readTopic(topicOnly);
            var topicDetails = readTopicDetails(buffer);

            assertThat(topic.topicType()).contains(TopicType.GEO);
            assertThat(topic.geoMode()).contains(GeoMode.GEO_TIERED);
            assertThat(topicDetails.topicType()).contains(TopicType.GEO);
            assertThat(topicDetails.geoMode()).contains(GeoMode.GEO_TIERED);
        }

        @Test
        void shouldReadAGeoLinkTopicWithTheOptionsItsModeFixes() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(
                    buffer,
                    1,
                    Map.of(
                            HeaderKey.fromString("topic_type"), HeaderValue.fromString("geo"),
                            HeaderKey.fromString("geo_mode"), HeaderValue.fromString("geo_link")),
                    Map.of(
                            HeaderKey.fromString("tiered_storage"), HeaderValue.fromBool(true),
                            HeaderKey.fromString("durability"), HeaderValue.fromString("persisted")));
            writePartitionData(buffer);
            ByteBuf topicOnly = buffer.copy();

            var topic = readTopic(topicOnly);
            var topicDetails = readTopicDetails(buffer);

            assertThat(topic.topicType()).contains(TopicType.GEO);
            assertThat(topic.geoMode()).contains(GeoMode.GEO_LINK);
            assertThat(topic.tieredStorage()).contains(true);
            assertThat(topicDetails.geoMode()).contains(GeoMode.GEO_LINK);
            assertThat(topicDetails.tieredStorage()).contains(true);
        }

        @Test
        void shouldReadNoGeoModeOnANormalTopic() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(
                    buffer, 4, Map.of(), Map.of(HeaderKey.fromString("topic_type"), HeaderValue.fromString("normal")));

            var topic = readTopic(buffer);

            assertThat(topic.topicType()).contains(TopicType.NORMAL);
            assertThat(topic.geoMode()).isEmpty();
        }

        @Test
        void shouldReadTheDurationsAGeoTopicSetsAndNoneItLeavesUnset() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(
                    buffer,
                    1,
                    Map.of(
                            HeaderKey.fromString("topic_type"),
                            HeaderValue.fromString("geo"),
                            HeaderKey.fromString("consumer_offset_upload_interval"),
                            HeaderValue.fromUint64(BigInteger.ZERO),
                            HeaderKey.fromString("tombstone_grace"),
                            HeaderValue.fromUint64(BigInteger.valueOf(3_600_000_000L))),
                    Map.of(HeaderKey.fromString("geo_mode"), HeaderValue.fromString("geo")));
            writePartitionData(buffer);
            ByteBuf topicOnly = buffer.copy();

            var topic = readTopic(topicOnly);
            var topicDetails = readTopicDetails(buffer);

            assertThat(topic.consumerOffsetUploadInterval()).contains(BigInteger.ZERO);
            assertThat(topic.tombstoneGrace()).contains(BigInteger.valueOf(3_600_000_000L));
            assertThat(topic.freshUploadInterval()).isEmpty();
            assertThat(topic.positionsPublishInterval()).isEmpty();
            assertThat(topic.positionsResumeTimeout()).isEmpty();
            assertThat(topic.longTermRewriteMaxInterval()).isEmpty();
            assertThat(topicDetails.consumerOffsetUploadInterval()).contains(BigInteger.ZERO);
            assertThat(topicDetails.tombstoneGrace()).contains(BigInteger.valueOf(3_600_000_000L));
            assertThat(topicDetails.freshUploadInterval()).isEmpty();
            assertThat(topicDetails.positionsPublishInterval()).isEmpty();
            assertThat(topicDetails.positionsResumeTimeout()).isEmpty();
            assertThat(topicDetails.longTermRewriteMaxInterval()).isEmpty();
        }

        @Test
        void shouldReadTheReadCacheSizesATopicSetsAndNoneItLeavesUnset() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(
                    buffer,
                    1,
                    Map.of(
                            HeaderKey.fromString("read_cache_size"),
                            HeaderValue.fromUint64(BigInteger.ZERO),
                            HeaderKey.fromString("read_ahead"),
                            HeaderValue.fromUint64(BigInteger.valueOf(2_097_152L))),
                    Map.of(HeaderKey.fromString("topic_type"), HeaderValue.fromString("normal")));
            writePartitionData(buffer);
            ByteBuf topicOnly = buffer.copy();
            ByteBuf unset = Unpooled.buffer();
            writeTopicData(
                    unset, 1, Map.of(), Map.of(HeaderKey.fromString("topic_type"), HeaderValue.fromString("normal")));

            var topic = readTopic(topicOnly);
            var topicDetails = readTopicDetails(buffer);
            var topicWithoutSizes = readTopic(unset);

            assertThat(topic.readCacheSize()).contains(BigInteger.ZERO);
            assertThat(topic.readAhead()).contains(BigInteger.valueOf(2_097_152L));
            assertThat(topicDetails.readCacheSize()).contains(BigInteger.ZERO);
            assertThat(topicDetails.readAhead()).contains(BigInteger.valueOf(2_097_152L));
            assertThat(topicWithoutSizes.readCacheSize()).isEmpty();
            assertThat(topicWithoutSizes.readAhead()).isEmpty();
        }

        @Test
        void shouldDeserializeTopicDetails() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(buffer, 1);
            writePartitionData(buffer);

            // when
            var topicDetails = readTopicDetails(buffer);

            // then
            assertThat(topicDetails.id()).isEqualTo(10L);
            assertThat(topicDetails.partitions()).hasSize(1);
        }

        @Test
        void shouldAdvanceByEachPartitionsEncodedLength() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(buffer, 3);
            buffer.writeBytes(HexFormat.of().parseHex(PartitionDeserialization.PINNED_PARTITION));
            writePartitionData(buffer, 2, List.of(), List.of());
            writePartitionData(buffer, 3, List.of(0, 1, 2), List.of(0));

            var topicDetails = readTopicDetails(buffer);

            assertThat(topicDetails.partitions())
                    .extracting(Partition::id, Partition::members, Partition::inSyncMembers)
                    .containsExactly(
                            tuple(1L, List.of(1, 3, 4), List.of(1, 4)),
                            tuple(2L, List.of(), List.of()),
                            tuple(3L, List.of(0, 1, 2), List.of(0)));
            assertThat(topicDetails.partitions())
                    .extracting(Partition::segmentsCount)
                    .containsExactly(2L, 5L, 5L);
            assertThat(buffer.readableBytes()).isZero();
        }

        @Test
        void shouldRejectPartitionsCountBeyondPayload() {
            ByteBuf buffer = Unpooled.buffer();
            writeTopicData(buffer, 2);
            buffer.writeBytes(HexFormat.of().parseHex(PartitionDeserialization.PINNED_PARTITION));

            assertThatThrownBy(() -> readTopicDetails(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("Topic partitions count 2");
        }
    }

    @Nested
    class PartitionDeserialization {
        // The pinned bytes of the Rust encoder's sample partition: id 1, context (23, 0, 101), members [1, 3, 4]
        // and in-sync members [1, 4].
        static final String PINNED_PARTITION =
                "01000000004cf1238e0100000200000063000000000000000004000000000000640000000000000017000000000000000000"
                        + "000000000000650000000000000003010304020104";
        static final String EMPTY_LISTS_PARTITION =
                "01000000004cf1238e0100000200000063000000000000000004000000000000640000000000000017000000000000000000"
                        + "00000000000065000000000000000000";

        @Test
        void shouldDeserializePartition() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writePartitionData(buffer);

            // when
            var partition = readPartition(buffer);

            // then
            assertThat(partition.id()).isEqualTo(1L);
            assertThat(partition.segmentsCount()).isEqualTo(5L);
            assertThat(partition.currentOffset()).isEqualTo(BigInteger.valueOf(99));
        }

        @Test
        void shouldDecodeThePinnedPartition() {
            byte[] pinned = HexFormat.of().parseHex(PINNED_PARTITION);
            ByteBuf buffer = Unpooled.wrappedBuffer(pinned);

            var partition = readPartition(buffer);

            assertThat(pinned).hasSize(71);
            assertThat(buffer.readableBytes()).isZero();
            assertThat(partition.id()).isEqualTo(1L);
            assertThat(partition.createdAt()).isEqualTo(BigInteger.valueOf(1_710_000_000_000L));
            assertThat(partition.segmentsCount()).isEqualTo(2L);
            assertThat(partition.currentOffset()).isEqualTo(BigInteger.valueOf(99));
            assertThat(partition.size()).isEqualTo("1024");
            assertThat(partition.messagesCount()).isEqualTo(BigInteger.valueOf(100));
            assertThat(partition.context())
                    .isEqualTo(new PartitionContext(BigInteger.valueOf(23), BigInteger.ZERO, BigInteger.valueOf(101)));
            assertThat(partition.members()).containsExactly(1, 3, 4);
            assertThat(partition.inSyncMembers()).containsExactly(1, 4);
        }

        @Test
        void shouldDecodeEmptyNodeListsFromOneCountByteEach() {
            byte[] empty = HexFormat.of().parseHex(EMPTY_LISTS_PARTITION);
            ByteBuf buffer = Unpooled.wrappedBuffer(empty);

            var partition = readPartition(buffer);

            assertThat(empty).hasSize(66);
            assertThat(buffer.readableBytes()).isZero();
            assertThat(partition.messagesCount()).isEqualTo(BigInteger.valueOf(100));
            assertThat(partition.members()).isEmpty();
            assertThat(partition.inSyncMembers()).isEmpty();
        }

        @Test
        void shouldDecodeNodeIdsAboveSignedByteRange() {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeBytes(HexFormat.of().parseHex(EMPTY_LISTS_PARTITION), 0, 64);
            buffer.writeByte(1).writeByte(200);
            buffer.writeByte(1).writeByte(255);

            var partition = readPartition(buffer);

            assertThat(partition.members()).containsExactly(200);
            assertThat(partition.inSyncMembers()).containsExactly(255);
        }

        @Test
        void shouldRejectTruncatedPartitions() {
            byte[] pinned = HexFormat.of().parseHex(PINNED_PARTITION);
            // Cut inside the counters, inside members, before the in-sync count and inside the in-sync list.
            for (int length : new int[] {40, 66, 68, 69, 70}) {
                ByteBuf buffer = Unpooled.wrappedBuffer(pinned, 0, length);

                assertThatThrownBy(() -> readPartition(buffer))
                        .as("partition cut at %d bytes", length)
                        .isInstanceOf(IggyMalformedResponseException.class);
            }
        }
    }

    @Nested
    class ConsumerGroupDeserialization {

        @Test
        void shouldDeserializeConsumerGroup() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1); // group ID
            buffer.writeIntLE(3); // partitions count
            buffer.writeIntLE(2); // members count
            buffer.writeByte(5); // name length
            buffer.writeBytes("group".getBytes());

            // when
            var group = readConsumerGroup(buffer);

            // then
            assertThat(group.id()).isEqualTo(1L);
            assertThat(group.name()).isEqualTo("group");
            assertThat(group.partitionsCount()).isEqualTo(3L);
            assertThat(group.membersCount()).isEqualTo(2L);
        }

        @Test
        void shouldDeserializeConsumerGroupMember() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(42); // member ID
            buffer.writeIntLE(2); // partitions count
            buffer.writeIntLE(1); // partition ID 1
            buffer.writeIntLE(2); // partition ID 2

            // when
            var member = readConsumerGroupMember(buffer);

            // then
            assertThat(member.id()).isEqualTo(42L);
            assertThat(member.partitionsCount()).isEqualTo(2L);
            assertThat(member.partitions()).containsExactly(1L, 2L);
        }

        @Test
        void shouldDeserializeConsumerGroupDetails() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            // Write consumer group
            buffer.writeIntLE(1);
            buffer.writeIntLE(1);
            buffer.writeIntLE(1);
            buffer.writeByte(2);
            buffer.writeBytes("cg".getBytes());
            // Write one member
            buffer.writeIntLE(10);
            buffer.writeIntLE(0); // no partitions

            // when
            var details = readConsumerGroupDetails(buffer);

            // then
            assertThat(details.id()).isEqualTo(1L);
            assertThat(details.members()).hasSize(1);
        }
    }

    @Nested
    class ConsumerGroupAssignmentDeserialization {

        @Test
        void shouldDeserializeAssignment() {
            // given — [generation:8][partitions_count:4][partition_id:4]*
            ByteBuf buffer = Unpooled.buffer();
            writeU64(buffer, BigInteger.valueOf(7)); // generation
            buffer.writeIntLE(3); // partitions count
            buffer.writeIntLE(0);
            buffer.writeIntLE(1);
            buffer.writeIntLE(2);

            // when
            var assignment = readConsumerGroupAssignment(buffer);

            // then
            assertThat(assignment.generation()).isEqualTo(7L);
            assertThat(assignment.partitions()).containsExactly(0L, 1L, 2L);
            assertThat(buffer.isReadable()).isFalse();
        }

        @Test
        void shouldDeserializeMemberWithoutPartitions() {
            // given — distinct from an empty body, which means "not a member"
            ByteBuf buffer = Unpooled.buffer();
            writeU64(buffer, BigInteger.valueOf(2)); // generation
            buffer.writeIntLE(0); // partitions count

            // when
            var assignment = readConsumerGroupAssignment(buffer);

            // then
            assertThat(assignment.generation()).isEqualTo(2L);
            assertThat(assignment.partitions()).isEmpty();
        }

        @Test
        void shouldRejectPartitionCountLargerThanPayload() {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeLongLE(2);
            buffer.writeIntLE(Integer.MAX_VALUE);

            assertThatThrownBy(() -> readConsumerGroupAssignment(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("partitions count");
        }
    }

    @Nested
    class FetchedMessagesDeserialization {
        // The golden reply of the contract, made by the Rust encoder: partition 1 serves the message "hello" at offset
        // 41 under the context (3, 9, 12), and partition 2 answers NOT_PRIMARY.
        private static final String GOLDEN_REPLY =
                "020000000100000000000000290000000000000001000000030000000000000009000000000000000c00000000000000"
                        + "2a0000000000000035010000020000005900000000000000000000000000000000000000000000000000000000000000"
                        + "00000000000000000000000000000000000000000100000000000000290000000000000064401e18240a060000401e18"
                        + "240a06003501000000000000bd2d787d3cdb745c01000000000000000000000000000000000000000000000000000000"
                        + "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
                        + "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
                        + "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
                        + "0000000000000000000000000000000000000000000000000000000000000000000000008e5ca59edbbdbfb901000000"
                        + "00000000000000000000000000000000000000000000000005000000000000000000000068656c6c6f";
        private static final int GOLDEN_RECORDS_BYTES = 309;
        private static final int NOT_PRIMARY = 89;
        private static final int MAX_SECTIONS = 1000;

        @Test
        void shouldDeserializeTheGoldenFetchReply() {
            ByteBuf reply = Unpooled.wrappedBuffer(HexFormat.of().parseHex(GOLDEN_REPLY));

            List<FetchedMessages> sections = readFetchedMessages(reply);

            assertThat(reply.isReadable()).isFalse();
            assertThat(sections).hasSize(2);
            FetchedMessages served = sections.get(0);
            assertThat(List.of(served.partitionId(), served.status(), served.count()))
                    .containsExactly(1L, FetchedMessages.STATUS_OK, 1L);
            assertThat(List.of(served.currentOffset(), served.nextOffset()))
                    .containsExactly(BigInteger.valueOf(41), BigInteger.valueOf(42));
            assertThat(served.context())
                    .isEqualTo(
                            new PartitionContext(BigInteger.valueOf(3), BigInteger.valueOf(9), BigInteger.valueOf(12)));
            assertThat(served.records()).hasSize(GOLDEN_RECORDS_BYTES);
            PolledMessages polled = served.decode();
            assertThat(List.of(polled.partitionId(), polled.count())).containsExactly(1L, 1L);
            assertThat(polled.context()).isEqualTo(served.context());
            assertThat(polled.messages()).singleElement().satisfies(message -> {
                assertThat(message.header().offset()).isEqualTo(BigInteger.valueOf(41));
                assertThat(message.payload()).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
            });
            FetchedMessages refused = sections.get(1);
            assertThat(List.of(refused.partitionId(), refused.status(), refused.count()))
                    .containsExactly(2L, (long) NOT_PRIMARY, 0L);
            assertThat(List.of(refused.currentOffset(), refused.nextOffset())).containsOnly(BigInteger.ZERO);
            assertThat(refused.context()).isEqualTo(PartitionContext.EMPTY);
            assertThat(refused.records()).isEmpty();
            assertThatThrownBy(refused::decode)
                    .isInstanceOf(IggyServerException.class)
                    .extracting(error -> ((IggyServerException) error).getRawErrorCode())
                    .isEqualTo(NOT_PRIMARY);
        }

        @Test
        void shouldDeserializeAFetchThatServedNoTarget() {
            assertThat(readFetchedMessages(Unpooled.buffer().writeIntLE(0))).isEmpty();
        }

        @Test
        void shouldRejectAReplyWithoutItsCount() {
            assertThatThrownBy(() -> readFetchedMessages(Unpooled.buffer().writeShortLE(0)))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("too few for its count");
        }

        @Test
        void shouldRejectMoreSectionsThanARequestHasTargets() {
            ByteBuf reply = Unpooled.buffer().writeIntLE(MAX_SECTIONS + 1);
            reply.writeZero((MAX_SECTIONS + 1) * BytesDeserializer.FETCH_SECTION_BYTES);

            assertThatThrownBy(() -> readFetchedMessages(reply))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("more than a request has targets");
        }

        @Test
        void shouldRejectASectionTableThatDoesNotFitTheReply() {
            byte[] golden = HexFormat.of().parseHex(GOLDEN_REPLY);
            ByteBuf reply = Unpooled.wrappedBuffer(
                    golden,
                    0,
                    BytesDeserializer.FETCH_SECTIONS_COUNT_BYTES + 2 * BytesDeserializer.FETCH_SECTION_BYTES - 1);

            assertThatThrownBy(() -> readFetchedMessages(reply))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("ends inside its section table");
        }

        @Test
        void shouldRejectAnErrorSectionWithRecords() {
            ByteBuf reply = Unpooled.buffer().writeIntLE(1);
            section(reply, NOT_PRIMARY, 1);
            reply.writeByte(0);

            assertThatThrownBy(() -> readFetchedMessages(reply))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("has status " + NOT_PRIMARY + " and records");
        }

        @Test
        void shouldRejectRecordsThatRunPastTheReply() {
            byte[] golden = HexFormat.of().parseHex(GOLDEN_REPLY);

            assertThatThrownBy(() -> readFetchedMessages(Unpooled.wrappedBuffer(golden, 0, golden.length - 1)))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("run past the reply");
        }

        @Test
        void shouldRejectBytesPastTheLastSection() {
            ByteBuf reply = Unpooled.wrappedBuffer(
                    Unpooled.wrappedBuffer(HexFormat.of().parseHex(GOLDEN_REPLY)),
                    Unpooled.buffer().writeByte(0));

            assertThatThrownBy(() -> readFetchedMessages(reply))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("1 bytes past its sections");
        }

        private static void section(ByteBuf reply, int status, int recordsLength) {
            reply.writeIntLE(1)
                    .writeIntLE(status)
                    .writeLongLE(0)
                    .writeIntLE(0)
                    .writeZero(PartitionContext.ENCODED_SIZE)
                    .writeLongLE(0)
                    .writeIntLE(recordsLength);
        }
    }

    @Nested
    class ConsumerOffsetDeserialization {

        @Test
        void shouldDeserializeConsumerOffsetInfo() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(5); // partition ID
            writeU64(buffer, BigInteger.valueOf(100)); // current offset
            writeU64(buffer, BigInteger.valueOf(95)); // stored offset

            // when
            var offsetInfo = readConsumerOffsetInfo(buffer);

            // then
            assertThat(offsetInfo.partitionId()).isEqualTo(5L);
            assertThat(offsetInfo.currentOffset()).isEqualTo(BigInteger.valueOf(100));
            assertThat(offsetInfo.storedOffset()).isEqualTo(BigInteger.valueOf(95));
        }
    }

    @Nested
    class SendMessagesResponseDeserialization {

        private ByteBuf singleConfirmation() {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1); // confirmations count
            buffer.writeIntLE(3); // stream ID
            buffer.writeIntLE(5); // topic ID
            buffer.writeIntLE(7); // partition ID
            writeU64(buffer, BigInteger.valueOf(41)); // base offset
            return buffer;
        }

        @Test
        void shouldDeserializeSingleConfirmation() {
            // given
            ByteBuf buffer = singleConfirmation();

            // when
            var response = readSendMessagesResponse(buffer);

            // then
            assertThat(response.confirmations()).hasSize(1);
            var confirmation = response.confirmations().get(0);
            assertThat(confirmation.streamId()).isEqualTo(3L);
            assertThat(confirmation.topicId()).isEqualTo(5L);
            assertThat(confirmation.partitionId()).isEqualTo(7L);
            assertThat(confirmation.baseOffset()).isEqualTo(BigInteger.valueOf(41));
        }

        @Test
        void shouldDeserializeEmptyBodyAsNoConfirmations() {
            // given — legacy servers ack a send with an empty body
            ByteBuf buffer = Unpooled.buffer();

            // when
            var response = readSendMessagesResponse(buffer);

            // then
            assertThat(response.confirmations()).isEmpty();
        }

        @Test
        void shouldDeserializeZeroCountAsNoConfirmations() {
            // given — the server sends count = 0 when it could not decode the batch
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(0);

            // when
            var response = readSendMessagesResponse(buffer);

            // then
            assertThat(response.confirmations()).isEmpty();
        }

        @Test
        void shouldRejectConfirmationCountLargerThanPayload() {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(Integer.MAX_VALUE);

            assertThatThrownBy(() -> readSendMessagesResponse(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("confirmations count");
        }

        @Test
        void shouldFailOnTrailingBytes() {
            // given
            ByteBuf buffer = singleConfirmation();
            buffer.writeByte(0xAB);

            // when / then
            assertThatThrownBy(() -> readSendMessagesResponse(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("trailing");
        }

        @Test
        void shouldFailOnTruncationAtEveryByte() {
            // given
            ByteBuf complete = singleConfirmation();
            byte[] bytes = new byte[complete.readableBytes()];
            complete.getBytes(0, bytes);

            for (int length = 1; length < bytes.length; length++) {
                ByteBuf truncated = Unpooled.wrappedBuffer(bytes, 0, length);

                // when / then
                assertThatThrownBy(() -> readSendMessagesResponse(truncated))
                        .as("truncated at byte %d", length)
                        .isInstanceOf(RuntimeException.class);
            }
        }
    }

    @Nested
    class StatsDeserialization {

        private void writeBaseStatsFields(ByteBuf buffer) {
            buffer.writeIntLE(1234); // process ID
            buffer.writeFloatLE(12.5f); // CPU usage
            buffer.writeFloatLE(50.0f); // total CPU usage
            writeU64(buffer, BigInteger.valueOf(1000000)); // memory usage
            writeU64(buffer, BigInteger.valueOf(8000000)); // total memory
            writeU64(buffer, BigInteger.valueOf(7000000)); // available memory
            writeU64(buffer, BigInteger.valueOf(3600)); // run time
            writeU64(buffer, BigInteger.valueOf(1000000)); // start time
            writeU64(buffer, BigInteger.valueOf(500)); // read bytes
            writeU64(buffer, BigInteger.valueOf(600)); // written bytes
            writeU64(buffer, BigInteger.valueOf(1000)); // messages size bytes
            buffer.writeIntLE(5); // streams count
            buffer.writeIntLE(10); // topics count
            buffer.writeIntLE(20); // partitions count
            buffer.writeIntLE(100); // segments count
            writeU64(buffer, BigInteger.valueOf(5000)); // messages count
            buffer.writeIntLE(3); // clients count
            buffer.writeIntLE(2); // consumer groups count
            buffer.writeIntLE(9); // hostname length
            buffer.writeBytes("localhost".getBytes());
            buffer.writeIntLE(5); // OS name length
            buffer.writeBytes("Linux".getBytes());
            buffer.writeIntLE(5); // OS version length
            buffer.writeBytes("5.4.0".getBytes());
            buffer.writeIntLE(7); // kernel version length
            buffer.writeBytes("5.4.0-1".getBytes());
        }

        private void writeServerVersionFields(ByteBuf buffer) {
            buffer.writeIntLE(5); // iggy_server_version length
            buffer.writeBytes("0.6.1".getBytes());
            buffer.writeIntLE(601000); // iggy_server_semver
        }

        @Test
        void shouldDeserializeStats() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeBaseStatsFields(buffer);
            writeServerVersionFields(buffer);
            buffer.writeIntLE(0); // cache_metrics (empty)
            buffer.writeIntLE(42); // threads count
            writeU64(buffer, BigInteger.valueOf(500_000_000_000L)); // free disk space
            writeU64(buffer, BigInteger.valueOf(1_000_000_000_000L)); // total disk space
            writeU64(buffer, BigInteger.valueOf(1234)); // open files count
            writeU64(buffer, BigInteger.valueOf(1_048_576)); // open files limit

            // when
            var stats = readStats(buffer);

            // then
            assertThat(stats.processId()).isEqualTo(1234L);
            assertThat(stats.cpuUsage()).isEqualTo(12.5f);
            assertThat(stats.totalCpuUsage()).isEqualTo(50.0f);
            assertThat(stats.memoryUsage()).isEqualTo("1000000");
            assertThat(stats.totalMemory()).isEqualTo("8000000");
            assertThat(stats.availableMemory()).isEqualTo("7000000");
            assertThat(stats.runTime()).isEqualTo(BigInteger.valueOf(3600));
            assertThat(stats.startTime()).isEqualTo(BigInteger.valueOf(1000000));
            assertThat(stats.readBytes()).isEqualTo("500");
            assertThat(stats.writtenBytes()).isEqualTo("600");
            assertThat(stats.messagesSizeBytes()).isEqualTo("1000");
            assertThat(stats.streamsCount()).isEqualTo(5L);
            assertThat(stats.topicsCount()).isEqualTo(10L);
            assertThat(stats.partitionsCount()).isEqualTo(20L);
            assertThat(stats.segmentsCount()).isEqualTo(100L);
            assertThat(stats.messagesCount()).isEqualTo(BigInteger.valueOf(5000));
            assertThat(stats.clientsCount()).isEqualTo(3L);
            assertThat(stats.consumerGroupsCount()).isEqualTo(2L);
            assertThat(stats.hostname()).isEqualTo("localhost");
            assertThat(stats.osName()).isEqualTo("Linux");
            assertThat(stats.osVersion()).isEqualTo("5.4.0");
            assertThat(stats.kernelVersion()).isEqualTo("5.4.0-1");
            assertThat(stats.iggyServerVersion()).isEqualTo("0.6.1");
            assertThat(stats.iggyServerSemver()).isPresent().hasValue(601000L);
            assertThat(stats.cacheMetrics()).isEmpty();
            assertThat(stats.threadsCount()).isEqualTo(42L);
            assertThat(stats.freeDiskSpace()).isEqualTo("500000000000");
            assertThat(stats.totalDiskSpace()).isEqualTo("1000000000000");
            assertThat(stats.openFilesCount()).isEqualTo(BigInteger.valueOf(1234));
            assertThat(stats.openFilesLimit()).isEqualTo(BigInteger.valueOf(1_048_576));
            assertThat(buffer.isReadable()).isFalse();
        }

        @Test
        void shouldReadOpenFilesFieldsAsZeroWhenServerOmitsThem() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeBaseStatsFields(buffer);
            writeServerVersionFields(buffer);
            buffer.writeIntLE(0); // cache_metrics (empty)
            buffer.writeIntLE(42); // threads count
            writeU64(buffer, BigInteger.valueOf(500_000_000_000L)); // free disk space
            writeU64(buffer, BigInteger.valueOf(1_000_000_000_000L)); // total disk space

            // when
            var stats = readStats(buffer);

            // then
            assertThat(stats.totalDiskSpace()).isEqualTo("1000000000000");
            assertThat(stats.openFilesCount()).isEqualTo(BigInteger.ZERO);
            assertThat(stats.openFilesLimit()).isEqualTo(BigInteger.ZERO);
        }

        @Test
        void shouldFailWhenOpenFilesFieldsAreTruncated() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeBaseStatsFields(buffer);
            writeServerVersionFields(buffer);
            buffer.writeIntLE(0); // cache_metrics (empty)
            buffer.writeIntLE(42); // threads count
            writeU64(buffer, BigInteger.valueOf(500_000_000_000L)); // free disk space
            writeU64(buffer, BigInteger.valueOf(1_000_000_000_000L)); // total disk space
            writeU64(buffer, BigInteger.valueOf(1234)); // open files count, limit missing

            // when / then
            assertThatThrownBy(() -> readStats(buffer)).isInstanceOf(IggyMalformedResponseException.class);
        }

        @Test
        void shouldDeserializeStatsWithNullSemver() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeBaseStatsFields(buffer);
            buffer.writeIntLE(5); // iggy_server_version length
            buffer.writeBytes("0.6.1".getBytes());
            buffer.writeIntLE(0); // iggy_server_semver = 0 (None)
            buffer.writeIntLE(0); // cache_metrics (empty)
            buffer.writeIntLE(8); // threads count
            writeU64(buffer, BigInteger.valueOf(100_000_000_000L)); // free disk space
            writeU64(buffer, BigInteger.valueOf(200_000_000_000L)); // total disk space

            // when
            var stats = readStats(buffer);

            // then
            assertThat(stats.iggyServerVersion()).isEqualTo("0.6.1");
            assertThat(stats.iggyServerSemver()).isEmpty();
            assertThat(stats.threadsCount()).isEqualTo(8L);
        }

        @Test
        void shouldDeserializeStatsWithCacheMetrics() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeBaseStatsFields(buffer);
            writeServerVersionFields(buffer);
            // cache_metrics (2 entries)
            buffer.writeIntLE(2); // count
            // entry 1: key "1-1-1"
            buffer.writeIntLE(1); // stream_id
            buffer.writeIntLE(1); // topic_id
            buffer.writeIntLE(1); // partition_id
            writeU64(buffer, BigInteger.valueOf(100)); // hits
            writeU64(buffer, BigInteger.valueOf(10)); // misses
            buffer.writeFloatLE(0.91f); // hit_ratio
            // entry 2: key "1-2-1"
            buffer.writeIntLE(1); // stream_id
            buffer.writeIntLE(2); // topic_id
            buffer.writeIntLE(1); // partition_id
            writeU64(buffer, BigInteger.valueOf(200)); // hits
            writeU64(buffer, BigInteger.valueOf(50)); // misses
            buffer.writeFloatLE(0.80f); // hit_ratio
            // new fields
            buffer.writeIntLE(16); // threads count
            writeU64(buffer, BigInteger.valueOf(250_000_000_000L)); // free disk space
            writeU64(buffer, BigInteger.valueOf(500_000_000_000L)); // total disk space

            // when
            var stats = readStats(buffer);

            // then
            var key1 = new CacheMetricsKey(1L, 1L, 1L);
            var key2 = new CacheMetricsKey(1L, 2L, 1L);
            assertThat(stats.cacheMetrics()).hasSize(2);
            assertThat(stats.cacheMetrics()).containsKey(key1);
            assertThat(stats.cacheMetrics()).containsKey(key2);
            assertThat(stats.cacheMetrics().get(key1).hits()).isEqualTo(BigInteger.valueOf(100));
            assertThat(stats.cacheMetrics().get(key1).misses()).isEqualTo(BigInteger.valueOf(10));
            assertThat(stats.cacheMetrics().get(key1).hitRatio())
                    .isCloseTo(0.91f, org.assertj.core.data.Offset.offset(0.01f));
            assertThat(stats.cacheMetrics().get(key2).hits()).isEqualTo(BigInteger.valueOf(200));
            assertThat(stats.cacheMetrics().get(key2).misses()).isEqualTo(BigInteger.valueOf(50));
            assertThat(stats.threadsCount()).isEqualTo(16L);
            assertThat(stats.freeDiskSpace()).isEqualTo("250000000000");
            assertThat(stats.totalDiskSpace()).isEqualTo("500000000000");
        }
    }

    @Nested
    class ClientInfoDeserialization {

        @Test
        void shouldDeserializeClientInfo() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(100); // client ID
            buffer.writeIntLE(5); // user ID
            buffer.writeByte(1); // transport (TCP)
            buffer.writeIntLE(9); // address length
            buffer.writeBytes("127.0.0.1".getBytes());
            buffer.writeIntLE(0); // consumer groups count

            // when
            var clientInfo = readClientInfo(buffer);

            // then
            assertThat(clientInfo.clientId()).isEqualTo(100L);
            assertThat(clientInfo.userId()).isPresent().hasValue(5L);
            assertThat(clientInfo.address()).isEqualTo("127.0.0.1");
            assertThat(clientInfo.transport()).isEqualTo("Tcp");
        }

        @Test
        void shouldReadUserIdZeroAsTheRootUser() {
            // given
            ByteBuf buffer = clientInfoWithUserId(0);

            // when
            var clientInfo = readClientInfo(buffer);

            // then
            assertThat(clientInfo.userId()).hasValue(0L);
        }

        @Test
        void shouldReadTheLargestUserIdAsNoUser() {
            // given
            ByteBuf buffer = clientInfoWithUserId(0xFFFF_FFFF);

            // when
            var clientInfo = readClientInfo(buffer);

            // then
            assertThat(clientInfo.userId()).isEmpty();
        }

        @ParameterizedTest
        @CsvSource({"1, Tcp", "2, Quic", "4, WebSocket", "5, Ipc", "3, Unknown", "255, Unknown"})
        void shouldMapTransportCode(int code, String expected) {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(100); // client ID
            buffer.writeIntLE(5); // user ID
            buffer.writeByte(code); // transport
            buffer.writeIntLE(9); // address length
            buffer.writeBytes("127.0.0.1".getBytes());
            buffer.writeIntLE(0); // consumer groups count

            // when
            var clientInfo = readClientInfo(buffer);

            // then
            assertThat(clientInfo.transport()).isEqualTo(expected);
        }

        @Test
        void shouldDeserializeClientInfoDetails() {
            var buffer = Unpooled.buffer();
            buffer.writeIntLE(100); // client ID
            buffer.writeIntLE(5); // user ID
            buffer.writeByte(2); // transport (Quic)
            buffer.writeIntLE(9); // address length
            buffer.writeBytes("127.0.0.1".getBytes());
            buffer.writeIntLE(1); // consumer groups count
            buffer.writeIntLE(1); // first consumer group stream ID
            buffer.writeIntLE(2); // first consumer group topic ID
            buffer.writeIntLE(3); // first consumer group's consumer group ID

            var clientInfo = readClientInfoDetails(buffer);

            assertThat(clientInfo.clientId()).isEqualTo(100L);
            assertThat(clientInfo.userId()).isPresent().hasValue(5L);
            assertThat(clientInfo.address()).isEqualTo("127.0.0.1");
            assertThat(clientInfo.transport()).isEqualTo("Quic");
            assertThat(clientInfo.consumerGroups()).hasSize(1);
            assertThat(clientInfo.consumerGroups().get(0).streamId()).isEqualTo(1L);
            assertThat(clientInfo.consumerGroups().get(0).topicId()).isEqualTo(2L);
            assertThat(clientInfo.consumerGroups().get(0).consumerGroupId()).isEqualTo(3L);
        }

        @Test
        void shouldDeserializeConsumerGroupInfo() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1); // stream ID
            buffer.writeIntLE(2); // topic ID
            buffer.writeIntLE(3); // group ID

            // when
            var groupInfo = readConsumerGroupInfo(buffer);

            // then
            assertThat(groupInfo.streamId()).isEqualTo(1L);
            assertThat(groupInfo.topicId()).isEqualTo(2L);
            assertThat(groupInfo.consumerGroupId()).isEqualTo(3L);
        }

        private static ByteBuf clientInfoWithUserId(int userId) {
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(100); // client ID
            buffer.writeIntLE(userId);
            buffer.writeByte(1); // transport (TCP)
            buffer.writeIntLE(9); // address length
            buffer.writeBytes("127.0.0.1".getBytes());
            buffer.writeIntLE(0); // consumer groups count
            return buffer;
        }
    }

    @Nested
    class UserInfoDeserialization {

        @Test
        void shouldDeserializeUserInfo() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(42); // user ID
            writeU64(buffer, BigInteger.valueOf(2000)); // created at
            buffer.writeByte(UserStatus.Active.asCode()); // status
            buffer.writeByte(4); // username length
            buffer.writeBytes("user".getBytes());
            writeOptionsBlock(buffer, Map.of());
            writeOptionsBlock(buffer, Map.of());

            // when
            var userInfo = readUserInfo(buffer);

            // then
            assertThat(userInfo.id()).isEqualTo(42L);
            assertThat(userInfo.createdAt()).isEqualTo(BigInteger.valueOf(2000));
            assertThat(userInfo.status()).isEqualTo(UserStatus.Active);
            assertThat(userInfo.username()).isEqualTo("user");
        }

        @Test
        void shouldDeserializeUserInfoDetailsWithoutPermissions() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1);
            writeU64(buffer, BigInteger.valueOf(1000));
            buffer.writeByte(UserStatus.Active.asCode());
            buffer.writeByte(5);
            buffer.writeBytes("admin".getBytes());
            writeOptionsBlock(buffer, Map.of());
            writeOptionsBlock(buffer, Map.of());
            buffer.writeIntLE(0); // no-permissions marker: u32_le(0)

            // when
            var userInfoDetails = readUserInfoDetails(buffer);

            // then
            assertThat(userInfoDetails.id()).isEqualTo(1L);
            assertThat(userInfoDetails.permissions()).isEmpty();
        }

        @Test
        void shouldDeserializeUserInfoDetailsWithPermissions() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(1);
            writeU64(buffer, BigInteger.valueOf(1000));
            buffer.writeByte(UserStatus.Active.asCode());
            buffer.writeByte(5);
            buffer.writeBytes("admin".getBytes());
            writeOptionsBlock(buffer, Map.of());
            writeOptionsBlock(buffer, Map.of());
            buffer.writeBoolean(true); // has permissions
            buffer.writeIntLE(10); // permissions length (ignored but required)
            // Write global permissions (10 booleans)
            for (int i = 0; i < 10; i++) {
                buffer.writeBoolean(true);
            }
            buffer.writeBoolean(false); // no stream permissions

            // when
            var userInfoDetails = readUserInfoDetails(buffer);

            // then
            assertThat(userInfoDetails.permissions()).isPresent();
        }
    }

    @Nested
    class PermissionsDeserialization {

        @Test
        void shouldDeserializeGlobalPermissions() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeBoolean(true); // manageServers
            buffer.writeBoolean(false); // readServers
            buffer.writeBoolean(true); // manageUsers
            buffer.writeBoolean(false); // readUsers
            buffer.writeBoolean(true); // manageStreams
            buffer.writeBoolean(false); // readStreams
            buffer.writeBoolean(true); // manageTopics
            buffer.writeBoolean(false); // readTopics
            buffer.writeBoolean(true); // pollMessages
            buffer.writeBoolean(false); // sendMessages

            // when
            var permissions = readGlobalPermissions(buffer);

            // then
            assertThat(permissions.manageServers()).isTrue();
            assertThat(permissions.readServers()).isFalse();
            assertThat(permissions.pollMessages()).isTrue();
        }

        @Test
        void shouldDeserializeTopicPermissions() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeBoolean(true);
            buffer.writeBoolean(false);
            buffer.writeBoolean(true);
            buffer.writeBoolean(false);

            // when
            var permissions = readTopicPermissions(buffer);

            // then
            assertThat(permissions.manageTopic()).isTrue();
            assertThat(permissions.readTopic()).isFalse();
            assertThat(permissions.pollMessages()).isTrue();
            assertThat(permissions.sendMessages()).isFalse();
        }

        @Test
        void shouldDeserializeStreamPermissionsWithoutTopics() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(false); // no topics

            // when
            var permissions = readStreamPermissions(buffer);

            // then
            assertThat(permissions.manageStream()).isTrue();
            assertThat(permissions.topics()).isEmpty();
        }

        @Test
        void shouldDeserializeStreamPermissionsWithTopics() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true); // has topic
            buffer.writeIntLE(1); // topic ID
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(true);
            buffer.writeBoolean(false); // end of topics

            // when
            var permissions = readStreamPermissions(buffer);

            // then
            assertThat(permissions.topics()).hasSize(1);
            assertThat(permissions.topics()).containsKey(1L);
        }

        @Test
        void shouldDeserializeFullPermissionsWithoutStreams() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(10); // permissions length
            for (int i = 0; i < 10; i++) {
                buffer.writeBoolean(false);
            }
            buffer.writeBoolean(false); // no streams

            // when
            var permissions = readPermissions(buffer);

            // then
            assertThat(permissions.streams()).isEmpty();
        }

        @Test
        void shouldDeserializeFullPermissionsWithStreams() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE(10);
            for (int i = 0; i < 10; i++) {
                buffer.writeBoolean(false);
            }
            buffer.writeBoolean(true); // has stream
            buffer.writeIntLE(1); // stream ID
            for (int i = 0; i < 6; i++) {
                buffer.writeBoolean(true);
            }
            buffer.writeBoolean(false); // no topics in stream
            buffer.writeBoolean(false); // end of streams

            // when
            var permissions = readPermissions(buffer);

            // then
            assertThat(permissions.streams()).hasSize(1);
            assertThat(permissions.streams()).containsKey(1L);
        }
    }

    @Nested
    class PersonalAccessTokenDeserialization {

        @Test
        void shouldDeserializeRawPersonalAccessToken() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeByte(10); // token length
            buffer.writeBytes("token12345".getBytes());

            // when
            var token = readRawPersonalAccessToken(buffer);

            // then
            assertThat(token.token()).isEqualTo("token12345");
        }

        @Test
        void shouldDeserializePersonalAccessTokenInfoWithExpiry() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeByte(7); // name length
            buffer.writeBytes("mytoken".getBytes());
            writeU64(buffer, BigInteger.valueOf(3000)); // expiry

            // when
            var tokenInfo = readPersonalAccessTokenInfo(buffer);

            // then
            assertThat(tokenInfo.name()).isEqualTo("mytoken");
            assertThat(tokenInfo.expiryAt()).isPresent().hasValue(BigInteger.valueOf(3000));
        }

        @Test
        void shouldDeserializePersonalAccessTokenInfoWithoutExpiry() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeByte(7);
            buffer.writeBytes("mytoken".getBytes());
            writeU64(buffer, BigInteger.ZERO); // no expiry

            // when
            var tokenInfo = readPersonalAccessTokenInfo(buffer);

            // then
            assertThat(tokenInfo.name()).isEqualTo("mytoken");
            assertThat(tokenInfo.expiryAt()).isEmpty();
        }
    }

    @Nested
    class ClusterMetadataDeserialization {

        private void writeU32PrefixedString(ByteBuf buffer, String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            buffer.writeIntLE(bytes.length);
            buffer.writeBytes(bytes);
        }

        private void writeClusterNode(ByteBuf buffer, String name, String ip, int tcpPort, int role, int status) {
            buffer.writeByte(role == 0 ? 1 : 0);
            writeU32PrefixedString(buffer, name);
            writeU32PrefixedString(buffer, ip);
            buffer.writeShortLE(tcpPort);
            buffer.writeShortLE(8080); // quic
            buffer.writeShortLE(3000); // http
            buffer.writeShortLE(8070); // websocket
            buffer.writeByte(role);
            buffer.writeByte(status);
        }

        private ByteBuf twoNodeCluster() {
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "test-cluster");
            buffer.writeIntLE(2);
            writeClusterNode(buffer, "leader-node", "iggy-leader", 8091, 0, 0);
            writeClusterNode(buffer, "follower-node", "iggy-follower", 8092, 1, 3);
            return buffer;
        }

        @Test
        void shouldDeserializeMultiNodeCluster() {
            // given
            ByteBuf buffer = twoNodeCluster();

            // when
            var metadata = readClusterMetadata(buffer);

            // then
            assertThat(metadata.name()).isEqualTo("test-cluster");
            assertThat(metadata.nodes()).hasSize(2);
            var leader = metadata.nodes().get(0);
            assertThat(leader.replicaId()).isEqualTo(1);
            assertThat(leader.name()).isEqualTo("leader-node");
            assertThat(leader.ip()).isEqualTo("iggy-leader");
            assertThat(leader.endpoints()).isEqualTo(new TransportEndpoints(8091, 8080, 3000, 8070));
            assertThat(leader.role()).isEqualTo(ClusterNodeRole.Leader);
            assertThat(leader.status()).isEqualTo(ClusterNodeStatus.Healthy);
            var follower = metadata.nodes().get(1);
            assertThat(follower.replicaId()).isZero();
            assertThat(follower.name()).isEqualTo("follower-node");
            assertThat(follower.role()).isEqualTo(ClusterNodeRole.Follower);
            assertThat(follower.status()).isEqualTo(ClusterNodeStatus.Unreachable);
            assertThat(buffer.isReadable()).isFalse();
        }

        @Test
        void shouldDistinguishUnknownStatusFromInvalidStatus() {
            ByteBuf buffer = twoNodeCluster();
            buffer.setByte(buffer.writerIndex() - 1, 5);
            assertThat(readClusterMetadata(buffer).nodes().get(1).status()).isEqualTo(ClusterNodeStatus.Unknown);
            assertThatThrownBy(() -> ClusterNodeStatus.fromCode(6)).isInstanceOf(IggyMalformedResponseException.class);
        }

        @Test
        void shouldDeserializeClusterWithoutNodes() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "empty-cluster");
            buffer.writeIntLE(0);

            // when
            var metadata = readClusterMetadata(buffer);

            // then
            assertThat(metadata.name()).isEqualTo("empty-cluster");
            assertThat(metadata.nodes()).isEmpty();
        }

        @Test
        void shouldDeserializeClusterWithEmptyName() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "");
            buffer.writeIntLE(1);
            writeClusterNode(buffer, "iggy-node", "localhost", 8090, 0, 0);

            // when
            var metadata = readClusterMetadata(buffer);

            // then
            assertThat(metadata.name()).isEmpty();
            assertThat(metadata.nodes()).hasSize(1);
        }

        @Test
        void shouldDeserializePortZeroAsDisabledTransport() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "test-cluster");
            buffer.writeIntLE(2);
            writeClusterNode(buffer, "leader-node", "iggy-leader", 0, 0, 0);
            writeClusterNode(buffer, "follower-node", "iggy-follower", 8092, 1, 0);

            // when
            var metadata = readClusterMetadata(buffer);

            // then
            assertThat(metadata.nodes().get(0).endpoints().tcp()).isZero();
        }

        @Test
        void shouldFailOnTruncationAtEveryByte() {
            // given
            ByteBuf complete = twoNodeCluster();
            byte[] bytes = new byte[complete.readableBytes()];
            complete.getBytes(0, bytes);

            for (int length = 0; length < bytes.length; length++) {
                ByteBuf truncated = Unpooled.wrappedBuffer(bytes, 0, length);

                // when / then
                assertThatThrownBy(() -> readClusterMetadata(truncated))
                        .as("truncated at byte %d", length)
                        .isInstanceOf(RuntimeException.class);
            }
        }

        @Test
        void shouldFailOnBogusNodesCountWithoutAllocating() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "test-cluster");
            buffer.writeIntLE((int) 0xFFFFFFFFL); // u32::MAX nodes

            // when / then
            assertThatThrownBy(() -> readClusterMetadata(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("nodes count");
        }

        @Test
        void shouldFailOnBogusStringLength() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE((int) 0xFFFFFFFFL); // u32::MAX name length

            // when / then
            assertThatThrownBy(() -> readClusterMetadata(buffer)).isInstanceOf(IggyMalformedResponseException.class);
        }

        @Test
        void shouldFailOnUnknownRole() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "test-cluster");
            buffer.writeIntLE(2);
            writeClusterNode(buffer, "leader-node", "iggy-leader", 8091, 2, 0);
            writeClusterNode(buffer, "follower-node", "iggy-follower", 8092, 1, 0);

            // when / then
            assertThatThrownBy(() -> readClusterMetadata(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("role");
        }

        @Test
        void shouldFailOnInvalidStatus() {
            ByteBuf buffer = Unpooled.buffer();
            writeU32PrefixedString(buffer, "test-cluster");
            buffer.writeIntLE(2);
            writeClusterNode(buffer, "leader-node", "iggy-leader", 8091, 0, 6);
            writeClusterNode(buffer, "follower-node", "iggy-follower", 8092, 1, 0);

            // when / then
            assertThatThrownBy(() -> readClusterMetadata(buffer))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("status");
        }
    }

    @Nested
    class ClusterIdentityDeserialization {

        // The reply of {name: "c", geo_origin: "dc", cluster_uid: 0x0102}, as the Rust encoder writes it.
        private static final String GOLDEN_IDENTITY =
                "01000000" + "63" + "02000000" + "6463" + "01" + "0201" + "00".repeat(14);

        private ByteBuf identity(String name, String geoOrigin, int hasClusterUid, byte[] clusterUid) {
            ByteBuf buffer = Unpooled.buffer();
            for (String text : List.of(name, geoOrigin)) {
                byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
                buffer.writeIntLE(bytes.length);
                buffer.writeBytes(bytes);
            }
            buffer.writeByte(hasClusterUid);
            buffer.writeBytes(clusterUid);
            return buffer;
        }

        @Test
        void shouldDeserializeTheRustGoldenVector() {
            // given
            byte[] golden = HexFormat.of().parseHex(GOLDEN_IDENTITY);
            ByteBuf buffer = Unpooled.wrappedBuffer(golden);

            // when
            var identity = readClusterIdentity(buffer);

            // then
            assertThat(golden).hasSize(28);
            assertThat(identity.name()).isEqualTo("c");
            assertThat(identity.geoOrigin()).contains("dc");
            assertThat(identity.clusterUid()).contains(new ClusterUid(BigInteger.valueOf(0x0102)));
            assertThat(identity.clusterUid().orElseThrow()).hasToString("00000000000000000000000000000102");
            assertThat(buffer.isReadable()).isFalse();
        }

        @Test
        void shouldDeserializeAUidThatFillsAll128Bits() {
            // given: u128::MAX - 2, little-endian
            byte[] clusterUid = new byte[16];
            Arrays.fill(clusterUid, (byte) 0xFF);
            clusterUid[0] = (byte) 0xFD;

            // when
            var identity = readClusterIdentity(identity("iggy-cluster", "dc-a", 1, clusterUid));

            // then
            assertThat(identity.name()).isEqualTo("iggy-cluster");
            assertThat(identity.geoOrigin()).contains("dc-a");
            assertThat(identity.clusterUid().orElseThrow()).hasToString("fffffffffffffffffffffffffffffffd");
        }

        @Test
        void shouldDeserializeAZeroMarkerAsNoClusterUid() {
            // when
            var identity = readClusterIdentity(identity("iggy-cluster", "dc-a", 0, new byte[16]));

            // then
            assertThat(identity.geoOrigin()).contains("dc-a");
            assertThat(identity.clusterUid()).isEmpty();
        }

        @Test
        void shouldDeserializeAnEmptyGeoOriginAsNone() {
            // given
            byte[] clusterUid = new byte[16];
            clusterUid[0] = 7;

            // when
            var identity = readClusterIdentity(identity("single-node", "", 1, clusterUid));

            // then
            assertThat(identity.name()).isEqualTo("single-node");
            assertThat(identity.geoOrigin()).isEmpty();
            assertThat(identity.clusterUid()).contains(new ClusterUid(BigInteger.valueOf(7)));
        }

        @Test
        void shouldFailOnAMarkerOtherThanZeroOrOne() {
            // when / then
            assertThatThrownBy(() -> readClusterIdentity(identity("c", "dc", 2, new byte[16])))
                    .isInstanceOf(IggyMalformedResponseException.class)
                    .hasMessageContaining("marker");
        }

        @Test
        void shouldFailOnTruncationAtEveryByte() {
            // given
            byte[] bytes = HexFormat.of().parseHex(GOLDEN_IDENTITY);

            for (int length = 0; length < bytes.length; length++) {
                ByteBuf truncated = Unpooled.wrappedBuffer(bytes, 0, length);

                // when / then
                assertThatThrownBy(() -> readClusterIdentity(truncated))
                        .as("truncated at byte %d", length)
                        .isInstanceOf(IggyMalformedResponseException.class);
            }
        }

        @Test
        void shouldFailOnBogusStringLength() {
            // given
            ByteBuf buffer = Unpooled.buffer();
            buffer.writeIntLE((int) 0xFFFFFFFFL); // u32::MAX name length

            // when / then
            assertThatThrownBy(() -> readClusterIdentity(buffer)).isInstanceOf(IggyMalformedResponseException.class);
        }
    }
}
