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
import io.netty.buffer.ByteBufUtil;
import io.netty.util.internal.PlatformDependent;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.cluster.ClusterUid;
import org.apache.iggy.cluster.TransportEndpoints;
import org.apache.iggy.consumergroup.ConsumerGroup;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.consumergroup.ConsumerGroupMember;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.message.CommitErrorScope;
import org.apache.iggy.message.DecodeFailure;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.SendConfirmation;
import org.apache.iggy.message.SendMessagesResponse;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.personalaccesstoken.PersonalAccessTokenInfo;
import org.apache.iggy.personalaccesstoken.RawPersonalAccessToken;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.system.CacheMetrics;
import org.apache.iggy.system.CacheMetricsKey;
import org.apache.iggy.system.ClientInfo;
import org.apache.iggy.system.ClientInfoDetails;
import org.apache.iggy.system.ConsumerGroupInfo;
import org.apache.iggy.system.MetadataChangeBody;
import org.apache.iggy.system.MetadataChangeRecord;
import org.apache.iggy.system.MetadataChanges;
import org.apache.iggy.system.MetadataCurrentItem;
import org.apache.iggy.system.OptionSpec;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageCursor;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.system.Stats;
import org.apache.iggy.topic.Topic;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.user.GlobalPermissions;
import org.apache.iggy.user.Permissions;
import org.apache.iggy.user.StreamPermissions;
import org.apache.iggy.user.TopicPermissions;
import org.apache.iggy.user.UserInfo;
import org.apache.iggy.user.UserInfoDetails;
import org.apache.iggy.user.UserStatus;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Unified deserializer for both blocking and async clients.
 * Provides deserialization of ByteBuf to domain objects according to Iggy wire protocol.
 */
public final class BytesDeserializer {

    /** The section count that opens a fetch reply. */
    public static final int FETCH_SECTIONS_COUNT_BYTES = Integer.BYTES;
    /** A fetch section: partition id, status, current offset, message count, context, next offset, records length. */
    public static final int FETCH_SECTION_BYTES = 4 * Integer.BYTES + 2 * Long.BYTES + PartitionContext.ENCODED_SIZE;

    private static final int CONSUMER_GROUP_ASSIGNMENT_ENTRY_BYTES = Integer.BYTES;
    private static final int READY_PARTITION_BYTES = Integer.BYTES;
    private static final int SEND_CONFIRMATION_BYTES = 3 * Integer.BYTES + Long.BYTES;
    // A poll reply names its partition (u32), current offset (u64) and message count (u32) before its context.
    private static final int POLL_REPLY_BYTES_BEFORE_CONTEXT = Integer.BYTES + Long.BYTES + Integer.BYTES;
    // A fetch names at most this many partitions, MAX_PARTITIONS_PER_REQUEST in core/binary_protocol/src/lib.rs.
    private static final int MAX_FETCH_SECTIONS = 1000;
    private static final int MIN_CLUSTER_NODE_BYTES = 19;
    private static final int CLUSTER_UID_BYTES = 16;
    // A one-character key (length byte plus a byte of name), kind and flags
    // bytes, and empty length-prefixed default and description.
    private static final int MIN_OPTION_SPEC_BYTES = 2 + 1 + 1 + 4 + 4;
    // 33-byte fixed part + a one-character name (the server rejects an empty
    // one) + two u32 options-block length prefixes.
    private static final int MIN_TOPIC_BYTES = 42;
    // Counters, context and the u8 counts of two empty node lists.
    private static final int MIN_PARTITION_BYTES =
            2 * Integer.BYTES + 4 * Long.BYTES + PartitionContext.ENCODED_SIZE + 2;
    private static final int OPEN_FILES_FIELDS_BYTES = 2 * Long.BYTES;
    // The user id of a client that has not signed in, WIRE_NO_USER_ID in core/common/src/wire_conversions.rs. The
    // root user has id 0.
    private static final long NO_USER_ID = 0xFFFF_FFFFL;
    private static final boolean USE_DIRECT_UNSAFE =
            PlatformDependent.hasUnsafe() && !PlatformDependent.BIG_ENDIAN_NATIVE_ORDER;

    private BytesDeserializer() {}

    public static StreamBase readStreamBase(ByteBuf response) {
        var streamId = response.readUnsignedIntLE();
        var createdAt = readU64AsBigInteger(response);
        var topicsCount = response.readUnsignedIntLE();
        var size = readU64AsBigInteger(response);
        var messagesCount = readU64AsBigInteger(response);
        var nameLength = response.readUnsignedByte();
        var name = response.readCharSequence(nameLength, StandardCharsets.UTF_8).toString();
        var options = readOptionsBlock(response, "stream explicit options");
        var derivedOptions = readOptionsBlock(response, "stream derived options");

        return new StreamBase(
                streamId, createdAt, name, size.toString(), messagesCount, topicsCount, options, derivedOptions);
    }

    public static StreamDetails readStreamDetails(ByteBuf response) {
        var streamBase = readStreamBase(response);

        // Count-driven: a topic element carries variable-length options
        // blocks, so "consume until the buffer ends" no longer delimits it.
        int topicsCount = validatedCollectionSize(
                streamBase.topicsCount(), response.readableBytes(), MIN_TOPIC_BYTES, "Stream topics count");
        List<Topic> topics = new ArrayList<>(topicsCount);
        for (int i = 0; i < topicsCount; i++) {
            topics.add(readTopic(response));
        }

        return new StreamDetails(streamBase, topics);
    }

    public static TopicDetails readTopicDetails(ByteBuf response) {
        var topic = readTopic(response);

        // Count-driven: a partition entry ends in variable-length node lists.
        int partitionsCount = validatedCollectionSize(
                topic.partitionsCount(), response.readableBytes(), MIN_PARTITION_BYTES, "Topic partitions count");
        List<Partition> partitions = new ArrayList<>(partitionsCount);
        for (int i = 0; i < partitionsCount; i++) {
            partitions.add(readPartition(response));
        }

        return new TopicDetails(topic, partitions);
    }

    public static PartitionContext readPartitionContext(ByteBuf response) {
        return new PartitionContext(
                readU64AsBigInteger(response), readU64AsBigInteger(response), readU64AsBigInteger(response));
    }

    public static Partition readPartition(ByteBuf response) {
        if (response.readableBytes() < MIN_PARTITION_BYTES) {
            throw new IggyMalformedResponseException("Partition needs at least " + MIN_PARTITION_BYTES
                    + " bytes, remaining payload has " + response.readableBytes());
        }
        var partitionId = response.readUnsignedIntLE();
        var createdAt = readU64AsBigInteger(response);
        var segmentsCount = response.readUnsignedIntLE();
        var currentOffset = readU64AsBigInteger(response);
        var size = readU64AsBigInteger(response);
        var messagesCount = readU64AsBigInteger(response);
        var context = readPartitionContext(response);
        var members = readNodeIds(response, "partition members");
        var inSyncMembers = readNodeIds(response, "partition in-sync members");
        return new Partition(
                partitionId,
                createdAt,
                segmentsCount,
                currentOffset,
                size.toString(),
                messagesCount,
                context,
                members,
                inSyncMembers);
    }

    public static Topic readTopic(ByteBuf response) {
        var topicId = response.readUnsignedIntLE();
        var createdAt = readU64AsBigInteger(response);
        var partitionsCount = response.readUnsignedIntLE();
        var size = readU64AsBigInteger(response);
        var messagesCount = readU64AsBigInteger(response);
        var nameLength = response.readUnsignedByte();
        var name = response.readCharSequence(nameLength, StandardCharsets.UTF_8).toString();
        var options = readOptionsBlock(response, "topic explicit options");
        var derivedOptions = readOptionsBlock(response, "topic derived options");
        return new Topic(
                topicId, createdAt, name, size.toString(), messagesCount, partitionsCount, options, derivedOptions);
    }

    public static ConsumerGroupDetails readConsumerGroupDetails(ByteBuf response) {
        var consumerGroup = readConsumerGroup(response);

        List<ConsumerGroupMember> members = new ArrayList<>();
        while (response.isReadable()) {
            members.add(readConsumerGroupMember(response));
        }

        return new ConsumerGroupDetails(consumerGroup, members);
    }

    public static ConsumerGroupMember readConsumerGroupMember(ByteBuf response) {
        var memberId = response.readUnsignedIntLE();
        var partitionsCount = response.readUnsignedIntLE();
        List<Long> partitionIds = new ArrayList<>();
        for (int i = 0; i < partitionsCount; i++) {
            partitionIds.add(response.readUnsignedIntLE());
        }
        return new ConsumerGroupMember(memberId, partitionsCount, partitionIds);
    }

    public static ConsumerGroup readConsumerGroup(ByteBuf response) {
        var groupId = response.readUnsignedIntLE();
        var partitionsCount = response.readUnsignedIntLE();
        var membersCount = response.readUnsignedIntLE();
        var nameLength = response.readUnsignedByte();
        var name = response.readCharSequence(nameLength, StandardCharsets.UTF_8).toString();
        return new ConsumerGroup(groupId, name, partitionsCount, membersCount);
    }

    public static ConsumerGroupAssignment readConsumerGroupAssignment(ByteBuf response) {
        // The generation is a monotonic rebalance counter compared only for
        // equality, so reading the u64 as a signed long is safe.
        var generation = response.readLongLE();
        var partitionsCount = response.readUnsignedIntLE();
        int capacity = validatedCollectionSize(
                partitionsCount,
                response.readableBytes(),
                CONSUMER_GROUP_ASSIGNMENT_ENTRY_BYTES,
                "Consumer group partitions count");
        List<Long> partitions = new ArrayList<>(capacity);
        for (long i = 0; i < partitionsCount; i++) {
            partitions.add(response.readUnsignedIntLE());
        }
        return new ConsumerGroupAssignment(generation, partitions);
    }

    public static ConsumerOffsetInfo readConsumerOffsetInfo(ByteBuf response) {
        var partitionId = response.readUnsignedIntLE();
        var currentOffset = readU64AsBigInteger(response);
        var storedOffset = readU64AsBigInteger(response);
        return new ConsumerOffsetInfo(partitionId, currentOffset, storedOffset);
    }

    public static SendMessagesResponse readSendMessagesResponse(ByteBuf response) {
        if (!response.isReadable()) {
            return SendMessagesResponse.empty();
        }
        var confirmationsCount = response.readUnsignedIntLE();
        int capacity = validatedCollectionSize(
                confirmationsCount, response.readableBytes(), SEND_CONFIRMATION_BYTES, "Send confirmations count");
        var confirmations = new ArrayList<SendConfirmation>(capacity);
        for (long i = 0; i < confirmationsCount; i++) {
            var streamId = response.readUnsignedIntLE();
            var topicId = response.readUnsignedIntLE();
            var partitionId = response.readUnsignedIntLE();
            var baseOffset = readU64AsBigInteger(response);
            confirmations.add(new SendConfirmation(streamId, topicId, partitionId, baseOffset));
        }
        if (response.isReadable()) {
            throw new IggyMalformedResponseException(
                    "send messages response has " + response.readableBytes() + " trailing bytes");
        }
        return new SendMessagesResponse(confirmations);
    }

    public static PolledMessages readPolledMessages(ByteBuf response) {
        var partitionId = response.readUnsignedIntLE();
        var currentOffset = readU64AsBigInteger(response);
        var messagesCount = response.readUnsignedIntLE();
        var context = readPartitionContext(response);
        return new PolledMessages(
                partitionId, currentOffset, messagesCount, readMessages(response, messagesCount), context);
    }

    /**
     * Reads only the context of a poll reply. It decodes no message, so a message that does not decode cannot fail it.
     */
    public static PartitionContext readPolledContext(ByteBuf response) {
        response.skipBytes(POLL_REPLY_BYTES_BEFORE_CONTEXT);
        return readPartitionContext(response);
    }

    /** Reads the batch records of a poll reply or of a fetch section, which must hold {@code count} messages. */
    public static List<Message> readMessages(ByteBuf records, long count) {
        int capacity = (int) Math.min(Math.max(0, count), records.readableBytes() / MessageHeader.SIZE);
        var messages = new ArrayList<Message>(capacity);
        while (records.isReadable()) {
            readBatchRecord(records, messages);
        }
        if (messages.size() != count) {
            throw new IggyMalformedResponseException("Poll count does not match its messages");
        }
        return messages;
    }

    /**
     * Reads the batch records of a poll reply or of a fetch section into {@code messages} up to the first message that
     * does not decode, and returns its failure with the bytes received from it on. The messages before it stay in
     * {@code messages}. Every failure of this decoder is malformed framing, no check runs after a frame header, so the
     * failure never names an offset.
     */
    public static Optional<DecodeFailure> readMessagesUntilMalformed(ByteBuf records, List<Message> messages) {
        while (records.isReadable()) {
            int batchStart = records.readerIndex();
            BatchHeader batch;
            try {
                batch = readBatchHeader(records);
            } catch (RuntimeException malformed) {
                return Optional.of(framingFailure(malformed, records, batchStart));
            }
            if (USE_DIRECT_UNSAFE && records.hasMemoryAddress()) {
                int framesStart = records.readerIndex();
                long baseAddr = records.memoryAddress() + framesStart;
                long endAddr = baseAddr + batch.blobLength();
                long pos = baseAddr;
                while (pos < endAddr) {
                    int frameOffset = framesStart + (int) (pos - baseAddr);
                    try {
                        long next = readBatchMessageDirect(pos, endAddr, batch, messages);
                        pos = next;
                    } catch (RuntimeException malformed) {
                        records.readerIndex(framesStart + batch.blobLength());
                        return Optional.of(framingFailure(malformed, records, frameOffset));
                    }
                }
                records.readerIndex(framesStart + batch.blobLength());
                continue;
            }
            ByteBuffer blob = batch.readFrames(records);
            while (blob.hasRemaining()) {
                int frameStart = records.readerIndex() - blob.remaining();
                try {
                    messages.add(readBatchMessage(blob, batch));
                } catch (RuntimeException malformed) {
                    return Optional.of(framingFailure(malformed, records, frameStart));
                }
            }
        }
        return Optional.empty();
    }

    private static DecodeFailure framingFailure(RuntimeException malformed, ByteBuf records, int position) {
        return new DecodeFailure(
                malformed, Optional.empty(), ByteBufUtil.getBytes(records, position, records.writerIndex() - position));
    }

    /**
     * Reads a fetch reply: the section table, then the records of each section in table order. The
     * records of each section stay undecoded until {@link FetchedMessages#decode()}.
     */
    public static List<FetchedMessages> readFetchedMessages(ByteBuf response) {
        if (response.readableBytes() < FETCH_SECTIONS_COUNT_BYTES) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + response.readableBytes() + " bytes, too few for its count");
        }
        long sectionsCount = response.readUnsignedIntLE();
        if (sectionsCount > MAX_FETCH_SECTIONS) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + sectionsCount + " sections, more than a request has targets");
        }
        int tableBytes = (int) sectionsCount * FETCH_SECTION_BYTES;
        if (response.readableBytes() < tableBytes) {
            throw new IggyMalformedResponseException("fetch reply ends inside its section table");
        }
        ByteBuf records = response.duplicate().skipBytes(tableBytes);
        List<FetchedMessages> sections = new ArrayList<>((int) sectionsCount);
        for (long section = 0; section < sectionsCount; section++) {
            var partitionId = response.readUnsignedIntLE();
            var status = response.readUnsignedIntLE();
            var currentOffset = readU64AsBigInteger(response);
            var messagesCount = response.readUnsignedIntLE();
            var context = readPartitionContext(response);
            var nextOffset = readU64AsBigInteger(response);
            var recordsLength = response.readUnsignedIntLE();
            if (status != FetchedMessages.STATUS_OK && recordsLength != 0) {
                throw new IggyMalformedResponseException(
                        "fetch section of partition " + partitionId + " has status " + status + " and records");
            }
            if (recordsLength > records.readableBytes()) {
                throw new IggyMalformedResponseException(
                        "fetch section records of partition " + partitionId + " run past the reply");
            }
            byte[] sectionRecords = new byte[(int) recordsLength];
            records.readBytes(sectionRecords);
            sections.add(new FetchedMessages(
                    partitionId, status, currentOffset, messagesCount, context, nextOffset, sectionRecords));
        }
        if (records.isReadable()) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + records.readableBytes() + " bytes past its sections");
        }
        response.skipBytes(response.readableBytes());
        return sections;
    }

    /**
     * Reads a fetch reply directly into decoded sections, avoiding an intermediate byte array copy
     * of each section's records.
     */
    public static List<ReaderTransport.DecodedSection> readDecodedFetchedMessages(
            ByteBuf response, OptionalLong recoveryOperationId) {
        int sectionsCount = readFetchSectionsCount(response);
        int tableBytes = sectionsCount * FETCH_SECTION_BYTES;
        ByteBuf records = response.duplicate().skipBytes(tableBytes);
        List<ReaderTransport.DecodedSection> sections = new ArrayList<>(sectionsCount);
        for (int section = 0; section < sectionsCount; section++) {
            sections.add(readDecodedFetchSection(response, records, recoveryOperationId));
        }
        if (records.isReadable()) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + records.readableBytes() + " bytes past its sections");
        }
        response.skipBytes(response.readableBytes());
        return sections;
    }

    private static int readFetchSectionsCount(ByteBuf response) {
        if (response.readableBytes() < FETCH_SECTIONS_COUNT_BYTES) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + response.readableBytes() + " bytes, too few for its count");
        }
        long sectionsCount = response.readUnsignedIntLE();
        if (sectionsCount > MAX_FETCH_SECTIONS) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + sectionsCount + " sections, more than a request has targets");
        }
        int tableBytes = (int) sectionsCount * FETCH_SECTION_BYTES;
        if (response.readableBytes() < tableBytes) {
            throw new IggyMalformedResponseException("fetch reply ends inside its section table");
        }
        return (int) sectionsCount;
    }

    private static ReaderTransport.DecodedSection readDecodedFetchSection(
            ByteBuf response, ByteBuf records, OptionalLong recoveryOperationId) {
        var partitionId = response.readUnsignedIntLE();
        var status = response.readUnsignedIntLE();
        var currentOffset = readU64AsBigInteger(response);
        var messagesCount = response.readUnsignedIntLE();
        var context = readPartitionContext(response);
        var nextOffset = readU64AsBigInteger(response);
        var recordsLength = response.readUnsignedIntLE();
        validateFetchSectionRecords(partitionId, status, recordsLength, records.readableBytes());
        ByteBuf slice = records.readSlice((int) recordsLength);
        OptionalLong sectionRecovery = sectionRecovery(status, recoveryOperationId);
        List<Message> messages = List.of();
        Optional<DecodeFailure> malformed = Optional.empty();
        if (status == FetchedMessages.STATUS_OK && sectionRecovery.isEmpty() && recordsLength > 0) {
            int capacity = (int) Math.min(Math.max(0, messagesCount), recordsLength / MessageHeader.SIZE);
            messages = new ArrayList<>(capacity);
            malformed = readMessagesUntilMalformed(slice, messages);
        }
        return new ReaderTransport.DecodedSection(
                partitionId,
                status,
                currentOffset,
                messagesCount,
                context,
                nextOffset,
                messages,
                malformed,
                sectionRecovery);
    }

    private static void validateFetchSectionRecords(
            long partitionId, long status, long recordsLength, long remainingRecords) {
        if (status != FetchedMessages.STATUS_OK && recordsLength != 0) {
            throw new IggyMalformedResponseException(
                    "fetch section of partition " + partitionId + " has status " + status + " and records");
        }
        if (recordsLength > remainingRecords) {
            throw new IggyMalformedResponseException(
                    "fetch section records of partition " + partitionId + " run past the reply");
        }
    }

    private static OptionalLong sectionRecovery(long status, OptionalLong recoveryOperationId) {
        return recoveryOperationId.isPresent()
                        && status != FetchedMessages.STATUS_OK
                        && !CommitErrorScope.SECTION.provesNothingStored(status)
                ? recoveryOperationId
                : OptionalLong.empty();
    }

    /**
     * Validates a fetch reply's section table and record lengths without copying any record bytes,
     * returning the partition id and status of each section.
     */
    public static List<FetchSectionStatus> readFetchSectionStatuses(ByteBuf response) {
        int sectionsCount = readFetchSectionsCount(response);
        long remainingRecords = response.readableBytes() - (long) sectionsCount * FETCH_SECTION_BYTES;
        List<FetchSectionStatus> sections = new ArrayList<>(sectionsCount);
        for (int section = 0; section < sectionsCount; section++) {
            var partitionId = response.readUnsignedIntLE();
            var status = response.readUnsignedIntLE();
            // Skip currentOffset (8), messagesCount (4), context (24), nextOffset (8).
            response.skipBytes(Long.BYTES + Integer.BYTES + PartitionContext.ENCODED_SIZE + Long.BYTES);
            var recordsLength = response.readUnsignedIntLE();
            validateFetchSectionRecords(partitionId, status, recordsLength, remainingRecords);
            remainingRecords -= recordsLength;
            sections.add(new FetchSectionStatus(partitionId, status));
        }
        if (remainingRecords != 0) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + remainingRecords + " bytes past its sections");
        }
        response.skipBytes(response.readableBytes());
        return sections;
    }

    /**
     * Reads one batch record ({@code [256B batch header][frames]}) into messages with absolute
     * offsets and timestamps. A record may be a server-sliced view of a stored batch, so the
     * first frame's offset delta is not necessarily zero.
     */
    private static void readBatchRecord(ByteBuf response, List<Message> messages) {
        BatchHeader batch = readBatchHeader(response);
        if (USE_DIRECT_UNSAFE && response.hasMemoryAddress()) {
            int framesStart = response.readerIndex();
            long pos = response.memoryAddress() + framesStart;
            long end = pos + batch.blobLength();
            while (pos < end) {
                pos = readBatchMessageDirect(pos, end, batch, messages);
            }
            response.readerIndex(framesStart + batch.blobLength());
            return;
        }
        ByteBuffer blob = batch.readFrames(response);
        while (blob.hasRemaining()) {
            messages.add(readBatchMessage(blob, batch));
        }
    }

    private static long readBatchMessageDirect(long pos, long end, BatchHeader batch, List<Message> messages) {
        long remaining = end - pos;
        if (remaining < MessageHeader.SIZE) {
            throw new IggyMalformedResponseException("Truncated message frame header: " + remaining + " bytes left");
        }
        var checksum = unsignedLong(PlatformDependent.getLong(pos));
        var id = new DecodedMessageId(
                PlatformDependent.getLong(pos + Long.BYTES), PlatformDependent.getLong(pos + 2L * Long.BYTES));
        var offsetDelta = Integer.toUnsignedLong(PlatformDependent.getInt(pos + 24));
        var timestampDelta = Integer.toUnsignedLong(PlatformDependent.getInt(pos + 28));
        var userHeadersLength = Integer.toUnsignedLong(PlatformDependent.getInt(pos + 32));
        var payloadLength = Integer.toUnsignedLong(PlatformDependent.getInt(pos + 36));
        if (PlatformDependent.getLong(pos + 40) != 0) {
            throw new IggyMalformedResponseException("Message frame reserved bytes must be zero");
        }
        long bodyPos = pos + MessageHeader.SIZE;
        long bodyRemaining = end - bodyPos;
        if (payloadLength + userHeadersLength > bodyRemaining) {
            throw new IggyMalformedResponseException("Message frame length " + (payloadLength + userHeadersLength)
                    + " exceeds remaining batch of " + bodyRemaining + " bytes");
        }
        var header = new MessageHeader(
                checksum,
                id,
                addDelta(batch.baseOffset(), batch.baseOffsetRaw(), offsetDelta),
                batch.baseTimestamp(),
                addDelta(batch.originTimestamp(), batch.originTimestampRaw(), timestampDelta),
                userHeadersLength,
                payloadLength,
                BigInteger.ZERO);
        var payload = new byte[(int) payloadLength];
        if (payloadLength != 0) {
            PlatformDependent.copyMemory(bodyPos, payload, 0, payloadLength);
        }
        long headersPos = bodyPos + payloadLength;
        Map<HeaderKey, HeaderValue> userHeaders = userHeadersLength == 0
                ? Collections.emptyMap()
                : readUserHeadersDirect(headersPos, (int) userHeadersLength);
        messages.add(new Message(header, payload, userHeaders));
        return headersPos + userHeadersLength;
    }

    private static Map<HeaderKey, HeaderValue> readUserHeadersDirect(long address, int userHeadersLength) {
        byte[] raw = new byte[userHeadersLength];
        PlatformDependent.copyMemory(address, raw, 0, userHeadersLength);
        return readUserHeaders(ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN), userHeadersLength);
    }

    private static BatchHeader readBatchHeader(ByteBuf response) {
        if (response.readableBytes() < BytesSerializer.BATCH_HEADER_SIZE) {
            throw new IggyMalformedResponseException(
                    "Truncated batch header: " + response.readableBytes() + " bytes left");
        }
        var headerStart = response.readerIndex();
        response.skipBytes(Long.BYTES); // partition_id, already carried by the poll response header
        long baseOffsetRaw = response.readLongLE();
        var baseOffset = unsignedLong(baseOffsetRaw);
        var baseTimestamp = readU64AsBigInteger(response);
        long originTimestampRaw = response.readLongLE();
        var batchOriginTimestamp = unsignedLong(originTimestampRaw);
        long batchLength = response.readLongLE();
        response.readerIndex(headerStart + BytesSerializer.BATCH_HEADER_SIZE);

        if (batchLength < BytesSerializer.BATCH_HEADER_SIZE
                || batchLength - BytesSerializer.BATCH_HEADER_SIZE > response.readableBytes()) {
            throw new IggyMalformedResponseException("Batch length " + Long.toUnsignedString(batchLength)
                    + " exceeds remaining payload of " + response.readableBytes() + " bytes");
        }
        int blobLength = (int) (batchLength - BytesSerializer.BATCH_HEADER_SIZE);
        return new BatchHeader(
                baseOffset, baseOffsetRaw, baseTimestamp, batchOriginTimestamp, originTimestampRaw, blobLength);
    }

    private static Message readBatchMessage(ByteBuffer blob, BatchHeader batch) {
        if (blob.remaining() < MessageHeader.SIZE) {
            throw new IggyMalformedResponseException(
                    "Truncated message frame header: " + blob.remaining() + " bytes left");
        }
        var checksum = unsignedLong(blob.getLong());
        var id = readDecodedMessageId(blob);
        var offsetDelta = Integer.toUnsignedLong(blob.getInt());
        var timestampDelta = Integer.toUnsignedLong(blob.getInt());
        var userHeadersLength = Integer.toUnsignedLong(blob.getInt());
        var payloadLength = Integer.toUnsignedLong(blob.getInt());
        if (blob.getLong() != 0) {
            throw new IggyMalformedResponseException("Message frame reserved bytes must be zero");
        }
        if (payloadLength + userHeadersLength > blob.remaining()) {
            throw new IggyMalformedResponseException("Message frame length " + (payloadLength + userHeadersLength)
                    + " exceeds remaining batch of " + blob.remaining() + " bytes");
        }
        var header = new MessageHeader(
                checksum,
                id,
                addDelta(batch.baseOffset(), batch.baseOffsetRaw(), offsetDelta),
                batch.baseTimestamp(),
                addDelta(batch.originTimestamp(), batch.originTimestampRaw(), timestampDelta),
                userHeadersLength,
                payloadLength,
                BigInteger.ZERO);
        var payload = new byte[(int) payloadLength];
        blob.get(payload);
        return new Message(header, payload, readUserHeaders(blob, (int) userHeadersLength));
    }

    private static BigInteger addDelta(BigInteger base, long baseRaw, long delta) {
        if (delta == 0) {
            return base;
        }
        if (baseRaw >= 0 && baseRaw <= Long.MAX_VALUE - delta) {
            return BigInteger.valueOf(baseRaw + delta);
        }
        return base.add(BigInteger.valueOf(delta));
    }

    /**
     * User headers ride the frame as opaque bytes, so another SDK may put non-TLV data there;
     * such bytes decode to an empty map while {@code userHeadersLength} still reports them.
     */
    private static Map<HeaderKey, HeaderValue> readUserHeaders(ByteBuffer frame, int userHeadersLength) {
        if (userHeadersLength == 0) {
            return Collections.emptyMap();
        }
        Map<HeaderKey, HeaderValue> userHeaders = new HashMap<>();
        ByteBuffer slice = frame.slice(frame.position(), userHeadersLength).order(ByteOrder.LITTLE_ENDIAN);
        frame.position(frame.position() + userHeadersLength);
        while (slice.hasRemaining()) {
            var key = readUserHeaderField(slice);
            var value = key == null ? null : readUserHeaderField(slice);
            if (value == null) {
                return Collections.emptyMap();
            }
            userHeaders.put(new HeaderKey(key.kind(), key.value()), new HeaderValue(value.kind(), value.value()));
        }
        return userHeaders;
    }

    private static UserHeaderField readUserHeaderField(ByteBuffer slice) {
        if (slice.remaining() < 1 + Integer.BYTES) {
            return null;
        }
        var kindCode = Byte.toUnsignedInt(slice.get());
        var length = Integer.toUnsignedLong(slice.getInt());
        if (length > slice.remaining()) {
            return null;
        }
        byte[] value = new byte[(int) length];
        slice.get(value);
        try {
            return new UserHeaderField(HeaderKind.fromCode(kindCode), value);
        } catch (IggyInvalidArgumentException unknownKind) {
            return null;
        }
    }

    public static Stats readStats(ByteBuf response) {
        var processId = response.readUnsignedIntLE();
        var cpuUsage = response.readFloatLE();
        var totalCpuUsage = response.readFloatLE();
        var memoryUsage = readU64AsBigInteger(response);
        var totalMemory = readU64AsBigInteger(response);
        var availableMemory = readU64AsBigInteger(response);
        var runTime = readU64AsBigInteger(response);
        var startTime = readU64AsBigInteger(response);
        var readBytes = readU64AsBigInteger(response);
        var writtenBytes = readU64AsBigInteger(response);
        var messagesSizeBytes = readU64AsBigInteger(response);
        var streamsCount = response.readUnsignedIntLE();
        var topicsCount = response.readUnsignedIntLE();
        var partitionsCount = response.readUnsignedIntLE();
        var segmentsCount = response.readUnsignedIntLE();
        var messagesCount = readU64AsBigInteger(response);
        var clientsCount = response.readUnsignedIntLE();
        var consumerGroupsCount = response.readUnsignedIntLE();
        var hostnameLength = response.readUnsignedIntLE();
        var hostname = response.readCharSequence(toInt(hostnameLength), StandardCharsets.UTF_8)
                .toString();
        var osNameLength = response.readUnsignedIntLE();
        var osName = response.readCharSequence(toInt(osNameLength), StandardCharsets.UTF_8)
                .toString();
        var osVersionLength = response.readUnsignedIntLE();
        var osVersion = response.readCharSequence(toInt(osVersionLength), StandardCharsets.UTF_8)
                .toString();
        var kernelVersionLength = response.readUnsignedIntLE();
        var kernelVersion = response.readCharSequence(toInt(kernelVersionLength), StandardCharsets.UTF_8)
                .toString();

        var iggyServerVersionLength = response.readUnsignedIntLE();
        var iggyServerVersion = response.readCharSequence(toInt(iggyServerVersionLength), StandardCharsets.UTF_8)
                .toString();

        var semverValue = response.readUnsignedIntLE();
        var iggyServerSemver = semverValue != 0 ? Optional.of(semverValue) : Optional.<Long>empty();

        var metricsCount = response.readUnsignedIntLE();
        Map<CacheMetricsKey, CacheMetrics> cacheMetrics = new HashMap<>();
        for (int i = 0; i < metricsCount; i++) {
            var streamId = response.readUnsignedIntLE();
            var topicId = response.readUnsignedIntLE();
            var partitionId = response.readUnsignedIntLE();
            var hits = readU64AsBigInteger(response);
            var misses = readU64AsBigInteger(response);
            var hitRatio = response.readFloatLE();
            var key = new CacheMetricsKey(streamId, topicId, partitionId);
            cacheMetrics.put(key, new CacheMetrics(hits, misses, hitRatio));
        }

        var threadsCount = response.readUnsignedIntLE();
        var freeDiskSpace = readU64AsBigInteger(response);
        var totalDiskSpace = readU64AsBigInteger(response);

        var openFilesCount = BigInteger.ZERO;
        var openFilesLimit = BigInteger.ZERO;
        // Servers that predate the open files fields end the reply at total_disk_space.
        if (response.isReadable()) {
            if (response.readableBytes() < OPEN_FILES_FIELDS_BYTES) {
                throw new IggyMalformedResponseException(
                        "Truncated open files fields: " + response.readableBytes() + " bytes left");
            }
            openFilesCount = readU64AsBigInteger(response);
            openFilesLimit = readU64AsBigInteger(response);
        }

        return new Stats(
                processId,
                cpuUsage,
                totalCpuUsage,
                memoryUsage.toString(),
                totalMemory.toString(),
                availableMemory.toString(),
                runTime,
                startTime,
                readBytes.toString(),
                writtenBytes.toString(),
                messagesSizeBytes.toString(),
                streamsCount,
                topicsCount,
                partitionsCount,
                segmentsCount,
                messagesCount,
                clientsCount,
                consumerGroupsCount,
                hostname,
                osName,
                osVersion,
                kernelVersion,
                iggyServerVersion,
                iggyServerSemver,
                cacheMetrics,
                threadsCount,
                freeDiskSpace.toString(),
                totalDiskSpace.toString(),
                openFilesCount,
                openFilesLimit);
    }

    public static ClientInfoDetails readClientInfoDetails(ByteBuf response) {
        var clientInfo = readClientInfo(response);
        var consumerGroups = new ArrayList<ConsumerGroupInfo>();
        for (int i = 0; i < clientInfo.consumerGroupsCount(); i++) {
            consumerGroups.add(readConsumerGroupInfo(response));
        }

        return new ClientInfoDetails(clientInfo, consumerGroups);
    }

    public static ClientInfo readClientInfo(ByteBuf response) {
        var clientId = response.readUnsignedIntLE();
        var userId = response.readUnsignedIntLE();
        var userIdOptional = Optional.<Long>empty();
        if (userId != NO_USER_ID) {
            userIdOptional = Optional.of(userId);
        }
        var transport = switch (response.readUnsignedByte()) {
            case 1 -> "Tcp";
            case 2 -> "Quic";
            case 4 -> "WebSocket";
            case 5 -> "Ipc";
            default -> "Unknown";
        };
        var addressLength = response.readUnsignedIntLE();
        var address = response.readCharSequence(toInt(addressLength), StandardCharsets.UTF_8)
                .toString();
        var consumerGroupsCount = response.readUnsignedIntLE();
        return new ClientInfo(clientId, userIdOptional, address, transport, consumerGroupsCount);
    }

    public static ConsumerGroupInfo readConsumerGroupInfo(ByteBuf response) {
        var streamId = response.readUnsignedIntLE();
        var topicId = response.readUnsignedIntLE();
        var groupId = response.readUnsignedIntLE();

        return new ConsumerGroupInfo(streamId, topicId, groupId);
    }

    /**
     * Reads a {@code DescribeOptions} response.
     *
     * <p>Wire format: {@code [count:u32][key_len:u8][key][kind:u8][flags:u8][default_len:u32][default]
     * [description_len:u32][description]}*. A scope with no catalog keys answers with a zero count
     * rather than an error.
     */
    public static List<OptionSpec> readOptionSpecs(ByteBuf response) {
        var count = response.readUnsignedIntLE();
        int specsCount =
                validatedCollectionSize(count, response.readableBytes(), MIN_OPTION_SPEC_BYTES, "Option count");
        List<OptionSpec> specs = new ArrayList<>(specsCount);
        for (int i = 0; i < specsCount; i++) {
            var keyLength = response.readUnsignedByte();
            if (keyLength > response.readableBytes()) {
                throw new IggyMalformedResponseException("Truncated option key at entry " + i);
            }
            var key =
                    response.readCharSequence(keyLength, StandardCharsets.UTF_8).toString();

            var kindCode = response.readUnsignedByte();
            var flags = response.readUnsignedByte();
            var defaultValue = readU32PrefixedBytes(response, "option default value for '" + key + "'");
            var description = readU32PrefixedString(response, "option description for '" + key + "'");

            specs.add(new OptionSpec(
                    key, new HeaderValue(HeaderKind.fromCode(kindCode), defaultValue), description, flags));
        }

        return specs;
    }

    public static ClusterMetadata readClusterMetadata(ByteBuf response) {
        var name = readU32PrefixedString(response, "cluster name");
        var nodesCount = response.readUnsignedIntLE();
        if (nodesCount > response.readableBytes() / MIN_CLUSTER_NODE_BYTES) {
            throw new IggyMalformedResponseException("Cluster nodes count " + nodesCount
                    + " exceeds remaining payload of " + response.readableBytes() + " bytes");
        }
        List<ClusterNode> nodes = new ArrayList<>(toInt(nodesCount));
        for (int i = 0; i < nodesCount; i++) {
            nodes.add(readClusterNode(response));
        }
        return new ClusterMetadata(name, nodes);
    }

    /**
     * Reads {@code [name_len:u32][name][geo_origin_len:u32][geo_origin][has_cluster_uid:u8][cluster_uid:u128]},
     * little-endian. The uid is on the wire in both cases, and zero when the marker is 0.
     */
    public static ClusterIdentity readClusterIdentity(ByteBuf response) {
        var name = readU32PrefixedString(response, "cluster name");
        var geoOrigin = readU32PrefixedString(response, "cluster geo origin");
        if (response.readableBytes() < Byte.BYTES + CLUSTER_UID_BYTES) {
            throw new IggyMalformedResponseException("Cluster identity needs " + (Byte.BYTES + CLUSTER_UID_BYTES)
                    + " bytes for its cluster uid, got " + response.readableBytes());
        }
        short hasClusterUid = response.readUnsignedByte();
        if (hasClusterUid > 1) {
            throw new IggyMalformedResponseException("Cluster uid marker must be 0 or 1, got " + hasClusterUid);
        }
        var littleEndian = new byte[CLUSTER_UID_BYTES];
        response.readBytes(littleEndian);
        ArrayUtils.reverse(littleEndian);
        Optional<ClusterUid> clusterUid =
                hasClusterUid == 1 ? Optional.of(new ClusterUid(new BigInteger(1, littleEndian))) : Optional.empty();
        return new ClusterIdentity(name, Optional.of(geoOrigin), clusterUid);
    }

    public static ClusterNode readClusterNode(ByteBuf response) {
        int replicaId = response.readUnsignedByte();
        var name = readU32PrefixedString(response, "cluster node name");
        var ip = readU32PrefixedString(response, "cluster node ip");
        var tcpPort = response.readUnsignedShortLE();
        var quicPort = response.readUnsignedShortLE();
        var httpPort = response.readUnsignedShortLE();
        var websocketPort = response.readUnsignedShortLE();
        var role = ClusterNodeRole.fromCode(response.readUnsignedByte());
        var status = ClusterNodeStatus.fromCode(response.readUnsignedByte());
        return new ClusterNode(
                replicaId, name, ip, new TransportEndpoints(tcpPort, quicPort, httpPort, websocketPort), role, status);
    }

    /**
     * Reads a metadata changes answer. A group or kind this build does not know is kept with its raw body, while a
     * truncated answer, a body with trailing bytes, an unknown reason code and a known kind under the wrong group
     * are malformed.
     */
    public static MetadataChanges readMetadataChanges(ByteBuf response) {
        return readMetadataChangesPart(() -> MetadataChangesReader.readAnswer(response));
    }

    /** Reads one change record envelope with its body. */
    public static MetadataChangeRecord readMetadataChangeRecord(ByteBuf record) {
        return readMetadataChangesPart(() -> MetadataChangesReader.readRecord(record));
    }

    /** Reads one current state item envelope with its body. */
    public static MetadataCurrentItem readMetadataCurrentItem(ByteBuf item) {
        return readMetadataChangesPart(() -> MetadataChangesReader.readItem(item));
    }

    /** Decodes a change body under its group and kind codes, all of {@code body} and nothing past it. */
    public static MetadataChangeBody readMetadataChangeBody(int group, int kind, ByteBuf body) {
        return readMetadataChangesPart(() -> MetadataChangesReader.readChangeBody(group, kind, body));
    }

    /** Decodes a current state item body under its group code, all of {@code body} and nothing past it. */
    public static MetadataChangeBody readMetadataItemBody(int group, ByteBuf body) {
        return readMetadataChangesPart(() -> MetadataChangesReader.readItemBody(group, body));
    }

    /**
     * Reads the reply of a list command: {@code [next_len:u8][next][count:u32][item]*}. A body short of {@code count}
     * items, or with bytes after them, is malformed. The next cursor keeps its bytes as they came, because only the
     * server reads them.
     */
    public static <T> Page<T> readPage(ByteBuf response, Function<ByteBuf, T> readItem) {
        try {
            byte[] next = new byte[response.readUnsignedByte()];
            response.readBytes(next);
            long count = response.readUnsignedIntLE();
            // A server never sends more than MAX_LIMIT items, so a larger count does not size the allocation.
            List<T> items = new ArrayList<>((int) Math.min(count, PageQuery.MAX_LIMIT));
            for (long index = 0; index < count; index++) {
                items.add(readItem.apply(response));
            }
            if (response.isReadable()) {
                throw new IggyMalformedResponseException(
                        "Malformed page: " + response.readableBytes() + " bytes after its " + count + " items");
            }
            // A cursor has 1 to 255 bytes, so a next of 0 bytes marks the last page.
            return new Page<>(items, PageCursor.fromBytes(next));
        } catch (IndexOutOfBoundsException truncated) {
            throw new IggyMalformedResponseException("Malformed page: it is truncated", truncated);
        }
    }

    public static UserInfoDetails readUserInfoDetails(ByteBuf response) {
        var userInfo = readUserInfo(response);

        Optional<Permissions> permissionsOptional = Optional.empty();
        if (response.readBoolean()) {
            var permissions = readPermissions(response);
            permissionsOptional = Optional.of(permissions);
        } else {
            // No-permissions marker is u32_le(0): the flag byte above was its
            // first byte, skip the remaining three zero bytes.
            response.skipBytes(3);
        }

        return new UserInfoDetails(userInfo, permissionsOptional);
    }

    public static Permissions readPermissions(ByteBuf response) {
        var _permissionsLength = response.readUnsignedIntLE();
        var globalPermissions = readGlobalPermissions(response);
        Map<Long, StreamPermissions> streamPermissionsMap = new HashMap<>();
        while (response.readBoolean()) {
            var streamId = response.readUnsignedIntLE();
            var streamPermissions = readStreamPermissions(response);
            streamPermissionsMap.put(streamId, streamPermissions);
        }
        return new Permissions(globalPermissions, streamPermissionsMap);
    }

    public static StreamPermissions readStreamPermissions(ByteBuf response) {
        var manageStream = response.readBoolean();
        var readStream = response.readBoolean();
        var manageTopics = response.readBoolean();
        var readTopics = response.readBoolean();
        var pollMessages = response.readBoolean();
        var sendMessages = response.readBoolean();
        Map<Long, TopicPermissions> topicPermissionsMap = new HashMap<>();
        while (response.readBoolean()) {
            var topicId = response.readUnsignedIntLE();
            var topicPermissions = readTopicPermissions(response);
            topicPermissionsMap.put(topicId, topicPermissions);
        }
        return new StreamPermissions(
                manageStream, readStream, manageTopics, readTopics, pollMessages, sendMessages, topicPermissionsMap);
    }

    public static TopicPermissions readTopicPermissions(ByteBuf response) {
        var manageTopic = response.readBoolean();
        var readTopic = response.readBoolean();
        var pollMessages = response.readBoolean();
        var sendMessages = response.readBoolean();
        return new TopicPermissions(manageTopic, readTopic, pollMessages, sendMessages);
    }

    public static GlobalPermissions readGlobalPermissions(ByteBuf response) {
        var manageServers = response.readBoolean();
        var readServers = response.readBoolean();
        var manageUsers = response.readBoolean();
        var readUsers = response.readBoolean();
        var manageStreams = response.readBoolean();
        var readStreams = response.readBoolean();
        var manageTopics = response.readBoolean();
        var readTopics = response.readBoolean();
        var pollMessages = response.readBoolean();
        var sendMessages = response.readBoolean();
        return new GlobalPermissions(
                manageServers,
                readServers,
                manageUsers,
                readUsers,
                manageStreams,
                readStreams,
                manageTopics,
                readTopics,
                pollMessages,
                sendMessages);
    }

    public static UserInfo readUserInfo(ByteBuf response) {
        var userId = response.readUnsignedIntLE();
        var createdAt = readU64AsBigInteger(response);
        var statusCode = response.readByte();
        var status = UserStatus.fromCode(statusCode);
        var usernameLength = response.readUnsignedByte();
        var username = response.readCharSequence(usernameLength, StandardCharsets.UTF_8)
                .toString();
        var options = readOptionsBlock(response, "user explicit options");
        var derivedOptions = readOptionsBlock(response, "user derived options");
        return new UserInfo(userId, createdAt, status, username, options, derivedOptions);
    }

    public static RawPersonalAccessToken readRawPersonalAccessToken(ByteBuf response) {
        var tokenLength = response.readUnsignedByte();
        var token =
                response.readCharSequence(tokenLength, StandardCharsets.UTF_8).toString();
        return new RawPersonalAccessToken(token);
    }

    public static PersonalAccessTokenInfo readPersonalAccessTokenInfo(ByteBuf response) {
        var nameLength = response.readUnsignedByte();
        var name = response.readCharSequence(nameLength, StandardCharsets.UTF_8).toString();
        var expiry = readU64AsBigInteger(response);
        Optional<BigInteger> expiryOptional = expiry.equals(BigInteger.ZERO) ? Optional.empty() : Optional.of(expiry);
        return new PersonalAccessTokenInfo(name, expiryOptional);
    }

    /**
     * Reads a {@code u32}-length-prefixed options block into its entries.
     *
     * <p>Keys are always UTF-8 strings; values keep the kind the server sent, so a kind this
     * build has no name for is dropped rather than failing the whole response - the wire
     * contract forwards unknown value kinds so a mixed-version cluster can round-trip them.
     */
    static Map<String, HeaderValue> readOptionsBlock(ByteBuf buffer, String field) {
        if (buffer.readableBytes() < Integer.BYTES) {
            throw new IggyMalformedResponseException("Missing length prefix for " + field);
        }
        var optionsLength = buffer.readUnsignedIntLE();
        if (optionsLength > buffer.readableBytes()) {
            throw new IggyMalformedResponseException("Length " + optionsLength + " for " + field
                    + " exceeds remaining payload of " + buffer.readableBytes() + " bytes");
        }
        if (optionsLength == 0) {
            return Map.of();
        }

        ByteBuf options = buffer.readSlice(toInt(optionsLength));
        Map<String, HeaderValue> entries = new LinkedHashMap<>();
        while (options.isReadable()) {
            readOptionEntry(options, field, entries);
        }
        return entries;
    }

    private static void readOptionEntry(ByteBuf options, String field, Map<String, HeaderValue> entries) {
        // The key kind is read and dropped: wire validation already enforces that
        // every option key is a UTF-8 string.
        readOptionFieldKind(options, field, "key");
        var key = new String(readOptionFieldValue(options, field, "key"), StandardCharsets.UTF_8);

        var valueKindCode = readOptionFieldKind(options, field, "value for '" + key + "'");
        byte[] value = readOptionFieldValue(options, field, "value for '" + key + "'");
        try {
            entries.put(key, new HeaderValue(HeaderKind.fromCode(valueKindCode), value));
        } catch (IggyInvalidArgumentException unknownKind) {
            // A newer peer's value kind: keep every other entry readable.
        }
    }

    private static short readOptionFieldKind(ByteBuf options, String field, String what) {
        if (options.readableBytes() < 1 + Integer.BYTES) {
            throw new IggyMalformedResponseException("Truncated " + what + " header in " + field);
        }
        return options.readUnsignedByte();
    }

    private static byte[] readOptionFieldValue(ByteBuf options, String field, String what) {
        var length = options.readUnsignedIntLE();
        if (length > options.readableBytes()) {
            throw new IggyMalformedResponseException("Truncated " + what + " in " + field);
        }
        byte[] value = newByteArray(length);
        options.readBytes(value);
        return value;
    }

    private static byte[] readU32PrefixedBytes(ByteBuf buffer, String field) {
        if (buffer.readableBytes() < Integer.BYTES) {
            throw new IggyMalformedResponseException("Missing length prefix for " + field);
        }
        var length = buffer.readUnsignedIntLE();
        if (length > buffer.readableBytes()) {
            throw new IggyMalformedResponseException("Length " + length + " for " + field
                    + " exceeds remaining payload of " + buffer.readableBytes() + " bytes");
        }
        byte[] value = newByteArray(length);
        buffer.readBytes(value);
        return value;
    }

    private static String readU32PrefixedString(ByteBuf buffer, String field) {
        if (buffer.readableBytes() < Integer.BYTES) {
            throw new IggyMalformedResponseException("Missing length prefix for " + field);
        }
        var length = buffer.readUnsignedIntLE();
        if (length > buffer.readableBytes()) {
            throw new IggyMalformedResponseException("Length " + length + " for " + field
                    + " exceeds remaining payload of " + buffer.readableBytes() + " bytes");
        }
        return buffer.readCharSequence(toInt(length), StandardCharsets.UTF_8).toString();
    }

    private static List<Integer> readNodeIds(ByteBuf buffer, String field) {
        if (!buffer.isReadable()) {
            throw new IggyMalformedResponseException("Missing count for " + field);
        }
        int count = validatedCollectionSize(
                buffer.readUnsignedByte(), buffer.readableBytes(), Byte.BYTES, field + " count");
        List<Integer> nodeIds = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            nodeIds.add((int) buffer.readUnsignedByte());
        }
        return nodeIds;
    }

    static int validatedCollectionSize(long count, int readableBytes, int entryBytes, String field) {
        if (count > readableBytes / entryBytes) {
            throw new IggyMalformedResponseException(
                    field + " " + count + " exceeds remaining payload of " + readableBytes + " bytes");
        }
        return Math.toIntExact(count);
    }

    private static <T> T readMetadataChangesPart(Supplier<T> reader) {
        try {
            return reader.get();
        } catch (IndexOutOfBoundsException truncated) {
            throw new IggyMalformedResponseException("Malformed metadata changes answer: it is truncated", truncated);
        }
    }

    static BigInteger readU64AsBigInteger(ByteBuf buffer) {
        return unsignedLong(buffer.readLongLE());
    }

    private static BigInteger unsignedLong(long value) {
        if (value >= 0) {
            return BigInteger.valueOf(value);
        }
        return new BigInteger(1, new byte[] {
            (byte) (value >>> 56),
            (byte) (value >>> 48),
            (byte) (value >>> 40),
            (byte) (value >>> 32),
            (byte) (value >>> 24),
            (byte) (value >>> 16),
            (byte) (value >>> 8),
            (byte) value
        });
    }

    private static MessageId readDecodedMessageId(ByteBuffer buffer) {
        return new DecodedMessageId(buffer.getLong(), buffer.getLong());
    }

    private static int toInt(Long size) {
        return Math.toIntExact(size);
    }

    private static byte[] newByteArray(Long size) {
        return new byte[size.intValue()];
    }

    private record BatchHeader(
            BigInteger baseOffset,
            long baseOffsetRaw,
            BigInteger baseTimestamp,
            BigInteger originTimestamp,
            long originTimestampRaw,
            int blobLength) {
        ByteBuffer readFrames(ByteBuf records) {
            return records.readSlice(blobLength).nioBuffer().order(ByteOrder.LITTLE_ENDIAN);
        }
    }

    private record UserHeaderField(HeaderKind kind, byte[] value) {}

    /** Partition id and wire status of one validated fetch section. */
    public record FetchSectionStatus(long partitionId, long status) {}
}
