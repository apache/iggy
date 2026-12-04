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

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Reads messages from a single Iggy partition.
 *
 * <p>Flink assigns the partitions to the readers, so the reader does not join the Iggy consumer group, whose own
 * assignment would differ: the server accepts a group's polls and stores only on the partitions it assigned to the
 * member. The reader polls as a plain consumer from the offset that it tracks itself and stores nothing. The source
 * reader stores the offsets as the group's external offsets when a checkpoint completes, as the Kafka gateway does for
 * a Kafka group.
 *
 * <p>A split without an offset starts after the group's external offset. Without one it starts after the offset that
 * the group stored as itself, which a source of an earlier version stored, and without either at the first message.
 */
public class IggyPartitionSplitReader<T> {
    private static final Logger log = LoggerFactory.getLogger(IggyPartitionSplitReader.class);
    private static final long GROUP_OFFSET = -1L;
    private static final long MICROS_PER_MILLI = 1_000L;

    private final AsyncIggyTcpClient asyncClient;
    private final IggySourceSplit split;
    private final DeserializationSchema<T> deserializer;
    private final Consumer pollingConsumer;
    private final Consumer externalGroup;
    private final Consumer groupConsumer;
    private final long pollBatchSize;
    private final StreamId streamId;
    private final TopicId topicId;

    private long fetchOffset;
    private long nextOffset;

    /**
     * Creates a new partition split reader.
     *
     * @param asyncClient   the async Iggy client
     * @param split         the source split to read from
     * @param deserializer  the deserialization schema
     * @param consumerGroup the Iggy consumer group whose external offsets hold the positions of the source
     * @param pollBatchSize number of messages to fetch per poll
     */
    public IggyPartitionSplitReader(
            AsyncIggyTcpClient asyncClient,
            IggySourceSplit split,
            DeserializationSchema<T> deserializer,
            ConsumerId consumerGroup,
            long pollBatchSize) {

        if (asyncClient == null) {
            throw new IllegalArgumentException("asyncClient cannot be null");
        }
        if (split == null) {
            throw new IllegalArgumentException("split cannot be null");
        }
        if (deserializer == null) {
            throw new IllegalArgumentException("deserializer cannot be null");
        }
        if (consumerGroup == null) {
            throw new IllegalArgumentException("consumerGroup cannot be null");
        }
        if (pollBatchSize <= 0) {
            throw new IllegalArgumentException("pollBatchSize must be > 0");
        }

        this.asyncClient = asyncClient;
        this.split = split;
        this.deserializer = deserializer;
        this.pollingConsumer = Consumer.of(consumerGroup);
        this.externalGroup = Consumer.externalGroup(consumerGroup);
        this.groupConsumer = Consumer.group(consumerGroup);
        this.pollBatchSize = pollBatchSize;
        this.streamId = IggyIdentifiers.streamId(split.getStreamId());
        this.topicId = IggyIdentifiers.topicId(split.getTopicId());
        this.nextOffset = split.getNextOffset().orElse(GROUP_OFFSET);
        this.fetchOffset = nextOffset;
    }

    /**
     * Polls the messages after the last polled one. The caller emits them in order and reports each with
     * {@link #markEmitted(long)}.
     *
     * @return the polled messages, empty if no messages are available
     * @throws ConnectorException if polling fails
     */
    public List<PolledRecord<T>> poll() {
        try {
            if (fetchOffset == GROUP_OFFSET) {
                fetchOffset = startOffset();
                nextOffset = fetchOffset;
            }
            PolledMessages polledMessages = asyncClient
                    .messages()
                    .pollMessages(
                            streamId,
                            topicId,
                            Optional.of((long) split.getPartitionId()),
                            pollingConsumer,
                            PollingStrategy.offset(BigInteger.valueOf(fetchOffset)),
                            pollBatchSize,
                            false)
                    .join();

            List<PolledRecord<T>> records =
                    new ArrayList<>(polledMessages.messages().size());
            for (Message message : polledMessages.messages()) {
                long offset = message.header().offset().longValueExact();
                if (offset < fetchOffset) {
                    continue;
                }
                long timestampMicros = message.header().timestamp().longValue();
                records.add(new PolledRecord<>(
                        this,
                        offset,
                        timestampMicros / MICROS_PER_MILLI,
                        deserialize(message, offset, timestampMicros)));
                fetchOffset = offset + 1;
            }
            log.debug(
                    "Polled {} messages of partition {} of {}/{}, next fetch offset {}",
                    records.size(),
                    split.getPartitionId(),
                    split.getStreamId(),
                    split.getTopicId(),
                    fetchOffset);
            return records;

        } catch (RuntimeException e) {
            throw new ConnectorException(
                    "Failed to poll messages from partition " + split.getPartitionId(),
                    e,
                    ConnectorException.ErrorCode.RESOURCE_EXHAUSTED,
                    true);
        }
    }

    /**
     * Records that the message at {@code offset}, which {@link #poll()} returned, has been emitted.
     *
     * @param offset the offset of the emitted message
     */
    public void markEmitted(long offset) {
        nextOffset = offset + 1;
    }

    /**
     * The offset of the next message to emit, or empty until a split that starts at the consumer group's offset has
     * read that offset.
     *
     * @return the next offset
     */
    public OptionalLong getNextOffset() {
        return nextOffset == GROUP_OFFSET ? OptionalLong.empty() : OptionalLong.of(nextOffset);
    }

    /**
     * The ID of the split being read.
     *
     * @return the split ID
     */
    public String splitId() {
        return split.splitId();
    }

    /**
     * Whether the split reads a shadow topic.
     *
     * @return true for a split of a shadow topic
     */
    public boolean readsShadow() {
        return split.getOrigin().isPresent();
    }

    /**
     * The split as a checkpoint holds it: starting after the last emitted message, or where the group's offset put
     * it.
     *
     * @return the source split
     */
    public IggySourceSplit getSplit() {
        return nextOffset == GROUP_OFFSET ? split : split.withNextOffset(nextOffset);
    }

    private long startOffset() {
        OptionalLong external = storedOffset(externalGroup);
        if (external.isPresent()) {
            return external.getAsLong() + 1;
        }
        OptionalLong stored = storedOffset(groupConsumer);
        if (stored.isPresent()) {
            log.info(
                    "Split {} has no external offset of consumer group {}, so it starts after the offset {} that the"
                            + " group stored as itself",
                    split.splitId(),
                    groupConsumer.id(),
                    stored.getAsLong());
            return stored.getAsLong() + 1;
        }
        return 0L;
    }

    private OptionalLong storedOffset(Consumer consumer) {
        return asyncClient
                .consumerOffsets()
                .getConsumerOffset(streamId, topicId, Optional.of((long) split.getPartitionId()), consumer)
                .join()
                .map(ConsumerOffsetInfo::storedOffset)
                .map(offset -> OptionalLong.of(offset.longValueExact()))
                .orElse(OptionalLong.empty());
    }

    private T deserialize(Message message, long offset, long timestampMicros) {
        try {
            RecordMetadata metadata = RecordMetadata.of(
                    split.getStreamId(),
                    split.getTopicId(),
                    split.getPartitionId(),
                    offset,
                    split.getOrigin(),
                    timestampMicros,
                    headers(message));
            return deserializer.deserialize(message.payload(), metadata);
        } catch (IOException e) {
            log.warn("Failed to deserialize message at offset {}: {}", offset, e.getMessage(), e);
            return null;
        }
    }

    private static Map<String, byte[]> headers(Message message) {
        Map<HeaderKey, HeaderValue> userHeaders = message.userHeaders();
        if (userHeaders == null || userHeaders.isEmpty()) {
            return Map.of();
        }
        Map<String, byte[]> headers = new HashMap<>(userHeaders.size() * 2);
        userHeaders.forEach((key, value) -> headers.put(key.toString(), value.value()));
        return headers;
    }
}
