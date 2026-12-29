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

package org.apache.iggy.connector.flink.sink;

import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.SerializationSchema;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.Partitioning;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Sink writer implementation for writing records to Iggy.
 * Buffers records and flushes them in batches for efficiency.
 *
 * <p>A record is serialized when it is written, so a record that cannot be serialized fails that write and never
 * reaches the buffer that {@link #close()} flushes, and a buffered record does not depend on an object that Flink may
 * reuse for the next record.
 */
public class IggySinkWriter<T> implements SinkWriter<T> {

    private static final Logger log = LoggerFactory.getLogger(IggySinkWriter.class);

    private final IggyTcpClient tcpClient;
    private final String streamId;
    private final String topicId;
    private final SerializationSchema<T> serializer;
    private final int batchSize;
    private final Duration flushInterval;
    private final PartitioningStrategy partitioningStrategy;

    private final Map<Optional<Integer>, List<Message>> buffer;
    private int bufferedRecords;
    private long lastFlushTime;
    private long totalWritten;

    /**
     * Strategy for determining partition assignment.
     */
    public enum PartitioningStrategy {
        BALANCED,
        PARTITION_ID,
        MESSAGE_KEY,
    }

    /**
     * Creates a new sink writer.
     *
     * @param tcpClient            the TCP Iggy client
     * @param streamId             the stream identifier
     * @param topicId              the topic identifier
     * @param serializer           the serialization schema
     * @param batchSize            maximum number of records to buffer before flushing
     * @param flushInterval        maximum time to wait before flushing
     * @param partitioningStrategy the partitioning strategy
     */
    public IggySinkWriter(
            IggyTcpClient tcpClient,
            String streamId,
            String topicId,
            SerializationSchema<T> serializer,
            int batchSize,
            Duration flushInterval,
            PartitioningStrategy partitioningStrategy) {
        if (tcpClient == null) {
            throw new IllegalArgumentException("tcpClient cannot be null");
        }
        if (StringUtils.isBlank(streamId)) {
            throw new IllegalArgumentException("streamId cannot be null or empty");
        }
        if (StringUtils.isBlank(topicId)) {
            throw new IllegalArgumentException("topicId cannot be null or empty");
        }
        if (serializer == null) {
            throw new IllegalArgumentException("serializer cannot be null");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be > 0");
        }
        if (flushInterval == null || flushInterval.isNegative()) {
            throw new IllegalArgumentException("flushInterval must be positive");
        }

        this.tcpClient = tcpClient;
        this.streamId = streamId;
        this.topicId = topicId;
        this.serializer = serializer;
        this.batchSize = batchSize;
        this.flushInterval = flushInterval;
        this.partitioningStrategy = partitioningStrategy != null ? partitioningStrategy : PartitioningStrategy.BALANCED;

        this.buffer = new LinkedHashMap<>();
        this.lastFlushTime = System.currentTimeMillis();
        this.totalWritten = 0;
    }

    @Override
    public void write(T element, Context context) throws IOException {
        log.debug("IggySinkWriter.write() called - element: {}, buffer size: {}", element, bufferedRecords);
        // Flink or the serializer may reuse the same array before the batch is flushed.
        byte[] payload = serializer.serialize(element).clone();
        Optional<Integer> partitionKey = partitioningStrategy == PartitioningStrategy.BALANCED
                ? Optional.empty()
                : serializer.extractPartitionKey(element);
        Message message = createMessage(payload);
        buffer.computeIfAbsent(partitionKey, ignored -> new ArrayList<>()).add(message);
        bufferedRecords++;

        // Flush if batch size reached or flush interval exceeded
        if (bufferedRecords >= batchSize || shouldFlushByTime()) {
            log.debug("IggySinkWriter: Flushing buffer of size {}", bufferedRecords);
            flush(false);
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
        if (buffer.isEmpty()) {
            log.debug("IggySinkWriter.flush() - buffer is empty, skipping");
            return;
        }

        log.debug(
                "IggySinkWriter.flush() - flushing {} messages to stream={}, topic={}",
                bufferedRecords,
                streamId,
                topicId);

        try {
            StreamId stream = parseStreamId(streamId);
            TopicId topic = parseTopicId(topicId);
            Iterator<Map.Entry<Optional<Integer>, List<Message>>> groups =
                    buffer.entrySet().iterator();
            while (groups.hasNext()) {
                Map.Entry<Optional<Integer>, List<Message>> group = groups.next();
                List<Message> messages = group.getValue();
                Partitioning partitioning = determinePartitioning(group.getKey());
                tcpClient.messages().sendMessages(stream, topic, partitioning, messages);
                totalWritten += messages.size();
                bufferedRecords -= messages.size();
                groups.remove();
            }

            lastFlushTime = System.currentTimeMillis();
        } catch (RuntimeException e) {
            log.error("IggySinkWriter.flush() - ERROR: {}", e.getMessage(), e);
            throw new ConnectorException(
                    "Failed to send messages to Iggy", e, ConnectorException.ErrorCode.RESOURCE_EXHAUSTED, true);
        }
    }

    @Override
    public void close() throws Exception {
        Exception flushException = null;
        try {
            flush(true);
        } catch (IOException | RuntimeException e) {
            flushException = e;
        }

        try {
            tcpClient.close();
        } catch (RuntimeException e) {
            if (flushException == null) {
                throw e;
            }
            flushException.addSuppressed(e);
        }

        if (flushException != null) {
            throw flushException;
        }
    }

    /**
     * Checks if flush should occur based on time interval.
     *
     * @return true if flush interval has been exceeded
     */
    private boolean shouldFlushByTime() {
        long timeSinceLastFlush = System.currentTimeMillis() - lastFlushTime;
        return timeSinceLastFlush >= flushInterval.toMillis();
    }

    /**
     * Determines the partitioning strategy for the current batch.
     *
     * @return the partitioning configuration
     */
    private Partitioning determinePartitioning(Optional<Integer> partitionKey) {
        switch (partitioningStrategy) {
            case BALANCED:
                return Partitioning.balanced();
            case PARTITION_ID:
                return partitionKey
                        .map(key -> Partitioning.partitionId(key.longValue()))
                        .orElseGet(Partitioning::balanced);
            case MESSAGE_KEY:
                return partitionKey
                        .map(key -> Partitioning.messagesKey(String.valueOf(key)))
                        .orElseGet(Partitioning::balanced);
            default:
                return Partitioning.balanced();
        }
    }

    /**
     * Parses stream ID from string (supports both numeric and named streams).
     */
    static StreamId parseStreamId(String streamIdStr) {
        try {
            return StreamId.of(Long.parseLong(streamIdStr));
        } catch (NumberFormatException e) {
            return StreamId.of(streamIdStr);
        }
    }

    /**
     * Parses topic ID from string (supports both numeric and named topics).
     */
    private TopicId parseTopicId(String topicIdStr) {
        try {
            return TopicId.of(Long.parseLong(topicIdStr));
        } catch (NumberFormatException e) {
            return TopicId.of(topicIdStr);
        }
    }

    /**
     * Gets the total number of records written.
     *
     * @return total records written
     */
    public long getTotalWritten() {
        return totalWritten;
    }

    /**
     * Gets the current buffer size.
     *
     * @return number of buffered records
     */
    public int getBufferSize() {
        return bufferedRecords;
    }

    /**
     * Creates a Message from raw bytes without String conversion.
     * This avoids charset encoding issues that can corrupt binary data.
     *
     * @param payload the message payload as bytes
     * @return a Message instance
     */
    private Message createMessage(byte[] payload) {
        MessageHeader header = new MessageHeader(
                BigInteger.ZERO,
                MessageId.serverGenerated(),
                BigInteger.ZERO, // offset
                BigInteger.ZERO, // timestamp
                BigInteger.ZERO, // originTimestamp
                0L, // userHeadersLength
                (long) payload.length, // payloadLength
                BigInteger.ZERO // reserved
                );

        return new Message(header, payload, Collections.emptyMap());
    }
}
