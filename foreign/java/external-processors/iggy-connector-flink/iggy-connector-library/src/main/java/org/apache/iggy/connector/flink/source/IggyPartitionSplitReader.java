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
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.connector.config.OffsetConfig.OffsetResetStrategy;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.connector.serialization.RecordMetadata;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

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
 * the group stored as itself, which a source of an earlier version stored, and without either where the reset
 * strategy says. A split whose offset belongs to the log of another cluster starts as one without an offset.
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
    private final OffsetResetStrategy resetStrategy;
    private final Supplier<CompletableFuture<String>> clusterName;
    private final StreamId streamId;
    private final TopicId topicId;
    private final Optional<Long> partitionId;

    // Read and written by one poll at a time: the caller waits for each poll before it sends the next one.
    private boolean started;
    private boolean skipExpected;

    @Nullable private String cluster;

    private long fetchOffset;
    private long nextOffset;

    /**
     * Creates a new partition split reader whose split starts at the first message without stored offsets, and that
     * looks up the name of the cluster itself.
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
        this(
                asyncClient,
                split,
                deserializer,
                consumerGroup,
                pollBatchSize,
                OffsetResetStrategy.EARLIEST,
                clusterNameOf(asyncClient));
    }

    /**
     * Creates a new partition split reader.
     *
     * @param asyncClient   the async Iggy client
     * @param split         the source split to read from
     * @param deserializer  the deserialization schema
     * @param consumerGroup the Iggy consumer group whose external offsets hold the positions of the source
     * @param pollBatchSize number of messages to fetch per poll
     * @param resetStrategy where a split starts when the consumer group stored no offset for its partition
     * @param clusterName   the name of the cluster that the client reads, which the readers of one source share
     */
    public IggyPartitionSplitReader(
            AsyncIggyTcpClient asyncClient,
            IggySourceSplit split,
            DeserializationSchema<T> deserializer,
            ConsumerId consumerGroup,
            long pollBatchSize,
            OffsetResetStrategy resetStrategy,
            Supplier<CompletableFuture<String>> clusterName) {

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
        this.resetStrategy = Objects.requireNonNull(resetStrategy, "resetStrategy");
        this.clusterName = Objects.requireNonNull(clusterName, "clusterName");
        this.streamId = IggyIdentifiers.streamId(split);
        this.topicId = IggyIdentifiers.topicId(split);
        this.partitionId = Optional.of((long) split.getPartitionId());
        this.nextOffset = split.getNextOffset().orElse(GROUP_OFFSET);
        this.fetchOffset = nextOffset;
    }

    /**
     * Polls the messages after the last polled one, and blocks until they arrive. The caller emits them in order and
     * reports each with {@link #markEmitted(long)}.
     *
     * @return the polled messages, empty if no messages are available
     * @throws ConnectorException if polling fails
     */
    public List<PolledRecord<T>> poll() {
        try {
            return pollAsync().join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof ConnectorException failure ? failure : e;
        }
    }

    /**
     * Sends the poll of the messages after the last polled one. The caller waits for it before the next poll, emits
     * the messages in order and reports each with {@link #markEmitted(long)}.
     *
     * @return the polled messages, empty if no messages are available, or a future that fails with a
     *         {@link ConnectorException} if polling fails
     */
    public CompletableFuture<List<PolledRecord<T>>> pollAsync() {
        CompletableFuture<List<PolledRecord<T>>> polled;
        try {
            polled =
                    (started ? CompletableFuture.<Void>completedFuture(null) : start()).thenCompose(ignored -> fetch());
        } catch (RuntimeException e) {
            polled = CompletableFuture.failedFuture(e);
        }
        return polled.handle((records, error) -> {
            if (error == null) {
                return records;
            }
            Throwable cause =
                    error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
            if (cause instanceof ConnectorException failure) {
                throw failure;
            }
            throw new ConnectorException(
                    "Failed to poll messages from partition " + split.getPartitionId(),
                    cause,
                    ConnectorException.ErrorCode.RESOURCE_EXHAUSTED,
                    true);
        });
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
     * The split as a checkpoint holds it: starting after the last emitted message, in the log of the cluster it was
     * read from, or where the group's offset put it.
     *
     * @return the source split
     */
    public IggySourceSplit getSplit() {
        if (nextOffset == GROUP_OFFSET) {
            return split.getNextOffset().isPresent() ? split.withGroupOffset() : split;
        }
        IggySourceSplit positioned = split.withNextOffset(nextOffset);
        return cluster == null ? positioned : positioned.withCluster(cluster);
    }

    private CompletableFuture<Void> start() {
        return clusterName.get().thenCompose(name -> {
            cluster = name;
            Optional<String> checkpointed = split.getCluster();
            if (fetchOffset != GROUP_OFFSET
                    && checkpointed.isPresent()
                    && !checkpointed.get().equals(name)) {
                log.warn(
                        "Split {} holds offset {} of the log of cluster {}, which is not this cluster {}, so it starts"
                                + " from the offsets of consumer group {}",
                        split.splitId(),
                        fetchOffset,
                        checkpointed.get(),
                        name,
                        groupConsumer.id());
                fetchOffset = GROUP_OFFSET;
                nextOffset = GROUP_OFFSET;
            }
            if (fetchOffset != GROUP_OFFSET) {
                started = true;
                return CompletableFuture.completedFuture(null);
            }
            return startOffset().thenAccept(offset -> {
                fetchOffset = offset;
                nextOffset = offset;
                started = true;
            });
        });
    }

    private CompletableFuture<List<PolledRecord<T>>> fetch() {
        long requested = fetchOffset;
        return asyncClient
                .messages()
                .pollMessages(
                        streamId,
                        topicId,
                        partitionId,
                        pollingConsumer,
                        PollingStrategy.offset(BigInteger.valueOf(requested)),
                        pollBatchSize,
                        false)
                .thenApply(polled -> records(polled, requested));
    }

    private List<PolledRecord<T>> records(PolledMessages polledMessages, long requested) {
        List<PolledRecord<T>> records =
                new ArrayList<>(polledMessages.messages().size());
        for (Message message : polledMessages.messages()) {
            long offset = message.header().offset().longValueExact();
            if (offset < fetchOffset) {
                continue;
            }
            if (records.isEmpty() && offset > requested && !skipExpected) {
                log.warn(
                        "Split {} lost offsets {} to {}: retention removed them before the source read them",
                        split.splitId(),
                        requested,
                        offset - 1);
            }
            long timestampMicros = message.header().timestamp().longValue();
            records.add(new PolledRecord<>(
                    this, offset, timestampMicros / MICROS_PER_MILLI, deserialize(message, offset, timestampMicros)));
            fetchOffset = offset + 1;
        }
        if (!records.isEmpty()) {
            skipExpected = false;
        }
        log.debug(
                "Polled {} messages of partition {} of {}/{}, next fetch offset {}",
                records.size(),
                split.getPartitionId(),
                split.getStreamId(),
                split.getTopicId(),
                fetchOffset);
        return records;
    }

    private CompletableFuture<Long> startOffset() {
        return storedOffset(externalGroup).thenCompose(external -> {
            if (external.isPresent()) {
                return CompletableFuture.completedFuture(external.getAsLong() + 1);
            }
            return storedOffset(groupConsumer).thenCompose(stored -> {
                if (stored.isPresent()) {
                    log.info(
                            "Split {} has no external offset of consumer group {}, so it starts after the offset {}"
                                    + " that the group stored as itself",
                            split.splitId(),
                            groupConsumer.id(),
                            stored.getAsLong());
                    return CompletableFuture.completedFuture(stored.getAsLong() + 1);
                }
                return resetOffset();
            });
        });
    }

    private CompletableFuture<Long> resetOffset() {
        return switch (resetStrategy) {
            case EARLIEST -> {
                // Offset 0 reads from the first message that retention kept, which is no loss.
                skipExpected = true;
                yield CompletableFuture.completedFuture(0L);
            }
            case LATEST ->
                asyncClient
                        .messages()
                        .pollMessages(
                                streamId, topicId, partitionId, pollingConsumer, PollingStrategy.last(), 1L, false)
                        .thenApply(polled -> polled.messages().isEmpty()
                                ? 0L
                                : polled.messages()
                                                .get(polled.messages().size() - 1)
                                                .header()
                                                .offset()
                                                .longValueExact()
                                        + 1);
            case NONE ->
                CompletableFuture.failedFuture(new ConnectorException(
                        "Split " + split.splitId() + " has no offset of consumer group " + groupConsumer.id()
                                + " and the reset strategy is NONE",
                        ConnectorException.ErrorCode.OFFSET_ERROR,
                        false));
        };
    }

    private CompletableFuture<OptionalLong> storedOffset(Consumer consumer) {
        return asyncClient
                .consumerOffsets()
                .getConsumerOffset(streamId, topicId, partitionId, consumer)
                .thenApply(stored -> stored.map(ConsumerOffsetInfo::storedOffset)
                        .map(offset -> OptionalLong.of(offset.longValueExact()))
                        .orElse(OptionalLong.empty()));
    }

    private List<T> deserialize(Message message, long offset, long timestampMicros) {
        try {
            RecordMetadata metadata = RecordMetadata.ofPolled(
                    split.getStreamId(),
                    split.getTopicId(),
                    split.getPartitionId(),
                    offset,
                    split.getOrigin(),
                    timestampMicros,
                    message.userHeaders());
            List<T> values = new ArrayList<>(1);
            deserializer.deserialize(message.payload(), metadata, values::add);
            return values;
        } catch (IOException e) {
            log.warn("Failed to deserialize message at offset {}: {}", offset, e.getMessage(), e);
            return List.of();
        }
    }

    /** Looks up the name of the cluster once, at the first split that needs it. */
    static Supplier<CompletableFuture<String>> clusterNameOf(AsyncIggyTcpClient asyncClient) {
        return new Supplier<>() {
            private CompletableFuture<String> name;

            @Override
            public synchronized CompletableFuture<String> get() {
                if (name == null || name.isCompletedExceptionally()) {
                    name = asyncClient.system().getClusterMetadata().thenApply(ClusterMetadata::name);
                }
                return name;
            }
        };
    }
}
