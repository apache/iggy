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
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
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
import java.util.concurrent.CancellationException;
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
 * strategy says. A split whose offset belongs to the log of another cluster starts as one without an offset, and so
 * does one whose partition was deleted and recreated since it read its offset: each poll carries the partition context
 * that the offset was read under, which the server refuses for a recreated partition.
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

    // Read and written by one poll or start at a time: the caller waits for each before it reads the position or
    // sends the next poll.
    private boolean skipExpected;

    @Nullable private CompletableFuture<Void> starting;

    @Nullable private String cluster;

    @Nullable private PartitionContext context;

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
        this.context = split.getContext().orElse(null);
    }

    /**
     * Polls the messages after the last polled one, blocks until they arrive, and counts them as emitted. A message
     * that cannot be deserialized is skipped.
     *
     * @return the deserialized messages, empty if no messages are available
     * @throws ConnectorException if polling fails
     */
    public List<T> poll() {
        List<Message> messages;
        try {
            messages = pollMessagesAsync().join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof ConnectorException failure ? failure : e;
        }
        List<T> values = new ArrayList<>(messages.size());
        for (PolledRecord<T> polled : records(messages)) {
            values.addAll(polled.values());
            markEmitted(polled.offset());
        }
        return values;
    }

    /**
     * Sends the poll of the messages after the last polled one. The caller waits for it before the next poll, turns
     * the messages into records with {@link #records(List)} on its own thread, emits them in order and reports each
     * with {@link #markEmitted(long)}.
     *
     * @return the polled messages, empty if no messages are available, or a future that fails with a
     *         {@link ConnectorException} if polling fails. It completes on the event loop of the client.
     */
    CompletableFuture<List<Message>> pollMessagesAsync() {
        CompletableFuture<List<Message>> polled;
        try {
            polled = start().thenCompose(ignored -> fetch());
        } catch (RuntimeException e) {
            polled = CompletableFuture.failedFuture(e);
        }
        return polled.handle((messages, error) -> {
            if (error == null) {
                return messages;
            }
            Throwable cause = unwrap(error);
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
     * Deserializes the messages of a poll, on the calling thread, so a slow decoder does not hold up the event loop
     * that the readers of every split share.
     *
     * @param messages the messages that {@link #pollMessagesAsync()} returned
     * @return the records, in the order of the messages
     */
    List<PolledRecord<T>> records(List<Message> messages) {
        List<PolledRecord<T>> records = new ArrayList<>(messages.size());
        for (Message message : messages) {
            long offset = message.header().offset().longValueExact();
            long timestampMicros = message.header().timestamp().longValue();
            records.add(new PolledRecord<>(
                    this, offset, timestampMicros / MICROS_PER_MILLI, deserialize(message, offset, timestampMicros)));
        }
        return records;
    }

    /**
     * Resolves where the split starts, once: checks that its offset belongs to the log of this cluster, and finds the
     * offset of a split without one. A start that failed runs again at the next call.
     *
     * @return a future that completes once the split has a position
     */
    CompletableFuture<Void> start() {
        if (starting == null || starting.isCompletedExceptionally()) {
            try {
                starting = resolveStart();
            } catch (RuntimeException e) {
                starting = CompletableFuture.failedFuture(e);
            }
        }
        return starting;
    }

    /**
     * Waits for {@link #start()}. A start that fails leaves the split as it was assigned, and the next poll reports the
     * failure.
     */
    void awaitStart() {
        try {
            start().join();
        } catch (CompletionException | CancellationException e) {
            log.debug(
                    "Split {} has no position yet: {}",
                    split.splitId(),
                    unwrap(e).getMessage());
        }
    }

    /**
     * Whether the split started, so its position is one of the log of this cluster and may be stored.
     *
     * @return true once the split has a position
     */
    boolean hasValidatedPosition() {
        return starting != null && starting.isDone() && !starting.isCompletedExceptionally();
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
     * The split as a checkpoint holds it: starting after the last emitted message, in the log of the cluster and under
     * the partition context it was read from, or where the group's offset put it.
     *
     * @return the source split
     */
    public IggySourceSplit getSplit() {
        if (nextOffset == GROUP_OFFSET) {
            return split.getNextOffset().isPresent() ? split.withGroupOffset() : split;
        }
        IggySourceSplit positioned = split.withGroupOffset().withNextOffset(nextOffset);
        if (cluster != null) {
            positioned = positioned.withCluster(cluster);
        }
        return context == null ? positioned : positioned.withContext(context);
    }

    private CompletableFuture<Void> resolveStart() {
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
                context = null;
            }
            if (fetchOffset != GROUP_OFFSET) {
                return CompletableFuture.completedFuture(null);
            }
            return startOffset().thenAccept(offset -> {
                fetchOffset = offset;
                nextOffset = offset;
            });
        });
    }

    private CompletableFuture<List<Message>> fetch() {
        long requested = fetchOffset;
        PartitionContext fence = context;
        PollingStrategy strategy = PollingStrategy.offset(BigInteger.valueOf(requested));
        return asyncClient
                .messages()
                .pollMessages(
                        streamId,
                        topicId,
                        partitionId,
                        pollingConsumer,
                        fence == null ? strategy : strategy.withContext(fence),
                        pollBatchSize,
                        false)
                .handle((polled, error) -> {
                    if (error == null) {
                        return accept(polled, requested);
                    }
                    if (fence != null && historyChanged(error)) {
                        restartInNewHistory(requested);
                        return List.of();
                    }
                    throw error instanceof CompletionException completion ? completion : new CompletionException(error);
                });
    }

    /** Takes the messages from {@code requested} on, without deserializing them, and moves the fetch offset past them. */
    private List<Message> accept(PolledMessages polledMessages, long requested) {
        adoptContext(polledMessages.context());
        List<Message> messages = new ArrayList<>(polledMessages.messages().size());
        for (Message message : polledMessages.messages()) {
            long offset = message.header().offset().longValueExact();
            if (offset < fetchOffset) {
                continue;
            }
            if (messages.isEmpty() && offset > requested && !skipExpected) {
                log.warn(
                        "Split {} lost offsets {} to {}: retention removed them before the source read them",
                        split.splitId(),
                        requested,
                        offset - 1);
            }
            messages.add(message);
            fetchOffset = offset + 1;
        }
        if (!messages.isEmpty()) {
            skipExpected = false;
        }
        log.debug(
                "Polled {} messages of partition {} of {}/{}, next fetch offset {}",
                messages.size(),
                split.getPartitionId(),
                split.getStreamId(),
                split.getTopicId(),
                fetchOffset);
        return messages;
    }

    /**
     * The partition was deleted and recreated since the split read its offset, so that offset names a message of a log
     * that is gone. The split starts again where the consumer group's offsets of the new partition put it.
     */
    private void restartInNewHistory(long requested) {
        log.warn(
                "Partition {} of split {} was recreated since offset {} was read, so the split starts from the offsets"
                        + " of consumer group {} in the new partition",
                split.getPartitionId(),
                split.splitId(),
                requested,
                groupConsumer.id());
        context = null;
        fetchOffset = GROUP_OFFSET;
        nextOffset = GROUP_OFFSET;
        skipExpected = false;
        starting = null;
    }

    private void adoptContext(@Nullable PartitionContext polled) {
        if (polled != null && !PartitionContext.EMPTY.equals(polled)) {
            context = polled;
        }
    }

    private CompletableFuture<Long> startOffset() {
        // Offset lookups return no partition context. Capture it first so a checkpoint taken
        // before the first fetch cannot carry an old offset into a recreated partition.
        return asyncClient
                .messages()
                .pollMessages(streamId, topicId, partitionId, pollingConsumer, PollingStrategy.last(), 1L, false)
                .thenCompose(polled -> {
                    if (polled.context() == null
                            || polled.context().incarnation().signum() == 0) {
                        throw new ConnectorException(
                                "Missing partition context for split " + split.splitId(),
                                ConnectorException.ErrorCode.OFFSET_ERROR,
                                true);
                    }
                    context = polled.context();
                    long tail = polled.messages().isEmpty()
                            ? 0L
                            : polled.messages().get(0).header().offset().longValueExact() + 1;
                    return resolveOffset(tail);
                });
    }

    private CompletableFuture<Long> resolveOffset(long tail) {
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
                return resetOffset(tail);
            });
        });
    }

    private CompletableFuture<Long> resetOffset(long tail) {
        return switch (resetStrategy) {
            case EARLIEST -> {
                // Offset 0 reads from the first message that retention kept, which is no loss.
                skipExpected = true;
                yield CompletableFuture.completedFuture(0L);
            }
            case LATEST -> CompletableFuture.completedFuture(tail);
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

    private static boolean historyChanged(Throwable error) {
        return unwrap(error) instanceof IggyServerException server
                && server.getRawErrorCode() == IggyErrorCode.HISTORY_UNAVAILABLE.getCode();
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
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
