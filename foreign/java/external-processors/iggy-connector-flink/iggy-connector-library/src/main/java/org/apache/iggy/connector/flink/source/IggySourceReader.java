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

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.iggy.client.async.reader.GeoTopicFinder;
import org.apache.iggy.client.async.reader.IggyGeoConsumerBuilder;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.connector.config.OffsetConfig.OffsetResetStrategy;
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Flink SourceReader implementation for Iggy.
 * Manages multiple partition split readers and coordinates reading from them.
 *
 * <p>Each split's checkpoint holds the offset after its last emitted message. The reader stores that offset as the
 * consumer group's external offset only when the checkpoint completes, so a restore reads again every message emitted
 * after the restored checkpoint (at-least-once), and the group's offset never runs ahead of a completed checkpoint.
 * External offsets need no membership, so each reader stores the offsets of the partitions that Flink assigned to it.
 *
 * <p>Each split emits through its own split output, with the time its message was appended as the record's
 * timestamp, so a watermark strategy with idleness lets an idle split, such as a quiet shadow topic, stop holding
 * back event time. A split of a shadow topic whose stream or topic is missing waits and is polled again later, until
 * the enumerator retires it or it can be read.
 *
 * <p>A split resolves its start offset as it is added, so a checkpoint taken before its first poll holds that offset,
 * and only an offset that the split checked against the log of this cluster is stored. A paused split is neither
 * polled nor emitted until it is resumed, as watermark alignment needs.
 */
public class IggySourceReader<T> implements SourceReader<T, IggySourceSplit> {

    /** How long the reader waits after a round of polls that found no message before it polls again. */
    static final Duration IDLE_POLL_DELAY = Duration.ofMillis(50);

    /** How long {@link #close()} waits for the stores of the last completed checkpoint. */
    static final Duration CLOSE_STORE_TIMEOUT = Duration.ofSeconds(10);

    private static final Logger log = LoggerFactory.getLogger(IggySourceReader.class);

    private final SourceReaderContext context;
    private final AsyncIggyTcpClient asyncClient;
    private final DeserializationSchema<T> deserializer;
    private final ConsumerId consumerGroup;
    private final Consumer externalGroup;
    private final long pollBatchSize;
    private final long shadowRetryNanos;
    private final OffsetResetStrategy resetStrategy;
    private final Supplier<CompletableFuture<String>> clusterName;

    private final Map<String, IggyPartitionSplitReader<T>> splitReaders = new LinkedHashMap<>();
    private final Map<String, SourceOutput<T>> splitOutputs = new HashMap<>();
    private final Set<String> outputsToRelease = new HashSet<>();
    private final Set<String> retiredSplitIds = new HashSet<>();
    // The splits of shadow topics that cannot be read, with when to poll them again.
    private final Map<String, Long> parkedUntilNanos = new HashMap<>();
    // The records polled and not emitted yet, by split, and the splits whose records can be emitted, in turn.
    private final Map<String, Queue<PolledRecord<T>>> bufferedRecords = new HashMap<>();
    private final Queue<String> emittingSplitIds = new ArrayDeque<>();
    private final Set<String> pausedSplitIds = new HashSet<>();
    private final TreeMap<Long, List<IggySourceSplit>> offsetsToCommit = new TreeMap<>();
    private final Map<String, SplitOffsetStore> offsetStores = new HashMap<>();
    private CompletableFuture<Void> availability = CompletableFuture.completedFuture(null);

    private boolean splitsChanged;
    private boolean noMoreSplits;

    /**
     * Creates a new Iggy source reader.
     *
     * @param context the source reader context
     * @param asyncClient the async Iggy client
     * @param deserializer the deserialization schema
     * @param consumerGroup the Iggy consumer group whose external offsets hold the positions of the source
     * @param pollBatchSize number of messages to fetch per poll
     */
    public IggySourceReader(
            SourceReaderContext context,
            AsyncIggyTcpClient asyncClient,
            DeserializationSchema<T> deserializer,
            ConsumerId consumerGroup,
            long pollBatchSize) {
        this(
                context,
                asyncClient,
                deserializer,
                consumerGroup,
                pollBatchSize,
                IggyGeoConsumerBuilder.DEFAULT_DISCOVERY_INTERVAL);
    }

    /**
     * Creates a new Iggy source reader whose splits start at the first message without stored offsets.
     *
     * @param context the source reader context
     * @param asyncClient the async Iggy client
     * @param deserializer the deserialization schema
     * @param consumerGroup the Iggy consumer group whose external offsets hold the positions of the source
     * @param pollBatchSize number of messages to fetch per poll
     * @param shadowRetryInterval how long a split of a shadow topic that cannot be read waits before the next poll
     */
    public IggySourceReader(
            SourceReaderContext context,
            AsyncIggyTcpClient asyncClient,
            DeserializationSchema<T> deserializer,
            ConsumerId consumerGroup,
            long pollBatchSize,
            Duration shadowRetryInterval) {
        this(
                context,
                asyncClient,
                deserializer,
                consumerGroup,
                pollBatchSize,
                shadowRetryInterval,
                OffsetResetStrategy.EARLIEST);
    }

    /**
     * Creates a new Iggy source reader.
     *
     * @param context the source reader context
     * @param asyncClient the async Iggy client
     * @param deserializer the deserialization schema
     * @param consumerGroup the Iggy consumer group whose external offsets hold the positions of the source
     * @param pollBatchSize number of messages to fetch per poll
     * @param shadowRetryInterval how long a split of a shadow topic that cannot be read waits before the next poll
     * @param resetStrategy where a split starts when the consumer group stored no offset for its partition
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public IggySourceReader(
            SourceReaderContext context,
            AsyncIggyTcpClient asyncClient,
            DeserializationSchema<T> deserializer,
            ConsumerId consumerGroup,
            long pollBatchSize,
            Duration shadowRetryInterval,
            OffsetResetStrategy resetStrategy) {

        this.shadowRetryNanos = shadowRetryInterval.toNanos();
        this.context = context;
        this.asyncClient = asyncClient;
        this.deserializer = deserializer;
        this.consumerGroup = consumerGroup;
        this.externalGroup = Consumer.externalGroup(consumerGroup);
        this.pollBatchSize = pollBatchSize;
        this.resetStrategy = resetStrategy;
        this.clusterName = IggyPartitionSplitReader.clusterNameOf(asyncClient);
        this.noMoreSplits = false;
    }

    @Override
    public void start() {
        // Splits arrive through addSplits.
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        if (splitsChanged) {
            syncSplitOutputs(output);
            splitsChanged = false;
        }
        PolledRecord<T> polled = nextRecord();
        if (polled == null) {
            pollSplits();
            polled = nextRecord();
        }
        if (polled != null) {
            SourceOutput<T> splitOutput = splitOutputs.get(polled.split().splitId());
            for (T value : polled.values()) {
                splitOutput.collect(value, polled.timestampMillis());
            }
            polled.split().markEmitted(polled.offset());
            return InputStatus.MORE_AVAILABLE;
        }

        if (noMoreSplits && splitReaders.isEmpty()) {
            return InputStatus.END_OF_INPUT;
        }
        availability =
                new CompletableFuture<Void>().completeOnTimeout(null, IDLE_POLL_DELAY.toNanos(), TimeUnit.NANOSECONDS);
        return InputStatus.NOTHING_AVAILABLE;
    }

    @Override
    public List<IggySourceSplit> snapshotState(long checkpointId) {
        for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
            splitReader.awaitStart();
        }
        List<IggySourceSplit> splits = new ArrayList<>(splitReaders.size());
        List<IggySourceSplit> positioned = new ArrayList<>(splitReaders.size());
        for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
            IggySourceSplit split = splitReader.getSplit();
            splits.add(split);
            if (splitReader.hasValidatedPosition() && split.getNextOffset().isPresent()) {
                positioned.add(split);
            }
        }
        offsetsToCommit.put(checkpointId, positioned);
        return splits;
    }

    /**
     * Stores the consumer group's external offset of each split as the completed checkpoint holds it. Flink may skip the
     * notification of a checkpoint, so this stores the newest snapshot up to {@code checkpointId} and drops the older
     * ones.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        Map.Entry<Long, List<IggySourceSplit>> completed = offsetsToCommit.floorEntry(checkpointId);
        if (completed == null) {
            return;
        }
        offsetsToCommit.headMap(checkpointId, true).clear();
        for (IggySourceSplit split : completed.getValue()) {
            if (retiredSplitIds.contains(split.splitId())) {
                continue;
            }
            long nextOffset = split.getNextOffset().getAsLong();
            if (nextOffset > 0) {
                offsetStores
                        .computeIfAbsent(split.splitId(), ignored -> new SplitOffsetStore(split, externalGroup))
                        .store(asyncClient, nextOffset - 1, split.getContext());
            }
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        offsetsToCommit.remove(checkpointId);
    }

    /** The checkpoints whose offsets wait for the checkpoint to complete. */
    int checkpointsAwaitingCompletion() {
        return offsetsToCommit.size();
    }

    @Override
    public void pauseOrResumeSplits(Collection<String> splitsToPause, Collection<String> splitsToResume) {
        for (String splitId : splitsToPause) {
            if (pausedSplitIds.add(splitId)) {
                emittingSplitIds.remove(splitId);
            }
        }
        for (String splitId : splitsToResume) {
            if (pausedSplitIds.remove(splitId) && bufferedRecords.containsKey(splitId)) {
                emittingSplitIds.add(splitId);
            }
        }
        availability.complete(null);
    }

    /** Completed while a poll may find messages, and after a round of polls that found none, a moment later. */
    @Override
    public CompletableFuture<Void> isAvailable() {
        return availability;
    }

    @Override
    public void addSplits(List<IggySourceSplit> splits) {
        for (IggySourceSplit split : splits) {
            retiredSplitIds.remove(split.splitId());
            splitReaders
                    .computeIfAbsent(
                            split.splitId(),
                            ignored -> new IggyPartitionSplitReader<>(
                                    asyncClient,
                                    split,
                                    deserializer,
                                    consumerGroup,
                                    pollBatchSize,
                                    resetStrategy,
                                    clusterName))
                    .start();
        }
        splitsChanged = true;
        availability.complete(null);
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
        availability.complete(null);
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        if (!(sourceEvent instanceof IggySplitsRetiredEvent retired)) {
            return;
        }
        for (String splitId : retired.getSplitIds()) {
            retiredSplitIds.add(splitId);
            if (splitReaders.remove(splitId) == null) {
                continue;
            }
            bufferedRecords.remove(splitId);
            emittingSplitIds.remove(splitId);
            pausedSplitIds.remove(splitId);
            parkedUntilNanos.remove(splitId);
            offsetStores.remove(splitId);
            if (splitOutputs.remove(splitId) != null) {
                outputsToRelease.add(splitId);
                splitsChanged = true;
            }
            log.info("Stopped reading split {}, whose shadow topic or partition is gone", splitId);
        }
    }

    /**
     * Waits up to {@link #CLOSE_STORE_TIMEOUT} for the stores of the completed checkpoints, since closing the client
     * cancels its pending requests.
     */
    @Override
    public void close() throws Exception {
        splitReaders.clear();
        bufferedRecords.clear();
        emittingSplitIds.clear();
        awaitStores();
        if (asyncClient != null) {
            try {
                asyncClient.close().join();
            } catch (RuntimeException e) {
                log.error("Error closing async Iggy client: {}", e.getMessage());
            }
        }
    }

    private void awaitStores() {
        CompletableFuture<?>[] stores =
                offsetStores.values().stream().map(SplitOffsetStore::idle).toArray(CompletableFuture[]::new);
        try {
            CompletableFuture.allOf(stores).get(CLOSE_STORE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            log.warn(
                    "Closing with external offsets of consumer group {} not stored after {}",
                    consumerGroup,
                    CLOSE_STORE_TIMEOUT);
        } catch (ExecutionException e) {
            log.warn("Failed to wait for the external offsets of consumer group {}: {}", consumerGroup, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Creates the output of each new split, so an idle split takes part in the watermark, and releases retired ones. */
    private void syncSplitOutputs(ReaderOutput<T> output) {
        for (String splitId : outputsToRelease) {
            output.releaseOutputForSplit(splitId);
        }
        outputsToRelease.clear();
        for (String splitId : splitReaders.keySet()) {
            if (!splitOutputs.containsKey(splitId)) {
                splitOutputs.put(splitId, output.createOutputForSplit(splitId));
            }
        }
    }

    /** The next record of a split that is not paused, or null when no such split has one. */
    private PolledRecord<T> nextRecord() {
        String splitId = emittingSplitIds.peek();
        if (splitId == null) {
            return null;
        }
        Queue<PolledRecord<T>> records = bufferedRecords.get(splitId);
        PolledRecord<T> polled = records.poll();
        if (records.isEmpty()) {
            bufferedRecords.remove(splitId);
            emittingSplitIds.poll();
        }
        return polled;
    }

    /**
     * Sends the polls of every split that is due, then waits for them, so a round costs one round trip. A paused split
     * and one with records left are not due.
     */
    private void pollSplits() {
        long now = System.nanoTime();
        List<IggyPartitionSplitReader<T>> polledSplits = new ArrayList<>(splitReaders.size());
        List<CompletableFuture<List<Message>>> polls = new ArrayList<>(splitReaders.size());
        for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
            String splitId = splitReader.splitId();
            Long parkedUntil = parkedUntilNanos.get(splitId);
            if ((parkedUntil != null && parkedUntil - now > 0)
                    || pausedSplitIds.contains(splitId)
                    || bufferedRecords.containsKey(splitId)) {
                continue;
            }
            polledSplits.add(splitReader);
            polls.add(splitReader.pollMessagesAsync());
        }
        for (int index = 0; index < polls.size(); index++) {
            collect(polledSplits.get(index), polls.get(index), now);
        }
    }

    /**
     * Deserializes and buffers the records of one poll on the task thread, or parks a split of a shadow topic whose
     * stream or topic is missing.
     */
    private void collect(IggyPartitionSplitReader<T> splitReader, CompletableFuture<List<Message>> poll, long now) {
        String splitId = splitReader.splitId();
        List<Message> messages;
        try {
            messages = poll.join();
        } catch (CompletionException e) {
            ConnectorException failure = e.getCause() instanceof ConnectorException connector
                    ? connector
                    : new ConnectorException("Failed to poll split " + splitId, e.getCause());
            if (!splitReader.readsShadow() || !namesMissingLog(failure)) {
                throw failure;
            }
            if (parkedUntilNanos.put(splitId, now + shadowRetryNanos) == null) {
                log.warn(
                        "Split {} of a shadow topic cannot be read, polling it again later: {}",
                        splitId,
                        failure.getCause() != null ? failure.getCause().getMessage() : failure.getMessage());
            }
            return;
        }
        if (parkedUntilNanos.remove(splitId) != null) {
            log.info("Split {} of a shadow topic is read again", splitId);
        }
        if (messages.isEmpty()) {
            return;
        }
        bufferedRecords.put(splitId, new ArrayDeque<>(splitReader.records(messages)));
        if (!pausedSplitIds.contains(splitId)) {
            emittingSplitIds.add(splitId);
        }
    }

    private static boolean namesMissingLog(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (GeoTopicFinder.namesMissingLog(cause)) {
                return true;
            }
        }
        return false;
    }
}
