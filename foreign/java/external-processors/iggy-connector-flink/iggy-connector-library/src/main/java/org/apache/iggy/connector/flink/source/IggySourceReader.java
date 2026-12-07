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
import org.apache.iggy.connector.error.ConnectorException;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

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
 */
public class IggySourceReader<T> implements SourceReader<T, IggySourceSplit> {

    private static final Logger log = LoggerFactory.getLogger(IggySourceReader.class);

    private final SourceReaderContext context;
    private final AsyncIggyTcpClient asyncClient;
    private final DeserializationSchema<T> deserializer;
    private final ConsumerId consumerGroup;
    private final Consumer externalGroup;
    private final long pollBatchSize;
    private final long shadowRetryNanos;

    private final Map<String, IggyPartitionSplitReader<T>> splitReaders = new LinkedHashMap<>();
    private final Map<String, SourceOutput<T>> splitOutputs = new HashMap<>();
    private final Set<String> outputsToRelease = new HashSet<>();
    private final Set<String> retiredSplitIds = new HashSet<>();
    // The splits of shadow topics that cannot be read, with when to poll them again.
    private final Map<String, Long> parkedUntilNanos = new HashMap<>();
    private final Queue<PolledRecord<T>> polledRecords = new ArrayDeque<>();
    private final TreeMap<Long, List<IggySourceSplit>> offsetsToCommit = new TreeMap<>();
    // Written by the callbacks of the stores, so that a failed store is sent again at the next checkpoint.
    private final Map<String, Long> committedOffsets = new ConcurrentHashMap<>();
    private CompletableFuture<Void> commits = CompletableFuture.completedFuture(null);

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
     * Creates a new Iggy source reader.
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

        this.shadowRetryNanos = shadowRetryInterval.toNanos();
        this.context = context;
        this.asyncClient = asyncClient;
        this.deserializer = deserializer;
        this.consumerGroup = consumerGroup;
        this.externalGroup = Consumer.externalGroup(consumerGroup);
        this.pollBatchSize = pollBatchSize;
        this.noMoreSplits = false;
    }

    @Override
    public void start() {
        // Splits arrive through addSplits.
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        syncSplitOutputs(output);
        if (polledRecords.isEmpty()) {
            pollSplits();
        }

        PolledRecord<T> polled = polledRecords.poll();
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
        return InputStatus.NOTHING_AVAILABLE;
    }

    @Override
    public List<IggySourceSplit> snapshotState(long checkpointId) {
        List<IggySourceSplit> splits = new ArrayList<>(splitReaders.size());
        List<IggySourceSplit> positioned = new ArrayList<>(splitReaders.size());
        for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
            IggySourceSplit split = splitReader.getSplit();
            splits.add(split);
            if (split.getNextOffset().isPresent()) {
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
                commit(split, nextOffset - 1);
            }
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void addSplits(List<IggySourceSplit> splits) {
        for (IggySourceSplit split : splits) {
            retiredSplitIds.remove(split.splitId());
            splitReaders.computeIfAbsent(
                    split.splitId(),
                    ignored -> new IggyPartitionSplitReader<>(
                            asyncClient, split, deserializer, consumerGroup, pollBatchSize));
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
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
            polledRecords.removeIf(polled -> polled.split().splitId().equals(splitId));
            parkedUntilNanos.remove(splitId);
            if (splitOutputs.remove(splitId) != null) {
                outputsToRelease.add(splitId);
            }
            log.info("Stopped reading split {}, whose shadow topic or partition is gone", splitId);
        }
    }

    @Override
    public void close() throws Exception {
        splitReaders.clear();
        polledRecords.clear();
        if (asyncClient != null) {
            try {
                asyncClient.close().join();
            } catch (RuntimeException e) {
                log.error("Error closing async Iggy client: {}", e.getMessage());
            }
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

    private void pollSplits() {
        long now = System.nanoTime();
        for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
            String splitId = splitReader.splitId();
            Long parkedUntil = parkedUntilNanos.get(splitId);
            if (parkedUntil != null && parkedUntil - now > 0) {
                continue;
            }
            try {
                polledRecords.addAll(splitReader.poll());
            } catch (ConnectorException e) {
                if (!splitReader.readsShadow() || !namesMissingLog(e)) {
                    throw e;
                }
                if (parkedUntilNanos.put(splitId, now + shadowRetryNanos) == null) {
                    log.warn(
                            "Split {} of a shadow topic cannot be read, polling it again later: {}",
                            splitId,
                            e.getCause() != null ? e.getCause().getMessage() : e.getMessage());
                }
                continue;
            }
            if (parkedUntilNanos.remove(splitId) != null) {
                log.info("Split {} of a shadow topic is read again", splitId);
            }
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

    /** Stores the offsets of one split in order, so an older offset never lands after a newer one. */
    private void commit(IggySourceSplit split, long offset) {
        String splitId = split.splitId();
        Long previous = committedOffsets.put(splitId, offset);
        if (previous != null && previous == offset) {
            return;
        }
        commits = commits.thenCompose(ignored -> asyncClient
                        .consumerOffsets()
                        .storeConsumerOffset(
                                IggyIdentifiers.streamId(split.getStreamId()),
                                IggyIdentifiers.topicId(split.getTopicId()),
                                Optional.of((long) split.getPartitionId()),
                                externalGroup,
                                BigInteger.valueOf(offset)))
                .handle((stored, error) -> {
                    if (error != null) {
                        committedOffsets.remove(splitId, offset);
                        log.warn(
                                "Failed to store offset {} of split {} as an external offset of consumer group {}: {}",
                                offset,
                                splitId,
                                consumerGroup,
                                error.getMessage());
                    }
                    return null;
                });
    }
}
