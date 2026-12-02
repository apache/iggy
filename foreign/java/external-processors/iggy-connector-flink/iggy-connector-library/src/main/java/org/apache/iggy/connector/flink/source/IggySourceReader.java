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
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.connector.serialization.DeserializationSchema;
import org.apache.iggy.consumergroup.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Flink SourceReader implementation for Iggy.
 * Manages multiple partition split readers and coordinates reading from them.
 *
 * <p>Each split's checkpoint holds the offset after its last emitted message. The reader stores that offset as the
 * consumer group's offset only when the checkpoint completes, so a restore reads again every message emitted after the
 * restored checkpoint (at-least-once), and the group's offset never runs ahead of a completed checkpoint.
 */
public class IggySourceReader<T> implements SourceReader<T, IggySourceSplit> {

    private static final Logger log = LoggerFactory.getLogger(IggySourceReader.class);

    private final SourceReaderContext context;
    private final AsyncIggyTcpClient asyncClient;
    private final DeserializationSchema<T> deserializer;
    private final Consumer consumer;
    private final long pollBatchSize;

    private final Map<String, IggyPartitionSplitReader<T>> splitReaders = new LinkedHashMap<>();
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
     * @param consumer the consumer identifier
     * @param pollBatchSize number of messages to fetch per poll
     */
    public IggySourceReader(
            SourceReaderContext context,
            AsyncIggyTcpClient asyncClient,
            DeserializationSchema<T> deserializer,
            Consumer consumer,
            long pollBatchSize) {

        this.context = context;
        this.asyncClient = asyncClient;
        this.deserializer = deserializer;
        this.consumer = consumer;
        this.pollBatchSize = pollBatchSize;
        this.noMoreSplits = false;
    }

    @Override
    public void start() {
        // Splits arrive through addSplits.
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        if (polledRecords.isEmpty()) {
            for (IggyPartitionSplitReader<T> splitReader : splitReaders.values()) {
                polledRecords.addAll(splitReader.poll());
            }
        }

        PolledRecord<T> polled = polledRecords.poll();
        if (polled != null) {
            if (polled.value() != null) {
                output.collect(polled.value());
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
     * Stores the consumer group's offset of each split as the completed checkpoint holds it. Flink may skip the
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
            splitReaders.computeIfAbsent(
                    split.splitId(),
                    ignored ->
                            new IggyPartitionSplitReader<>(asyncClient, split, deserializer, consumer, pollBatchSize));
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        // The enumerator sends no events.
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
                                consumer,
                                BigInteger.valueOf(offset)))
                .handle((stored, error) -> {
                    if (error != null) {
                        committedOffsets.remove(splitId, offset);
                        log.warn(
                                "Failed to store offset {} of split {} for consumer group {}: {}",
                                offset,
                                splitId,
                                consumer.id(),
                                error.getMessage());
                    }
                    return null;
                });
    }
}
