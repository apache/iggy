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

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.topic.TopicDetails;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Split enumerator for Iggy source.
 * Discovers partitions and assigns them to source readers.
 *
 * <p>A discovered split starts at the consumer group's offset. Its reader checkpoints the offset it reached, so the
 * enumerator only remembers which splits it created.
 */
public class IggySourceSplitEnumerator implements SplitEnumerator<IggySourceSplit, IggySourceEnumeratorState> {

    private final SplitEnumeratorContext<IggySourceSplit> context;
    private final AsyncIggyTcpClient asyncClient;
    private final String streamId;
    private final String topicId;

    private final Map<String, IggySourceSplit> pendingSplits = new LinkedHashMap<>();
    private final Map<String, IggySourceSplit> assignedSplits = new LinkedHashMap<>();

    /**
     * Creates a new split enumerator.
     *
     * @param context      the split enumerator context
     * @param asyncClient  the async Iggy client
     * @param streamId     the stream ID
     * @param topicId      the topic ID
     * @param initialState the initial state (for recovery)
     */
    public IggySourceSplitEnumerator(
            SplitEnumeratorContext<IggySourceSplit> context,
            AsyncIggyTcpClient asyncClient,
            String streamId,
            String topicId,
            @Nullable IggySourceEnumeratorState initialState) {

        this.context = context;
        this.asyncClient = asyncClient;
        this.streamId = streamId;
        this.topicId = topicId;

        if (initialState != null) {
            initialState.getPendingSplits().forEach(split -> pendingSplits.put(split.splitId(), split));
            initialState.getAssignedSplits().forEach(split -> assignedSplits.put(split.splitId(), split));
        }
    }

    @Override
    public void start() {
        discoverPartitions();
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // Splits are pushed to the readers as they register.
    }

    @Override
    public void addSplitsBack(List<IggySourceSplit> splits, int subtaskId) {
        // These splits reached the reader after its last checkpoint, so they come back with the offsets they were
        // assigned with and go to the next reader that registers.
        for (IggySourceSplit split : splits) {
            assignedSplits.remove(split.splitId());
            pendingSplits.put(split.splitId(), split);
        }
        assignSplits();
    }

    @Override
    public void addReader(int subtaskId) {
        assignSplits();
    }

    @Override
    public IggySourceEnumeratorState snapshotState(long checkpointId) {
        return new IggySourceEnumeratorState(pendingSplits.values(), assignedSplits.values());
    }

    @Override
    public void close() throws IOException {
        try {
            asyncClient.close().join();
        } catch (RuntimeException e) {
            throw new IOException("Failed to close the Iggy client of the split enumerator", e);
        }
    }

    private void discoverPartitions() {
        try {
            Optional<TopicDetails> topicDetails = asyncClient
                    .topics()
                    .getTopic(IggyIdentifiers.streamId(streamId), IggyIdentifiers.topicId(topicId))
                    .join();
            if (topicDetails.isPresent() && topicDetails.get().partitions() != null) {
                for (Partition partition : topicDetails.get().partitions()) {
                    IggySourceSplit split = IggySourceSplit.fromGroupOffset(
                            streamId, topicId, partition.id().intValue());
                    if (!assignedSplits.containsKey(split.splitId())) {
                        pendingSplits.putIfAbsent(split.splitId(), split);
                    }
                }
            }
            assignSplits();
        } catch (RuntimeException e) {
            throw new RuntimeException("Failed to discover partitions", e);
        }
    }

    private void assignSplits() {
        if (context.registeredReaders().isEmpty() || pendingSplits.isEmpty()) {
            return;
        }
        List<Integer> readers = new ArrayList<>(context.registeredReaders().keySet());
        Map<Integer, List<IggySourceSplit>> assignments = new HashMap<>();
        int next = 0;
        for (IggySourceSplit split : pendingSplits.values()) {
            int reader = readers.get(next++ % readers.size());
            assignments.computeIfAbsent(reader, ignored -> new ArrayList<>()).add(split);
        }
        context.assignSplits(new SplitsAssignment<>(assignments));
        assignedSplits.putAll(pendingSplits);
        pendingSplits.clear();
    }
}
