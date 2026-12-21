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
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Deletes the offsets that a consumer group stored as itself, where a source of an earlier version kept its positions,
 * once the group's external offset of the partition replaced them. The server keeps the messages after the lowest
 * offset of a group, so an offset that nothing moves anymore would hold retention back for good.
 *
 * <p>The server deletes a group's offset only for the member it assigned the partition to, so this joins the group for
 * as long as such offsets remain, and deletes those of the partitions assigned to it. The source readers never join,
 * so this client is usually the only member and gets every partition once the server assigned them.
 *
 * <p>Runs on the worker thread of the split enumerator. The discovery tracks the partitions and a call of its own
 * cleans them, so the methods are synchronized.
 */
final class LegacyGroupOffsets {

    /** How many partitions are checked for offsets at once. */
    static final int CHECK_BATCH_SIZE = 32;

    private static final Logger log = LoggerFactory.getLogger(LegacyGroupOffsets.class);

    private final AsyncIggyTcpClient asyncClient;
    private final ConsumerId group;
    private final Consumer groupConsumer;
    private final Consumer externalGroup;
    private final Map<TopicKey, Set<Integer>> seen = new HashMap<>();
    private final Map<TopicKey, Set<Integer>> pending = new LinkedHashMap<>();
    private final Set<TopicKey> joined = new HashSet<>();
    private final Set<TopicKey> failing = new HashSet<>();

    LegacyGroupOffsets(AsyncIggyTcpClient asyncClient, ConsumerId group) {
        this.asyncClient = asyncClient;
        this.group = group;
        this.groupConsumer = Consumer.group(group);
        this.externalGroup = Consumer.externalGroup(group);
    }

    /** Checks the partitions of a topic that the source reads, once each, for an offset the group stored as itself. */
    synchronized void track(String stream, String topic, Collection<Integer> partitions) {
        TopicKey key = new TopicKey(stream, topic);
        Set<Integer> known = seen.computeIfAbsent(key, ignored -> new HashSet<>());
        for (int partition : partitions) {
            if (known.add(partition)) {
                pending.computeIfAbsent(key, ignored -> new LinkedHashSet<>()).add(partition);
            }
        }
    }

    /** Deletes what it can of the tracked offsets now, and keeps the rest for the next call. */
    synchronized void clean() {
        for (TopicKey key : new ArrayList<>(pending.keySet())) {
            try {
                clean(key);
                failing.remove(key);
            } catch (RuntimeException e) {
                if (failing.add(key)) {
                    log.warn(
                            "Failed to delete the offsets that consumer group {} stored as itself on {}/{}, trying"
                                    + " again later: {}",
                            group,
                            key.stream(),
                            key.topic(),
                            e.getMessage());
                }
            }
        }
    }

    private void clean(TopicKey key) {
        StreamId streamId = IggyIdentifiers.streamId(key.stream());
        TopicId topicId = IggyIdentifiers.topicId(key.topic());
        Set<Integer> partitions = pending.get(key);
        List<Integer> replaced = replacedOffsets(streamId, topicId, partitions);
        if (!replaced.isEmpty()) {
            List<Long> assigned = assignment(streamId, topicId, key);
            for (int partition : replaced) {
                if (assigned.contains((long) partition)) {
                    asyncClient
                            .consumerOffsets()
                            .deleteConsumerOffset(streamId, topicId, Optional.of((long) partition), groupConsumer)
                            .join();
                    partitions.remove(partition);
                    log.info(
                            "Deleted the offset that consumer group {} stored as itself on partition {} of {}/{},"
                                    + " which its external offset replaced",
                            group,
                            partition,
                            key.stream(),
                            key.topic());
                }
            }
        }
        if (partitions.isEmpty()) {
            pending.remove(key);
            if (joined.remove(key)) {
                asyncClient
                        .consumerGroups()
                        .leaveConsumerGroup(streamId, topicId, group)
                        .join();
            }
        }
    }

    /**
     * Drops the partitions without an offset that the group stored as itself, and returns those whose offset the
     * group's external offset replaced. Checks a batch of partitions at once, so a topic with many partitions costs a
     * few round trips.
     */
    private List<Integer> replacedOffsets(StreamId streamId, TopicId topicId, Set<Integer> partitions) {
        List<Integer> checked = new ArrayList<>(partitions);
        List<Integer> replaced = new ArrayList<>();
        for (int from = 0; from < checked.size(); from += CHECK_BATCH_SIZE) {
            List<Integer> batch = checked.subList(from, Math.min(from + CHECK_BATCH_SIZE, checked.size()));
            List<CompletableFuture<Optional<ConsumerOffsetInfo>>> legacy = batch.stream()
                    .map(partition -> storedOffset(streamId, topicId, partition, groupConsumer))
                    .toList();
            List<Integer> withLegacy = new ArrayList<>(batch.size());
            for (int index = 0; index < batch.size(); index++) {
                if (legacy.get(index).join().isEmpty()) {
                    partitions.remove(batch.get(index));
                } else {
                    withLegacy.add(batch.get(index));
                }
            }
            List<CompletableFuture<Optional<ConsumerOffsetInfo>>> external = withLegacy.stream()
                    .map(partition -> storedOffset(streamId, topicId, partition, externalGroup))
                    .toList();
            for (int index = 0; index < withLegacy.size(); index++) {
                if (external.get(index).join().isPresent()) {
                    replaced.add(withLegacy.get(index));
                }
            }
        }
        return replaced;
    }

    /**
     * The partitions that the server assigned to this client. A client that joined before and has no assignment now
     * lost its membership with its session, so it joins again.
     */
    private List<Long> assignment(StreamId streamId, TopicId topicId, TopicKey key) {
        boolean wasMember = joined.contains(key);
        if (!wasMember) {
            join(streamId, topicId, key);
        }
        Optional<ConsumerGroupAssignment> synced = sync(streamId, topicId);
        if (synced.isEmpty() && wasMember) {
            log.info(
                    "Consumer group {} on {}/{} no longer has this client as a member, joining it again",
                    group,
                    key.stream(),
                    key.topic());
            joined.remove(key);
            join(streamId, topicId, key);
            synced = sync(streamId, topicId);
        }
        return synced.map(ConsumerGroupAssignment::partitions).orElse(List.of());
    }

    private void join(StreamId streamId, TopicId topicId, TopicKey key) {
        asyncClient.consumerGroups().joinConsumerGroup(streamId, topicId, group).join();
        joined.add(key);
    }

    private Optional<ConsumerGroupAssignment> sync(StreamId streamId, TopicId topicId) {
        return asyncClient
                .consumerGroups()
                .syncConsumerGroup(streamId, topicId, group)
                .join();
    }

    private CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(
            StreamId streamId, TopicId topicId, int partition, Consumer consumer) {
        return asyncClient
                .consumerOffsets()
                .getConsumerOffset(streamId, topicId, Optional.of((long) partition), consumer);
    }

    private record TopicKey(String stream, String topic) {}
}
