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

package org.apache.iggy.client.async;

import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;

import java.util.concurrent.CompletableFuture;

/**
 * Async interface for partition operations.
 */
public interface PartitionsClient {

    /**
     * Creates partitions asynchronously.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionsCount The number of partitions to create
     * @return A CompletableFuture that completes when the operation is done
     */
    default CompletableFuture<Void> createPartitions(Long streamId, Long topicId, Long partitionsCount) {
        return createPartitions(StreamId.of(streamId), TopicId.of(topicId), partitionsCount);
    }

    /**
     * Creates partitions asynchronously.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionsCount The number of partitions to create
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount);

    /**
     * Deletes partitions asynchronously.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionsCount The number of partitions to delete
     * @return A CompletableFuture that completes when the operation is done
     */
    default CompletableFuture<Void> deletePartitions(Long streamId, Long topicId, Long partitionsCount) {
        return deletePartitions(StreamId.of(streamId), TopicId.of(topicId), partitionsCount);
    }

    /**
     * Deletes partitions asynchronously.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionsCount The number of partitions to delete
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount);

    /**
     * Deletes the oldest sealed segments from a partition asynchronously.
     *
     * <p>The active segment is never deleted. Deletion stops at the lowest offset any consumer or
     * consumer group has committed, so fewer than the requested number of segments may be removed.
     * Requires authentication and the same permission to manage the topic as {@code updateTopic}.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionId The partition identifier
     * @param segmentsCount The number of segments to delete
     * @return A CompletableFuture that completes when the operation is done
     */
    default CompletableFuture<Void> deleteSegments(Long streamId, Long topicId, Long partitionId, Long segmentsCount) {
        return deleteSegments(StreamId.of(streamId), TopicId.of(topicId), partitionId, segmentsCount);
    }

    /**
     * Deletes the oldest sealed segments of a partition asynchronously. The active segment and its messages stay.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionId The partition identifier
     * @param segmentsCount The number of sealed segments to delete, oldest first
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> deleteSegments(StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount);

    /**
     * Gets one page of the partitions of a topic.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param query The order, limit and cursor of the page
     * @return A CompletableFuture that completes with the page, or fails with an invalid
     *         command error when the query breaks the page rules
     */
    CompletableFuture<Page<Partition>> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query);
}
