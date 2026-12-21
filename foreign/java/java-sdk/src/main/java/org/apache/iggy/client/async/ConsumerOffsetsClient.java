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

import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Async interface for consumer offset operations.
 */
public interface ConsumerOffsetsClient {

    /**
     * Stores a consumer offset asynchronously.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionId The partition identifier (optional)
     * @param consumerId The consumer identifier (numeric ID)
     * @param offset The offset to store
     * @return A CompletableFuture that completes when the operation is done
     */
    default CompletableFuture<Void> storeConsumerOffset(
            Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId, BigInteger offset) {
        return storeConsumerOffset(
                StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId), offset);
    }

    /**
     * Stores a consumer offset asynchronously.
     *
     * <p>A store without a caller context takes the partition context from the client's
     * route to the partition, and the client caches that route. After another client
     * deletes and recreates the partition, such a store can fail once with error 87
     * (history unavailable), or 5009 (partition not owned) for a group consumer. The
     * client returns that error and does not retry it. It drops the failed route, so the
     * next call routes again.
     *
     * <p>To store an offset of polled messages, pass the
     * {@link org.apache.iggy.message.PolledMessages#context()} of that poll to the overload
     * that takes a context. Then a store into a recreated partition is refused instead of
     * saving an offset from the old incarnation.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionId The partition identifier (optional)
     * @param consumer The consumer
     * @param offset The offset to store
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> storeConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer, BigInteger offset);

    /**
     * Stores a consumer offset fenced by the context its messages were polled with.
     * The server refuses the store once the partition incarnation or its owner has
     * changed, so an offset from an older incarnation never lands in a newer one.
     * The client returns that refusal, 87 or 5009, and does not retry it. A context
     * with incarnation 0 names no history, so the store takes the incarnation of the
     * partition route once, and keeps the owner and op of the context. An empty
     * context takes the whole context of the route: its incarnation, owner 0 and op.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionId The partition the messages were polled from
     * @param consumer The consumer
     * @param offset The offset to store
     * @param context The {@link org.apache.iggy.message.PolledMessages#context()} of that poll
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> storeConsumerOffset(
            StreamId streamId,
            TopicId topicId,
            Long partitionId,
            Consumer consumer,
            BigInteger offset,
            PartitionContext context);

    /**
     * Gets a consumer offset asynchronously.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionId The partition identifier (optional)
     * @param consumerId The consumer identifier (numeric ID)
     * @return A CompletableFuture containing the consumer offset info if it exists
     */
    /**
     * Stores the offset of the message that {@code checkpoint} follows, under the history of its partition, so a store
     * for a partition that was deleted and recreated since is refused.
     */
    default CompletableFuture<Void> storeConsumerPosition(
            StreamId streamId, TopicId topicId, Consumer consumer, Checkpoint checkpoint) {
        return storeConsumerOffset(
                streamId, topicId, checkpoint.partitionId(), consumer, checkpoint.offset(), checkpoint.context());
    }

    default CompletableFuture<Optional<ConsumerOffsetInfo>> getConsumerOffset(
            Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId) {
        return getConsumerOffset(StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId));
    }

    /**
     * Gets a consumer offset asynchronously.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionId The partition identifier (optional)
     * @param consumer The consumer
     * @return A CompletableFuture containing the consumer offset info if it exists
     */
    CompletableFuture<Optional<ConsumerOffsetInfo>> getConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer);

    /**
     * Deletes a stored consumer offset asynchronously.
     *
     * @param streamId The stream identifier (numeric ID)
     * @param topicId The topic identifier (numeric ID)
     * @param partitionId The partition identifier. A delete without one is refused.
     * @param consumerId The consumer identifier (numeric ID)
     * @return A CompletableFuture that completes when the operation is done
     */
    default CompletableFuture<Void> deleteConsumerOffset(
            Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId) {
        return deleteConsumerOffset(StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId));
    }

    /**
     * Deletes a stored consumer offset asynchronously. The server deletes the offset of a consumer group only for the
     * member it assigned the partition to, and refuses the delete of an offset that does not exist.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param partitionId The partition identifier. A delete without one is refused.
     * @param consumer The consumer
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> deleteConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer);

    /**
     * Deletes the offset of the partition of {@code checkpoint} asynchronously, under the history of that partition, so
     * the delete is refused once the partition was deleted and recreated or its owner changed. The client returns that
     * refusal, 87 or 5009, and does not retry it. The offset of the checkpoint is not used.
     *
     * @param streamId The stream identifier
     * @param topicId The topic identifier
     * @param consumer The consumer
     * @param checkpoint A checkpoint of a poll or a reader of the partition
     * @return A CompletableFuture that completes when the operation is done
     */
    CompletableFuture<Void> deleteConsumerPosition(
            StreamId streamId, TopicId topicId, Consumer consumer, Checkpoint checkpoint);
}
