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

package org.apache.iggy.client.blocking;

import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.Optional;

public interface ConsumerOffsetsClient {

    default void storeConsumerOffset(
            Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId, BigInteger offset) {
        storeConsumerOffset(StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId), offset);
    }

    /**
     * Stores a consumer offset.
     *
     * <p>Over TCP, a store without a caller context takes the partition context from the
     * client's route to the partition, and the client caches that route. After another
     * client deletes and recreates the partition, such a store can fail once with error 87
     * (history unavailable), or 5009 (partition not owned) for a group consumer. The
     * client returns that error and does not retry it. It drops the failed route, so the
     * next call routes again.
     *
     * <p>To store an offset of polled messages, pass the
     * {@link org.apache.iggy.message.PolledMessages#context()} of that poll to the overload
     * that takes a context. Then a store into a recreated partition is refused instead of
     * saving an offset from the old incarnation.
     */
    void storeConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer, BigInteger offset);

    /**
     * Stores a consumer offset fenced by the context its messages were polled with.
     * The server refuses the store once the partition incarnation or its owner has
     * changed, so an offset from an older incarnation never lands in a newer one.
     * The client returns that refusal, 87 or 5009, and does not retry it. A context that
     * is all zero counts as no context.
     */
    void storeConsumerOffset(
            StreamId streamId,
            TopicId topicId,
            Long partitionId,
            Consumer consumer,
            BigInteger offset,
            PartitionContext context);

    /**
     * Stores the offset of the message that {@code checkpoint} follows, under the history of its partition, so a store
     * for a partition that was deleted and recreated since is refused.
     */
    default void storeConsumerPosition(StreamId streamId, TopicId topicId, Consumer consumer, Checkpoint checkpoint) {
        storeConsumerOffset(
                streamId, topicId, checkpoint.partitionId(), consumer, checkpoint.offset(), checkpoint.context());
    }

    default Optional<ConsumerOffsetInfo> getConsumerOffset(
            Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId) {
        return getConsumerOffset(StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId));
    }

    Optional<ConsumerOffsetInfo> getConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer);

    default void deleteConsumerOffset(Long streamId, Long topicId, Optional<Long> partitionId, Long consumerId) {
        deleteConsumerOffset(StreamId.of(streamId), TopicId.of(topicId), partitionId, Consumer.of(consumerId));
    }

    /**
     * Deletes a stored consumer offset. The partition id is required. The server refuses to delete an offset that does
     * not exist, and deletes a consumer group offset only for the member that owns the partition.
     *
     * <p>Over HTTP, the server refuses a consumer group delete, because group membership can change between requests.
     * A stream, topic or consumer name that the server would read as a numeric id is refused before sending. A delete
     * whose answer is lost or times out on the server is not resent, because the resend could delete a newer offset.
     * It fails with error 57 (transient not committed), and the delete can still take effect later.
     */
    default void deleteConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
        throw new IggyOperationNotSupportedException(
                "deleteConsumerOffset", getClass().getSimpleName());
    }

    /**
     * Deletes the offset of the partition of {@code checkpoint}, under the history of that partition, so the delete is
     * refused once the partition was deleted and recreated or its owner changed. The offset of the checkpoint is not
     * used. HTTP sends no context with a delete, so there the server deletes the offset of the partition it holds.
     */
    default void deleteConsumerPosition(StreamId streamId, TopicId topicId, Consumer consumer, Checkpoint checkpoint) {
        throw new IggyOperationNotSupportedException(
                "deleteConsumerPosition", getClass().getSimpleName());
    }
}
