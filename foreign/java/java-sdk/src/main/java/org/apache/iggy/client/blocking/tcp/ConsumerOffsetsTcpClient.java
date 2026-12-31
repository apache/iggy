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

package org.apache.iggy.client.blocking.tcp;

import org.apache.iggy.client.blocking.ConsumerOffsetsClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.Optional;

final class ConsumerOffsetsTcpClient implements ConsumerOffsetsClient {

    private final org.apache.iggy.client.async.ConsumerOffsetsClient delegate;

    ConsumerOffsetsTcpClient(org.apache.iggy.client.async.ConsumerOffsetsClient delegate) {
        this.delegate = delegate;
    }

    @Override
    public void storeConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer, BigInteger offset) {
        FutureUtil.resolve(delegate.storeConsumerOffset(streamId, topicId, partitionId, consumer, offset));
    }

    @Override
    public void storeConsumerOffset(
            StreamId streamId,
            TopicId topicId,
            Long partitionId,
            Consumer consumer,
            BigInteger offset,
            PartitionContext context) {
        FutureUtil.resolve(delegate.storeConsumerOffset(streamId, topicId, partitionId, consumer, offset, context));
    }

    @Override
    public Optional<ConsumerOffsetInfo> getConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
        return FutureUtil.resolve(delegate.getConsumerOffset(streamId, topicId, partitionId, consumer));
    }

    @Override
    public void deleteConsumerOffset(
            StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
        FutureUtil.resolve(delegate.deleteConsumerOffset(streamId, topicId, partitionId, consumer));
    }

    @Override
    public void deleteConsumerPosition(StreamId streamId, TopicId topicId, Consumer consumer, Checkpoint checkpoint) {
        FutureUtil.resolve(delegate.deleteConsumerPosition(streamId, topicId, consumer, checkpoint));
    }
}
