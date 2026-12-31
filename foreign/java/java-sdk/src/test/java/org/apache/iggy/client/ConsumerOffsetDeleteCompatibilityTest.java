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

package org.apache.iggy.client;

import org.apache.iggy.client.blocking.ConsumerOffsetsClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An implementation written before the offset delete existed still compiles and
 * runs. Its inherited delete reports the missing support instead of failing with
 * {@link AbstractMethodError}.
 */
class ConsumerOffsetDeleteCompatibilityTest {

    @Test
    void shouldReportMissingSupportFromABlockingImplementation() {
        var client = new LegacyBlockingClient();

        assertThatThrownBy(() ->
                        client.deleteConsumerOffset(StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(0L)))
                .isInstanceOf(IggyOperationNotSupportedException.class);
        assertThatThrownBy(() -> client.deleteConsumerOffset(1L, 1L, Optional.of(0L), 0L))
                .isInstanceOf(IggyOperationNotSupportedException.class);
        assertThatThrownBy(() -> client.deleteConsumerPosition(StreamId.of(1L), TopicId.of(1L), Consumer.of(0L), null))
                .isInstanceOf(IggyOperationNotSupportedException.class);
    }

    @Test
    void shouldDelegateTheNumericOverloadToTheTypedMethod() {
        var client = new RecordingBlockingClient();

        client.deleteConsumerOffset(7L, 9L, Optional.of(3L), 5L);

        assertThat(client.streamId).hasToString("7");
        assertThat(client.topicId).hasToString("9");
        assertThat(client.partitionId).contains(3L);
        assertThat(client.consumer.id()).hasToString("5");
        assertThat(client.consumer.kind()).isEqualTo(Consumer.Kind.Consumer);
    }

    private static class LegacyBlockingClient implements ConsumerOffsetsClient {

        @Override
        public void storeConsumerOffset(
                StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer, BigInteger offset) {}

        @Override
        public void storeConsumerOffset(
                StreamId streamId,
                TopicId topicId,
                Long partitionId,
                Consumer consumer,
                BigInteger offset,
                PartitionContext context) {}

        @Override
        public Optional<ConsumerOffsetInfo> getConsumerOffset(
                StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
            return Optional.empty();
        }
    }

    private static final class RecordingBlockingClient extends LegacyBlockingClient {
        private StreamId streamId;
        private TopicId topicId;
        private Optional<Long> partitionId;
        private Consumer consumer;

        @Override
        public void deleteConsumerOffset(
                StreamId streamId, TopicId topicId, Optional<Long> partitionId, Consumer consumer) {
            this.streamId = streamId;
            this.topicId = topicId;
            this.partitionId = partitionId;
            this.consumer = consumer;
        }
    }
}
