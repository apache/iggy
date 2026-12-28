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
import org.apache.iggy.exception.IggyException;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import static org.apache.iggy.TestConstants.STREAM_NAME;
import static org.apache.iggy.TestConstants.TOPIC_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class ConsumerOffsetsClientBaseTest extends IntegrationTest {

    ConsumerOffsetsClient consumerOffsetsClient;

    @BeforeEach
    void beforeEachBase() {
        consumerOffsetsClient = client.consumerOffsets();

        login();
        setUpStreamAndTopic();
    }

    @Test
    void shouldGetConsumerOffset() {
        // given. Send message to ensure partition is not empty so we can store offset 0
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));

        // when
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1223L));
        // The VSR client routes the store to its partition consensus group, so
        // the partition id must be explicit.
        consumerOffsetsClient.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer, BigInteger.ZERO);
        var consumerOffset =
                consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer);

        // then
        assertThat(consumerOffset).isPresent();
    }

    @Test
    void shouldDeleteConsumerOffset() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1224L));
        consumerOffsetsClient.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer, BigInteger.ZERO);

        // when
        consumerOffsetsClient.deleteConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer);

        // then
        assertThat(consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isEmpty();
    }

    @Test
    void shouldDeleteConsumerOffsetByNumericIds() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        Long streamId = client.streams().getStream(STREAM_NAME).orElseThrow().id();
        Long topicId =
                client.topics().getTopic(STREAM_NAME, TOPIC_NAME).orElseThrow().id();
        Long consumerId = 1226L;
        consumerOffsetsClient.storeConsumerOffset(streamId, topicId, Optional.of(0L), consumerId, BigInteger.ZERO);

        // when
        consumerOffsetsClient.deleteConsumerOffset(streamId, topicId, Optional.of(0L), consumerId);

        // then
        assertThat(consumerOffsetsClient.getConsumerOffset(streamId, topicId, Optional.of(0L), consumerId))
                .isEmpty();
    }

    @Test
    void shouldFailToDeleteConsumerOffsetThatWasNeverStored() {
        // given: no offset was stored for this consumer
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1225L));

        // when / then
        assertThatThrownBy(() ->
                        consumerOffsetsClient.deleteConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isInstanceOf(IggyServerException.class);
    }

    @Test
    void shouldRefuseToDeleteConsumerOffsetOutsideTheU32Partitions() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1228L));
        consumerOffsetsClient.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer, BigInteger.ZERO);

        // when / then
        assertThatThrownBy(() -> consumerOffsetsClient.deleteConsumerOffset(
                        STREAM_NAME, TOPIC_NAME, Optional.of(4294967296L), consumer))
                .isInstanceOf(IggyException.class);
        assertThat(consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isPresent();
    }

    @Test
    void shouldRefuseToDeleteConsumerOffsetForUnpairedSurrogateName() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of("team?"));
        consumerOffsetsClient.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer, BigInteger.ZERO);

        // when / then
        assertThatThrownBy(() -> consumerOffsetsClient.deleteConsumerOffset(
                        STREAM_NAME,
                        TOPIC_NAME,
                        Optional.of(0L),
                        new Consumer(Consumer.Kind.Consumer, ConsumerId.of("team\uD83D"))))
                .isInstanceOf(IggyInvalidArgumentException.class)
                .hasMessageContaining("Name must be valid Unicode");

        assertThat(consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isPresent();
    }

    @Test
    void shouldRefuseToDeleteConsumerOffsetWithoutPartition() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1227L));
        consumerOffsetsClient.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer, BigInteger.ZERO);

        // when / then
        assertThatThrownBy(() ->
                        consumerOffsetsClient.deleteConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.empty(), consumer))
                .isInstanceOf(IggyException.class);
        assertThat(consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isPresent();
    }

    @Test
    void shouldReadNoOffsetAfterTheDeleteOfItsPosition() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var consumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1223L));
        var checkpoint = client.messages()
                .pollMessages(
                        STREAM_NAME,
                        TOPIC_NAME,
                        Optional.of(0L),
                        consumer,
                        PollingStrategy.offset(BigInteger.ZERO),
                        1L,
                        false)
                .checkpoint()
                .orElseThrow();
        consumerOffsetsClient.storeConsumerPosition(STREAM_NAME, TOPIC_NAME, consumer, checkpoint);

        // when
        consumerOffsetsClient.deleteConsumerPosition(STREAM_NAME, TOPIC_NAME, consumer, checkpoint);

        // then
        assertThat(consumerOffsetsClient.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), consumer))
                .isEmpty();
    }
}
