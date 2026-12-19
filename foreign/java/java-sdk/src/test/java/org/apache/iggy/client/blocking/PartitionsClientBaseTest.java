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
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicOptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import static org.apache.iggy.TestConstants.STREAM_NAME;
import static org.apache.iggy.TestConstants.TOPIC_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class PartitionsClientBaseTest extends IntegrationTest {

    private static final int SEGMENT_SIZE_BYTES = 1024 * 1024;
    private static final int MESSAGE_SIZE_BYTES = 220_000;
    private static final int MESSAGES_PER_SEGMENT = SEGMENT_SIZE_BYTES / MESSAGE_SIZE_BYTES + 1;
    private static final int SEALED_SEGMENTS = 2;

    TopicsClient topicsClient;
    PartitionsClient partitionsClient;

    @BeforeEach
    void beforeEachBase() {
        topicsClient = client.topics();
        partitionsClient = client.partitions();

        login();
        setUpStreamAndTopic();
    }

    @Test
    void shouldCreateAndDeletePartitions() {
        // given
        assert topicsClient.getTopic(STREAM_NAME, TOPIC_NAME).get().partitionsCount() == 1L;

        // when
        partitionsClient.createPartitions(STREAM_NAME, TOPIC_NAME, 10L);

        // then
        TopicDetails topic = topicsClient.getTopic(STREAM_NAME, TOPIC_NAME).get();
        assertThat(topic.partitionsCount()).isEqualTo(11L);

        // when
        partitionsClient.deletePartitions(STREAM_NAME, TOPIC_NAME, 10L);

        // then
        topic = topicsClient.getTopic(STREAM_NAME, TOPIC_NAME).get();
        assertThat(topic.partitionsCount()).isEqualTo(1L);
    }

    @Test
    void shouldKeepTheActiveSegmentAndItsMessagesOnADeleteOfSegments() {
        // given
        client.messages()
                .sendMessages(
                        STREAM_NAME,
                        TOPIC_NAME,
                        Partitioning.partitionId(0L),
                        List.of(Message.of("first"), Message.of("second")));

        // when
        partitionsClient.deleteSegments(STREAM_NAME, TOPIC_NAME, 0L, 1L);

        // then
        var partition = topicsClient
                .getTopic(STREAM_NAME, TOPIC_NAME)
                .get()
                .partitions()
                .get(0);
        assertThat(partition.segmentsCount()).isEqualTo(1L);
        assertThat(partition.messagesCount()).isEqualTo(BigInteger.TWO);
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, 4294967296L})
    void shouldRejectOutOfRangeSegmentArguments(long invalid) {
        assertThatThrownBy(() -> partitionsClient.deleteSegments(invalid, 0L, 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(0L, invalid, 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(StreamId.of(invalid), TOPIC_NAME, 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(STREAM_NAME, TopicId.of(invalid), 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(STREAM_NAME, TOPIC_NAME, invalid, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(STREAM_NAME, TOPIC_NAME, 0L, invalid))
                .isInstanceOf(IggyInvalidArgumentException.class);
    }

    @Test
    void shouldRejectNamesThatCannotBeEncodedAsUtf8() {
        assertThatThrownBy(() -> partitionsClient.deleteSegments(StreamId.of("orders\uD800"), TOPIC_NAME, 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> partitionsClient.deleteSegments(STREAM_NAME, TopicId.of("orders\uD800"), 0L, 1L))
                .isInstanceOf(IggyInvalidArgumentException.class);
    }

    @Test
    void shouldDeleteSegments() throws InterruptedException {
        var topicId = TopicId.of("segments-topic");
        topicsClient.createTopic(
                STREAM_NAME,
                topicId.getName(),
                1L,
                TopicOptions.builder()
                        .segmentSize(BigInteger.valueOf(SEGMENT_SIZE_BYTES))
                        .messagesRequiredToSave(1)
                        .build());
        var message = Message.of("a".repeat(MESSAGE_SIZE_BYTES));
        for (int sealed = 1; sealed <= SEALED_SEGMENTS; sealed++) {
            for (int count = 0; count < MESSAGES_PER_SEGMENT; count++) {
                client.messages().sendMessages(STREAM_NAME, topicId, Partitioning.partitionId(0L), List.of(message));
            }
            awaitSegmentsCount(STREAM_NAME, topicId, sealed + 1L);
        }

        partitionsClient.deleteSegments(STREAM_NAME, topicId, 0L, 1L);

        // The metadata commit can be acknowledged before the replica removes the segment.
        awaitSegmentsCount(STREAM_NAME, topicId, SEALED_SEGMENTS);
        var retained = client.messages()
                .pollMessages(
                        STREAM_NAME, topicId, Optional.of(0L), Consumer.of(0L), PollingStrategy.first(), 1L, false);
        assertThat(retained.messages()).hasSize(1);
        assertThat(retained.messages().get(0).header().offset()).isEqualTo(BigInteger.valueOf(MESSAGES_PER_SEGMENT));
    }

    private void awaitSegmentsCount(StreamId streamId, TopicId topicId, long expected) throws InterruptedException {
        for (int attempt = 0; attempt < 50; attempt++) {
            var details = topicsClient.getTopic(streamId, topicId).orElseThrow();
            if (details.partitions().get(0).segmentsCount() == expected) {
                return;
            }
            Thread.sleep(200);
        }
        var topic = topicsClient.getTopic(streamId, topicId).orElseThrow();
        assertThat(topic.partitions().get(0).segmentsCount()).isEqualTo(expected);
    }
}
