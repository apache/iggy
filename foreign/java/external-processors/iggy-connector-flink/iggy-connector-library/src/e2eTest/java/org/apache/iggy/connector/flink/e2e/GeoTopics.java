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

package org.apache.iggy.connector.flink.e2e;

import org.apache.iggy.client.blocking.IggyBaseClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.topic.TopicOptions;
import org.apache.iggy.topic.TopicType;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Streams, geo topics, groups and messages of a scenario, through the Java SDK. */
final class GeoTopics {

    static final String TOPIC = "payments";
    static final int PARTITIONS = 2;

    private static final Duration GEO_READY_TIMEOUT = Duration.ofSeconds(60);
    private static final int SEND_BATCH = 50;

    private GeoTopics() {}

    static void createStream(IggyBaseClient client, String stream) {
        client.streams().createStream(stream);
    }

    /**
     * Creates the geo topic, retrying while the cluster refuses geo topics as unavailable: its node claims the bucket
     * first.
     */
    static void createGeoTopic(IggyBaseClient client, String stream) {
        TopicOptions options = TopicOptions.builder().topicType(TopicType.GEO).build();
        Instant deadline = Instant.now().plus(GEO_READY_TIMEOUT);
        while (true) {
            try {
                client.topics().createTopic(StreamId.of(stream), TOPIC, PARTITIONS, options);
                return;
            } catch (IggyServerException e) {
                if (e.getErrorCode() != IggyErrorCode.FEATURE_UNAVAILABLE
                        || Instant.now().isAfter(deadline)) {
                    throw e;
                }
                Waits.pause(Waits.POLL_INTERVAL);
            }
        }
    }

    static void createTopic(IggyBaseClient client, String stream, String topic, int partitions) {
        client.topics().createTopic(StreamId.of(stream), topic, partitions);
    }

    static void createGroup(IggyBaseClient client, String stream, String group) {
        client.consumerGroups().createConsumerGroup(StreamId.of(stream), TopicId.of(TOPIC), group);
    }

    /** Waits until the shadow stream holds the geo topic, and returns how long that took. */
    static Duration awaitShadowTopic(IggyBaseClient client, String shadowStream, Duration timeout) {
        Instant start = Instant.now();
        Waits.until(
                "the shadow topic " + shadowStream + "/" + TOPIC,
                timeout,
                () -> {
                    try {
                        return client.topics()
                                .getTopic(StreamId.of(shadowStream), TopicId.of(TOPIC))
                                .isPresent();
                    } catch (RuntimeException e) {
                        return false;
                    }
                },
                () -> "not there");
        return Duration.between(start, Instant.now());
    }

    /**
     * Sends the messages {@code from} to {@code to}, exclusive, written in {@code origin}, spread over the partitions
     * by the server.
     */
    static void produce(IggyBaseClient client, String stream, String origin, int from, int to) {
        List<Message> batch = new ArrayList<>(SEND_BATCH);
        for (int seq = from; seq < to; seq++) {
            batch.add(Message.of(payload(stream, origin, seq)));
            if (batch.size() == SEND_BATCH || seq == to - 1) {
                client.messages().sendMessages(StreamId.of(stream), TopicId.of(TOPIC), Partitioning.balanced(), batch);
                batch = new ArrayList<>(SEND_BATCH);
            }
        }
    }

    /** The id that a scenario gives the message {@code seq} of {@code origin}. */
    static String messageId(String stream, String origin, int seq) {
        return String.format("%s/%s/%05d", stream, origin, seq);
    }

    /** The external offset that the group stored on a partition of the topic, if any. */
    static Optional<BigInteger> externalOffset(IggyBaseClient client, String stream, String group, long partition) {
        try {
            return client.consumerOffsets()
                    .getConsumerOffset(
                            StreamId.of(stream),
                            TopicId.of(TOPIC),
                            Optional.of(partition),
                            Consumer.externalGroup(ConsumerId.of(group)))
                    .map(ConsumerOffsetInfo::storedOffset);
        } catch (IggyServerException e) {
            if (e.getErrorCode() == IggyErrorCode.TRANSIENT_NOT_ACCEPTED) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private static String payload(String stream, String origin, int seq) {
        return String.format("{\"id\":\"%s\",\"dc\":\"%s\",\"seq\":%d}", messageId(stream, origin, seq), origin, seq);
    }
}
