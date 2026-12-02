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

import org.apache.iggy.client.async.ConsumerGroupsClient;
import org.apache.iggy.client.async.ConsumerOffsetsClient;
import org.apache.iggy.client.async.MessagesClient;
import org.apache.iggy.client.async.StreamsClient;
import org.apache.iggy.client.async.TopicsClient;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.topic.TopicDetails;

import java.lang.reflect.Proxy;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/** An Iggy server in memory: messages and consumer group offsets per partition, enough for the source readers. */
final class FakeIggy {

    /** Message timestamps are in microseconds, the first one at this value plus its offset. */
    static final long FIRST_TIMESTAMP_MICROS = 1_000_000L;

    private final Map<String, Integer> topics = new ConcurrentHashMap<>();
    private final Map<String, List<String>> partitions = new ConcurrentHashMap<>();
    private final Map<String, Long> groupOffsets = new ConcurrentHashMap<>();
    private final List<String> joins = new CopyOnWriteArrayList<>();
    private final List<String> stores = new CopyOnWriteArrayList<>();
    private volatile Function<String, RuntimeException> pollFailure = ignored -> null;

    void append(String stream, String topic, int partition, List<String> payloads) {
        partitions
                .computeIfAbsent(key(stream, topic, partition), ignored -> new CopyOnWriteArrayList<>())
                .addAll(payloads);
    }

    Optional<Long> groupOffset(String stream, String topic, int partition) {
        return Optional.ofNullable(groupOffsets.get(key(stream, topic, partition)));
    }

    void storeGroupOffset(String stream, String topic, int partition, long offset) {
        groupOffsets.put(key(stream, topic, partition), offset);
    }

    /** Each store of a group offset, as {@code stream/topic/partition=offset}. */
    List<String> stores() {
        return stores;
    }

    /** Each join of a consumer group, as {@code stream/topic:group}. */
    List<String> joins() {
        return joins;
    }

    /** Fails the polls of the topics for which {@code failure} returns an error. */
    void failPolls(Function<String, RuntimeException> failure) {
        pollFailure = failure;
    }

    AsyncIggyTcpClient client() {
        return new Client();
    }

    void createTopic(String stream, String topic, int partitionsCount) {
        topics.put(stream + "/" + topic, partitionsCount);
    }

    StreamsClient streams() {
        throw new AssertionError("Unexpected streams client call");
    }

    TopicsClient topics() {
        return proxy(
                TopicsClient.class,
                arguments -> CompletableFuture.completedFuture(
                        topic(name((StreamId) arguments[0]), name((TopicId) arguments[1]))),
                "getTopic");
    }

    Optional<TopicDetails> topic(String stream, String topic) {
        Integer partitionsCount = topics.get(stream + "/" + topic);
        if (partitionsCount == null) {
            return Optional.empty();
        }
        List<Partition> partitionList = new ArrayList<>();
        for (long id = 0; id < partitionsCount; id++) {
            partitionList.add(new Partition(
                    id,
                    BigInteger.ZERO,
                    1L,
                    BigInteger.ZERO,
                    "0",
                    BigInteger.ZERO,
                    PartitionContext.EMPTY,
                    null,
                    null));
        }
        return Optional.of(new TopicDetails(
                1L, BigInteger.ZERO, topic, "0", BigInteger.ZERO, (long) partitionsCount, partitionList, null, null));
    }

    private PolledMessages poll(
            StreamId stream, TopicId topic, Optional<Long> partition, PollingStrategy strategy, long count) {
        String topicKey = name(stream) + "/" + name(topic);
        RuntimeException failure = pollFailure.apply(topicKey);
        if (failure != null) {
            throw failure;
        }
        String key = topicKey + "/" + partition.orElseThrow();
        List<String> payloads = partitions.getOrDefault(key, List.of());
        long start = switch (strategy.kind()) {
            case Next -> groupOffsets.containsKey(key) ? groupOffsets.get(key) + 1 : 0;
            case Offset -> strategy.value().longValueExact();
            default -> throw new AssertionError("Unexpected polling strategy: " + strategy.kind());
        };
        List<Message> messages = new ArrayList<>();
        long end = Math.min(payloads.size(), start + count);
        for (long offset = start; offset < end; offset++) {
            messages.add(message(offset, payloads.get((int) offset)));
        }
        return new PolledMessages(
                partition.get(),
                BigInteger.valueOf(payloads.size() - 1L),
                (long) messages.size(),
                messages,
                PartitionContext.EMPTY);
    }

    private static Message message(long offset, String payload) {
        MessageHeader header = Message.of(payload).header();
        return new Message(
                new MessageHeader(
                        header.checksum(),
                        header.id(),
                        BigInteger.valueOf(offset),
                        BigInteger.valueOf(FIRST_TIMESTAMP_MICROS + offset * 1000),
                        header.originTimestamp(),
                        header.userHeadersLength(),
                        header.payloadLength(),
                        header.reserved()),
                payload.getBytes(StandardCharsets.UTF_8),
                Map.of());
    }

    private static String key(String stream, String topic, int partition) {
        return stream + "/" + topic + "/" + partition;
    }

    static String name(StreamId stream) {
        return stream.getName() != null ? stream.getName() : String.valueOf(stream.getId());
    }

    static String name(TopicId topic) {
        return topic.getName() != null ? topic.getName() : String.valueOf(topic.getId());
    }

    private static String name(ConsumerId consumer) {
        return consumer.getName() != null ? consumer.getName() : String.valueOf(consumer.getId());
    }

    @SuppressWarnings("unchecked")
    static <C> C proxy(Class<C> type, Function<Object[], Object> handler, String method) {
        return (C) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, called, arguments) -> {
            if (!called.getName().equals(method)) {
                throw new AssertionError("Unexpected call: " + called);
            }
            try {
                return handler.apply(arguments);
            } catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
        });
    }

    @SuppressWarnings("unchecked")
    private final class Client extends AsyncIggyTcpClient {

        private Client() {
            super("localhost", 8090);
        }

        @Override
        public MessagesClient messages() {
            return proxy(
                    MessagesClient.class,
                    arguments -> {
                        if ((Boolean) arguments[6]) {
                            throw new AssertionError("The source must not commit on poll");
                        }
                        return CompletableFuture.completedFuture(poll(
                                (StreamId) arguments[0],
                                (TopicId) arguments[1],
                                (Optional<Long>) arguments[2],
                                (PollingStrategy) arguments[4],
                                (Long) arguments[5]));
                    },
                    "pollMessages");
        }

        @Override
        public ConsumerGroupsClient consumerGroups() {
            return proxy(
                    ConsumerGroupsClient.class,
                    arguments -> {
                        joins.add(name((StreamId) arguments[0]) + "/" + name((TopicId) arguments[1]) + ":"
                                + name((ConsumerId) arguments[2]));
                        return CompletableFuture.completedFuture(null);
                    },
                    "joinConsumerGroup");
        }

        @Override
        public ConsumerOffsetsClient consumerOffsets() {
            return proxy(
                    ConsumerOffsetsClient.class,
                    arguments -> {
                        if (((Consumer) arguments[3]).kind() != Consumer.Kind.ConsumerGroup) {
                            throw new AssertionError("The source stores the offsets of its consumer group");
                        }
                        String key = name((StreamId) arguments[0]) + "/" + name((TopicId) arguments[1]) + "/"
                                + ((Optional<Long>) arguments[2]).orElseThrow();
                        long offset = ((BigInteger) arguments[4]).longValueExact();
                        groupOffsets.put(key, offset);
                        stores.add(key + "=" + offset);
                        return CompletableFuture.completedFuture(null);
                    },
                    "storeConsumerOffset");
        }

        @Override
        public StreamsClient streams() {
            return FakeIggy.this.streams();
        }

        @Override
        public TopicsClient topics() {
            return FakeIggy.this.topics();
        }

        @Override
        public CompletableFuture<Void> close() {
            return CompletableFuture.completedFuture(null);
        }
    }
}
