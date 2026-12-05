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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.reader.FakeTransport.CONTEXT;

/** The topics of a geo consumer in memory: the topic in this cluster and the shadow streams of a listing. */
final class FakeGeoCatalog implements LogCatalog {
    static final String STREAM = "orders";
    static final String TOPIC = "payments";

    final Log local = new Log();
    // The opened consumer of each shadow stream, the latest one last.
    final Map<String, List<Log>> opened = new ConcurrentHashMap<>();
    // The shadow streams that hold the topic.
    final Set<String> holding = ConcurrentHashMap.newKeySet();
    // The errors of the opens of shadow streams, by stream.
    final Map<String, RuntimeException> refusals = new ConcurrentHashMap<>();
    final AtomicInteger listings = new AtomicInteger();
    final AtomicInteger localOpens = new AtomicInteger();
    volatile List<ShadowStream> shadows = List.of();
    volatile TopicNames names = new TopicNames(STREAM, TOPIC);
    volatile Optional<String> localShadowOrigin = Optional.empty();
    volatile boolean localGeo = true;
    volatile RuntimeException listingFailure;

    /** Lists the shadow stream of {@code origin}, which holds the topic. */
    void addShadow(String origin) {
        String stream = IggyGeoConsumer.shadowStreamName(origin, names.stream());
        holding.add(stream);
        List<ShadowStream> next = new CopyOnWriteArrayList<>(shadows);
        next.add(new ShadowStream(stream, origin));
        shadows = next;
    }

    void removeShadow(String origin) {
        String stream = IggyGeoConsumer.shadowStreamName(origin, names.stream());
        holding.remove(stream);
        shadows =
                shadows.stream().filter(shadow -> !shadow.name().equals(stream)).toList();
    }

    /** The latest consumer of the shadow stream of {@code origin}. */
    Log shadow(String origin) {
        List<Log> logs = opened.get(IggyGeoConsumer.shadowStreamName(origin, names.stream()));
        return logs == null ? null : logs.get(logs.size() - 1);
    }

    @Override
    public CompletableFuture<LocalTopic> findLocal() {
        return CompletableFuture.completedFuture(new LocalTopic(names, localShadowOrigin, localGeo));
    }

    @Override
    public CompletableFuture<LogConsumer> openLocal() {
        localOpens.incrementAndGet();
        return CompletableFuture.completedFuture(local);
    }

    @Override
    public CompletableFuture<TopicNames> names() {
        return CompletableFuture.completedFuture(names);
    }

    @Override
    public CompletableFuture<List<ShadowStream>> shadowStreams() {
        listings.incrementAndGet();
        RuntimeException failure = listingFailure;
        return failure != null
                ? CompletableFuture.failedFuture(failure)
                : CompletableFuture.completedFuture(List.copyOf(shadows));
    }

    @Override
    public CompletableFuture<Boolean> holdsTopic(String stream, String topic) {
        return CompletableFuture.completedFuture(holding.contains(stream) && topic.equals(names.topic()));
    }

    @Override
    public CompletableFuture<LogConsumer> openShadow(String stream, String topic) {
        RuntimeException refusal = refusals.get(stream);
        if (refusal != null) {
            return CompletableFuture.failedFuture(refusal);
        }
        Log consumer = new Log();
        opened.computeIfAbsent(stream, ignored -> new CopyOnWriteArrayList<>()).add(consumer);
        return CompletableFuture.completedFuture(consumer);
    }

    static IggyServerException serverError(IggyErrorCode code) {
        return new IggyServerException(code, code.getCode(), code.name(), Optional.empty(), Optional.empty());
    }

    static ReadException readError(IggyErrorCode code) {
        return new ReadException(OptionalLong.empty(), serverError(code), Optional.empty());
    }

    /** One consumer of a topic, which hands over the messages that a test offers. */
    static final class Log implements LogConsumer {
        final List<Checkpoint> commits = new CopyOnWriteArrayList<>();
        final List<Checkpoint> marks = new CopyOnWriteArrayList<>();
        final List<Long> seeks = new CopyOnWriteArrayList<>();
        final AtomicInteger counted = new AtomicInteger();
        final AtomicInteger nexts = new AtomicInteger();
        final AtomicInteger shutdowns = new AtomicInteger();
        volatile CompletableFuture<Void> shutdownReply = CompletableFuture.completedFuture(null);
        private final Deque<Object> held = new ArrayDeque<>();
        private CompletableFuture<ReceivedMessage> waiting;

        /** Offers a message at each of {@code offsets} of partition 1. */
        synchronized void offer(long... offsets) {
            for (long offset : offsets) {
                hand(message(1, offset));
            }
        }

        /** The messages and errors that no read took yet. */
        synchronized int held() {
            return held.size();
        }

        synchronized void fail(RuntimeException error) {
            hand(error);
        }

        private void hand(Object result) {
            if (waiting != null && !waiting.isDone()) {
                CompletableFuture<ReceivedMessage> next = waiting;
                waiting = null;
                complete(next, result);
                return;
            }
            held.addLast(result);
        }

        @Override
        public synchronized CompletableFuture<ReceivedMessage> next() {
            nexts.incrementAndGet();
            CompletableFuture<ReceivedMessage> next = new CompletableFuture<>();
            Object result = held.pollFirst();
            if (result != null) {
                complete(next, result);
            } else {
                waiting = next;
            }
            return next;
        }

        private static void complete(CompletableFuture<ReceivedMessage> next, Object result) {
            if (result instanceof RuntimeException error) {
                next.completeExceptionally(error);
            } else {
                next.complete((ReceivedMessage) result);
            }
        }

        @Override
        public void countUncounted() {
            counted.incrementAndGet();
        }

        @Override
        public CompletableFuture<Void> commit(Checkpoint checkpoint) {
            commits.add(checkpoint);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> mark(Checkpoint checkpoint) {
            marks.add(checkpoint);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> seek(long partitionId, PollingStrategy start) {
            seeks.add(partitionId);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> shutdown() {
            shutdowns.incrementAndGet();
            return shutdownReply;
        }

        private static ReceivedMessage message(long partition, long offset) {
            Message plain = Message.of("message " + offset);
            MessageHeader header = plain.header();
            Message message = new Message(
                    new MessageHeader(
                            header.checksum(),
                            header.id(),
                            BigInteger.valueOf(offset),
                            header.timestamp(),
                            header.originTimestamp(),
                            header.userHeadersLength(),
                            header.payloadLength(),
                            header.reserved()),
                    plain.payload(),
                    plain.userHeaders());
            PolledMessages batch =
                    new PolledMessages(partition, BigInteger.valueOf(offset), 1L, List.of(message), CONTEXT);
            return new ReceivedMessage(partition, message, batch.checkpointAt(0).orElseThrow(), true);
        }
    }
}
