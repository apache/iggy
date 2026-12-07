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

import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.PollOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.IggyConsumerTest.auto;
import static org.apache.iggy.client.async.reader.PartitionReaderLeaveTest.nextReadOf;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.assertj.core.api.Assertions.assertThat;

/** What an {@link IggyConsumer} does with the rest of a batch after its partition left the assignment. */
class IggyConsumerRevocationTest {

    static Stream<PollOptions> commitModes() {
        return Stream.of(MANUAL, auto(CommitAfter.DELIVERY));
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldDiscardUnreadBatchMessagesAfterPartitionRevocation(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 10L);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0, 1));
            assertMessage(consumer.next(), 1, 0);
            reassign(transport, consumer, 2L);

            CompletableFuture<ReceivedMessage> second = consumer.next();
            nextReadOf(transport, 2L).answer(section(2, 10, 11));

            assertMessage(second, 2, 10);
            if (options.autoCommit().isPresent()) {
                await(() -> transport.stores.size() == 2);
                assertThat(transport.stores)
                        .containsExactly(new FakeTransport.Store(1, 0), new FakeTransport.Store(2, 10));
            }
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldDiscardUnreadBatchMessagesAfterPartitionLeftAndCameBack(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0, 1));
            assertMessage(consumer.next(), 1, 0);
            reassign(transport, consumer, 2L);
            // Takes the reads from before the return, so the next read of partition 1 is one of its new generation.
            nextReadOf(transport, 2L);
            reassign(transport, consumer, 1L);

            CompletableFuture<ReceivedMessage> second = consumer.next();
            nextReadOf(transport, 1L).answer(section(1, 5));

            assertMessage(second, 1, 5);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The server stored the whole batch with its read, so no other member reads the rest of it. */
    @Test
    void shouldHandOverUnreadBatchMessagesAfterPartitionRevocationUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, ON_READ);
        try {
            assignment(transport, 1L);
            CompletableFuture<ReceivedMessage> first = consumer.next();
            transport.nextRead().answer(section(1, 0, 1));
            assertMessage(first, 1, 0);
            reassign(transport, consumer, 2L);

            assertMessage(consumer.next(), 1, 1);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldContinueDeliveringMessagesFromPartitionsThatRemainAssigned(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 5L);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L, 2L);
            transport.nextRead().answer(section(1, 0, 1), section(2, 5, 6));
            assertMessage(consumer.next(), 1, 0);
            reassign(transport, consumer, 2L);

            // The reader queue holds the batch of partition 2, so this needs no new read.
            assertMessage(consumer.next(), 2, 5);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private static IggyConsumer member(FakeTransport transport, PollOptions options) throws Exception {
        return IggyConsumer.build(
                        PartitionReader.builder(transport).options(options).retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void reassign(FakeTransport transport, IggyConsumer consumer, long partition) throws Exception {
        assignment(transport, partition);
        await(() -> consumer.partitions().equals(List.of(partition)));
    }

    private static void assertMessage(CompletableFuture<ReceivedMessage> next, long partition, long offset)
            throws Exception {
        ReceivedMessage message = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(message.partitionId()).isEqualTo(partition);
        assertThat(message.checkpoint().offset().longValue()).isEqualTo(offset);
    }
}
