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

import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.iggy.client.async.reader.FakeGeoCatalog.serverError;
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

    /** The server can end the membership before a sync. Another member can own the partition until the next one. */
    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldDropHeldMessagesOnceTheMembershipIsLost(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0, 1));
            assertMessage(consumer.next(), 1, 0);
            FakeTransport.Read prefetch = nextReadOf(transport, 1L);
            CompletableFuture<Optional<ConsumerGroupAssignment>> replacement = loseMembership(transport);

            assertThat(consumer.poll()).isEmpty();
            CompletableFuture<ReceivedMessage> second = consumer.next();
            assertThat(second).isNotDone();

            // The reply of the read from before the loss arrives late, and the reader drops it.
            prefetch.answer(section(1, 2));
            replacement.complete(Optional.of(new ConsumerGroupAssignment(2, List.of(1L))));
            long stored = options.autoCommit().isPresent() ? 1 : 0;
            FakeTransport.Read read = nextReadOf(transport, 1L);
            assertThat(read.targets().get(1L)).isEqualTo(PollingStrategy.next());
            read.answer(section(1, stored));
            assertMessage(second, 1, stored);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Another member can own the partition until the sync after the join grants it, so the reader waits for it. */
    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldReadNothingAfterALostMembershipUntilTheSyncGrantsThePartition(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0));
            assertMessage(consumer.next(), 1, 0);
            FakeTransport.Read prefetch = nextReadOf(transport, 1L);
            CompletableFuture<Optional<ConsumerGroupAssignment>> replacement = loseMembership(transport);
            CompletableFuture<ReceivedMessage> second = consumer.next();

            prefetch.answer(section(1, 1));

            assertThat(transport.readsNothingFor(RETRY_INTERVAL.multipliedBy(3)))
                    .as("the reader reads nothing before the sync grants the partition")
                    .isTrue();
            assertThat(second).isNotDone();
            replacement.complete(Optional.of(new ConsumerGroupAssignment(2, List.of(1L))));
            long stored = options.autoCommit().isPresent() ? 1 : 0;
            FakeTransport.Read read = nextReadOf(transport, 1L);
            assertThat(read.targets().get(1L)).isEqualTo(PollingStrategy.next());
            read.answer(section(1, stored));
            assertMessage(second, 1, stored);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The partition starts over after a lost membership, so a commit below its earlier first delivery still stores. */
    @Test
    void shouldStoreACommitBelowTheFirstDeliveryOfTheLostMembership() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, PollingStrategy.offset(BigInteger.TEN), MANUAL);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 10));
            assertMessage(consumer.next(), 1, 10);
            FakeTransport.Read prefetch = nextReadOf(transport, 1L);
            CompletableFuture<Optional<ConsumerGroupAssignment>> replacement = loseMembership(transport);
            prefetch.answer(section(1, 11));
            replacement.complete(Optional.of(new ConsumerGroupAssignment(2, List.of(1L))));

            CompletableFuture<ReceivedMessage> second = consumer.next();
            nextReadOf(transport, 1L).answer(section(1, 0));
            ReceivedMessage rejoined = second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            consumer.commit(rejoined.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new FakeTransport.Store(1, 0));
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A delivery can wait behind the loss in the reader. It must not start the positions of the new membership. */
    @Test
    void shouldStoreACommitBelowADeliveryQueuedBehindTheMembershipLoss() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, PollingStrategy.offset(BigInteger.TEN), MANUAL);
        try {
            deliverBehindMembershipLoss(transport, consumer);

            CompletableFuture<ReceivedMessage> next = consumer.next();
            nextReadOf(transport, 1L).answer(section(1, 0));
            ReceivedMessage rejoined = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            consumer.commit(rejoined.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new FakeTransport.Store(1, 0));
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldStoreACommitOfADeliveryQueuedBehindTheMembershipLoss() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, PollingStrategy.offset(BigInteger.TEN), MANUAL);
        try {
            ReceivedMessage queued = deliverBehindMembershipLoss(transport, consumer);

            consumer.commit(queued.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new FakeTransport.Store(1, 11));
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The loss drops the queued error of a stopped partition, so the partition reads again once it is granted. */
    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldReadAgainAfterALostMembershipDroppedAQueuedReadError(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            transport.nextRead().answer(section(1, 0));
            assertMessage(consumer.next(), 1, 0);
            nextReadOf(transport, 1L).reply().completeExceptionally(serverError(IggyErrorCode.INVALID_SIZE_BYTES));
            CompletableFuture<Optional<ConsumerGroupAssignment>> replacement = loseMembership(transport);
            replacement.complete(Optional.of(new ConsumerGroupAssignment(2, List.of(1L))));

            CompletableFuture<ReceivedMessage> second = consumer.next();
            long stored = options.autoCommit().isPresent() ? 1 : 0;
            nextReadOf(transport, 1L).answer(section(1, stored));

            assertMessage(second, 1, stored);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldPollNothingFromThePartiallyConsumedBatchOfARevokedPartition(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            CompletableFuture<Void> arrival = consumer.awaitHeld();
            transport.nextRead().answer(section(1, 0, 1));
            arrival.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertPolled(consumer, 1, 0);
            reassign(transport, consumer, 2L);

            assertThat(consumer.poll()).isEmpty();
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldAwaitADeliverableBatchAfterARevocation(PollOptions options) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 10L);
        IggyConsumer consumer = member(transport, options);
        try {
            assignment(transport, 1L);
            CompletableFuture<Void> first = consumer.awaitHeld();
            transport.nextRead().answer(section(1, 0, 1));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertPolled(consumer, 1, 0);
            reassign(transport, consumer, 2L);

            CompletableFuture<Void> second = consumer.awaitHeld();
            assertThat(second).isNotDone();
            nextReadOf(transport, 2L).answer(section(2, 10));

            second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertPolled(consumer, 2, 10);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("commitModes")
    void shouldStillStoreOffsetWhenRebalanceRacesWithHandover(PollOptions options) throws Exception {
        int deliveredDuringRace = 0;
        for (int round = 0; round < 150; round++) {
            FakeTransport transport = new FakeTransport(true);
            IggyConsumer consumer = member(transport, options);
            try {
                assignment(transport, 1L);
                transport.nextRead().answer(section(1, 0, 1));
                ReceivedMessage first = consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                if (options.autoCommit().isPresent()) {
                    await(() -> Long.valueOf(0L).equals(transport.offsets.get(1L)));
                } else {
                    consumer.commit(first.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                }
                CompletableFuture<Optional<ConsumerGroupAssignment>> revoke =
                        transport.assignments.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(revoke).isNotNull();

                CompletableFuture<Void> revoking = CompletableFuture.runAsync(
                        () -> revoke.complete(Optional.of(new ConsumerGroupAssignment(2, List.of(2L)))));
                Optional<ReceivedMessage> second = consumer.poll();
                revoking.join();

                if (second.isPresent()) {
                    deliveredDuringRace++;
                    assertThat(second.get().checkpoint().offset()).isEqualTo(BigInteger.ONE);
                    if (options.autoCommit().isPresent()) {
                        await(() -> Long.valueOf(1L).equals(transport.offsets.get(1L)));
                        assertThat(transport.offsets.get(1L)).isEqualTo(1L);
                    } else {
                        consumer.commit(second.get().checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                        assertThat(transport.offsets.get(1L)).isEqualTo(1L);
                    }
                }
            } finally {
                consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
        }
        assertThat(deliveredDuringRace)
                .as("at least one round must deliver the message while revocation races")
                .isPositive();
    }

    private static IggyConsumer member(FakeTransport transport, PollOptions options) throws Exception {
        return member(transport, PollingStrategy.next(), options);
    }

    private static IggyConsumer member(FakeTransport transport, PollingStrategy start, PollOptions options)
            throws Exception {
        return IggyConsumer.build(PartitionReader.builder(transport)
                        .start(start)
                        .options(options)
                        .retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void reassign(FakeTransport transport, IggyConsumer consumer, long partition) throws Exception {
        assignment(transport, partition);
        await(() -> consumer.partitions().equals(List.of(partition)));
    }

    /** Answers the sync that finds the membership lost, and returns the sync after the join, without its reply. */
    private static CompletableFuture<Optional<ConsumerGroupAssignment>> loseMembership(FakeTransport transport)
            throws Exception {
        CompletableFuture<Optional<ConsumerGroupAssignment>> sync =
                transport.assignments.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(sync).as("the reader reads its assignment").isNotNull();
        sync.complete(Optional.empty());
        CompletableFuture<Optional<ConsumerGroupAssignment>> replacement =
                transport.assignments.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(replacement).as("the reader syncs again after its join").isNotNull();
        return replacement;
    }

    /**
     * Takes offset 11 so that the reader records its delivery only after it lost the membership, then grants the
     * partition again. The callback runs on the reader loop, which queues the loss before the delivery.
     */
    private static ReceivedMessage deliverBehindMembershipLoss(FakeTransport transport, IggyConsumer consumer)
            throws Exception {
        assignment(transport, 1L);
        FakeTransport.Read read = transport.nextRead();
        CompletableFuture<Optional<ConsumerGroupAssignment>> sync =
                transport.assignments.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(sync).as("the reader reads its assignment").isNotNull();
        CompletableFuture<ReceivedMessage> queued = consumer.next().thenCompose(first -> {
            sync.complete(Optional.empty());
            return consumer.next();
        });
        read.answer(section(1, 10, 11));
        assertMessage(queued, 1, 11);
        nextReadOf(transport, 1L).answer(section(1, 12));
        assignment(transport, 1L);
        return queued.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void assertPolled(IggyConsumer consumer, long partition, long offset) {
        assertThat(consumer.poll()).hasValueSatisfying(message -> {
            assertThat(message.partitionId()).isEqualTo(partition);
            assertThat(message.checkpoint().offset().longValue()).isEqualTo(offset);
        });
    }

    private static void assertMessage(CompletableFuture<ReceivedMessage> next, long partition, long offset)
            throws Exception {
        ReceivedMessage message = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(message.partitionId()).isEqualTo(partition);
        assertThat(message.checkpoint().offset().longValue()).isEqualTo(offset);
    }
}
