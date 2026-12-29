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

import org.apache.iggy.client.async.reader.FakeTransport.Read;
import org.apache.iggy.client.async.reader.FakeTransport.Store;
import org.apache.iggy.client.async.reader.ReadException.OffsetRange;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.refused;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderCancelTest.loop;
import static org.apache.iggy.client.async.reader.PartitionReaderLastStoredOffsetTest.assertLastStoredOffset;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.QUIET;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.closeGroupReader;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.member;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.offsets;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.serverError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The reader when a partition leaves the assignment of its member. */
class PartitionReaderLeaveTest {
    private static final long LOST_OPERATION = 42;

    /**
     * During the handoff the server refuses the reads of the old owner and still takes its stores. So a message whose
     * handler ends after its partition left is stored, also when a refused read came before the new assignment.
     */
    @ParameterizedTest(name = "a refused read came first: {0}")
    @ValueSource(booleans = {false, true})
    void shouldStoreAMessageWhoseHandlerEndsAfterItsPartitionLeft(boolean refusedFirst) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        IggyConsumer consumer = IggyConsumer.build(PartitionReader.builder(transport)
                        .options(auto(CommitEvery.message(), CommitAfter.PROCESSING))
                        .retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> handler = new CompletableFuture<>();
        CompletableFuture<ReceivedMessage> handled = new CompletableFuture<>();
        try {
            assignment(transport, 1L);
            consumer.consume(message -> {
                handled.complete(message);
                return handler;
            });
            transport.nextRead().answer(section(1, 0));
            handled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (refusedFirst) {
                refuseNextRead(transport);
            }
            assignment(transport, 2L);
            await(() -> consumer.partitions().equals(List.of(2L)));

            handler.complete(null);

            await(() -> !transport.stores.isEmpty());
            assertThat(transport.stores).containsExactly(new Store(1, 0));
            assertThat(transport.written).containsExactly(FakeTransport.CONTEXT);
        } finally {
            handler.complete(null);
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertLastStoredOffset(consumer::lastStoredOffset, transport);
    }

    @ParameterizedTest(name = "a refused read came first: {0}")
    @ValueSource(booleans = {false, true})
    void shouldCommitADeliveredBatchAfterItsPartitionLeftUnderManual(boolean refusedFirst) throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        try {
            Checkpoint delivered = deliver(transport, reader);
            if (refusedFirst) {
                refuseNextRead(transport);
            }
            leave(transport, reader);

            reader.commit(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 1));
            assertThat(transport.written).containsExactly(FakeTransport.CONTEXT);
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** The next call to next() counts the batch before it, also when the partition of that batch left meanwhile. */
    @Test
    void shouldStoreABatchThatTheNextCallCountsAfterItsPartitionLeft() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.batch(), CommitAfter.PROCESSING));
        try {
            deliver(transport, reader);
            leave(transport, reader);

            reader.next();

            await(() -> !transport.stores.isEmpty());
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** The handoff waits for the store, so a mark after the leave does not wait for the event of the policy. */
    @Test
    void shouldStoreAMarkAtOnceAfterItsPartitionLeft() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        try {
            Checkpoint delivered = deliver(transport, reader);
            leave(transport, reader);

            reader.mark(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            await(() -> !transport.stores.isEmpty());
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldFailACommitAfterTheHandoffOfItsPartition() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        try {
            Checkpoint delivered = deliver(transport, reader);
            leave(transport, reader);
            transport.installOwner(BigInteger.TWO, BigInteger.TWO);

            assertThatThrownBy(() -> reader.commit(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(transport.stores).isEmpty();
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /**
     * A refused read loses the owner of the partition, but not the membership. So a mark that the policy deferred
     * before the leave is stored with the owner that read its message.
     */
    @Test
    void shouldStoreADeferredMarkAfterARefusedReadAndTheLeave() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        try {
            Checkpoint delivered = deliver(transport, reader);
            refuseNextRead(transport);
            reader.mark(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.sent).isEmpty();

            leave(transport, reader);

            await(() -> !transport.stores.isEmpty());
            assertThat(transport.stores).containsExactly(new Store(1, 1));
            assertThat(transport.written).containsExactly(FakeTransport.CONTEXT);
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldStoreAgainAfterATransientRefusalOfAPartitionThatLeft() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        try {
            Checkpoint delivered = deliver(transport, reader);
            leave(transport, reader);
            transport.storeFailures.add(serverError(IggyErrorCode.TRANSIENT_NOT_ACCEPTED));

            reader.mark(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            await(() -> !transport.stores.isEmpty());
            assertThat(transport.sent).containsExactly(new Store(1, 1), new Store(1, 1));
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldSendOnlyOneCloseStoreWhenCloseStartsBeforeScheduledFlushRetry() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        try {
            Checkpoint delivered = deliver(transport, reader);
            leave(transport, reader);
            transport.storeFailures.add(serverError(IggyErrorCode.TRANSIENT_NOT_ACCEPTED));

            reader.mark(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            await(() -> transport.sent.size() == 1);

            CompletableFuture<Void> holdCloseStore = new CompletableFuture<>();
            transport.storeReply = holdCloseStore;
            CompletableFuture<Void> closing = reader.closeAsync();
            await(() -> transport.sent.size() == 2);
            ((ScheduledExecutorService) loop(reader))
                    .schedule(() -> holdCloseStore.complete(null), RETRY_INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
            closing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent)
                    .as("initial failed store plus exactly one close store")
                    .containsExactly(new Store(1, 1), new Store(1, 1));
        } finally {
            transport.storeReply.complete(null);
            closeGroupReader(reader, transport);
        }
    }

    @Test
    void shouldFailTheCloseWhileTheStoreOfAPartitionThatLeftFails() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        Checkpoint delivered = deliver(transport, reader);
        leave(transport, reader);
        for (int refusal = 0; refusal < 1000; refusal++) {
            transport.storeFailures.add(serverError(IggyErrorCode.TRANSIENT_NOT_ACCEPTED));
        }
        reader.mark(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        await(() -> !transport.sent.isEmpty());

        assertThatThrownBy(() -> closeGroupReader(reader, transport)).hasCauseInstanceOf(IggyServerException.class);
        assertThat(transport.stores).isEmpty();
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** The handoff can end at any time, so the marks during a store in flight store only the last one after it. */
    @Test
    void shouldStoreOnlyTheLastMarkThatCameDuringAStoreOfAPartitionThatLeft() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED));
        try {
            assignment(transport, 1L);
            CompletableFuture<PolledMessages> next = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
            PolledMessages batch = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            leave(transport, reader);
            CompletableFuture<Void> reply = new CompletableFuture<>();
            transport.storeReply = reply;

            for (int index = 0; index < 5; index++) {
                reader.mark(batch.checkpointAt(index).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            reply.complete(null);

            await(() -> transport.stores.contains(new Store(1, 4)));
            assertThat(transport.sent).containsExactly(new Store(1, 0), new Store(1, 4));
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** Only a partition with a delivery that no store covers keeps its state after it left, and only until stored. */
    @Test
    void shouldKeepTheStateOfAPartitionThatLeftOnlyWhileItCanStore() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        try {
            assignment(transport, 1L, 2L);
            CompletableFuture<PolledMessages> next = reader.next();
            transport.nextRead().answer(section(1, 0, 1));
            Checkpoint delivered = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .checkpoint()
                    .orElseThrow();
            assignment(transport, 3L);
            await(() -> reader.partitions().equals(List.of(3L)));
            assertThat(leftPartitions(reader)).containsExactly(1L);

            reader.commit(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(leftPartitions(reader)).isEmpty();
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** A partition that came back reads from the stored offset, so a late commit of before must not move that offset. */
    @Test
    void shouldStoreNothingForAnEarlierAssignmentOnceItsPartitionCameBack() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        try {
            Checkpoint delivered = deliver(transport, reader);
            leave(transport, reader);
            assignment(transport, 1L);
            await(() -> reader.partitions().equals(List.of(1L)));

            reader.commit(delivered).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).isEmpty();
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /** Under Manual the server stored nothing for the queued batches, so a partition that leaves drops them. */
    @Test
    void shouldDropTheQueuedBatchOfAPartitionThatLeavesUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 4L);
        PartitionReader reader = member(transport, MANUAL);
        try {
            assignment(transport, 1L, 2L);
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1), section(2, 4, 5));
            assertThat(offsets(polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(0L, 1L);

            assignment(transport, 1L);
            await(() -> reader.partitions().equals(List.of(1L)));
            CompletableFuture<PolledMessages> next = reader.next();
            nextReadOf(transport, 1L).answer(section(1, 2, 3));

            PolledMessages batch = next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(batch.partitionId()).isEqualTo(1L);
            assertThat(offsets(batch)).containsExactly(2L, 3L);
        } finally {
            closeGroupReader(reader, transport);
        }
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /**
     * Under OnRead a partition that leaves reports the offsets that a lost read stored once a later read showed them,
     * then hands over the batch after them. A lost read whose stored offsets no read showed reports nothing.
     */
    @ParameterizedTest(name = "a later read showed the stored offsets: {0}")
    @ValueSource(booleans = {true, false})
    void shouldReportOnlyTheShownOffsetsOfALostReadWhenItsPartitionLeavesUnderOnRead(boolean shown) throws Exception {
        FakeTransport transport = new FakeTransport(true)
                .groupedBy(partitions -> partitions.stream().map(List::of).toList());
        PartitionReader reader = member(transport, ON_READ);
        try {
            assignment(transport, 1L);
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            CompletableFuture<PolledMessages> second = reader.next();
            transport
                    .nextRead()
                    .reply()
                    .completeExceptionally(
                            new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, LOST_OPERATION));
            if (shown) {
                transport.nextRead().answer(section(1, 5, 6));
                assertThat(transport.nextRead().commit())
                        .as("the read of the gap")
                        .isFalse();
            }

            assignment(transport, 2L);

            if (shown) {
                assertThatThrownBy(() -> second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                        .satisfies(error -> assertThat(error.getCause())
                                .isInstanceOf(ReadException.class)
                                .hasMessageContaining("Offsets 2 to 4 were stored by a read whose reply was lost"))
                        .satisfies(error -> assertThat(((ReadException) error.getCause()).lost())
                                .contains(new OffsetRange(BigInteger.TWO, BigInteger.valueOf(4))));
                assertThat(offsets(reader.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                        .containsExactly(5L, 6L);
            } else {
                nextReadOf(transport, 2L).answer(section(2, 0));
                assertThat(second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).partitionId())
                        .isEqualTo(2L);
            }
        } finally {
            closeGroupReader(reader, transport);
        }
        // Without a later read that showed them, the offsets of the lost read are unknown, so none is tracked.
        assertThat(reader.lastStoredOffset(1L))
                .isEqualTo(shown ? Optional.of(BigInteger.valueOf(6)) : Optional.empty());
    }

    /**
     * The close never moves back the offset of a partition that left. After the handoff the server refuses the store,
     * and during the handoff a stored offset below the last served one blocks it. So under OnRead the batches of a left
     * partition that the application did not read before the close are lost for the group.
     */
    @Test
    void shouldMoveNothingBackOnCloseForAPartitionThatLeftUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 4L);
        PartitionReader reader = member(transport, ON_READ);
        try {
            assignment(transport, 1L, 2L);
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1), section(2, 4, 5));
            assertThat(offsets(polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(0L, 1L);

            assignment(transport, 1L);
            await(() -> reader.partitions().equals(List.of(1L)));
        } finally {
            closeGroupReader(reader, transport);
        }

        assertThat(transport.written)
                .as("the close writes no offset for the queued batch of the partition that left")
                .isEmpty();
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    /**
     * Under Manual the close sends the leave at once. A sync that answers after it finds the member gone, and the
     * closed reader joins no more, so no member holds partitions that nobody reads.
     */
    @Test
    void shouldNotJoinAgainForASyncThatAnswersAfterTheLeaveOfTheClose() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        assignment(transport, 1L);
        CompletableFuture<Optional<ConsumerGroupAssignment>> sync =
                transport.assignments.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(sync).as("the reader reads its assignment again").isNotNull();
        transport.leaveReply = new CompletableFuture<>();
        CompletableFuture<Void> closed = reader.closeAsync();
        await(() -> transport.membership.contains("leave"));

        sync.complete(Optional.empty());

        assertThat(transport.assignments.poll(QUIET.toMillis(), TimeUnit.MILLISECONDS))
                .as("a closed reader joins and syncs no more")
                .isNull();
        transport.leaveReply.complete(null);
        closed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.membership).containsExactly("join", "leave");
        assertLastStoredOffset(reader::lastStoredOffset, transport);
    }

    @Test
    void shouldWaitForInFlightManualCommitGateBeforeSendingLeaveOnClose() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, MANUAL);
        try {
            Checkpoint delivered = deliver(transport, reader);
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> commit = reader.commit(delivered);
            await(() -> !transport.sent.isEmpty());

            CompletableFuture<Void> closing = reader.closeAsync();
            TimeUnit.MILLISECONDS.sleep(50);
            assertThat(transport.membership)
                    .as("leave must wait until in-flight commit gate settles")
                    .containsExactly("join");

            transport.storeReply.complete(null);
            commit.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            closing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.membership).containsExactly("join", "leave");
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            transport.storeReply.complete(null);
            closeGroupReader(reader, transport);
        }
    }

    private static PollOptions auto(CommitEvery every, CommitAfter after) {
        return MANUAL.withCommit(CommitPolicy.auto(new AutoCommit(Optional.empty(), Optional.of(every), after)));
    }

    /** Delivers offsets 0 and 1 of partition 1. */
    private static Checkpoint deliver(FakeTransport transport, PartitionReader reader) throws Exception {
        assignment(transport, 1L);
        CompletableFuture<PolledMessages> next = reader.next();
        transport.nextRead().answer(section(1, 0, 1));
        return next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).checkpoint().orElseThrow();
    }

    private static void leave(FakeTransport transport, PartitionReader reader) throws Exception {
        assignment(transport, 2L);
        await(() -> reader.partitions().equals(List.of(2L)));
    }

    /** The partitions that the reader keeps after they left, read on its loop, which owns them. */
    @SuppressWarnings("unchecked")
    private static Set<Long> leftPartitions(PartitionReader reader) throws Exception {
        Field left = PartitionReader.class.getDeclaredField("left");
        left.setAccessible(true);
        return loop(reader)
                .submit(() -> Set.copyOf(((Map<Long, ?>) left.get(reader)).keySet()))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Refuses the next read as the server does during a handoff, and waits until the reader took the refusal. */
    private static void refuseNextRead(FakeTransport transport) throws Exception {
        nextReadOf(transport, 1L).answer(refused(1, IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED.getCode()));
        // The reader names owner generation 0 in its next read once it took the refusal.
        Read retry = nextReadOf(transport, 1L);
        assertThat(retry.targets().get(1L).context().orElseThrow().ownerGeneration())
                .isZero();
    }

    /** The next read of {@code partition}. A read of other partitions stays without a reply. */
    static Read nextReadOf(FakeTransport transport, long partition) throws InterruptedException {
        Read read = transport.nextRead();
        while (!read.targets().containsKey(partition)) {
            read = transport.nextRead();
        }
        return read;
    }
}
