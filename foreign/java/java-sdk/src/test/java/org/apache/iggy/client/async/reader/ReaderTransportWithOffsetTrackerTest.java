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
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The offset tracker records only what the server stored, once its request succeeded. */
class ReaderTransportWithOffsetTrackerTest {
    private static final Map<Long, PollingStrategy> FROM_ZERO = Map.of(
            1L, PollingStrategy.offset(BigInteger.ZERO),
            2L, PollingStrategy.offset(BigInteger.ZERO),
            3L, PollingStrategy.offset(BigInteger.ZERO),
            4L, PollingStrategy.offset(BigInteger.ZERO));
    private static final Map<Long, PollingStrategy> FROM_NEXT = Map.of(1L, PollingStrategy.next());

    private final FakeTransport transport = new FakeTransport(false);
    private final ReaderTransportWithOffsetTracker tracker =
            new ReaderTransportWithOffsetTracker(transport, CommitPolicy.onRead());

    /** A refused section, an empty one and one whose outcome stayed unknown stored nothing. */
    @Test
    void shouldRecordTheEndOfACommittingReadOnlyForASectionWithMessages() {
        tracker.trackRead(
                        FROM_ZERO,
                        CompletableFuture.completedFuture(List.of(
                                section(1, 4, 5),
                                FakeTransport.empty(2, 3),
                                FakeTransport.refused(3, IggyErrorCode.INVALID_COMMAND.getCode()),
                                FakeTransport.lost(4, 42))))
                .join();

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
        assertThat(tracker.getStoredOffset(3L)).isEmpty();
        assertThat(tracker.getStoredOffset(4L)).isEmpty();
    }

    /** The server keeps a higher stored offset over the end of a committing read from an explicit offset. */
    @Test
    void shouldKeepAHigherStoredOffsetOverTheEndOfACommittingReadBelowIt() throws Exception {
        tracker.store(1L, BigInteger.valueOf(99), FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        CompletableFuture<List<FetchedMessages>> below =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 5, 6));
        tracker.trackRead(FROM_ZERO, below).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(99));
        assertThat(transport.offsets).containsEntry(1L, 99L);

        CompletableFuture<List<FetchedMessages>> above =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 100, 101));
        tracker.trackRead(FROM_ZERO, above).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(101));
    }

    /** A read from the next offset starts after the stored offset, so the server stored its end also below 99. */
    @Test
    void shouldTakeTheEndOfACommittingReadFromNextOverAHigherRecordedOffset() throws Exception {
        tracker.store(1L, BigInteger.valueOf(99), FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.put(1L, 9L);

        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 10, 11));
        tracker.trackRead(FROM_NEXT, read).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(11));
        assertThat(transport.offsets).containsEntry(1L, 11L);
    }

    /** Only an offset above the recorded one comes from a cancelled read. A lower or missing one is of another writer. */
    @Test
    void shouldTakeOnlyAHigherStoredOffsetAfterACancelledRead() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        for (long partition = 1; partition <= 3; partition++) {
            tracker.store(partition, BigInteger.valueOf(5), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        cancelReadFromZero();
        transport.offsets.put(1L, 8L);
        transport.offsets.put(2L, 2L);
        transport.offsets.remove(3L);
        transport.offsets.put(4L, 3L);

        recordUnknownOutcomes(Set.of(1L, 2L, 3L, 4L));

        assertThat(transport.lookups).containsExactlyInAnyOrder(1L, 2L, 3L, 4L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(8));
        assertThat(tracker.getStoredOffset(2L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(3L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(4L)).contains(BigInteger.valueOf(3));
    }

    /**
     * A write or lookup after the cancel shows what the server holds, so only a partition without one is looked up at
     * the end. A partition left out, and one of no cancelled read, is never looked up for it.
     */
    @Test
    void shouldLookUpOnlyTheCancelledReadsThatNoWriteOrLookupSettled() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        transport.offsets.put(2L, 4L);
        cancelReadFromZero();
        transport.offsets.put(3L, 6L);
        transport.offsets.put(4L, 7L);
        transport.offsets.put(5L, 9L);

        tracker.store(1L, BigInteger.ONE, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.storedOffset(3L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.storedOffset(5L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        recordUnknownOutcomes(Set.of(1L, 2L, 3L));

        assertThat(transport.lookups).containsExactly(3L, 5L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.ONE);
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
        assertThat(tracker.getStoredOffset(3L)).contains(BigInteger.valueOf(6));
        assertThat(tracker.getStoredOffset(4L)).isEmpty();
        assertThat(tracker.getStoredOffset(5L)).isEmpty();
    }

    /** The close goes on after a failed lookup, so the lookup fails nothing and records nothing. */
    @Test
    void shouldKeepTheRecordedOffsetWhenTheLookupAfterACancelledReadFails() throws Exception {
        tracker.store(1L, BigInteger.TWO, FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        cancelReadFromZero();
        transport.offsets.put(1L, 8L);
        transport.lookupReply = CompletableFuture.failedFuture(
                IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]));

        recordUnknownOutcomes(Set.of(1L));

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.TWO);
    }

    /** Without a cancelled read, a lookup records nothing: the stored offset can be of another writer. */
    @Test
    void shouldRecordNoLookupOfAPartitionWithoutACancelledRead() throws Exception {
        transport.offsets.put(1L, 8L);

        tracker.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        recordUnknownOutcomes(Set.of(1L));

        assertThat(transport.lookups).containsExactly(1L);
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldPassTheCancelOfACommittingReadOnToTheTransport() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        read.cancel(false);

        assertThat(sent.reply()).isCancelled();
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    /**
     * The transport keeps a lost read for abandonLost only if it saw the cancel, and the reader abandons one that it
     * did not keep from the outcome. So the reader cancels the read of the transport and sees its outcome.
     */
    @Test
    void shouldHandTheReadOfTheTransportToTheReader() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();
        assertThat(read).isSameAs(sent.reply());

        sent.reply().completeExceptionally(new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, 42));

        assertThat(read.cancel(false)).isFalse();
        assertThatThrownBy(() -> read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
    }

    @Test
    void shouldRecordOnlyTheWritesThatSucceed() throws Exception {
        transport.ends.put(1L, 5L);
        PartitionContext context = FakeTransport.CONTEXT;

        tracker.store(1L, BigInteger.TWO, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThatThrownBy(
                        () -> tracker.store(1L, BigInteger.TEN, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a store past the last message")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.TWO);

        tracker.delete(1L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(tracker.getStoredOffset(1L)).isEmpty();

        tracker.store(2L, BigInteger.ONE, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.remove(2L);
        assertThatThrownBy(() -> tracker.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a delete of a missing offset")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.getStoredOffset(2L)).contains(BigInteger.ONE);
    }

    /** The recorded 99 is older than a delete by another session, and the lookup of the start found no offset. */
    @Test
    void shouldStartACommittingReadFromAnExplicitOffsetFromWhatALookupFound() throws Exception {
        tracker.store(1L, BigInteger.valueOf(99), FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.remove(1L);
        tracker.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
        tracker.trackRead(FROM_ZERO, read).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.offsets).containsEntry(1L, 4L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(4));
    }

    /** A write with an unknown outcome can have moved the offset back, so the lookup decides, also below 7. */
    @Test
    void shouldTakeWhatTheServerHoldsAfterAWriteWithAnUnknownOutcome() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        tracker.store(1L, BigInteger.valueOf(7), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.store(2L, BigInteger.valueOf(7), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
        transport.deleteFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 43));

        assertThatThrownBy(() -> tracker.store(1L, BigInteger.valueOf(3), context)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
        assertThatThrownBy(() -> tracker.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(7));

        recordUnknownOutcomes(Set.of(1L, 2L));

        assertThat(transport.lookups).containsExactlyInAnyOrder(1L, 2L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(3));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
    }

    /** A lost read can have stored, so it is looked up, unless a later read from the next offset showed its end. */
    @Test
    void shouldLookUpWhatALostCommittingReadStored() throws Exception {
        Map<Long, PollingStrategy> fromNext = Map.of(2L, PollingStrategy.next(), 3L, PollingStrategy.next());
        tracker.trackRead(FROM_ZERO, CompletableFuture.completedFuture(List.of(FakeTransport.lost(1, 42))))
                .join();
        tracker.trackRead(
                        fromNext,
                        CompletableFuture.failedFuture(
                                new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, 43)))
                .exceptionally(error -> null)
                .join();
        tracker.trackRead(fromNext, CompletableFuture.completedFuture(List.of(section(3, 10, 11))))
                .join();
        transport.offsets.put(1L, 9L);
        transport.offsets.put(2L, 6L);

        recordUnknownOutcomes(Set.of(1L, 2L, 3L));

        assertThat(transport.lookups).containsExactlyInAnyOrder(1L, 2L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(9));
        assertThat(tracker.getStoredOffset(2L)).contains(BigInteger.valueOf(6));
        assertThat(tracker.getStoredOffset(3L)).contains(BigInteger.valueOf(11));
    }

    @Test
    void shouldLookNothingUpOnceTheCloseBudgetEnded() throws Exception {
        cancelReadFromZero();

        tracker.recordUnknownOutcomes(Set.of(1L), () -> false, System.nanoTime() + TIMEOUT.toNanos())
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.recordUnknownOutcomes(Set.of(1L), () -> true, System.nanoTime())
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.lookups).isEmpty();
    }

    /** The close does not wait past its budget for a lookup, and a later answer records nothing. */
    @Test
    void shouldRecordNoLookupThatAnswersAfterTheCloseBudget() throws Exception {
        cancelReadFromZero();
        CompletableFuture<Void> answer = new CompletableFuture<>();
        transport.lookupReply = answer;
        transport.offsets.put(1L, 8L);

        tracker.recordUnknownOutcomes(
                        Set.of(1L),
                        () -> true,
                        System.nanoTime() + Duration.ofMillis(50).toNanos())
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        answer.complete(null);

        assertThat(transport.lookups).containsExactly(1L);
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    private void recordUnknownOutcomes(Set<Long> partitions) throws Exception {
        tracker.recordUnknownOutcomes(partitions, () -> true, System.nanoTime() + TIMEOUT.toNanos())
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Cancels a committing read of partitions 1 to 4 that the tracker tracks, as the close does. */
    private void cancelReadFromZero() throws InterruptedException {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        CompletableFuture<List<FetchedMessages>> tracked = tracker.trackRead(FROM_ZERO, read);
        transport.nextRead();

        assertThat(read.cancel(false)).isTrue();
        assertThat(tracked).isCompletedExceptionally();
    }
}
