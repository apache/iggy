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
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OffsetTrackerTest {
    private static final Map<Long, PollingStrategy> FROM_ZERO = Map.of(
            1L, PollingStrategy.offset(BigInteger.ZERO),
            2L, PollingStrategy.offset(BigInteger.ZERO),
            3L, PollingStrategy.offset(BigInteger.ZERO),
            4L, PollingStrategy.offset(BigInteger.ZERO));
    private static final Map<Long, PollingStrategy> FROM_NEXT = Map.of(1L, PollingStrategy.next());

    private final FakeTransport transport = new FakeTransport(false);
    private final OffsetTracker tracker = new OffsetTracker();
    private final ReaderTransport trackedTransport = tracker.track(transport);

    @Test
    void shouldRecordTheEndOfACommittingReadOnlyForASectionWithMessages() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport
                .nextRead()
                .answer(
                        section(1, 4, 5),
                        FakeTransport.empty(2, 3),
                        FakeTransport.refused(3, IggyErrorCode.INVALID_COMMAND.getCode()),
                        FakeTransport.lost(4, 42));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.lastStoredOffset(2L)).isEmpty();
        assertThat(tracker.lastStoredOffset(3L)).isEmpty();
        assertThat(tracker.lastStoredOffset(4L)).isEmpty();
    }

    @Test
    void shouldTakeTheEndOfACommittingReadFromAnOffsetAlsoBelowAHigherStoredOffset() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(99), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        CompletableFuture<List<FetchedMessages>> below =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 5, 6));
        below.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(6));
        assertThat(transport.offsets).containsEntry(1L, 99L);

        CompletableFuture<List<FetchedMessages>> above =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 100, 101));
        above.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(101));
    }

    @Test
    void shouldTakeTheEndOfACommittingReadFromNextOverAHigherRecordedOffset() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(99), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.put(1L, 9L);

        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 10, 11));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(11));
        assertThat(transport.offsets).containsEntry(1L, 11L);
    }

    @Test
    void shouldKeepTheRecordedOffsetAfterACancelledReadAndALookup() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        trackedTransport.store(1L, BigInteger.valueOf(5), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        cancelReadFromZero();
        transport.offsets.put(1L, 8L);
        transport.offsets.put(2L, 3L);

        trackedTransport.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        trackedTransport.storedOffset(2L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.lookups).containsExactly(1L, 2L);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.lastStoredOffset(2L)).isEmpty();
    }

    @Test
    void shouldPassTheCancelOfACommittingReadOnToTheTransport() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        assertThat(read.cancel(false)).isTrue();

        assertThat(sent.reply()).isCancelled();
        assertThat(read).isCancelled();
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    /** A cancel that comes after the reply loses, so the read keeps its record and its reply. */
    @Test
    void shouldKeepTheReplyOfACommittingReadCancelledAfterItAnswered() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 4, 5));

        assertThat(read.cancel(false)).isFalse();
        assertThat(read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).hasSize(1);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldHandTheOutcomeOfTheTransportToTheReader() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        sent.reply().completeExceptionally(new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, 42));

        assertThat(read.cancel(false)).isFalse();
        assertThatThrownBy(() -> read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
    }

    @Test
    void shouldRecordOnlyTheWritesThatSucceed() throws Exception {
        transport.ends.put(1L, 5L);
        PartitionContext context = FakeTransport.CONTEXT;

        trackedTransport.store(1L, BigInteger.TWO, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThatThrownBy(() -> trackedTransport
                        .store(1L, BigInteger.TEN, context)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a store past the last message")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.TWO);

        trackedTransport.delete(1L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();

        trackedTransport.store(2L, BigInteger.ONE, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.remove(2L);
        assertThatThrownBy(() -> trackedTransport.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a delete of a missing offset")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.lastStoredOffset(2L)).contains(BigInteger.ONE);
    }

    /**
     * A store with an unknown outcome can have moved the offset either way, so the recorded 7 stays. A delete with an
     * unknown outcome can have landed, so its 7 is gone.
     */
    @Test
    void shouldKeepTheRecordedOffsetAfterAStoreWithAnUnknownOutcomeButNotAfterSuchADelete() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        trackedTransport.store(1L, BigInteger.valueOf(7), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        trackedTransport.store(2L, BigInteger.valueOf(7), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
        transport.deleteFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 43));

        assertThatThrownBy(() -> trackedTransport
                        .store(1L, BigInteger.valueOf(3), context)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
        assertThatThrownBy(() -> trackedTransport.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyOperationException.class);
        trackedTransport.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(7));
        assertThat(tracker.lastStoredOffset(2L)).isEmpty();
    }

    @Test
    void shouldKeepTheOffsetWhileADeleteIsInFlightAndAfterARefusal() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(4), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.deleteReply = reply;

        CompletableFuture<Void> deleted = trackedTransport.delete(1L, FakeTransport.CONTEXT);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        transport.offsets.remove(1L);
        reply.complete(null);

        assertThatThrownBy(() -> deleted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a delete of a missing offset")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
    }

    /** A record made while the delete was in flight is newer than the offset that its refusal would bring back. */
    @Test
    void shouldKeepANewerRecordOverTheOffsetThatARefusedDeleteBringsBack() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(4), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.deleteReply = reply;

        CompletableFuture<Void> deleted = trackedTransport.delete(1L, FakeTransport.CONTEXT);
        trackedTransport
                .store(1L, BigInteger.valueOf(9), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.remove(1L);
        reply.complete(null);

        assertThatThrownBy(() -> deleted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(9));
    }

    @Test
    void shouldKeepANewerRecordOverTheOffsetThatASucceededDeleteForgets() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(4), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.deleteReply = reply;

        CompletableFuture<Void> deleted = trackedTransport.delete(1L, FakeTransport.CONTEXT);
        trackedTransport
                .store(1L, BigInteger.valueOf(9), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        reply.complete(null);

        deleted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(9));
    }

    @Test
    void shouldKeepTheOffsetForgottenAfterACancelledDelete() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(4), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.deleteReply = reply;

        CompletableFuture<Void> deleted = trackedTransport.delete(1L, FakeTransport.CONTEXT);
        assertThat(reply.cancel(false)).isTrue();

        assertThatThrownBy(() -> deleted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(CancellationException.class);
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldForgetOnlyTheOffsetBeforeTheNextRead() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        Partition partition = new Partition(1L);

        tracker.forgetBeforeExpected(partition, partition);
        partition.received = BigInteger.valueOf(4);
        tracker.forgetBeforeExpected(partition, partition);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));

        partition.received = BigInteger.valueOf(5);
        tracker.forgetBeforeExpected(partition, partition);
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    /** A seek clears what the partition received, so the next read starts at the baseline of the seek. */
    @Test
    void shouldForgetTheOffsetBeforeTheBaselineOfASeek() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(9), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition partition = new Partition(1L);
        partition.baseline = BigInteger.TEN;

        tracker.forgetBeforeExpected(partition, partition);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    /** A partition that left the assignment and did not come back still forgets the offset before its next read. */
    @Test
    void shouldForgetTheOffsetOfAPartitionThatLeft() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition left = new Partition(1L);
        left.received = BigInteger.valueOf(5);

        tracker.forgetBeforeExpected(left, null);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    /** The value belongs to the partition that came back, so the loss of a write of the earlier one keeps it. */
    @Test
    void shouldKeepTheOffsetWhenAnEarlierAssignmentOfThePartitionForgets() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition earlier = new Partition(1L);
        earlier.received = BigInteger.valueOf(5);

        tracker.forgetBeforeExpected(earlier, new Partition(1L));

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    /** A lost read stored up to the offset that a later read shows, even below the tracked value. */
    @Test
    void shouldRecordWhatALostReadStored() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(9), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        tracker.recordLostRead(1L, BigInteger.valueOf(5));

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    /** Every call that stores nothing reaches the transport with its arguments, and its reply comes back unchanged. */
    @Test
    void shouldPassEveryCallThatStoresNothingToTheTransport() throws Exception {
        transport.lost.add(9L);

        assertThat(trackedTransport.group()).isEqualTo(transport.group());
        assertThat(trackedTransport.metadataWatermark()).isEqualTo(transport.metadataWatermark());
        assertThat(trackedTransport.directory()).isEqualTo(transport.directory());
        assertThat(trackedTransport.cancelledReadsSettled()).isSameAs(transport.settled);

        assertThat(trackedTransport.groups(List.of(1L, 2L)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .containsExactly(List.of(1L, 2L));
        assertThat(transport.groupings).containsExactly(List.of(1L, 2L));

        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, false, DeferredPollOptions.defaults());
        assertThat(read).isSameAs(transport.nextRead().reply());
        trackedTransport.poll(2L, PollingStrategy.next(), 5, DeferredPollOptions.defaults());
        assertThat(transport.nextRead().targets()).containsOnlyKeys(2L);
        trackedTransport.pollContext(3L, PollingStrategy.next(), 5, DeferredPollOptions.defaults());
        assertThat(transport.nextRead().targets()).containsOnlyKeys(3L);
        trackedTransport.storedOffset(4L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.lookups).containsExactly(4L);

        trackedTransport.join().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        trackedTransport.leave().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.membership).containsExactly("join", "leave");
        assertThat(trackedTransport.assignment()).isSameAs(transport.assignments.peek());

        trackedTransport.abandon(5L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        trackedTransport.abandonLost().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.abandoned).containsExactly(5L, 9L);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    /** A read from offset 0 has no offset before it, so the tracked value stays. */
    @Test
    void shouldKeepTheOffsetWhenTheNextReadStartsAtZero() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition partition = new Partition(1L);
        partition.baseline = BigInteger.ZERO;

        tracker.forgetBeforeExpected(partition, partition);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldTrackNothingAfterADeleteWithoutATrackedOffset() throws Exception {
        transport.offsets.put(1L, 4L);

        trackedTransport.delete(1L, FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.deleted).containsExactly(1L);
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldForgetOnlyTheOffsetOfTheGivenPartition() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(7), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        trackedTransport
                .store(2L, BigInteger.valueOf(3), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        tracker.forget(1L);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
        assertThat(tracker.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
    }

    /** A lost read records nothing, and a later read from the next offset records its end. */
    @Test
    void shouldRecordNothingForALostCommittingReadUntilALaterReadFromNext() throws Exception {
        CompletableFuture<List<FetchedMessages>> lostSection =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(FakeTransport.lost(1, 42));
        lostSection.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<List<FetchedMessages>> lostRead =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport
                .nextRead()
                .reply()
                .completeExceptionally(new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, 43));
        assertThat(lostRead).isCompletedExceptionally();

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();

        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 10, 11));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(11));
    }

    private void cancelReadFromZero() throws InterruptedException {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        assertThat(read.cancel(false)).isTrue();
        assertThat(sent.reply()).isCancelled();
        assertThat(read).isCompletedExceptionally();
    }
}
