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
import java.util.List;
import java.util.Map;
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
    void shouldRecordTheEndOfACommittingReadOnlyForASectionWithMessages() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport
                .nextRead()
                .answer(
                        section(1, 4, 5),
                        FakeTransport.empty(2, 3),
                        FakeTransport.refused(3, IggyErrorCode.INVALID_COMMAND.getCode()),
                        FakeTransport.lost(4, 42));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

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
        below.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(99));
        assertThat(transport.offsets).containsEntry(1L, 99L);

        CompletableFuture<List<FetchedMessages>> above =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 100, 101));
        above.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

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
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(11));
        assertThat(transport.offsets).containsEntry(1L, 11L);
    }

    /** A read that the close cancelled can have stored, but neither the cancel nor a later lookup records it. */
    @Test
    void shouldKeepTheRecordedOffsetAfterACancelledReadAndALookup() throws Exception {
        PartitionContext context = FakeTransport.CONTEXT;
        tracker.store(1L, BigInteger.valueOf(5), context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        cancelReadFromZero();
        transport.offsets.put(1L, 8L);
        transport.offsets.put(2L, 3L);

        tracker.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.storedOffset(2L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.lookups).containsExactly(1L, 2L);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
    }

    @Test
    void shouldPassTheCancelOfACommittingReadOnToTheTransport() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        assertThat(read.cancel(false)).isTrue();

        assertThat(sent.reply()).isCancelled();
        assertThat(read).isCancelled();
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    /** A cancel that comes after the reply loses, so the read keeps its record and its reply. */
    @Test
    void shouldKeepTheReplyOfACommittingReadCancelledAfterItAnswered() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 4, 5));

        assertThat(read.cancel(false)).isFalse();
        assertThat(read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).hasSize(1);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    /**
     * The transport keeps a lost read for abandonLost only if it saw the cancel, and the reader abandons one that it
     * did not keep from the outcome. So the reader sees the outcome of the read of the transport.
     */
    @Test
    void shouldHandTheOutcomeOfTheTransportToTheReader() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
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

    /** A write with an unknown outcome can have moved the offset either way, so the recorded 7 stays. */
    @Test
    void shouldKeepTheRecordedOffsetAfterAWriteWithAnUnknownOutcome() throws Exception {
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
        tracker.storedOffset(1L).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(7));
        assertThat(tracker.getStoredOffset(2L)).contains(BigInteger.valueOf(7));
    }

    /** A lost read records nothing, and a later read from the next offset records its end. */
    @Test
    void shouldRecordNothingForALostCommittingReadUntilALaterReadFromNext() throws Exception {
        CompletableFuture<List<FetchedMessages>> lostSection =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(FakeTransport.lost(1, 42));
        lostSection.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<List<FetchedMessages>> lostRead =
                tracker.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport
                .nextRead()
                .reply()
                .completeExceptionally(new IggyOperationException(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, 43));
        assertThat(lostRead).isCompletedExceptionally();

        assertThat(tracker.getStoredOffset(1L)).isEmpty();

        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 10, 11));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(11));
    }

    /** Cancels a committing read of partitions 1 to 4 that the tracker tracks, as the close does. */
    private void cancelReadFromZero() throws InterruptedException {
        CompletableFuture<List<FetchedMessages>> read =
                tracker.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        assertThat(read.cancel(false)).isTrue();
        assertThat(sent.reply()).isCancelled();
        assertThat(read).isCompletedExceptionally();
    }
}
