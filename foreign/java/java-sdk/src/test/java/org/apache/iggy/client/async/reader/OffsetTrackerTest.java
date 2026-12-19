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

import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.reader.FakeTransport.Read;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesDeserializer;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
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
    private final OffsetTracker tracker = new OffsetTracker(true);
    private final ReaderTransport trackedTransport = tracker.getReaderTransportWithOffsetTracker(transport);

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

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
        assertThat(tracker.getStoredOffset(3L)).isEmpty();
        assertThat(tracker.getStoredOffset(4L)).isEmpty();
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

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(6));
        assertThat(transport.offsets).containsEntry(1L, 99L);

        CompletableFuture<List<FetchedMessages>> above =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 100, 101));
        above.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(101));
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

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(11));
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
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
    }

    @Test
    void shouldPassTheCancelOfACommittingReadOnToTheTransport() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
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
                trackedTransport.read(FROM_ZERO, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 4, 5));

        assertThat(read.cancel(false)).isFalse();
        assertThat(read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).hasSize(1);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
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
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.TWO);

        trackedTransport.delete(1L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(tracker.getStoredOffset(1L)).isEmpty();

        trackedTransport.store(2L, BigInteger.ONE, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.remove(2L);
        assertThatThrownBy(() -> trackedTransport.delete(2L, context).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a delete of a missing offset")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.getStoredOffset(2L)).contains(BigInteger.ONE);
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

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(7));
        assertThat(tracker.getStoredOffset(2L)).isEmpty();
    }

    @Test
    void shouldKeepTheOffsetWhileADeleteIsInFlightAndAfterARefusal() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(4), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.deleteReply = reply;

        CompletableFuture<Void> deleted = trackedTransport.delete(1L, FakeTransport.CONTEXT);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(4));
        transport.offsets.remove(1L);
        reply.complete(null);

        assertThatThrownBy(() -> deleted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .as("the server refuses a delete of a missing offset")
                .hasCauseInstanceOf(IggyServerException.class);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(4));
    }

    private static IggyServerException invalidCommand() {
        return IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]);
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
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(9));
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
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(9));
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
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldForgetOnlyTheOffsetOfTheLastDeliveredMessage() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        Partition partition = new Partition(1L);

        tracker.forgetDelivered(partition, partition);
        partition.delivered = delivered(4);
        tracker.forgetDelivered(partition, partition);
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));

        partition.delivered = delivered(5);
        tracker.forgetDelivered(partition, partition);
        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    /** A partition that left the assignment and did not come back still forgets its delivered offset. */
    @Test
    void shouldForgetTheDeliveredOffsetOfAPartitionThatLeft() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition left = new Partition(1L);
        left.delivered = delivered(5);

        tracker.forgetDelivered(left, null);

        assertThat(tracker.getStoredOffset(1L)).isEmpty();
    }

    /** The value belongs to the partition that came back, so the loss of a write of the earlier one keeps it. */
    @Test
    void shouldKeepTheOffsetWhenAnEarlierAssignmentOfThePartitionForgets() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(5), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Partition earlier = new Partition(1L);
        earlier.delivered = delivered(5);

        tracker.forgetDelivered(earlier, new Partition(1L));

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldRecordTheEndOfABatchBeforeItIsHandedOver() {
        tracker.recordHandOver(batch(5));

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldPutTheValueFromBeforeBackWhenAHandOverIsUndone() throws Exception {
        tracker.recordHandOver(batch(5)).run();
        assertThat(tracker.getStoredOffset(1L)).isEmpty();

        trackedTransport
                .store(1L, BigInteger.valueOf(3), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        tracker.recordHandOver(batch(5)).run();
        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(3));
    }

    /** Without {@code OnRead} a seek and a read write nothing, so neither a hand-over nor a move records. */
    @Test
    void shouldRecordNoHandOverAndNoMoveWithoutOnRead() {
        OffsetTracker manual = new OffsetTracker(false);

        manual.recordHandOver(batch(5)).run();
        manual.recordHandOver(batch(5));
        manual.recordMove(1L, PollingStrategy.offset(BigInteger.valueOf(8)));

        assertThat(manual.getStoredOffset(1L)).isEmpty();
    }

    /** A write between the hand-over and its undo stays, since it came later. */
    @Test
    void shouldKeepALaterWriteWhenAHandOverIsUndone() {
        Runnable undo = tracker.recordHandOver(batch(5));
        tracker.recordMove(1L, PollingStrategy.offset(BigInteger.valueOf(8)));

        undo.run();

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(7));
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

        assertThat(tracker.getStoredOffset(1L)).isEmpty();

        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 10, 11));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.getStoredOffset(1L)).contains(BigInteger.valueOf(11));
    }

    private static Checkpoint delivered(long offset) {
        return batch(offset).checkpoint().orElseThrow();
    }

    private static PolledMessages batch(long offset) {
        FetchedMessages section = section(1, offset);
        List<Message> messages = new ArrayList<>();
        BytesDeserializer.readMessagesUntilMalformed(Unpooled.wrappedBuffer(section.records()), messages);
        return new PolledMessages(1L, section.currentOffset(), 1L, messages, section.context());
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
