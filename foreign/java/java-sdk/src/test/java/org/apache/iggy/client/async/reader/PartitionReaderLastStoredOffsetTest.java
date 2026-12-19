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
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.FakeTransport.undecodable;
import static org.apache.iggy.client.async.reader.PartitionReaderCancelTest.TRANSIENT_REFUSAL;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.closeGroupReader;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.loseTheSecondRead;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.member;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The last stored offset that the reader reports per partition. */
class PartitionReaderLastStoredOffsetTest {

    @Test
    void shouldReportEachCommitAsStoredUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
            transport.nextRead().answer(section(1, 3, 4));

            PolledMessages batch = next(reader);
            assertThat(reader.lastStoredOffset(1L))
                    .as("a read under Manual stores nothing")
                    .isEmpty();

            reader.commit(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(3));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead a seek stores the offset before its target, and a seek to offset 0 deletes the stored offset. */
    @Test
    void shouldTakeTheOffsetBeforeASeekTargetAsStoredAndForgetItAtOffsetZeroUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));

            reader.seek(1L, PollingStrategy.offset(BigInteger.valueOf(3)))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** After another session moved the stored offset back, the next read from the next offset stores below 4. */
    @Test
    void shouldReportTheEndOfAReadAfterAnotherSessionMovedTheOffsetBackUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            transport.offsets.put(1L, 1L);

            CompletableFuture<PolledMessages> second = reader.next();
            transport.nextRead().answer(section(1, 2, 3));
            second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(3));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Another member deleted the stored offset while the partition was away. As in the Rust SDK, the partition that
     * comes back keeps the 4 of its earlier assignment, and the read from the start offset reports its own end.
     */
    @Test
    void shouldReportTheReadFromTheStartAfterThePartitionCameBackWithoutAStoredOffsetUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = memberFromZero(transport);
        try {
            comeBackWithoutAStoredOffset(transport, reader, 0, 1, 2, 3, 4);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));

            CompletableFuture<PolledMessages> polled = reader.next();
            Read read = transport.nextRead();
            assertThat(read.targets()).containsEntry(1L, PollingStrategy.offset(BigInteger.ZERO));
            read.answer(section(1, 0, 1));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            closeGroupReader(reader, transport);
        }
    }

    /**
     * The partition came back with the 4 of its earlier assignment after another member deleted the stored offset, and
     * the close cancels its read from offset 0. As in the Rust SDK, the move before offset 0 finds no stored offset, so
     * it forgets the 4 without a delete.
     */
    @Test
    void shouldForgetTheEarlierValueWhenTheCloseFindsNoOffsetToDeleteBeforeOffsetZeroUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = memberFromZero(transport);
        try {
            comeBackWithoutAStoredOffset(transport, reader, 0, 1, 2, 3, 4);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
            reader.next();
            assertThat(transport.nextRead().targets()).containsEntry(1L, PollingStrategy.offset(BigInteger.ZERO));
        } finally {
            closeGroupReader(reader, transport);
        }

        assertThat(transport.lookups).contains(1L);
        assertThat(transport.deleted).isEmpty();
        assertThat(reader.lastStoredOffset(1L)).isEmpty();
        assertMatchesTheServer(transport, reader, 1L);
    }

    /** With the default start too, a partition that comes back keeps its earlier value until it reads, as in Rust. */
    @Test
    void shouldKeepTheEarlierValueOfAPartitionThatCameBackWithTheNextStartUntilItsFirstReadUnderOnRead()
            throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, ON_READ);
        try {
            comeBackWithoutAStoredOffset(transport, reader, 0, 1, 2, 3, 4);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));

            CompletableFuture<PolledMessages> polled = reader.next();
            Read read = transport.nextRead();
            assertThat(read.targets().get(1L).kind()).isEqualTo(PollingKind.Next);
            read.answer(section(1, 0, 1));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            closeGroupReader(reader, transport);
        }
    }

    /**
     * A partition came back without a stored offset, and a seek before its first read stored with an unknown outcome
     * that did not land. As the Rust SDK records the batch, the read from the start then reports its own end over the
     * 4 of the earlier assignment.
     */
    @Test
    void shouldReportTheReadFromTheStartAfterASeekWithAnUnknownOutcomeOfAPartitionThatCameBackUnderOnRead()
            throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = memberFromZero(transport);
        try {
            comeBackWithoutAStoredOffset(transport, reader, 0, 1, 2, 3, 4);
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));

            assertThatThrownBy(() -> reader.seek(1L, PollingStrategy.offset(BigInteger.TEN))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyOperationException.class);
            // The fake takes the worst case of an unknown outcome, and this write did not land.
            transport.offsets.remove(1L);

            CompletableFuture<PolledMessages> polled = reader.next();
            Read read = transport.nextRead();
            assertThat(read.targets()).containsEntry(1L, PollingStrategy.offset(BigInteger.ZERO));
            read.answer(section(1, 0, 1));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            closeGroupReader(reader, transport);
        }
    }

    /**
     * The reply of a read that stored up to 5 was lost. It can have stored past the delivered 1, so as in the Rust SDK
     * the 1 is forgotten. The next read from the next offset returns no messages and stores nothing, then the gap read
     * hands 2 to 5 over without a store, and that batch counts once its caller gets it. That batch holds all that the
     * lost read stored, so the close has nothing to move back and stores nothing, as in the Rust SDK, where the end of
     * the catch-up closes the lost read.
     */
    @Test
    void shouldReportWhatALostReadStoredOnceTheGapReadHandsItOverUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> pending = loseTheSecondRead(transport, reader);
            CompletableFuture<Optional<BigInteger>> seen = pending.thenApply(batch -> reader.lastStoredOffset(1L));
            transport.offsets.put(1L, 5L);
            await(() -> reader.lastStoredOffset(1L).isEmpty());
            assertThat(reader.lastStoredOffset(1L)).isEmpty();

            transport.nextRead().answer(FakeTransport.empty(1, 6));
            Read gap = transport.nextRead();
            assertThat(gap.commit()).isFalse();
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
            gap.answer(section(1, 2, 3, 4, 5));

            assertThat(seen.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).contains(BigInteger.valueOf(5));
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(transport.stores).isEmpty();
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
        assertMatchesTheServer(transport, reader, 1L);
    }

    /**
     * A seek write with an unknown outcome can have stored past the delivered 1, so as in the Rust SDK the 1 is
     * forgotten.
     */
    @Test
    void shouldForgetTheDeliveredOffsetAfterASeekWriteWithAnUnknownOutcomeUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1);
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));

            assertThatThrownBy(() -> reader.seek(1L, PollingStrategy.offset(BigInteger.TEN))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyOperationException.class);

            await(() -> reader.lastStoredOffset(1L).isEmpty());
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * The partition left and came back with the 1 of its earlier assignment while a seek write of that assignment was
     * in flight. As in the Rust SDK, the unknown outcome of that write leaves the value of the current assignment.
     */
    @Test
    void shouldKeepTheValueOfTheCurrentAssignmentAfterASeekWriteOfAnEarlierOneWithAnUnknownOutcomeUnderOnRead()
            throws Exception {
        FakeTransport transport = new FakeTransport(true);
        PartitionReader reader = member(transport, ON_READ);
        try {
            assignment(transport, 1L);
            readAndHandOver(transport, reader, 0, 1);
            CompletableFuture<Void> storeReply = new CompletableFuture<>();
            CompletableFuture<Void> abandonReply = new CompletableFuture<>();
            transport.storeReply = storeReply;
            transport.abandonReply = abandonReply;
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
            reader.seek(1L, PollingStrategy.offset(BigInteger.TEN));
            await(() -> !transport.sent.isEmpty());

            assignment(transport);
            await(() -> !reader.partitions().contains(1L));
            assignment(transport, 1L);
            await(() -> reader.partitions().contains(1L));
            storeReply.complete(null);
            await(() -> transport.abandoned.contains(42L));
            abandonReply.complete(null);
            // A seek of a partition that the reader does not read fails on the reader thread after the loss of the
            // write.
            assertThatThrownBy(() -> reader.seek(2L, PollingStrategy.offset(BigInteger.ONE))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyValidationException.class);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        } finally {
            closeGroupReader(reader, transport);
        }
    }

    /**
     * The server stored up to 5 with the read that the close cancelled, and the store of the close back to 2 failed.
     * The reader cannot tell what the cancelled read stored, so the value stays at the end of the batch handed over.
     */
    @Test
    void shouldKeepTheHandedOverEndWhenTheCloseCancelsAReadAndItsStoreFailsUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            leaveAStoringReadInFlight(transport, reader);
            transport.storeFailures.add(
                    IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]));

            assertThatThrownBy(() -> reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(transport.sent).containsExactly(new Store(1, 2));
            assertThat(transport.lookups).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().exceptionally(error -> null).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * The close moves the offset back after the server answered the cancel, so its store counts over that of the read,
     * and the close sends no lookup for the read.
     */
    @Test
    void shouldReportTheStoreOfTheCloseOverTheReadThatItCancelledUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            leaveAStoringReadInFlight(transport, reader);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(transport.stores).containsExactly(new Store(1, 2));
        assertThat(transport.lookups).isEmpty();
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
    }

    /**
     * A seek to the next offset waited for the read that the close cancelled and wrote nothing. The close sends no
     * lookup for what that read stored, so the value stays at the end of the batch handed over.
     */
    @Test
    void shouldKeepTheHandedOverEndAfterACancelledReadThatASeekWithoutAWriteWaitedForUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            leaveAStoringReadInFlight(transport, reader);
            CompletableFuture<Void> sought = reader.seek(1L, PollingStrategy.next());
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            sought.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.sent).isEmpty();
            assertThat(transport.lookups).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * The store of the close back to 3 has an unknown outcome, and the server took it. The reader cannot tell, so the
     * value stays at the read end 5.
     */
    @Test
    void shouldKeepTheReadEndAfterACloseStoreWithAnUnknownOutcomeUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false).groupedBy(partitions -> List.of(List.of(1L), List.of(2L)));
        transport.starts.put(2L, 4L);
        PartitionReader reader = standalone(transport, ON_READ, 1L, 2L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            Read first = transport.nextRead();
            Read second = transport.nextRead();
            Read partitionOne = first.targets().containsKey(1L) ? first : second;
            Read partitionTwo = partitionOne == first ? second : first;
            partitionOne.answer(section(1, 0, 1));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            partitionTwo.answer(section(2, 4, 5));
            await(() -> reader.lastStoredOffset(2L).isPresent());
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));

            assertThatThrownBy(() -> reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyOperationException.class);

            assertThat(transport.offsets).containsEntry(2L, 3L);
            assertThat(transport.lookups).isEmpty();
            assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(5));
        } finally {
            reader.closeAsync().exceptionally(error -> null).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepTheStoredOffsetOnASeekUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(reader);
            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead the close moves the stored offset back to the last batch handed over, and reports that store. */
    @Test
    void shouldReportTheStoreOfTheCloseThatMovesTheOffsetBackUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false).groupedBy(partitions -> List.of(List.of(1L), List.of(2L)));
        transport.starts.put(2L, 4L);
        PartitionReader reader = standalone(transport, ON_READ, 1L, 2L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            Read first = transport.nextRead();
            Read second = transport.nextRead();
            Read partitionOne = first.targets().containsKey(1L) ? first : second;
            Read partitionTwo = partitionOne == first ? second : first;
            partitionOne.answer(section(1, 0, 1));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            partitionTwo.answer(section(2, 4, 5));
            await(() -> reader.lastStoredOffset(2L).isPresent());
            assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(5));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
    }

    @Test
    void shouldReportNothingStoredAfterTheCloseUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            next(reader);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(transport.sent).isEmpty();
        assertThat(reader.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldKeepTheStoredOffsetWhenACommitIsAtOrBelowTheLastOneUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = next(reader);
            commit(reader, batch.checkpointAt(2).orElseThrow());

            commit(reader, batch.checkpointAt(1).orElseThrow());
            commit(reader, batch.checkpointAt(2).orElseThrow());

            assertThat(transport.sent).containsExactly(new Store(1, 2));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldReportTheLastStoreOfACommitAndTheCloseFlushUnderAuto() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, auto(CommitEvery.messages(1000), CommitAfter.MARKED), 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = next(reader);
            reader.mark(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            commit(reader, batch.checkpointAt(2).orElseThrow());
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertMatchesTheServer(transport, reader, 1L);
    }

    @Test
    void shouldReportTheStoreOfTheLastBatchThatTheCloseCountsUnderAutoAfterProcessing() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, auto(CommitEvery.messages(1000), CommitAfter.PROCESSING), 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            next(reader);
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(transport.stores).containsExactly(new Store(1, 2));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
    }

    @Test
    void shouldReportEachAutomaticStoreAtDeliveryUnderAuto() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, auto(CommitEvery.batch(), CommitAfter.DELIVERY), 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            next(reader);

            await(() -> reader.lastStoredOffset(1L).isPresent());
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A cancel by the caller does not stop a store on the wire, so its offset counts once the server takes it. */
    @Test
    void shouldReportTheStoreOfACommitThatItsCallerCancelledUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            Checkpoint checkpoint = next(reader).checkpointAt(1).orElseThrow();
            CompletableFuture<Void> reply = new CompletableFuture<>();
            transport.storeReply = reply;
            CompletableFuture<Void> committed = reader.commit(checkpoint);
            await(() -> transport.sent.size() == 1);

            committed.cancel(false);
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
            reply.complete(null);

            await(() -> reader.lastStoredOffset(1L).isPresent());
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            transport.storeReply = CompletableFuture.completedFuture(null);
            commit(reader, checkpoint);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldReportTheNextCommitAfterACommitWithAnUnknownOutcomeUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            PolledMessages batch = next(reader);
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
            assertThatThrownBy(() -> commit(reader, batch.checkpointAt(0).orElseThrow()))
                    .hasCauseInstanceOf(IggyOperationException.class);
            assertThat(reader.lastStoredOffset(1L))
                    .as("the outcome of the store is unknown")
                    .isEmpty();

            commit(reader, batch.checkpointAt(1).orElseThrow());

            assertThat(transport.sent).containsExactly(new Store(1, 0), new Store(1, 1));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The abandon of a store with an unknown outcome fails, so the client keeps the later store of it unsent. */
    @Test
    void shouldReportNothingWhileAStoreWithAnUnknownOutcomeBlocksTheNextCommitUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            PolledMessages batch = next(reader);
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));
            transport.abandonReply = CompletableFuture.failedFuture(new IllegalStateException("abandon failed"));
            assertThatThrownBy(() -> commit(reader, batch.checkpointAt(0).orElseThrow()))
                    .hasCauseInstanceOf(IggyOperationException.class);

            assertThatThrownBy(() -> commit(reader, batch.checkpointAt(1).orElseThrow()))
                    .cause()
                    .isInstanceOfSatisfying(
                            IggyOperationException.class,
                            blocked ->
                                    assertThat(blocked.getErrorCode()).isEqualTo(IggyErrorCode.PARTITION_LANE_BLOCKED));

            assertThat(transport.stores).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            transport.abandonReply = CompletableFuture.completedFuture(null);
            reader.closeAsync().exceptionally(error -> null).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepTheStoredOffsetWhenTheStoreOfASeekIsRefusedUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1, 2, 3, 4);
            transport.storeFailures.add(invalidCommand());

            assertThatThrownBy(() -> reader.seek(1L, PollingStrategy.offset(BigInteger.valueOf(3)))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepTheStoredOffsetWhenTheDeleteOfASeekToOffsetZeroIsRefusedUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1, 2, 3, 4);
            transport.deleteFailures.add(invalidCommand());

            assertThatThrownBy(() -> reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(transport.offsets).containsEntry(1L, 4L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldReportTheSameReadAgainAfterASeekDeletedTheStoredOffsetUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1, 2);
            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(reader.lastStoredOffset(1L)).isEmpty();

            readAndHandOver(transport, reader, 0, 1, 2);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
            assertThat(transport.offsets).containsEntry(1L, 2L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A refused read stores nothing, so the offset stays at the delivered batch until the read goes again. */
    @Test
    void shouldKeepTheStoredOffsetWhenTheServerRefusesAReadUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1);
            CompletableFuture<PolledMessages> pending = reader.next();
            transport.nextRead().answer(TRANSIENT_REFUSAL);

            transport.nextRead();
            assertThat(pending).isNotDone();
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        assertMatchesTheServer(transport, reader, 1L);
    }

    /**
     * The server can have stored past the delivered offset 1 with a read whose reply was lost, so the close stores 1
     * again, and that store counts.
     */
    @Test
    void shouldReportTheDeliveredOffsetThatTheCloseStoresAgainAfterALostReadUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            loseTheSecondRead(transport, reader);
            transport.offsets.put(1L, 5L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(transport.stores).containsExactly(new Store(1, 1));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        assertMatchesTheServer(transport, reader, 1L);
    }

    /** A seek waits for the committing read in flight, then its store moves the offset over what that read stored. */
    @Test
    void shouldReportTheStoreOfASeekOverACommittingReadWhoseBatchItDropsUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1);
            reader.next();
            Read inFlight = transport.nextRead();
            CompletableFuture<Void> sought = reader.seek(1L, PollingStrategy.offset(BigInteger.valueOf(20)));
            assertThat(sought).isNotDone();

            inFlight.answer(section(1, 2, 3));
            sought.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 19));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(19));
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The server stored the message that does not decode with its read, so the close moves the offset back. */
    @Test
    void shouldReportWhatTheServerHoldsAfterACommittingReadThatDoesNotDecodeUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            readAndHandOver(transport, reader, 0, 1);
            CompletableFuture<PolledMessages> failed = reader.next();
            transport.nextRead().answer(undecodable(1, FakeTransport.CONTEXT, 2));
            assertThatThrownBy(() -> failed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(ReadException.class);
            assertMatchesTheServer(transport, reader, 1L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        assertMatchesTheServer(transport, reader, 1L);
    }

    /** A group member under {@code OnRead} whose partitions start at offset 0 without a stored offset. */
    private static PartitionReader memberFromZero(FakeTransport transport) throws Exception {
        return PartitionReader.builder(transport)
                .start(PollingStrategy.offset(BigInteger.ZERO))
                .options(ON_READ)
                .retryInterval(RETRY_INTERVAL)
                .build()
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Assigns partition 1, hands over a read of {@code offsets}, then moves the partition away and back while another
     * member deletes its stored offset.
     */
    private static void comeBackWithoutAStoredOffset(FakeTransport transport, PartitionReader reader, long... offsets)
            throws Exception {
        assignment(transport, 1L);
        readAndHandOver(transport, reader, offsets);
        assignment(transport);
        transport.offsets.remove(1L);
        assignment(transport, 1L);
        await(() -> reader.partitions().contains(1L));
    }

    private static PollOptions auto(CommitEvery every, CommitAfter after) {
        return MANUAL.withCommit(CommitPolicy.auto(new AutoCommit(Optional.empty(), Optional.of(every), after)));
    }

    private static void commit(PartitionReader reader, Checkpoint checkpoint) throws Exception {
        reader.commit(checkpoint).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static IggyServerException invalidCommand() {
        return IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]);
    }

    /** Answers the next read of partition 1 with {@code offsets} and hands that batch over. */
    private static void readAndHandOver(FakeTransport transport, PartitionReader reader, long... offsets)
            throws Exception {
        CompletableFuture<PolledMessages> polled = reader.next();
        transport.nextRead().answer(section(1, offsets));
        polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(offsets[offsets.length - 1]));
    }

    private static void assertMatchesTheServer(FakeTransport transport, PartitionReader reader, long partition) {
        assertThat(reader.lastStoredOffset(partition))
                .as("the offset that the server holds")
                .isEqualTo(Optional.ofNullable(transport.offsets.get(partition)).map(BigInteger::valueOf));
    }

    /**
     * Hands the batch of offsets 0 to 2 over, then leaves the next read of partition 1 in flight. The server stores up
     * to 5 with that read, as it can until it answers the cancel of the close.
     */
    private static void leaveAStoringReadInFlight(FakeTransport transport, PartitionReader reader) throws Exception {
        CompletableFuture<PolledMessages> first = reader.next();
        transport.nextRead().answer(section(1, 0, 1, 2));
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);

        CompletableFuture<PolledMessages> pending = reader.next();
        transport.nextRead();
        transport.offsets.put(1L, 5L);
        assertThat(pending).isNotDone();
    }
}
