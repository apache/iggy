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
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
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

    /** The server stored up to 5 with the read that the close cancelled, and the store of the close back to 2 failed. */
    @Test
    void shouldReportTheStoreOfAReadThatTheCloseCancelledWhenTheCloseStoresNothingUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            leaveAStoringReadInFlight(transport, reader);
            transport.storeFailures.add(
                    IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]));

            assertThatThrownBy(() -> reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(transport.sent).containsExactly(new Store(1, 2));
            assertThat(transport.lookups).containsExactly(1L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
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
     * A seek to the next offset waited for the read that the close cancelled and wrote nothing, so the close looks up
     * what that read stored.
     */
    @Test
    void shouldReportTheStoreOfACancelledReadThatASeekWithoutAWriteWaitedForUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            leaveAStoringReadInFlight(transport, reader);
            CompletableFuture<Void> sought = reader.seek(1L, PollingStrategy.next());
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            sought.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.sent).isEmpty();
            assertThat(transport.lookups).containsExactly(1L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The store of the close back to 3 has an unknown outcome, and the server took it, so the read end 5 is gone. */
    @Test
    void shouldReportWhatTheServerHoldsAfterACloseStoreWithAnUnknownOutcomeUnderOnRead() throws Exception {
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
            assertThat(transport.lookups).containsExactly(2L);
            assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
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

        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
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
