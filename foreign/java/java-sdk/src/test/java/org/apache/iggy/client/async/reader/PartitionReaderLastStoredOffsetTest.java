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
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.Checkpoint;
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

class PartitionReaderLastStoredOffsetTest {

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

    private static void commit(PartitionReader reader, Checkpoint checkpoint) throws Exception {
        reader.commit(checkpoint).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static IggyServerException invalidCommand() {
        return IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]);
    }

    private static void readAndHandOver(FakeTransport transport, PartitionReader reader, long... offsets)
            throws Exception {
        CompletableFuture<PolledMessages> polled = reader.next();
        transport.nextRead().answer(section(1, offsets));
        polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(offsets[offsets.length - 1]));
    }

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
