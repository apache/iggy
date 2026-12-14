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
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.AbstractList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;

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

    /**
     * Under OnRead a batch reaches the user only after the reader recorded the offset that its read stored, also when
     * the thread that completes the read is slow to record it.
     */
    @Test
    void shouldRecordTheEndOfAReadBeforeItHandsTheBatchOverUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CountDownLatch handedOver = new CountDownLatch(1);
            CompletableFuture<Optional<BigInteger>> storedAtHandOver = reader.next()
                    .thenApply(batch -> {
                        Optional<BigInteger> stored = reader.lastStoredOffset(1L);
                        handedOver.countDown();
                        return stored;
                    });
            Read read = transport.nextRead();

            read.reply().complete(new SlowOnThread<>(List.of(section(1, 3, 4)), Thread.currentThread(), handedOver));

            assertThat(storedAtHandOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .contains(BigInteger.valueOf(4));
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
     * A list that, read on {@code slow}, first waits a moment for {@code released}. It lets the loop of the reader run
     * ahead of whatever the completing thread does with the list.
     */
    private static final class SlowOnThread<T> extends AbstractList<T> {
        private static final long WAIT_MILLIS = 200;

        private final List<T> items;
        private final Thread slow;
        private final CountDownLatch released;

        SlowOnThread(List<T> items, Thread slow, CountDownLatch released) {
            this.items = items;
            this.slow = slow;
            this.released = released;
        }

        @Override
        public T get(int index) {
            if (Thread.currentThread() == slow) {
                try {
                    released.await(WAIT_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return items.get(index);
        }

        @Override
        public int size() {
            return items.size();
        }
    }
}
