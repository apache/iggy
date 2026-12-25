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

import org.apache.iggy.client.async.reader.FakeTransport.Store;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import java.util.stream.Stream;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.assertj.core.api.Assertions.assertThat;

class PartitionReaderLastStoredOffsetTest {
    /** Counts each batch at its delivery, and stores only at the close. */
    private static final PollOptions AUTO = MANUAL.withCommit(CommitPolicy.auto(
            new AutoCommit(Optional.of(Duration.ofHours(24)), Optional.empty(), CommitAfter.DELIVERY)));
    /** The offset that the standalone reader starts at and stores before it seeks. */
    private static final long INITIAL_OFFSET = 5;

    static Stream<Arguments> policiesAndTheirOffsetAfterASeekToOffsetZero() {
        return Stream.of(
                Arguments.of(MANUAL, BigInteger.valueOf(INITIAL_OFFSET)),
                Arguments.of(AUTO, BigInteger.valueOf(INITIAL_OFFSET)),
                Arguments.of(ON_READ, null));
    }

    @Test
    void shouldReportNothingStoredAfterTheCloseUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = PartitionReaderTest.standalone(transport, MANUAL, 1L);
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
    void shouldReportTheCommittedOffsetUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = PartitionReaderTest.standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = next(reader);

            reader.commit(batch.checkpointAt(2).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 2));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldReportTheCountedOffsetThatTheCloseStoresUnderAuto() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = PartitionReaderTest.standalone(transport, AUTO, 1L);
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
    void shouldReportTheEndOfAHandedOverReadUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = PartitionReaderTest.standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).as("the read itself stored the offset").isEmpty();
            assertThat(transport.offsets).containsEntry(1L, 2L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("policiesAndTheirOffsetAfterASeekToOffsetZero")
    void shouldReportTheStoredOffsetAfterASeekToOffsetZero(PollOptions options, BigInteger expected) throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, options, INITIAL_OFFSET);
        try {
            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).isEqualTo(Optional.ofNullable(expected));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    static PartitionReader standalone(FakeTransport transport, PollOptions options, long offset) throws Exception {
        PartitionReader reader = PartitionReaderTest.standalone(
                transport, PollingStrategy.offset(BigInteger.valueOf(offset)), options, 1L);
        CompletableFuture<PolledMessages> polled = reader.next();
        transport.nextRead().answer(section(1, offset));
        PolledMessages batch = polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        if (!options.commitsOnRead()) {
            reader.commit(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        return reader;
    }

    /** Checks that the last stored offsets match what the server holds for partitions 1 to 3, which the tests read. */
    static void assertLastStoredOffset(LongFunction<Optional<BigInteger>> lastStoredOffset, FakeTransport transport) {
        for (long partition = 1; partition <= 3; partition++) {
            assertThat(lastStoredOffset.apply(partition))
                    .as("the last stored offset of partition %d", partition)
                    .isEqualTo(Optional.ofNullable(transport.offsets.get(partition))
                            .map(BigInteger::valueOf));
        }
    }
}
