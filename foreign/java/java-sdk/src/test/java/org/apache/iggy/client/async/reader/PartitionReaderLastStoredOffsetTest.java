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

import java.math.BigInteger;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;

class PartitionReaderLastStoredOffsetTest {
    /** Counts each batch at its delivery, and stores only at the close. */
    private static final PollOptions AUTO = MANUAL.withCommit(CommitPolicy.auto(
            new AutoCommit(Optional.of(Duration.ofHours(24)), Optional.empty(), CommitAfter.DELIVERY)));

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
    void shouldReportTheCommittedOffsetUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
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
        PartitionReader reader = standalone(transport, AUTO, 1L);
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
        PartitionReader reader = standalone(transport, ON_READ, 1L);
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

    /** A seek to offset 0 deletes the offset on the server, so nothing is stored any more. */
    @Test
    void shouldResetTheStoredOffsetOnASeekToOffsetZeroUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.deleted).containsExactly(1L);
            assertThat(transport.offsets).doesNotContainKey(1L);
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepTheCommittedOffsetOnASeekToOffsetZeroUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = next(reader);
            reader.commit(batch.checkpointAt(2).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.deleted).isEmpty();
            assertThat(transport.offsets).containsEntry(1L, 2L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
