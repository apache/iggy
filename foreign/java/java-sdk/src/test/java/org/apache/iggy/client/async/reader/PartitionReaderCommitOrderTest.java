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
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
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
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionReaderCommitOrderTest {

    @Test
    void shouldSkipACancelledCommitAndStartTheNextQueuedWrite() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        try (PartitionReader reader = standalone(transport, MANUAL, 1L)) {
            transport.nextRead().answer(section(1, 0, 1, 2));
            PolledMessages batch = reader.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> first = reader.commit(batch.checkpointAt(0).orElseThrow());
            CompletableFuture<Void> middle = reader.commit(batch.checkpointAt(1).orElseThrow());
            CompletableFuture<Void> cancelled =
                    reader.commit(batch.checkpointAt(2).orElseThrow());
            reader.waitingCalls().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).containsExactly(new Store(1, 0));
            assertThat(cancelled.cancel(false)).isTrue();
            transport.storeReply.complete(null);
            CompletableFuture.allOf(first, middle).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.sent).containsExactly(new Store(1, 0), new Store(1, 1));
            assertThat(transport.stores).containsExactlyElementsOf(transport.sent);
        }
    }

    @Test
    void shouldFailQueuedCommitsAndIgnoreALateStoreAfterSeek() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        try (PartitionReader reader = standalone(transport, MANUAL, 1L)) {
            transport.nextRead().answer(section(1, 8, 9));
            PolledMessages batch = reader.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            FakeTransport.Read stale = transport.nextRead();
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> first = reader.commit(batch.checkpointAt(0).orElseThrow());
            CompletableFuture<Void> queued = reader.commit(batch.checkpointAt(1).orElseThrow());
            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // The new delivery covers the queued offset too. Only the generation distinguishes the two.
            stale.answer(section(1, 10));
            transport.nextRead().answer(section(1, 0, 9));
            Checkpoint restarted = reader.next()
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .checkpointAt(0)
                    .orElseThrow();
            transport.storeReply.complete(null);
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThatThrownBy(() -> queued.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            err -> assertThat(err.getRawErrorCode())
                                    .isEqualTo(IggyErrorCode.INVALID_COMMAND.getCode()));
            assertThat(transport.sent).containsExactly(new Store(1, 8));

            reader.commit(restarted).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.stores).containsExactly(new Store(1, 8), new Store(1, 0));
        }
    }

    @Test
    void shouldRecheckAnAutoStoreQueuedBehindAHigherManualCommit() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        try (PartitionReader reader = standalone(transport, IggyConsumerTest.auto(CommitAfter.MARKED), 1L)) {
            transport.nextRead().answer(section(1, 1, 2, 3));
            PolledMessages batch = reader.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> higher = reader.commit(batch.checkpoint().orElseThrow());
            try {
                reader.mark(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                reader.mark(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(transport.sent).containsExactly(new Store(1, 3));
            } finally {
                transport.storeReply.complete(null);
            }
            higher.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertThat(transport.sent).containsExactly(new Store(1, 3));
    }

    @Test
    void shouldEndAQueuedCommitBeforeCloseReturns() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            PolledMessages batch = reader.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> first = reader.commit(batch.checkpointAt(0).orElseThrow());
            await(() -> !transport.sent.isEmpty());
            CompletableFuture<Void> queued = reader.commit(batch.checkpointAt(1).orElseThrow());
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(queued).isCompletedExceptionally();
            assertThat(queued).failsWithin(TIMEOUT).withThrowableThat().withCauseInstanceOf(IggyClientException.class);
            transport.storeReply.complete(null);
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.sent).containsExactly(new Store(1, 0));
        } finally {
            transport.storeReply.complete(null);
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldPreserveTheStoreReplyWhenTheReaderClosesFirst() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 0, 1));
            Checkpoint checkpoint = reader.next()
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .checkpoint()
                    .orElseThrow();
            transport.storeReply = new CompletableFuture<>();
            CompletableFuture<Void> commit = reader.commit(checkpoint);
            await(() -> !transport.sent.isEmpty());
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            transport.storeReply.complete(null);
            commit.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.stores).containsExactly(new Store(1, 1));
        } finally {
            transport.storeReply.complete(null);
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepHigherOffsetStoredWhenLowerCommitOverlapsHigherCommit() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
            PolledMessages batch = polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Checkpoint higher = batch.checkpointAt(10).orElseThrow();
            Checkpoint lower = batch.checkpointAt(5).orElseThrow();

            CompletableFuture<Void> holdStore = new CompletableFuture<>();
            transport.storeReply = holdStore;

            CompletableFuture<Void> first = reader.commit(higher);
            await(() -> transport.sent.size() == 1);
            CompletableFuture<Void> second = reader.commit(lower);

            holdStore.complete(null);
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets.get(1L)).isEqualTo(10L);
            assertThat(transport.stores).containsExactly(new Store(1, 10));
        } finally {
            transport.storeReply.complete(null);
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepHigherOffsetStoredWhenEarlierMessageMarkedAfterManualCommit() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PollOptions autoMarked = MANUAL.withCommit(CommitPolicy.auto(
                new AutoCommit(Optional.empty(), Optional.of(CommitEvery.message()), CommitAfter.MARKED)));
        PartitionReader reader = standalone(transport, autoMarked, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3));
            PolledMessages batch = polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Checkpoint earlier = batch.checkpointAt(1).orElseThrow();
            Checkpoint later = batch.checkpointAt(3).orElseThrow();

            reader.commit(later).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(transport.offsets.get(1L)).isEqualTo(3L);

            reader.mark(earlier).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        assertThat(transport.offsets.get(1L)).isEqualTo(3L);
        assertThat(transport.stores).containsExactly(new Store(1, 3));
    }

    @Test
    void shouldNotRewindOffsetWhenLowerManualCommitFollowsHigherAutoStore() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PollOptions autoDelivery = MANUAL.withCommit(CommitPolicy.auto(new AutoCommit(
                Optional.of(Duration.ofMillis(20)), Optional.of(CommitEvery.message()), CommitAfter.DELIVERY)));
        PartitionReader reader = standalone(transport, autoDelivery, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3));
            PolledMessages batch = polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            await(() -> Long.valueOf(3L).equals(transport.offsets.get(1L)));

            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets.get(1L)).isEqualTo(3L);
            assertThat(transport.stores).containsExactly(new Store(1, 3));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
