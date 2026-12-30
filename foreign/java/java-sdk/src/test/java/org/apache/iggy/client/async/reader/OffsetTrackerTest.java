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
import org.apache.iggy.client.async.reader.ReaderTransport.DecodedSection;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PollingStrategy;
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

class OffsetTrackerTest {
    private static final Map<Long, PollingStrategy> FROM_NEXT = Map.of(1L, PollingStrategy.next());

    private final FakeTransport transport = new FakeTransport(false);
    private final OffsetTracker tracker = new OffsetTracker();
    private final ReaderTransport trackedTransport = tracker.track(transport);

    @Test
    void shouldTrackNothingBeforeAnyWrite() {
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldRecordTheOffsetOfAStoreThatSucceeds() throws Exception {
        store(1L, 4);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
    }

    @Test
    void shouldRecordNothingForAStoreThatFails() {
        transport.storeFailures.add(invalidCommand());

        assertThatThrownBy(() -> store(1L, 4)).hasCauseInstanceOf(IggyServerException.class);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldRecordTheEndOfACommittingRead() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 4, 5));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldRecordTheEndOfACommittingDecodedRead() throws Exception {
        CompletableFuture<List<DecodedSection>> read =
                trackedTransport.readDecoded(FROM_NEXT, 10, true, DeferredPollOptions.defaults(), Runnable::run);
        transport.nextRead().answer(section(1, 4, 5));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));
    }

    @Test
    void shouldRecordNothingForAReadThatDoesNotCommit() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, false, DeferredPollOptions.defaults());
        transport.nextRead().answer(section(1, 4, 5));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldRecordNothingForADecodedReadThatDoesNotCommit() throws Exception {
        CompletableFuture<List<DecodedSection>> read =
                trackedTransport.readDecoded(FROM_NEXT, 10, false, DeferredPollOptions.defaults(), Runnable::run);
        transport.nextRead().answer(section(1, 4, 5));
        read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldRecordNothingForACancelledCommittingRead() throws Exception {
        CompletableFuture<List<FetchedMessages>> read =
                trackedTransport.read(FROM_NEXT, 10, true, DeferredPollOptions.defaults());
        Read sent = transport.nextRead();

        assertThat(read.cancel(false)).isTrue();

        assertThat(sent.reply()).isCancelled();
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldForgetTheOffsetAfterADelete() throws Exception {
        store(1L, 4);

        trackedTransport.delete(1L, FakeTransport.CONTEXT).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
    }

    @Test
    void shouldKeepTheOffsetAfterARefusedDelete() throws Exception {
        store(1L, 4);
        transport.deleteFailures.add(invalidCommand());

        assertThatThrownBy(() -> trackedTransport
                        .delete(1L, FakeTransport.CONTEXT)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyServerException.class);

        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
    }

    @Test
    void shouldForgetOnlyTheOffsetOfTheGivenPartition() throws Exception {
        store(1L, 7);
        store(2L, 3);

        tracker.forget(1L);

        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
        assertThat(tracker.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
    }

    @Test
    void shouldForgetTheOffsetOnlyWhenItIsTheOneBeforeTheNextRead() throws Exception {
        store(1L, 5);
        Partition partition = new Partition(1L);

        partition.received = BigInteger.valueOf(4);
        tracker.forgetBeforeExpected(partition, partition);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(5));

        partition.received = BigInteger.valueOf(5);
        tracker.forgetBeforeExpected(partition, partition);
        assertThat(tracker.lastStoredOffset(1L)).isEmpty();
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

    private void store(long partition, long offset) throws Exception {
        trackedTransport
                .store(partition, BigInteger.valueOf(offset), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static IggyServerException invalidCommand() {
        return IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_COMMAND.getCode(), new byte[0]);
    }
}
