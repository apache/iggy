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

package org.apache.iggy.client.async.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.partition.PartitionRoute;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.iggy.client.async.tcp.PartitionRoutesTest.route;
import static org.assertj.core.api.Assertions.assertThat;

class RouteWatchTest {
    private static final Duration INTERVAL = Duration.ofSeconds(2);
    private final RouteWatch watch = new RouteWatch();
    private final AtomicLong clock = new AtomicLong();
    private final EmbeddedChannel channel = new EmbeddedChannel();
    private final PollRouter router = new PollRouter(
            () -> {
                throw new AssertionError("a single-node route needs no probes");
            },
            null);
    private final PollRouter.Route current = route(2, 4, 1);

    RouteWatchTest() {
        channel.freezeTime();
        watch.configure(Duration.ofSeconds(5), INTERVAL, clock::get);
    }

    @AfterEach
    void close() {
        watch.stop();
        channel.finishAndReleaseAll();
    }

    @ParameterizedTest
    @CsvSource({"1,2,5,true", "1,2,4,false", "1,1,6,false", "1,3,0,true", "2,3,5,false"})
    void shouldRequireTheSameHistoryAndCompareEpochBeforeView(long incarnation, long epoch, long view, boolean newer) {
        var candidate = new PartitionRoute(
                BigInteger.valueOf(incarnation), BigInteger.valueOf(epoch), BigInteger.TEN, view, 1, 2);
        assertThat(RouteWatch.isNewerSameHistory(candidate, current)).isEqualTo(newer);
    }

    @Test
    void shouldExtendFreshnessOnlyForTheReplyingPrimaryAndOnlyPastTheLastRefresh() {
        ConnectionInfo primary = current.endpoint();
        clock.set(Duration.ofSeconds(3).toNanos());
        watch.noteReply(primary);
        watch.noteReply(null);
        clock.set(Duration.ofSeconds(5).toNanos());
        assertThat(watch.isFresh(primary, 0)).isTrue();
        assertThat(watch.isFresh(null, 0)).isFalse();
        assertThat(watch.isFresh(route(2, 4, 2).endpoint(), 0)).isFalse();

        clock.set(Duration.ofSeconds(8).toNanos());
        assertThat(watch.isFresh(primary, 0)).isFalse();
        assertThat(watch.isFresh(primary, Duration.ofSeconds(4).toNanos())).isTrue();
        watch.noteReply(primary);
        watch.clearReplies();
        assertThat(watch.isFresh(primary, 0)).isFalse();
    }

    @Test
    void shouldShareOneTimerAndRemoveCompletedOrReplacedWrites() {
        RoutedPoll first = write();
        RoutedPoll second = write();
        watch.watch(router, first, current, first.activeExchange, channel::eventLoop);
        clock.set(INTERVAL.toNanos() / 2);
        watch.watch(router, second, current, second.activeExchange, channel::eventLoop);
        clock.set(INTERVAL.toNanos());
        channel.advanceTimeBy(INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
        assertThat(channel.runScheduledPendingTasks()).isEqualTo(INTERVAL.toNanos() / 2);

        first.result.cancel(false);
        second.activeExchange = new CompletableFuture<>();
        channel.advanceTimeBy(INTERVAL.toNanos() / 2, TimeUnit.NANOSECONDS);
        assertThat(channel.runScheduledPendingTasks()).isNegative();
    }

    @Test
    void shouldDiscardWatchesOnSchedulerRejectionAndStopTheNextTimerWhenIdle() {
        RoutedPoll rejected = write();
        watch.watch(router, rejected, current, rejected.activeExchange, () -> {
            throw new RejectedExecutionException("loop stopped");
        });
        RoutedPoll next = write();
        watch.watch(router, next, current, next.activeExchange, channel::eventLoop);
        assertThat(channel.runScheduledPendingTasks()).isPositive();
        next.activeExchange.cancel(false);
        watch.watch(router, next, current, next.activeExchange, channel::eventLoop);
        // The timer stays armed without cross-thread cancellation and stops once tick() observes an empty set.
        clock.set(INTERVAL.toNanos());
        channel.advanceTimeBy(INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
        assertThat(channel.runScheduledPendingTasks()).isNegative();
    }

    @Test
    void shouldStopProbingWhenTheSessionIsCleared() {
        RoutedPoll write = write();
        watch.watch(router, write, current, write.activeExchange, channel::eventLoop);
        watch.stop();
        assertThat(channel.runScheduledPendingTasks()).isNegative();
        assertThat(write.activeExchange).isNotDone();
    }

    @Test
    void shouldCapProbesPerTickAndSpreadOverflowToNextTick() {
        AtomicInteger probed = new AtomicInteger();
        RouteWatch.ProbeAction prober = (poll, sentRoute, exchange) -> {
            probed.incrementAndGet();
            return CompletableFuture.completedFuture(false);
        };
        List<RoutedPoll> writes = new ArrayList<>();
        int total = RouteWatch.MAX_PROBES_PER_TICK + 5;
        for (int i = 0; i < total; i++) {
            RoutedPoll poll = write();
            writes.add(poll);
            watch.watch(prober, poll, current, poll.activeExchange, channel::eventLoop);
        }
        clock.set(INTERVAL.toNanos());
        channel.advanceTimeBy(INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
        long nextDelay = channel.runScheduledPendingTasks();
        assertThat(probed).hasValue(RouteWatch.MAX_PROBES_PER_TICK);
        assertThat(nextDelay).isPositive().isLessThan(INTERVAL.toNanos());

        clock.addAndGet(nextDelay);
        channel.advanceTimeBy(nextDelay, TimeUnit.NANOSECONDS);
        channel.runScheduledPendingTasks();
        assertThat(probed).hasValue(total);
        writes.forEach(poll -> poll.activeExchange.cancel(false));
    }

    @Test
    void shouldApplyJitterWithinConfiguredBound() {
        Duration maxJitter = Duration.ofMillis(400);
        watch.configure(Duration.ofSeconds(5), INTERVAL, maxJitter, clock::get);
        boolean sawAboveBase = false;
        for (int attempt = 0; attempt < 20; attempt++) {
            watch.stop();
            RoutedPoll poll = write();
            watch.watch(router, poll, current, poll.activeExchange, channel::eventLoop);
            long delay = channel.runScheduledPendingTasks();
            assertThat(delay)
                    .isBetween(INTERVAL.toNanos(), INTERVAL.plus(maxJitter).toNanos());
            if (delay > INTERVAL.toNanos()) {
                sawAboveBase = true;
            }
            poll.activeExchange.cancel(false);
        }
        assertThat(sawAboveBase)
                .as("jitter must schedule at least one probe strictly above the base interval")
                .isTrue();
    }

    @Test
    void shouldContinueProbingWhenAProbeOrLinkLookupThrowsSynchronously() {
        AtomicInteger attempts = new AtomicInteger();
        RouteWatch.ProbeAction prober = (poll, sentRoute, exchange) -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("synchronous probe failure");
            }
            return CompletableFuture.completedFuture(false);
        };
        RoutedPoll first = write();
        RoutedPoll second = write();
        watch.watch(prober, first, current, first.activeExchange, channel::eventLoop);
        watch.watch(prober, second, current, second.activeExchange, channel::eventLoop);

        clock.set(INTERVAL.toNanos());
        channel.advanceTimeBy(INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
        channel.runScheduledPendingTasks();
        assertThat(attempts).hasValue(2);

        // The entry whose first probe threw must have its probing flag cleared so the next tick probes it again.
        clock.addAndGet(INTERVAL.toNanos());
        channel.advanceTimeBy(INTERVAL.toNanos(), TimeUnit.NANOSECONDS);
        channel.runScheduledPendingTasks();
        assertThat(attempts).hasValue(4);

        // probeReplicas must convert a synchronous linkFor failure into a completed-false probe without throwing.
        CompletableFuture<Boolean> probed = RouteWatch.probeReplicas(
                List.of(new ConnectionInfo("127.0.0.1", 8091), new ConnectionInfo("127.0.0.1", 8092)),
                first,
                current,
                Long.MAX_VALUE,
                target -> {
                    throw new IllegalStateException("session id not ready");
                },
                (source, decoded) -> true);
        assertThat(probed).isCompletedWithValue(false);

        first.activeExchange.cancel(false);
        second.activeExchange.cancel(false);
    }

    private static RoutedPoll write() {
        var poll = new RoutedPoll(
                new byte[Integer.BYTES],
                CommandCode.Messages.SEND.getValue(),
                Unpooled.EMPTY_BUFFER,
                Long.MAX_VALUE,
                Optional.empty(),
                new AsyncTcpConnection.TransientFailoverState());
        poll.activeExchange = new CompletableFuture<ByteBuf>();
        return poll;
    }
}
