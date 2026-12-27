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
import io.netty.channel.EventLoop;
import io.netty.util.concurrent.ScheduledFuture;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.partition.PartitionRoute;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Tracks idle route freshness (5 s) and watches in-flight partition writes (every 2 s) so a write waiting on an
 * isolated primary reroutes once another replica reports a newer position of the same partition history.
 */
final class RouteWatch {
    static final long ROUTE_IDLE_MAX_NANOS = TimeUnit.SECONDS.toNanos(5);
    static final long ROUTE_PROGRESS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);

    private final Map<ConnectionInfo, Long> primaryReplies = new HashMap<>();
    private final Set<WatchedWrite> watched = new HashSet<>();
    private ScheduledFuture<?> timer;
    private volatile long idleMaxNanos = ROUTE_IDLE_MAX_NANOS;
    private volatile long progressIntervalNanos = ROUTE_PROGRESS_INTERVAL_NANOS;
    private volatile LongSupplier clock = System::nanoTime;

    void configure(Duration idleMax, Duration progressInterval, LongSupplier nanoClock) {
        this.idleMaxNanos = idleMax.toNanos();
        this.progressIntervalNanos = progressInterval.toNanos();
        this.clock = nanoClock;
    }

    long nowNanos() {
        return clock.getAsLong();
    }

    long progressIntervalNanos() {
        return progressIntervalNanos;
    }

    synchronized void noteReply(ConnectionInfo primary) {
        if (primary != null) {
            primaryReplies.put(primary, nowNanos());
        }
    }

    synchronized boolean isFresh(ConnectionInfo primary, long refreshedAtNanos) {
        long lastActive = refreshedAtNanos;
        Long replied = primary == null ? null : primaryReplies.get(primary);
        if (replied != null && replied - lastActive > 0) {
            lastActive = replied;
        }
        return nowNanos() - lastActive < idleMaxNanos;
    }

    synchronized void clearReplies() {
        primaryReplies.clear();
    }

    synchronized void stop() {
        watched.clear();
        if (timer != null) {
            timer.cancel(false);
            timer = null;
        }
    }

    void watch(
            PollRouter router,
            RoutedPoll poll,
            PollRouter.Route route,
            CompletableFuture<ByteBuf> exchange,
            Supplier<EventLoop> eventLoop) {
        if (exchange.isDone()) {
            return;
        }
        long now = nowNanos();
        WatchedWrite entry = new WatchedWrite(poll, route, exchange, now + progressIntervalNanos);
        synchronized (this) {
            watched.add(entry);
            scheduleLocked(router, eventLoop, progressIntervalNanos);
        }
        exchange.whenComplete((ignored, error) -> unwatch(entry));
    }

    private synchronized void unwatch(WatchedWrite entry) {
        watched.remove(entry);
        if (watched.isEmpty() && timer != null) {
            timer.cancel(false);
            timer = null;
        }
    }

    private void scheduleLocked(PollRouter router, Supplier<EventLoop> eventLoop, long delayNanos) {
        if (timer != null || watched.isEmpty()) {
            return;
        }
        try {
            timer = eventLoop
                    .get()
                    .schedule(() -> tick(router, eventLoop), Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException loopGone) {
            watched.clear();
        }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void tick(PollRouter router, Supplier<EventLoop> eventLoop) {
        List<WatchedWrite> due = new ArrayList<>();
        long now = nowNanos();
        synchronized (this) {
            timer = null;
            var iterator = watched.iterator();
            long earliest = Long.MAX_VALUE;
            while (iterator.hasNext()) {
                WatchedWrite entry = iterator.next();
                if (entry.done()) {
                    iterator.remove();
                    continue;
                }
                long remaining = entry.nextProbeAtNanos - now;
                if (remaining <= 0 && !entry.probing) {
                    entry.probing = true;
                    entry.nextProbeAtNanos = now + progressIntervalNanos;
                    due.add(entry);
                    earliest = Math.min(earliest, progressIntervalNanos);
                } else {
                    earliest = Math.min(earliest, remaining > 0 ? remaining : progressIntervalNanos);
                }
            }
            if (!watched.isEmpty()) {
                scheduleLocked(router, eventLoop, earliest == Long.MAX_VALUE ? progressIntervalNanos : earliest);
            }
        }
        for (WatchedWrite entry : due) {
            router.probeMovedRoute(entry.poll, entry.route, entry.exchange).whenComplete((moved, error) -> {
                synchronized (this) {
                    entry.probing = false;
                    if (Boolean.TRUE.equals(moved) || entry.done()) {
                        watched.remove(entry);
                    }
                }
            });
        }
    }

    static boolean isNewerSameHistory(PartitionRoute candidate, PollRouter.Route current) {
        if (!candidate.context().incarnation().equals(current.context().incarnation())) {
            return false;
        }
        int epochOrder = candidate.configurationEpoch().compareTo(current.epoch());
        return epochOrder != 0 ? epochOrder > 0 : candidate.view() > current.view();
    }

    private static final class WatchedWrite {
        private final RoutedPoll poll;
        private final PollRouter.Route route;
        private final CompletableFuture<ByteBuf> exchange;
        private long nextProbeAtNanos;
        private boolean probing;

        WatchedWrite(
                RoutedPoll poll, PollRouter.Route route, CompletableFuture<ByteBuf> exchange, long nextProbeAtNanos) {
            this.poll = poll;
            this.route = route;
            this.exchange = exchange;
            this.nextProbeAtNanos = nextProbeAtNanos;
        }

        boolean done() {
            return exchange.isDone() || poll.result.isDone() || poll.activeExchange != exchange;
        }
    }
}
