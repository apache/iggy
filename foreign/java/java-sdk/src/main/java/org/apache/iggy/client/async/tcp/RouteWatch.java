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
import io.netty.channel.EventLoop;
import io.netty.util.concurrent.ScheduledFuture;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.partition.PartitionRoute;
import org.apache.iggy.serde.CommandCode;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Tracks idle route freshness (5 s) and watches in-flight partition writes (every 2 s) so a write waiting on an
 * isolated primary reroutes once another replica reports a newer position of the same partition history.
 */
final class RouteWatch {
    static final long ROUTE_IDLE_MAX_NANOS = TimeUnit.SECONDS.toNanos(5);
    static final long ROUTE_PROGRESS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);
    static final long DEFAULT_PROBE_JITTER_NANOS = TimeUnit.MILLISECONDS.toNanos(400);
    static final int MAX_PROBES_PER_TICK = 16;

    private final ConcurrentHashMap<ConnectionInfo, AtomicLong> primaryReplies = new ConcurrentHashMap<>();
    private final Set<WatchedWrite> watched = ConcurrentHashMap.newKeySet();
    private volatile ScheduledFuture<?> timer;
    private volatile long idleMaxNanos = ROUTE_IDLE_MAX_NANOS;
    private volatile long progressIntervalNanos = ROUTE_PROGRESS_INTERVAL_NANOS;
    private volatile long maxJitterNanos = DEFAULT_PROBE_JITTER_NANOS;
    private volatile LongSupplier clock = System::nanoTime;

    void configure(Duration idleMax, Duration progressInterval, LongSupplier nanoClock) {
        configure(idleMax, progressInterval, Duration.ZERO, nanoClock);
    }

    void configure(Duration idleMax, Duration progressInterval, Duration maxJitter, LongSupplier nanoClock) {
        this.idleMaxNanos = idleMax.toNanos();
        this.progressIntervalNanos = progressInterval.toNanos();
        this.maxJitterNanos = Math.max(0L, maxJitter.toNanos());
        this.clock = nanoClock;
    }

    long nowNanos() {
        return clock.getAsLong();
    }

    long progressIntervalNanos() {
        return progressIntervalNanos;
    }

    void noteReply(ConnectionInfo primary) {
        if (primary != null) {
            long now = nowNanos();
            AtomicLong stamp = primaryReplies.get(primary);
            if (stamp != null) {
                stamp.set(now);
            } else {
                primaryReplies
                        .computeIfAbsent(primary, ignored -> new AtomicLong(now))
                        .set(now);
            }
        }
    }

    boolean isFresh(ConnectionInfo primary, long refreshedAtNanos) {
        long lastActive = refreshedAtNanos;
        AtomicLong replied = primary == null ? null : primaryReplies.get(primary);
        if (replied != null) {
            long stamp = replied.get();
            if (stamp - lastActive > 0) {
                lastActive = stamp;
            }
        }
        return nowNanos() - lastActive < idleMaxNanos;
    }

    void clearReplies() {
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
        watch(router::probeMovedRoute, poll, route, exchange, eventLoop);
    }

    void watch(
            ProbeAction prober,
            RoutedPoll poll,
            PollRouter.Route route,
            CompletableFuture<ByteBuf> exchange,
            Supplier<EventLoop> eventLoop) {
        if (exchange.isDone()) {
            return;
        }
        long delay = nextDelayNanos();
        WatchedWrite entry = new WatchedWrite(poll, route, exchange, nowNanos() + delay);
        watched.add(entry);
        if (timer == null) {
            synchronized (this) {
                scheduleLocked(prober, eventLoop, delay);
            }
        }
        exchange.whenComplete((ignored, error) -> watched.remove(entry));
    }

    private long nextDelayNanos() {
        long base = progressIntervalNanos;
        long jitterBound = maxJitterNanos;
        if (jitterBound <= 0) {
            return base;
        }
        return base + ThreadLocalRandom.current().nextLong(jitterBound + 1);
    }

    private void scheduleLocked(ProbeAction prober, Supplier<EventLoop> eventLoop, long delayNanos) {
        if (timer != null || watched.isEmpty()) {
            return;
        }
        try {
            timer = eventLoop
                    .get()
                    .schedule(() -> tick(prober, eventLoop), Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException loopGone) {
            watched.clear();
        }
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void tick(ProbeAction prober, Supplier<EventLoop> eventLoop) {
        List<WatchedWrite> due = new ArrayList<>();
        long now = nowNanos();
        synchronized (this) {
            timer = null;
            var iterator = watched.iterator();
            long earliest = Long.MAX_VALUE;
            boolean overflowed = false;
            while (iterator.hasNext()) {
                WatchedWrite entry = iterator.next();
                if (entry.done()) {
                    iterator.remove();
                    continue;
                }
                long remaining = entry.nextProbeAtNanos - now;
                if (remaining <= 0 && !entry.probing) {
                    if (due.size() < MAX_PROBES_PER_TICK) {
                        long nextDelay = nextDelayNanos();
                        entry.probing = true;
                        entry.nextProbeAtNanos = now + nextDelay;
                        due.add(entry);
                        earliest = Math.min(earliest, nextDelay);
                    } else {
                        overflowed = true;
                    }
                } else {
                    earliest = Math.min(earliest, remaining > 0 ? remaining : progressIntervalNanos);
                }
            }
            if (!watched.isEmpty()) {
                long nextTick = overflowed
                        ? Math.max(1L, Math.min(progressIntervalNanos / 10, TimeUnit.MILLISECONDS.toNanos(50)))
                        : earliest == Long.MAX_VALUE ? progressIntervalNanos : earliest;
                scheduleLocked(prober, eventLoop, nextTick);
            }
        }
        for (WatchedWrite entry : due) {
            CompletableFuture<Boolean> probe;
            try {
                probe = prober.probe(entry.poll, entry.route, entry.exchange);
            } catch (RuntimeException | Error error) {
                synchronized (this) {
                    entry.probing = false;
                    if (entry.done()) {
                        watched.remove(entry);
                    }
                }
                continue;
            }
            probe.whenComplete((moved, error) -> {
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

    static CompletableFuture<Boolean> probeReplicas(
            List<ConnectionInfo> targets,
            RoutedPoll poll,
            PollRouter.Route sentRoute,
            long answerBy,
            Function<ConnectionInfo, CompletableFuture<AsyncTcpConnection>> linkFor,
            BiPredicate<AsyncTcpConnection, PartitionRoute> onMoved) {
        AtomicBoolean moved = new AtomicBoolean();
        CompletableFuture<?>[] probes = new CompletableFuture<?>[targets.size()];
        for (int index = 0; index < targets.size(); index++) {
            ConnectionInfo target = targets.get(index);
            CompletableFuture<AsyncTcpConnection> link;
            try {
                link = linkFor.apply(target);
            } catch (RuntimeException error) {
                link = CompletableFuture.failedFuture(error);
            }
            probes[index] = link.thenCompose(source -> {
                        boolean byEpoch = (source.protocolVersion() & VsrRequestEncoder.ROUTES_BY_EPOCH) != 0;
                        int command = (byEpoch
                                        ? CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE
                                        : CommandCode.Messages.GET_PARTITION_ROUTE)
                                .getValue();
                        return source.sendRouted(
                                        command,
                                        Unpooled.wrappedBuffer(poll.routingBody),
                                        0,
                                        answerBy,
                                        new AsyncTcpConnection.TransientFailoverState())
                                .thenAccept(response -> {
                                    PartitionRoute decoded;
                                    try {
                                        decoded = PartitionRoute.decode(response, byEpoch);
                                    } finally {
                                        response.release();
                                    }
                                    if (isNewerSameHistory(decoded, sentRoute) && onMoved.test(source, decoded)) {
                                        moved.set(true);
                                    }
                                });
                    })
                    .exceptionally(ignored -> null);
        }
        return CompletableFuture.allOf(probes).thenApply(ignored -> moved.get());
    }

    @FunctionalInterface
    interface ProbeAction {
        CompletableFuture<Boolean> probe(
                RoutedPoll poll, PollRouter.Route sentRoute, CompletableFuture<ByteBuf> exchange);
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
