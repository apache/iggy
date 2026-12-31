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
import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.PollRouterRerouteAndFreshnessTest.CountingDataLink;
import org.apache.iggy.client.async.tcp.PollRouterRerouteAndFreshnessTest.ManualTimers;
import org.apache.iggy.client.async.tcp.PollRouterRerouteAndFreshnessTest.OfflineCoordinator;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.cluster.TransportEndpoints;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.net.InetAddress;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
import static org.apache.iggy.client.async.tcp.PartitionRoutesTest.route;
import static org.apache.iggy.client.async.tcp.PollRouterRerouteAndFreshnessTest.routeBody;
import static org.apache.iggy.client.async.tcp.PollRouterTest.pollPayload;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PollRouterFailureTest {
    private static final int PRIMARY = 8090;
    private static final int BACKUP = 8091;
    private static final int NOT_ACCEPTED = AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED;
    private static final byte[] TARGET = {2, 1, 's', 2, 1, 't', 0, 0, 0, 0};

    private final IoEventLoopGroup group = AsyncTcpConnection.newEventLoopGroup(1);
    private final ManualTimers timers = new ManualTimers();
    private final AtomicInteger writes = new AtomicInteger();
    private final AtomicInteger confirmations = new AtomicInteger();
    private boolean authenticated = true;
    private boolean byEpoch;
    private Supplier<CompletableFuture<ByteBuf>> lookup =
            () -> CompletableFuture.completedFuture(routeBody(1, 1, 0, 0));
    private Supplier<CompletableFuture<ByteBuf>> write = () -> CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);

    private final AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
        @Override
        boolean isAuthenticated() {
            return authenticated;
        }

        @Override
        int protocolVersion() {
            return byEpoch ? VsrRequestEncoder.ROUTES_BY_EPOCH : 0;
        }

        @Override
        CompletableFuture<ByteBuf> sendRouted(
                int command, ByteBuf payload, long generation, long deadline, TransientFailoverState state) {
            payload.release();
            if (command == GET_CLUSTER_METADATA_CODE) {
                return CompletableFuture.completedFuture(clusterMetadata(PRIMARY, BACKUP, PRIMARY));
            }
            assertThat(command)
                    .isEqualTo(
                            byEpoch
                                    ? CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE.getValue()
                                    : GET_PARTITION_ROUTE_CODE);
            return lookup.get();
        }
    };
    private final AsyncTcpConnection primary = new CountingDataLink(group, new AtomicInteger()) {
        @Override
        CompletableFuture<ByteBuf> sendRouted(
                int command, ByteBuf payload, long generation, long deadline, TransientFailoverState state) {
            payload.release();
            if (command == BIND_SESSION_CODE) {
                return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
            }
            if (command == GET_PARTITION_ROUTE_CODE) {
                confirmations.incrementAndGet();
                return CompletableFuture.completedFuture(routeBody(1, 1, 0, 0));
            }
            writes.incrementAndGet();
            return write.get();
        }
    };
    private final PollRouter router = new PollRouter(() -> coordinator, endpoint -> primary);

    PollRouterFailureTest() {
        router.coordinatorEndpoint(
                () -> new ConnectionInfo(InetAddress.getLoopbackAddress().getHostAddress(), BACKUP));
    }

    @AfterEach
    void shutdown() throws Exception {
        router.clearSession().get(5, TimeUnit.SECONDS);
        timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldSettleACommittingPollWhenDispatchThrowsEvenDuringReset(boolean reset) {
        IllegalStateException failure = new IllegalStateException("dispatch refused");
        var settled = new CompletableFuture<Void>();
        write = () -> {
            router.committingReadsEnded().thenRun(() -> settled.complete(null));
            assertThat(settled).isNotDone();
            if (reset) {
                router.clearSession();
            }
            throw failure;
        };
        ByteBuf payload = committingPoll();
        var result = router.poll(payload, Optional.empty());
        if (reset) {
            assertServerError(result, NOT_ACCEPTED);
        } else {
            assertThatThrownBy(result::join).hasCause(failure);
        }
        assertThat(settled).isCompleted();
        assertThat(payload.refCnt()).isZero();
        assertThat(writes).hasValue(1);
    }

    @Test
    void shouldRejectOnlyNewCommittingReadsWhileDrainingThenRejectAllReadsOnClose() {
        assertThat(router.committingReadsEnded()).isCompleted();
        ByteBuf committing = committingPoll();
        assertServerError(router.poll(committing, Optional.empty()), NOT_ACCEPTED);
        assertThat(committing.refCnt()).isZero();
        router.poll(pollPayload(), Optional.empty()).join().release();
        router.markClosed();
        ByteBuf ordinary = pollPayload();
        assertThatThrownBy(() -> router.poll(ordinary, Optional.empty()).join())
                .hasCauseInstanceOf(IggyNotConnectedException.class);
        assertThat(ordinary.refCnt()).isZero();
        assertThat(writes).hasValue(1);
    }

    @Test
    void shouldRejectReplicaRequestsDuringExplicitSignIn() {
        authenticated = false;
        coordinator.sessionOwner().beginSignIn();
        observeRoster();
        var request = router.replicaRequest(0, CommandCode.System.GET_STATS.getValue(), new byte[0]);
        assertServerError(request, IggyErrorCode.UNAUTHENTICATED.getCode());
        assertThat(writes).hasValue(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldConfirmTheRefusedHistoryWithTheMetadataPrimaryBeforeRepeatingASend(boolean knownCoordinator) {
        if (!knownCoordinator) {
            router.coordinatorEndpoint(null);
        }
        write = () ->
                CompletableFuture.failedFuture(new IggyServerException(IggyErrorCode.HISTORY_UNAVAILABLE.getCode()));
        var sent = router.sendMessages(Unpooled.buffer().writeByte(1), Unpooled.wrappedBuffer(TARGET));
        if (!knownCoordinator) {
            assertThat(sent).isNotDone();
            assertThat(writes).hasValue(1);
            assertThat(confirmations).hasValue(0);
            router.coordinatorEndpoint(
                    () -> new ConnectionInfo(InetAddress.getLoopbackAddress().getHostAddress(), BACKUP));
            timers.runLast();
        }
        assertServerError(sent, IggyErrorCode.HISTORY_UNAVAILABLE.getCode());
        assertThat(confirmations).hasValue(1);
        assertThat(writes).hasValue(2);
    }

    @Test
    void shouldKeepTheLifecycleRefusalWhenTheSessionClosesDuringBackoff() {
        var busy = new IggyServerException(IggyErrorCode.LIFECYCLE_BUSY.getCode());
        write = () -> CompletableFuture.failedFuture(busy);
        ByteBuf payload = Unpooled.buffer().writeByte(1);
        var pending = router.sendMessages(payload, Unpooled.wrappedBuffer(TARGET));
        assertThat(pending).isNotDone();
        router.clearSession().join();
        assertThatThrownBy(pending::join).hasCause(busy);
        assertThat(payload.refCnt()).isZero();
        assertThat(writes).hasValue(1);
    }

    @Test
    void shouldWaitForAnOutstandingProbeAndStopAfterTheWriteCompletes() {
        observeRoster();
        var clock = new AtomicLong();
        var watch = new RouteWatch();
        var channel = new EmbeddedChannel();
        channel.freezeTime();
        watch.configure(Duration.ofSeconds(5), Duration.ofSeconds(1), clock::get);
        var response = new CompletableFuture<ByteBuf>();
        var probes = new AtomicInteger();
        lookup = () -> {
            probes.incrementAndGet();
            return response;
        };
        RoutedPoll poll = pendingWrite();
        try {
            watch.watch(router, poll, route(0, 0, 0), poll.activeExchange, channel::eventLoop);
            for (int tick = 0; tick < 3; tick++) {
                clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
                channel.advanceTimeBy(1, TimeUnit.SECONDS);
                channel.runScheduledPendingTasks();
            }
            assertThat(probes).hasValue(1);
            poll.activeExchange.complete(Unpooled.EMPTY_BUFFER);
            response.complete(routeBody(1, 1, 0, 0));
            // The timer stays armed without cross-thread cancellation and stops on the next tick when idle.
            clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
            assertThat(channel.runScheduledPendingTasks()).isNegative();
            assertThat(poll.consumeMovedExchange()).isFalse();
        } finally {
            watch.stop();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void shouldDiscardProbesWithOldMetadataOrAnUnchangedView() {
        observeRoster();
        byEpoch = true;
        RoutedPoll poll = pendingWrite();
        var route = route(2, 4, 0);
        ByteBuf stale = epochRoute(0, 5);
        lookup = () -> CompletableFuture.completedFuture(stale);
        assertThat(router.probeMovedRoute(poll, route, poll.activeExchange)).isCompletedWithValue(false);
        assertThat(stale.refCnt()).isZero();
        ByteBuf same = epochRoute(1, 4);
        lookup = () -> CompletableFuture.completedFuture(same);
        assertThat(router.probeMovedRoute(poll, route, poll.activeExchange)).isCompletedWithValue(false);
        assertThat(same.refCnt()).isZero();
        assertThat(poll.activeExchange).isNotDone();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotCancelAReplacementExchangeWhenAnEarlierProbeCompletes(boolean replacementMoved) {
        observeRoster();
        var reply = new CompletableFuture<ByteBuf>();
        lookup = () -> reply;
        RoutedPoll poll = pendingWrite();
        var first = poll.activeExchange;
        var current = route(0, 0, 0);
        var probe = router.probeMovedRoute(poll, current, first);
        assertThat(probe).isNotDone();
        poll.activeExchange = new CompletableFuture<>();
        if (replacementMoved) {
            lookup = () -> CompletableFuture.completedFuture(routeBody(1, 1, 1, 0));
            assertThat(router.probeMovedRoute(poll, current, poll.activeExchange))
                    .isCompletedWithValue(true);
        }
        // A late answer may improve the cache but must leave the retry decision of the new exchange intact.
        reply.complete(routeBody(1, 1, 2, 0));
        assertThat(probe).isCompletedWithValue(true);
        assertThat(poll.activeExchange.isCancelled()).isEqualTo(replacementMoved);
        assertThat(poll.consumeMovedExchange()).isEqualTo(replacementMoved);
        assertThat(poll.consumeMovedExchange()).isFalse();
        AtomicInteger unexpectedLookups = new AtomicInteger();
        lookup = () -> {
            unexpectedLookups.incrementAndGet();
            return CompletableFuture.completedFuture(routeBody(1, 1, 3, 0));
        };
        assertThat(router.probeMovedRoute(poll, current, first)).isCompletedWithValue(false);
        first.cancel(false);
        assertThat(router.probeMovedRoute(poll, current, first)).isCompletedWithValue(false);
        poll.result.cancel(false);
        assertThat(router.probeMovedRoute(poll, current, poll.activeExchange)).isCompletedWithValue(false);
        assertThat(unexpectedLookups).hasValue(0);
    }

    @Test
    void shouldIgnoreRouteProbesAfterClose() {
        observeRoster();
        router.markClosed();
        observeRoster();
        AtomicInteger unexpectedLookups = new AtomicInteger();
        lookup = () -> {
            unexpectedLookups.incrementAndGet();
            return CompletableFuture.completedFuture(routeBody(1, 1, 1, 0));
        };
        RoutedPoll poll = pendingWrite();
        assertThat(router.probeMovedRoute(poll, route(0, 0, 0), poll.activeExchange))
                .isCompletedWithValue(false);
        assertThat(unexpectedLookups).hasValue(0);
        assertThat(poll.activeExchange).isNotDone();
    }

    @Test
    void shouldKeepMaintenanceLeaderAsMetadataPrimaryWhileExcludingItFromProbeTargets() {
        var maintenanceLeader = new ClusterMetadata(
                "test",
                List.of(
                        new ClusterNode(
                                0,
                                "node-0",
                                "127.0.0.1",
                                new TransportEndpoints(PRIMARY, 0, 0, 0),
                                ClusterNodeRole.Leader,
                                ClusterNodeStatus.Maintenance),
                        new ClusterNode(
                                1,
                                "node-1",
                                "127.0.0.1",
                                new TransportEndpoints(BACKUP, 0, 0, 0),
                                ClusterNodeRole.Follower,
                                ClusterNodeStatus.Healthy)));
        router.observeTopology(maintenanceLeader);
        assertThat(router.metadataPrimary()).isEqualTo(new ConnectionInfo("127.0.0.1", PRIMARY));

        // When the route sits on the healthy follower, the Maintenance leader is NOT probed.
        AtomicInteger probeCalls = new AtomicInteger();
        lookup = () -> {
            probeCalls.incrementAndGet();
            return CompletableFuture.completedFuture(routeBody(1, 1, 2, 0));
        };
        RoutedPoll poll = pendingWrite();
        PollRouter.Route followerRoute = new PollRouter.Route(
                new ConnectionInfo("127.0.0.1", BACKUP),
                route(0, 0, 0).attachment(),
                route(0, 0, 0).parent(),
                route(0, 0, 0).generation(),
                route(0, 0, 0).bindSecret(),
                route(0, 0, 0).context(),
                1,
                false,
                1,
                BigInteger.ZERO,
                0,
                0,
                0,
                false,
                null,
                System.nanoTime(),
                new RouteConfirmation(System.nanoTime()));
        assertThat(router.probeMovedRoute(poll, followerRoute, poll.activeExchange))
                .isCompletedWithValue(false);
        assertThat(probeCalls).hasValue(0);
    }

    @Test
    void shouldRetryCommittingReadFollowerWhenShortDeadlineLeaderLookupTimesOut() throws Exception {
        observeRoster();
        CompletableFuture<ByteBuf> firstLookup = new CompletableFuture<>();
        AtomicInteger lookups = new AtomicInteger();
        lookup = () ->
                lookups.incrementAndGet() == 1 ? firstLookup : CompletableFuture.completedFuture(routeBody(1, 1, 1, 0));
        long now = System.nanoTime();
        CompletableFuture<ByteBuf> shortLeader = router.partitionRequest(
                CommandCode.Messages.POLL.getValue(),
                committingPoll(),
                Optional.empty(),
                now + Duration.ofMillis(10).toNanos(),
                router.startCall());
        CompletableFuture<ByteBuf> committingFollower = router.partitionRequest(
                CommandCode.Messages.POLL.getValue(),
                committingPoll(),
                Optional.empty(),
                now + Duration.ofSeconds(5).toNanos(),
                router.startCall());
        assertThat(lookups).hasValue(1);

        // Leader lookup times out; follower must treat that as 58 and retry to succeed on its own budget.
        firstLookup.completeExceptionally(new IggyTimeoutException("leader lookup timed out"));
        assertThatThrownBy(() -> shortLeader.get(5, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(IggyTimeoutException.class);
        timers.runLast();
        ByteBuf reply = committingFollower.get(5, TimeUnit.SECONDS);
        try {
            assertThat(reply).isNotNull();
            assertThat(lookups).hasValue(2);
        } finally {
            reply.release();
        }
    }

    private void observeRoster() {
        ByteBuf roster = clusterMetadata(PRIMARY, BACKUP, PRIMARY);
        try {
            router.observeTopology(BytesDeserializer.readClusterMetadata(roster));
        } finally {
            roster.release();
        }
    }

    private RoutedPoll pendingWrite() {
        var poll = new RoutedPoll(
                TARGET,
                CommandCode.Messages.SEND.getValue(),
                Unpooled.EMPTY_BUFFER,
                router.operationDeadline(),
                Optional.empty(),
                router.startCall());
        poll.activeExchange = new CompletableFuture<>();
        return poll;
    }

    private static ByteBuf epochRoute(long watermark, int view) {
        return Unpooled.buffer()
                .writeLongLE(1)
                .writeLongLE(2)
                .writeLongLE(watermark)
                .writeIntLE(view)
                .writeIntLE(1)
                .writeByte(0);
    }

    private static ByteBuf committingPoll() {
        ByteBuf body = pollPayload();
        return body.setByte(body.writerIndex() - 1, 1);
    }
}
