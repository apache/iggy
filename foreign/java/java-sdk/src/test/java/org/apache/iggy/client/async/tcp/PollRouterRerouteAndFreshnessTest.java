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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.EventLoop;
import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.util.ResourceLeakDetector;
import io.netty.util.concurrent.ScheduledFuture;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.client.async.tcp.vsr.VsrFrameDecoder;
import org.apache.iggy.client.async.tcp.vsr.VsrOperation;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.SendMessagesResponse;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.pollRoute;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.threeNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PollRouterRerouteAndFreshnessTest {
    private static final int OPERATION_SEND_MESSAGES = 160;
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static ResourceLeakDetector.Level leakDetection;
    private static Logger log;
    private static ListAppender<ILoggingEvent> leakAppender;

    @BeforeAll
    static void detectEveryLeak() {
        leakDetection = ResourceLeakDetector.getLevel();
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
        log = (Logger) LoggerFactory.getLogger(ResourceLeakDetector.class);
        leakAppender = new ListAppender<>();
        leakAppender.start();
        log.addAppender(leakAppender);
    }

    @AfterAll
    static void restoreLeakDetection() {
        try {
            System.gc();
            // Trigger leak-detector sampling on any finalized buffers from this test class.
            ByteBuf probe = Unpooled.directBuffer(16);
            probe.release();
            List<String> leaks = leakAppender.list.stream()
                    .map(ILoggingEvent::getFormattedMessage)
                    .filter(msg -> msg.contains("LEAK:"))
                    .toList();
            assertThat(leaks).as("Netty ByteBuf leaks detected").isEmpty();
        } finally {
            log.detachAppender(leakAppender);
            leakAppender.stop();
            ResourceLeakDetector.setLevel(leakDetection);
        }
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    @ParameterizedTest(name = "local route: {0}, after super.sendRouted: {1}")
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void shouldNotLeakLaneOrPendingOperationWhenRoutedSendCancelsDuringSendRouted(
            boolean local, boolean pauseAfterSuper) throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        String host = loopback.getHostAddress();
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
        CompletableFuture<Void> enteredSendRouted = new CompletableFuture<>();
        CompletableFuture<Void> cancelDone = new CompletableFuture<>();
        CompletableFuture<Void> secondWriteSeen = new CompletableFuture<>();
        CompletableFuture<Void> holdSecondWriteReply = new CompletableFuture<>();
        AtomicBoolean pauseNextSend = new AtomicBoolean();
        AtomicBoolean holdCancelledWrite = new AtomicBoolean(true);
        List<Request> writes = new CopyOnWriteArrayList<>();

        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback);
                ServerSocket primarySocket = new ServerSocket(0, 4, loopback)) {
            int coordinatorPort = coordinatorSocket.getLocalPort();
            int primaryPort = local ? coordinatorPort : primarySocket.getLocalPort();

            CompletableFuture<Void> coordinatorServed = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    ByteBuf roster = local
                            ? singleNodeMetadata(coordinatorPort)
                            : clusterMetadata(coordinatorPort, primaryPort, coordinatorPort);
                    return Response.success(OPERATION_NON_REPLICATED, roster);
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, primaryPort));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    writes.add(request);
                    if (writes.size() == 2 && holdCancelledWrite.get()) {
                        secondWriteSeen.complete(null);
                        holdSecondWriteReply.join();
                    }
                    return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });

            CompletableFuture<Void> primaryServed = local
                    ? CompletableFuture.completedFuture(null)
                    : serve(primarySocket, request -> {
                        if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                            return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                        }
                        if (request.operation() == OPERATION_SEND_MESSAGES) {
                            writes.add(request);
                            if (writes.size() == 2 && holdCancelledWrite.get()) {
                                secondWriteSeen.complete(null);
                                holdSecondWriteReply.join();
                            }
                            return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
                        }
                        throw new IllegalStateException("Unexpected primary request: " + request);
                    });

            PausingConnection coordinator = new PausingConnection(
                    host, coordinatorPort, group, pauseNextSend, pauseAfterSuper, enteredSendRouted, cancelDone);
            PollRouter router = new PollRouter(
                    () -> coordinator,
                    endpoint -> new PausingConnection(
                            endpoint.host(),
                            endpoint.port(),
                            group,
                            pauseNextSend,
                            pauseAfterSuper,
                            enteredSendRouted,
                            cancelDone),
                    Duration.ofSeconds(2));
            router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
            MessagesTcpClient messages = new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router);
            try {
                coordinator.sessionOwner().configurePendingOperations(1, 1024 * 1024);
                coordinator.connect().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                new UsersTcpClient(() -> coordinator, LoginRoutingHook.NONE)
                        .login("iggy", "iggy")
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

                // Warm the route and data link so the second send uses the established link.
                send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(writes).hasSize(1);

                // Clear cached routes so the next send enters sendRouted on the Netty event loop thread.
                router.clear();
                pauseNextSend.set(true);
                CompletableFuture<SendMessagesResponse> cancelled = send(messages);
                enteredSendRouted.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                if (pauseAfterSuper && !local) {
                    secondWriteSeen.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                }
                assertThat(cancelled.cancel(false)).isTrue();
                cancelDone.complete(null);

                if (pauseAfterSuper && !local) {
                    // The frame was already written before cancel took effect, so it must be retained
                    // (never completed while in flight) and freed cleanly by abandon.
                    assertThat(send(messages))
                            .failsWithin(TIMEOUT)
                            .withThrowableThat()
                            .havingRootCause()
                            .isInstanceOfSatisfying(IggyOperationException.class, opError -> {
                                assertThat(opError.getErrorCode()).isEqualTo(IggyErrorCode.LANE_BLOCKED);
                                coordinator.sessionOwner().abandon(opError.getOperationId());
                            });
                    holdSecondWriteReply.complete(null);
                    send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                } else {
                    holdCancelledWrite.set(false);
                    holdSecondWriteReply.complete(null);
                    // With pendingOperations capacity 1, the second send also proves zero leaked pending operations.
                    CompletableFuture<SendMessagesResponse> next = send(messages);
                    try {
                        next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    } catch (ExecutionException blocked) {
                        Throwable cause = PollPayloads.unwrap(blocked.getCause());
                        assertThat(cause).isInstanceOfSatisfying(IggyOperationException.class, opError -> {
                            assertThat(opError.getErrorCode()).isEqualTo(IggyErrorCode.LANE_BLOCKED);
                            coordinator.sessionOwner().abandon(opError.getOperationId());
                        });
                        send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    }
                }
            } finally {
                cancelDone.complete(null);
                holdSecondWriteReply.complete(null);
                router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                coordinator.close().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            coordinatorServed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            primaryServed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldNotOpenOrphanConnectionWhenRemovedSlotEntersPrepareAfterClearSession() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        CompletableFuture<Void> beforePrepare = new CompletableFuture<>();
        CompletableFuture<Void> allowPrepare = new CompletableFuture<>();
        AtomicBoolean pauseOnWatermark = new AtomicBoolean();
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        int coordinatorPort = 8091;
        int peerPort = 8090;
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        OfflineCoordinator coordinator = new OfflineCoordinator(group, timers, () -> {
            if (pauseOnWatermark.compareAndSet(true, false)) {
                beforePrepare.complete(null);
                allowPrepare.join();
            }
        });
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> {
            opened.incrementAndGet();
            return new CountingDataLink(group, closed);
        });
        router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
        try {
            ByteBuf metadata = clusterMetadata(coordinatorPort, peerPort, coordinatorPort);
            try {
                router.observeTopology(BytesDeserializer.readClusterMetadata(metadata));
            } finally {
                metadata.release();
            }
            assertThat(timers.scheduled).hasSize(2);
            Runnable peerMaintain = timers.scheduled.get(1);
            pauseOnWatermark.set(true);
            CompletableFuture<Void> maintainDone = CompletableFuture.runAsync(peerMaintain);
            beforePrepare.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            allowPrepare.complete(null);
            maintainDone.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // A second clearSession cannot reach a connection opened in a removed slot.
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(opened.get() - closed.get())
                    .as("open connections left behind after clearSession")
                    .isZero();

            // A closed or disconnected router must refuse new slots with a terminal error, not transient 58.
            router.markDisconnected();
            assertThatThrownBy(() -> router.connectionFor(
                            new ConnectionInfo(host, peerPort), System.nanoTime() + TIMEOUT.toNanos()))
                    .isInstanceOf(IggyNotConnectedException.class)
                    .hasMessageContaining("disconnected");
            router.markClosed();
            assertThatThrownBy(() -> router.connectionFor(
                            new ConnectionInfo(host, peerPort), System.nanoTime() + TIMEOUT.toNanos()))
                    .isInstanceOf(IggyNotConnectedException.class)
                    .hasMessageContaining("closed");
            assertThat(opened.get() - closed.get()).isZero();
        } finally {
            allowPrepare.complete(null);
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRetryUntilLeaderBecomesHealthyWhenNamespaceMissReturnsForStartingLeader() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        int coordinatorPort = 8091;
        int peerPort = 8090;
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        AtomicInteger leaderStatus = new AtomicInteger(ClusterNodeStatus.Starting.asCode());
        AtomicBoolean topicMissing = new AtomicBoolean(true);
        AtomicInteger writes = new AtomicInteger();

        AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == GET_CLUSTER_METADATA_CODE) {
                    return CompletableFuture.completedFuture(
                            metadataWithLeaderStatus(coordinatorPort, peerPort, leaderStatus.get()));
                }
                if (commandCode == GET_PARTITION_ROUTE_CODE) {
                    if (topicMissing.get()) {
                        return CompletableFuture.failedFuture(IggyServerException.fromTcpResponse(
                                IggyErrorCode.TOPIC_ID_NOT_FOUND.getCode(), new byte[0]));
                    }
                    return CompletableFuture.completedFuture(routeBody(1, 1, 0, 1));
                }
                if (commandCode == CommandCode.Messages.SEND.getValue()) {
                    writes.incrementAndGet();
                    return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected coordinator command: " + commandCode);
            }
        };
        AsyncTcpConnection peer = new CountingDataLink(group, new AtomicInteger()) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == CommandCode.System.BIND_SESSION.getValue()) {
                    return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
                }
                if (commandCode == GET_CLUSTER_METADATA_CODE) {
                    return CompletableFuture.completedFuture(
                            metadataWithLeaderStatus(coordinatorPort, peerPort, leaderStatus.get()));
                }
                if (commandCode == GET_PARTITION_ROUTE_CODE) {
                    return CompletableFuture.failedFuture(IggyServerException.fromTcpResponse(
                            IggyErrorCode.TOPIC_ID_NOT_FOUND.getCode(), new byte[0]));
                }
                if (commandCode == CommandCode.Messages.SEND.getValue()) {
                    writes.incrementAndGet();
                    return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected peer command: " + commandCode);
            }
        };
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> peer);
        router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
        MessagesTcpClient messages = new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router);
        try {
            CompletableFuture<SendMessagesResponse> sent = send(messages);
            // Leader is still Starting, so TOPIC_ID_NOT_FOUND must not fail the send.
            assertThat(sent).isNotDone();
            assertThat(writes).hasValue(0);

            leaderStatus.set(ClusterNodeStatus.Healthy.asCode());
            topicMissing.set(false);
            for (int step = 0; step < 5 && !sent.isDone(); step++) {
                timers.runLast();
            }

            sent.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(writes).hasValue(1);
        } finally {
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldRerouteBeforeDeadlineWhenOldPrimaryIsSilentAndNewPrimaryIsInCluster(boolean clearCache)
            throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        String host = loopback.getHostAddress();
        CompletableFuture<Void> silentWriteHeld = new CompletableFuture<>();
        CompletableFuture<Void> silentWriteArrived = new CompletableFuture<>();
        AtomicInteger routeView = new AtomicInteger(0);
        AtomicInteger primaryPort = new AtomicInteger();
        List<Request> oldPrimaryWrites = new CopyOnWriteArrayList<>();
        List<Request> newPrimaryWrites = new CopyOnWriteArrayList<>();
        AtomicInteger pings = new AtomicInteger();

        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback);
                ServerSocket oldPrimarySocket = new ServerSocket(0, 4, loopback);
                ServerSocket newPrimarySocket = new ServerSocket(0, 4, loopback)) {
            int coordPort = coordinatorSocket.getLocalPort();
            int oldPort = oldPrimarySocket.getLocalPort();
            int newPort = newPrimarySocket.getLocalPort();
            primaryPort.set(oldPort);

            CompletableFuture<Void> coordServed = serve(coordinatorSocket, request -> {
                if (request.operation() == VsrOperation.CREATE_PARTITIONS) {
                    return Response.success(
                            VsrOperation.CREATE_PARTITIONS, Unpooled.buffer().writeIntLE(0));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, threeNodeMetadata(coordPort, oldPort, newPort, coordPort));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    ByteBuf route =
                            pollRoute(request, 1, 1, primaryPort.get()).setIntLE(Long.BYTES * 2, routeView.get());
                    return Response.success(OPERATION_NON_REPLICATED, route);
                }
                if (request.is(CommandCode.System.PING.getValue(), OPERATION_NON_REPLICATED)) {
                    pings.incrementAndGet();
                    return Response.success(OPERATION_NON_REPLICATED, Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            CompletableFuture<Void> oldServed = serve(oldPrimarySocket, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(CommandCode.System.PING.getValue(), OPERATION_NON_REPLICATED)) {
                    pings.incrementAndGet();
                    return Response.success(OPERATION_NON_REPLICATED, Unpooled.EMPTY_BUFFER);
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    ByteBuf route = pollRoute(request, 1, 1, oldPort).setIntLE(Long.BYTES * 2, 0);
                    return Response.success(OPERATION_NON_REPLICATED, route);
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    oldPrimaryWrites.add(request);
                    if (oldPrimaryWrites.size() == 2) {
                        silentWriteArrived.complete(null);
                        silentWriteHeld.join();
                    }
                    return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected old primary request: " + request);
            });
            CompletableFuture<Void> newServed = serve(newPrimarySocket, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(CommandCode.System.PING.getValue(), OPERATION_NON_REPLICATED)) {
                    pings.incrementAndGet();
                    return Response.success(OPERATION_NON_REPLICATED, Unpooled.EMPTY_BUFFER);
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    ByteBuf route =
                            pollRoute(request, 1, 1, primaryPort.get()).setIntLE(Long.BYTES * 2, routeView.get());
                    return Response.success(OPERATION_NON_REPLICATED, route);
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    newPrimaryWrites.add(request);
                    return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected new primary request: " + request);
            });

            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(host)
                    .port(coordPort)
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(6))
                    .heartbeatInterval(Duration.ofMillis(500))
                    .build();
            try {
                client.connect().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                client.login().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

                // Warm the route to old primary (view 0).
                client.messages()
                        .sendMessages(
                                StreamId.of(1L), TopicId.of(1L), Partitioning.partitionId(0L), List.of(Message.of("1")))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(oldPrimaryWrites).hasSize(1);

                // The old primary holds the second write while the cluster elects a new primary in view 1.
                CompletableFuture<SendMessagesResponse> second = client.messages()
                        .sendMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Partitioning.partitionId(0L),
                                List.of(Message.of("2")));
                silentWriteArrived.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                if (clearCache) {
                    client.partitions()
                            .createPartitions(StreamId.of(1L), TopicId.of(2L), 1L)
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                }
                primaryPort.set(newPort);
                routeView.set(1);

                // Must discover the moved route after ~2 s and complete on the new primary before the 6 s deadline.
                second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(newPrimaryWrites).hasSize(1);
                assertThat(newPrimaryWrites.get(0).requestId())
                        .isEqualTo(oldPrimaryWrites.get(1).requestId());
            } finally {
                silentWriteHeld.complete(null);
                client.close().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            coordServed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            oldServed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            newServed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldNotProbeAWriteThatStillWaitsForAdmission() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        AtomicLong clock = new AtomicLong(1);
        AtomicInteger lookups = new AtomicInteger();
        CompletableFuture<ByteBuf> queued = new CompletableFuture<>();
        AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int command, ByteBuf payload, long generation, long deadline, TransientFailoverState state) {
                payload.release();
                if (command == GET_CLUSTER_METADATA_CODE) {
                    return CompletableFuture.completedFuture(clusterMetadata(8091, 8090, 8091));
                }
                lookups.incrementAndGet();
                return CompletableFuture.completedFuture(routeBody(1, 1, 0, 1));
            }
        };
        AsyncTcpConnection peer = new CountingDataLink(group, new AtomicInteger()) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int command, ByteBuf payload, long generation, long deadline, TransientFailoverState state) {
                payload.release();
                return command == CommandCode.Messages.SEND.getValue()
                        ? queued
                        : CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
            }
        };
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> peer);
        router.coordinatorEndpoint(
                () -> new ConnectionInfo(InetAddress.getLoopbackAddress().getHostAddress(), 8091));
        router.configureRouteWatch(Duration.ofSeconds(5), Duration.ofSeconds(2), clock::get);
        try {
            CompletableFuture<SendMessagesResponse> write =
                    send(new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router));
            assertThat(lookups).hasValue(1);
            clock.addAndGet(Duration.ofSeconds(2).toNanos());
            timers.probes.forEach(Runnable::run);
            assertThat(lookups).hasValue(1);
            queued.complete(Unpooled.EMPTY_BUFFER);
            write.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            queued.cancel(false);
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldLookUpRouteAgainWhenCachedRouteIsIdleForFiveSeconds() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        int coordinatorPort = 8091;
        int peerPort = 8090;
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        AtomicInteger routeLookups = new AtomicInteger();
        AtomicInteger writes = new AtomicInteger();

        AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == GET_CLUSTER_METADATA_CODE) {
                    return CompletableFuture.completedFuture(
                            clusterMetadata(coordinatorPort, peerPort, coordinatorPort));
                }
                if (commandCode == GET_PARTITION_ROUTE_CODE) {
                    routeLookups.incrementAndGet();
                    return CompletableFuture.completedFuture(routeBody(1, 1, 0, 1));
                }
                throw new IllegalStateException("Unexpected coordinator command: " + commandCode);
            }
        };
        AsyncTcpConnection peer = new CountingDataLink(group, new AtomicInteger()) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == CommandCode.System.BIND_SESSION.getValue()) {
                    return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
                }
                if (commandCode == CommandCode.Messages.SEND.getValue()) {
                    writes.incrementAndGet();
                    return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected peer command: " + commandCode);
            }
        };
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> peer);
        router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
        router.configureRouteWatch(Duration.ofSeconds(5), Duration.ofSeconds(2), clock::get);
        MessagesTcpClient messages = new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router);
        try {
            // First send populates the cache.
            send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(1);

            // 4 seconds later: still fresh, uses cache, and the reply refreshes primary liveness.
            clock.addAndGet(Duration.ofSeconds(4).toNanos());
            send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(1);

            // 4 more seconds after the last primary reply (8 s since lookup): still fresh due to reply!
            clock.addAndGet(Duration.ofSeconds(4).toNanos());
            send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(1);

            clock.addAndGet(Duration.ofSeconds(4).toNanos());
            router.partitionCount(
                            StreamId.of(1L),
                            TopicId.of(2L),
                            System.nanoTime() + TIMEOUT.toNanos(),
                            new AsyncTcpConnection.TransientFailoverState())
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(2);
            clock.addAndGet(Duration.ofSeconds(1).toNanos());
            send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(3);
            assertThat(writes).hasValue(4);
        } finally {
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    private static ByteBuf metadataWithLeaderStatus(int leaderPort, int followerPort, int leaderStatusCode) {
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        ByteBuf body = Unpooled.buffer();
        writeString(body, "test-cluster");
        body.writeIntLE(2);
        writeNode(body, 0, "leader-node", host, leaderPort, true, leaderStatusCode);
        writeNode(body, 1, "follower-node", host, followerPort, false, ClusterNodeStatus.Healthy.asCode());
        return body;
    }

    private static void writeNode(
            ByteBuf body, int replicaId, String name, String host, int port, boolean leader, int statusCode) {
        body.writeByte(replicaId);
        writeString(body, name);
        writeString(body, host);
        body.writeShortLE(port);
        body.writeShortLE(0);
        body.writeShortLE(0);
        body.writeShortLE(0);
        body.writeByte(leader ? 0 : 1);
        body.writeByte(statusCode);
    }

    private static void writeString(ByteBuf body, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        body.writeIntLE(bytes.length);
        body.writeBytes(bytes);
    }

    static ByteBuf routeBody(long incarnation, long watermark, int view, int primaryReplica) {
        return Unpooled.buffer()
                .writeLongLE(incarnation)
                .writeLongLE(watermark)
                .writeIntLE(view)
                .writeIntLE(1)
                .writeByte(primaryReplica);
    }

    private static CompletableFuture<SendMessagesResponse> send(MessagesTcpClient messages) {
        return messages.sendMessages(
                StreamId.of(1L), TopicId.of(1L), Partitioning.partitionId(0L), List.of(Message.of("m")));
    }

    @Test
    void shouldCoalesceConcurrentIdleRouteLookupsIntoASingleLookup() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        AtomicLong clock = new AtomicLong();
        AtomicInteger routeLookups = new AtomicInteger();
        CompletableFuture<Void> holdSecondLookup = new CompletableFuture<>();
        int coordinatorPort = 8091;
        int peerPort = 8090;
        String host = InetAddress.getLoopbackAddress().getHostAddress();

        AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == GET_PARTITION_ROUTE_CODE) {
                    int n = routeLookups.incrementAndGet();
                    if (n == 1) {
                        return CompletableFuture.completedFuture(routeBody(1, 1, 1, 0));
                    }
                    return holdSecondLookup.thenApply(ignored -> routeBody(1, 1, 1, 0));
                }
                return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
            }
        };
        PollRouter router =
                new PollRouter(() -> coordinator, endpoint -> new CountingDataLink(group, new AtomicInteger()));
        router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
        router.configureRouteWatch(Duration.ofSeconds(5), Duration.ofSeconds(2), clock::get);
        ByteBuf metadata = clusterMetadata(coordinatorPort, peerPort, coordinatorPort);
        try {
            router.observeTopology(BytesDeserializer.readClusterMetadata(metadata));
        } finally {
            metadata.release();
        }
        try {
            MessagesTcpClient messages = new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router);
            send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(routeLookups).hasValue(1);

            // Advance past the 5 s idle limit, then fire 50 concurrent sends to the same partition.
            clock.addAndGet(Duration.ofSeconds(6).toNanos());
            List<CompletableFuture<SendMessagesResponse>> concurrent = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                concurrent.add(send(messages));
            }
            holdSecondLookup.complete(null);
            for (CompletableFuture<SendMessagesResponse> call : concurrent) {
                call.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            assertThat(routeLookups)
                    .as("50 concurrent sends after idle gap must share one route lookup")
                    .hasValue(2);

            // Also verify routed calls fail with terminal IggyNotConnectedException after disconnect/close.
            router.markDisconnected();
            assertThatThrownBy(() -> send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .cause()
                    .isInstanceOf(IggyNotConnectedException.class)
                    .hasMessageContaining("disconnected");
            router.markClosed();
            assertThatThrownBy(() -> send(messages).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .cause()
                    .isInstanceOf(IggyNotConnectedException.class)
                    .hasMessageContaining("closed");
        } finally {
            holdSecondLookup.complete(null);
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldSkipNonHealthyReplicasWhenProbingMovedRoute() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        int coordinatorPort = 8091;
        int unhealthyPort = 8092;
        String host = InetAddress.getLoopbackAddress().getHostAddress();
        List<ConnectionInfo> dialed = new CopyOnWriteArrayList<>();

        AsyncTcpConnection coordinator = new OfflineCoordinator(group, timers, () -> {}) {
            @Override
            CompletableFuture<ByteBuf> sendRouted(
                    int commandCode,
                    ByteBuf payload,
                    long sessionGeneration,
                    long deadline,
                    TransientFailoverState state) {
                payload.release();
                if (commandCode == GET_PARTITION_ROUTE_CODE) {
                    return CompletableFuture.completedFuture(routeBody(1, 1, 1, 0));
                }
                return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
            }
        };
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> {
            dialed.add(endpoint);
            return new CountingDataLink(group, new AtomicInteger());
        });
        router.coordinatorEndpoint(() -> new ConnectionInfo(host, coordinatorPort));
        ByteBuf metadata =
                metadataWithLeaderStatus(unhealthyPort, coordinatorPort, ClusterNodeStatus.Starting.asCode());
        try {
            router.observeTopology(BytesDeserializer.readClusterMetadata(metadata));
        } finally {
            metadata.release();
        }
        try {
            byte[] target = PollPayloads.takeBytes(Unpooled.buffer().writeIntLE(1));
            RoutedPoll poll = new RoutedPoll(
                    target,
                    OPERATION_SEND_MESSAGES,
                    Unpooled.EMPTY_BUFFER,
                    System.nanoTime() + TIMEOUT.toNanos(),
                    Optional.empty(),
                    new AsyncTcpConnection.TransientFailoverState());
            poll.activeExchange = new CompletableFuture<>();
            PollRouter.Route sent = PartitionRoutesTest.route(1, 0, 0);
            dialed.clear();
            Boolean moved = router.probeMovedRoute(poll, sent, poll.activeExchange)
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(moved).isFalse();
            assertThat(dialed)
                    .as("probeMovedRoute must skip non-Healthy replicas")
                    .noneMatch(ep -> ep.port() == unhealthyPort);
        } finally {
            router.clearSession().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            timers.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    private static final class PausingConnection extends AsyncTcpConnection {
        private final AtomicBoolean pauseNextSend;
        private final boolean pauseAfterSuper;
        private final CompletableFuture<Void> enteredSendRouted;
        private final CompletableFuture<Void> cancelDone;

        PausingConnection(
                String host,
                int port,
                IoEventLoopGroup group,
                AtomicBoolean pauseNextSend,
                boolean pauseAfterSuper,
                CompletableFuture<Void> enteredSendRouted,
                CompletableFuture<Void> cancelDone) {
            super(
                    host,
                    port,
                    false,
                    Optional.empty(),
                    TcpConnectionPoolConfig.builder().build(),
                    Optional.of(group),
                    1,
                    Optional.empty(),
                    Optional.empty(),
                    Duration.ofSeconds(5),
                    VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE,
                    null,
                    errorCode -> {},
                    (source, cause) -> {});
            this.pauseNextSend = pauseNextSend;
            this.pauseAfterSuper = pauseAfterSuper;
            this.enteredSendRouted = enteredSendRouted;
            this.cancelDone = cancelDone;
        }

        @Override
        CompletableFuture<ByteBuf> sendRouted(
                int commandCode,
                ByteBuf payload,
                long requiredSessionGeneration,
                long deadline,
                TransientFailoverState failoverState) {
            boolean shouldPause =
                    commandCode == CommandCode.Messages.SEND.getValue() && pauseNextSend.compareAndSet(true, false);
            if (shouldPause && !pauseAfterSuper) {
                enteredSendRouted.complete(null);
                cancelDone.join();
            }
            CompletableFuture<ByteBuf> exchange =
                    super.sendRouted(commandCode, payload, requiredSessionGeneration, deadline, failoverState);
            if (shouldPause && pauseAfterSuper) {
                enteredSendRouted.complete(null);
                cancelDone.join();
            }
            return exchange;
        }
    }

    static final class ManualTimers extends DefaultEventLoop {
        private final List<Runnable> scheduled = new CopyOnWriteArrayList<>();
        private final List<Runnable> probes = new CopyOnWriteArrayList<>();

        void runLast() {
            scheduled.get(scheduled.size() - 1).run();
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            scheduled.add(command);
            if (unit.toNanos(delay) == Duration.ofSeconds(2).toNanos()) {
                probes.add(command);
            }
            return super.schedule(command, Duration.ofDays(1).toNanos(), TimeUnit.NANOSECONDS);
        }
    }

    static class OfflineCoordinator extends AsyncTcpConnection {
        private final EventLoop timers;
        private final Runnable onWatermark;

        OfflineCoordinator(IoEventLoopGroup group, EventLoop timers, Runnable onWatermark) {
            super(
                    InetAddress.getLoopbackAddress().getHostAddress(),
                    8091,
                    false,
                    Optional.empty(),
                    TcpConnectionPoolConfig.builder().build(),
                    Optional.of(group),
                    1,
                    Optional.empty(),
                    Optional.empty(),
                    Duration.ofDays(1),
                    VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE,
                    null,
                    errorCode -> {},
                    (source, cause) -> {});
            this.timers = timers;
            this.onWatermark = onWatermark;
        }

        @Override
        EventLoop eventLoop() {
            return timers;
        }

        @Override
        boolean isAuthenticated() {
            return true;
        }

        @Override
        boolean hasOpenChannel() {
            return true;
        }

        @Override
        long metadataWatermark() {
            onWatermark.run();
            return 1;
        }

        @Override
        byte[] bindSecret(long clientLow, long clientHigh, long epoch) {
            return new byte[32];
        }

        @Override
        long[] sessionIdentity() {
            return new long[] {1, 2, 3};
        }
    }

    static class CountingDataLink extends AsyncTcpConnection {
        private final AtomicInteger closes;

        CountingDataLink(IoEventLoopGroup group, AtomicInteger closes) {
            super(
                    InetAddress.getLoopbackAddress().getHostAddress(),
                    8090,
                    false,
                    Optional.empty(),
                    TcpConnectionPoolConfig.builder().build(),
                    Optional.of(group),
                    1,
                    Optional.empty(),
                    Optional.empty(),
                    Duration.ofDays(1),
                    VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE,
                    null,
                    errorCode -> {},
                    (source, cause) -> {});
            this.closes = closes;
        }

        @Override
        public CompletableFuture<Void> connect() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        boolean hasOpenChannel() {
            return true;
        }

        @Override
        CompletableFuture<ByteBuf> sendRouted(
                int commandCode, ByteBuf payload, long sessionGeneration, long deadline, TransientFailoverState state) {
            payload.release();
            return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
        }

        @Override
        public CompletableFuture<Void> close() {
            closes.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void shouldDecodeFetchSectionsDirectlyAndReleaseWireBufferOnCancelRejectionAndMalformedBody() {
        ByteBuf batch = BytesSerializer.toMessagesBatch(List.of(Message.of("abc")));
        ByteBuf reply = Unpooled.directBuffer();
        try {
            reply.writeIntLE(2);
            // Section 0: OK with 1 message.
            reply.writeIntLE(0);
            reply.writeIntLE((int) FetchedMessages.STATUS_OK);
            reply.writeLongLE(0L);
            reply.writeIntLE(1);
            reply.writeLongLE(1L);
            reply.writeLongLE(2L);
            reply.writeLongLE(3L);
            reply.writeLongLE(1L);
            reply.writeIntLE(batch.readableBytes());
            // Section 1: error status with 0 records.
            reply.writeIntLE(1);
            reply.writeIntLE(57);
            reply.writeLongLE(0L);
            reply.writeIntLE(0);
            reply.writeLongLE(0L);
            reply.writeLongLE(0L);
            reply.writeLongLE(0L);
            reply.writeLongLE(0L);
            reply.writeIntLE(0);
            reply.writeBytes(batch, batch.readerIndex(), batch.readableBytes());

            List<FetchMessages.FetchSectionStatus> statuses = FetchMessages.readFetchSectionStatuses(reply.duplicate());
            assertThat(statuses)
                    .containsExactly(
                            new FetchMessages.FetchSectionStatus(0L, FetchedMessages.STATUS_OK),
                            new FetchMessages.FetchSectionStatus(1L, 57L));

            List<ReaderTransport.DecodedSection> sections =
                    FetchMessages.readDecodedFetchedMessages(reply, OptionalLong.of(99L));
            assertThat(sections).hasSize(2);
            assertThat(sections.get(0).messages()).hasSize(1);
            assertThat(sections.get(0).messages().get(0).payload()).isEqualTo("abc".getBytes(StandardCharsets.UTF_8));
            assertThat(sections.get(0).context())
                    .isEqualTo(new PartitionContext(BigInteger.ONE, BigInteger.TWO, BigInteger.valueOf(3)));
            assertThat(sections.get(0).recoveryOperationId()).isEmpty();
            assertThat(sections.get(1).status()).isEqualTo(57L);
            assertThat(sections.get(1).recoveryOperationId()).isEqualTo(OptionalLong.of(99L));
            assertThat(sections.get(1).messages()).isEmpty();
        } finally {
            reply.release();
            batch.release();
        }

        var state = new AsyncTcpConnection.TransientFailoverState();
        // 1. Cancelled result releases body immediately before scheduling decode.
        ByteBuf cancelledBody = Unpooled.directBuffer(16).writeIntLE(0);
        CompletableFuture<List<ReaderTransport.DecodedSection>> cancelledResult = new CompletableFuture<>();
        cancelledResult.cancel(false);
        FetchMessages.dispatchDecodedReply(
                null, new byte[0], state, Runnable::run, cancelledResult, cancelledBody, null, false);
        assertThat(cancelledBody.refCnt()).isZero();

        // 2. Executor rejection releases body and fails result with RejectedExecutionException.
        ByteBuf rejectedBody = Unpooled.directBuffer(16).writeIntLE(0);
        CompletableFuture<List<ReaderTransport.DecodedSection>> rejectedResult = new CompletableFuture<>();
        FetchMessages.dispatchDecodedReply(
                null,
                new byte[0],
                state,
                task -> {
                    throw new RejectedExecutionException("executor stopped");
                },
                rejectedResult,
                rejectedBody,
                null,
                false);
        assertThat(rejectedBody.refCnt()).isZero();
        assertThat(rejectedResult).isCompletedExceptionally();
        assertThatThrownBy(rejectedResult::join).hasCauseInstanceOf(RejectedExecutionException.class);

        // 3. Malformed body releases body in finally and fails result with IggyMalformedResponseException.
        ByteBuf malformedBody = Unpooled.directBuffer(4).writeByte(1);
        CompletableFuture<List<ReaderTransport.DecodedSection>> malformedResult = new CompletableFuture<>();
        FetchMessages.dispatchDecodedReply(
                null, new byte[0], state, Runnable::run, malformedResult, malformedBody, null, false);
        assertThat(malformedBody.refCnt()).isZero();
        assertThat(malformedResult).isCompletedExceptionally();
        assertThatThrownBy(malformedResult::join).hasCauseInstanceOf(IggyMalformedResponseException.class);
    }

    @Test
    void shouldNotReleasePooledBatchBeforeSendResolvedFinishesOnCallerCancel() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        CompletableFuture<Void> routeRequested = new CompletableFuture<>();
        CompletableFuture<Void> releaseRoute = new CompletableFuture<>();
        try (ServerSocket serverSocket = new ServerSocket(0, 4, loopback)) {
            int port = serverSocket.getLocalPort();
            CompletableFuture<Void> served = serve(serverSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(port));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    routeRequested.complete(null);
                    try {
                        releaseRoute.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    } catch (InterruptedException | ExecutionException | TimeoutException ignored) {
                        // Interrupted or timed out.
                    }
                    return Response.success(OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, port));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    return Response.committed(
                            AsyncIggyTcpClientTransientFailoverTest.committedOperation(OPERATION_SEND_MESSAGES),
                            1,
                            Unpooled.buffer().writeIntLE(0));
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .credentials("iggy", "iggy")
                    .requestTimeout(TIMEOUT)
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                client.login().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

                CompletableFuture<SendMessagesResponse> send = client.messages()
                        .sendMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Partitioning.balanced(),
                                List.of(Message.of("payload")));
                routeRequested.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(send.cancel(false)).isTrue();
                releaseRoute.complete(null);
                // Follow-up send confirms the client stays healthy and no IllegalReferenceCountException occurs.
                client.messages()
                        .sendMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Partitioning.balanced(),
                                List.of(Message.of("after-cancel")))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } finally {
                releaseRoute.complete(null);
                client.close().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            served.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
