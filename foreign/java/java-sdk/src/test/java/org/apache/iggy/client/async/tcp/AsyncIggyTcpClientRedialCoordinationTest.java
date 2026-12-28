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
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientEndpointFailoverTest.MockNode;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.config.RetryPolicy;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.threeNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncIggyTcpClientRedialCoordinationTest {
    private static final int PING_CODE = CommandCode.System.PING.getValue();
    private static final int BIND_SESSION_CODE = CommandCode.System.BIND_SESSION.getValue();
    private static final int GET_STATS_CODE = CommandCode.System.GET_STATS.getValue();
    private static final int ROUTE_CODE = CommandCode.Messages.GET_PARTITION_ROUTE.getValue();
    private static final int POLL_CODE = CommandCode.Messages.POLL.getValue();
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Test
    void shouldKeepMainConnectionOpenWhenOneNodeHostnameClusterGrowsToThreeNodes() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket node1Socket = new ServerSocket(0, 8, loopback);
                ServerSocket node2Socket = new ServerSocket(0, 8, loopback);
                ServerSocket node3Socket = new ServerSocket(0, 8, loopback)) {
            int port1 = node1Socket.getLocalPort();
            int port2 = node2Socket.getLocalPort();
            int port3 = node3Socket.getLocalPort();
            AtomicBoolean expanded = new AtomicBoolean(false);
            AsyncIggyTcpClientEndpointFailoverTest.RequestHandler handler = request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    ByteBuf metadata =
                            expanded.get() ? threeNodeMetadata(port1, port2, port3, port1) : singleNodeMetadata(port1);
                    return Response.success(OPERATION_NON_REPLICATED, metadata);
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, routeBody(0, 1));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, emptyPollBody());
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            };
            MockNode node1 = MockNode.serve(node1Socket, handler);
            MockNode node2 = MockNode.serve(node2Socket, handler);
            MockNode node3 = MockNode.serve(node3Socket, handler);
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host("localhost")
                    .port(port1)
                    .requestTimeout(Duration.ofSeconds(2))
                    .heartbeatInterval(Duration.ofSeconds(5))
                    .retryPolicy(RetryPolicy.fixedDelay(4, Duration.ofMillis(50)))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.users().login("iggy", "iggy").get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // First poll populates the single-node slot under configured "localhost".
                client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Optional.of(0L),
                                Consumer.of(1L),
                                PollingStrategy.offset(java.math.BigInteger.ZERO),
                                10L,
                                false)
                        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // Poll a second partition after the cluster grows to three nodes.
                expanded.set(true);
                client.system().getClusterMetadata().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Optional.of(1L),
                                Consumer.of(1L),
                                PollingStrategy.offset(java.math.BigInteger.ZERO),
                                10L,
                                false)
                        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // Trigger topology observation explicitly via another metadata/leader check on the main link.
                client.findLeaderElsewhere(client.getConnectionInfo()).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // A later request on the main connection must succeed without "Connection pool is closed".
                byte[] stats = client.sendBinaryRequest(GET_STATS_CODE, new byte[0])
                        .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(stats).isNotNull();
                byte[] ping =
                        client.sendBinaryRequest(PING_CODE, new byte[0]).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(ping).isNotNull();
            } finally {
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node1.close();
                node2.close();
                node3.close();
            }
        }
    }

    @Test
    void shouldNotReplaceConnectionWhenDisconnectConnectAndSlowLoginRunDuringRedialPause() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket nodeSocket = new ServerSocket(0, 8, loopback)) {
            int port = nodeSocket.getLocalPort();
            AtomicInteger registers = new AtomicInteger();
            CountDownLatch secondRegisterSeen = new CountDownLatch(1);
            CountDownLatch releaseSecondRegister = new CountDownLatch(1);
            AtomicBoolean dropNextPing = new AtomicBoolean(false);
            MockNode node = MockNode.serve(nodeSocket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(port));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    int count = registers.incrementAndGet();
                    if (count == 2) {
                        secondRegisterSeen.countDown();
                        awaitLatch(releaseSecondRegister);
                    }
                    return Response.success(OPERATION_REGISTER, registerBody(count));
                }
                if (request.is(PING_CODE, OPERATION_NON_REPLICATED) && dropNextPing.compareAndSet(true, false)) {
                    return Response.disconnect();
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            PausedRedial client = new PausedRedial(loopback.getHostAddress(), port);
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.users().login("iggy", "iggy").get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                dropNextPing.set(true);
                assertThatThrownBy(() -> client.sendBinaryRequest(PING_CODE, new byte[0])
                                .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isInstanceOf(Exception.class);
                client.scheduled.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                client.disconnect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                int dialsBeforeReconnect = node.dials.get();
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                CompletableFuture<?> slowLogin = client.users().login("iggy", "iggy");
                assertThat(secondRegisterSeen.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isTrue();

                client.resume.complete(null);
                releaseSecondRegister.countDown();

                slowLogin.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(node.dials.get())
                        .as("old burst must not open an extra connection")
                        .isEqualTo(dialsBeforeReconnect + 1);
                client.sendBinaryRequest(GET_STATS_CODE, new byte[0]).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } finally {
                releaseSecondRegister.countDown();
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node.close();
            }
        }
    }

    @Test
    void shouldNotLeaveUnsignedConnectionWhenLoginWaitsForMetadataDuringRedialBurst() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket followerSocket = new ServerSocket(0, 8, loopback);
                ServerSocket leaderSocket = new ServerSocket(0, 8, loopback)) {
            int followerPort = followerSocket.getLocalPort();
            int leaderPort = leaderSocket.getLocalPort();
            AtomicInteger registers = new AtomicInteger();
            AtomicBoolean holdMetadata = new AtomicBoolean(false);
            CountDownLatch metadataHeld = new CountDownLatch(1);
            CountDownLatch releaseMetadata = new CountDownLatch(1);
            AtomicBoolean dropNextPing = new AtomicBoolean(false);
            AsyncIggyTcpClientEndpointFailoverTest.RequestHandler handler = request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    if (holdMetadata.compareAndSet(true, false)) {
                        metadataHeld.countDown();
                        awaitLatch(releaseMetadata);
                    }
                    return Response.success(
                            OPERATION_NON_REPLICATED, clusterMetadata(followerPort, leaderPort, leaderPort));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(registers.incrementAndGet()));
                }
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(PING_CODE, OPERATION_NON_REPLICATED) && dropNextPing.compareAndSet(true, false)) {
                    return Response.disconnect();
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            };
            MockNode follower = MockNode.serve(followerSocket, handler);
            MockNode leader = MockNode.serve(leaderSocket, handler);
            PausedRedial client = new PausedRedial(loopback.getHostAddress(), followerPort);
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                // First drop a ping so a burst is waiting in its pause (only one endpoint known yet).
                dropNextPing.set(true);
                assertThatThrownBy(() -> client.sendBinaryRequest(PING_CODE, new byte[0])
                                .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isInstanceOf(Exception.class);
                client.scheduled.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // Start an explicit login whose metadata read is held while the burst timer fires.
                int dialsBeforeLogin = follower.dials.get();
                holdMetadata.set(true);
                CompletableFuture<?> login = client.users().login("iggy", "iggy");
                assertThat(metadataHeld.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isTrue();
                client.resume.complete(null);
                releaseMetadata.countDown();

                login.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(follower.dials.get())
                        .as("old burst must not dial follower after explicit login started")
                        .isLessThanOrEqualTo(dialsBeforeLogin + 1);
                client.sendBinaryRequest(GET_STATS_CODE, new byte[0]).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } finally {
                releaseMetadata.countDown();
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                follower.close();
                leader.close();
            }
        }
    }

    @Test
    void shouldNotSpinEventLoopWhenUnsignedConnectionAwaitsAuthForBoundSession() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, 4, loopback)) {
            MockNode node =
                    MockNode.serve(socket, request -> Response.success(request.operation(), Unpooled.EMPTY_BUFFER));
            ConsensusSession shared = new ConsensusSession();
            // Simulate another connection having already bound the shared session.
            var bindMethod = ConsensusSession.class.getDeclaredMethod("bind", long.class);
            bindMethod.setAccessible(true);
            bindMethod.invoke(shared, 42L);
            AsyncTcpConnection unsigned = new AsyncTcpConnection(
                    loopback.getHostAddress(),
                    socket.getLocalPort(),
                    false,
                    Optional.empty(),
                    new AsyncTcpConnection.TcpConnectionPoolConfig(),
                    Optional.empty(),
                    1,
                    Optional.of(Duration.ofSeconds(2)),
                    Optional.of(Duration.ofMillis(300)),
                    Duration.ofHours(1),
                    1024 * 1024,
                    null,
                    code -> {},
                    (src, err) -> {});
            unsigned.followSession(shared);
            unsigned.onHeartbeat(() -> {}, () -> true);
            try {
                unsigned.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                AsyncTcpConnection.TransientFailoverState state = new AsyncTcpConnection.TransientFailoverState();
                state.startIn(shared);
                long deadline = System.nanoTime() + Duration.ofMillis(250).toNanos();
                CompletableFuture<Void> awaited = unsigned.awaitAuthentication(deadline, state);

                unsigned.eventLoop().submit(() -> {}).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(awaited).isNotDone();
                assertThatThrownBy(() -> awaited.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                IggyServerException.class,
                                err -> assertThat(err.getRawErrorCode())
                                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode()));
            } finally {
                unsigned.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node.close();
            }
        }
    }

    @Test
    void shouldRestoreSessionOnRedialWhenConnectReplacesConnectionDuringLoginMetadata() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket nodeSocket = new ServerSocket(0, 8, loopback)) {
            int port = nodeSocket.getLocalPort();
            AtomicInteger registers = new AtomicInteger();
            AtomicBoolean holdFirstMetadata = new AtomicBoolean(true);
            CountDownLatch metadataHeld = new CountDownLatch(1);
            CountDownLatch releaseMetadata = new CountDownLatch(1);
            MockNode node = MockNode.serve(nodeSocket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    if (holdFirstMetadata.compareAndSet(true, false)) {
                        metadataHeld.countDown();
                        awaitLatch(releaseMetadata);
                    }
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(port));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(registers.incrementAndGet()));
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .requestTimeout(Duration.ofSeconds(2))
                    .heartbeatInterval(Duration.ofHours(1))
                    .retryPolicy(RetryPolicy.fixedDelay(4, Duration.ofMillis(50)))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                CompletableFuture<?> login = client.users().login("alice", "alice-password");
                assertThat(metadataHeld.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isTrue();

                // Second connect() replaces the connection with a fresh one whose SessionLogin is empty.
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                releaseMetadata.countDown();
                login.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // Force a redial to a third connection BEFORE any sign-in happens on the second connection,
                // so replay() calls conn3.followLogin(rememberedLogin.credentials) with conn2's empty SessionLogin.
                node.down();
                assertThatThrownBy(() -> client.sendBinaryRequest(PING_CODE, new byte[0])
                                .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isInstanceOf(Exception.class);
                node.up();
                AsyncIggyTcpClientEventLoopGroupTest.await(
                        () -> registers.get() >= 2, "redial sign-in on third connection", Duration.ofSeconds(4));

                // Drop the socket on conn3 so the next request opens a new channel and authenticates from
                // conn3's SessionLogin. With the empty remembered SessionLogin it fails with 40.
                node.dropConnections();
                AsyncIggyTcpClientEventLoopGroupTest.await(
                        () -> !client.hasOpenSignInLink(), "dropped channel observed", Duration.ofSeconds(3));
                client.sendBinaryRequest(GET_STATS_CODE, new byte[0]).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } finally {
                releaseMetadata.countDown();
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node.close();
            }
        }
    }

    @Test
    void shouldNotRegisterOldUserWhenAnotherUserLogsInDuringRefusedBind() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, 8, loopback)) {
            int port = socket.getLocalPort();
            AtomicInteger registers = new AtomicInteger();
            AtomicBoolean endSession = new AtomicBoolean();
            AtomicBoolean rejectAlice = new AtomicBoolean();
            List<String> signInsAfterBob = new CopyOnWriteArrayList<>();
            AtomicBoolean bobStarted = new AtomicBoolean();
            CompletableFuture<Void> releaseBinding = new CompletableFuture<>();
            MockNode node = MockNode.serve(socket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return endSession.compareAndSet(true, false)
                            ? Response.eviction(1)
                            : Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(port));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    String text = request.bodyAsText();
                    if (bobStarted.get()) {
                        signInsAfterBob.add(text);
                    }
                    if (rejectAlice.get() && text.contains("alice")) {
                        return Response.error(OPERATION_REGISTER, IggyErrorCode.INVALID_CREDENTIALS.getCode());
                    }
                    return Response.success(OPERATION_REGISTER, registerBody(registers.incrementAndGet()));
                }
                if (request.operation() == org.apache.iggy.client.async.tcp.vsr.VsrOperation.LOGOUT) {
                    return Response.success(
                            org.apache.iggy.client.async.tcp.vsr.VsrOperation.LOGOUT, Unpooled.EMPTY_BUFFER);
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .requestTimeout(Duration.ofSeconds(4))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.users().login("alice", "alice-password").get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                // Evict session so next call opens a channel and waits on BindSession.
                node.rejectBindings = true;
                node.bindingHold = releaseBinding;
                endSession.set(true);
                assertThatThrownBy(
                                () -> client.system().getClusterMetadata().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IggyServerException.class);
                int bindingsBefore = node.bindings.get();
                var waiting = client.system().getClusterMetadata();
                AsyncIggyTcpClientEventLoopGroupTest.await(
                        () -> node.bindings.get() > bindingsBefore, "held bind", TIMEOUT);

                // Start Bob's login while Alice's bind is held, then refuse Alice's bind and reject Alice.
                rejectAlice.set(true);
                bobStarted.set(true);
                CompletableFuture<?> bobLogin = client.users().login("bob", "bob-password");
                releaseBinding.complete(null);

                bobLogin.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThatThrownBy(() -> waiting.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .isInstanceOf(Exception.class);
                assertThat(signInsAfterBob)
                        .as("old user must not register once Bob's login started")
                        .noneMatch(text -> text.contains("alice"));
                client.sendBinaryRequest(GET_STATS_CODE, new byte[0]).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } finally {
                releaseBinding.complete(null);
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node.close();
            }
        }
    }

    @Test
    void shouldRejectAutoSignInReplayWhenReturnedUserIdDiffersFromOriginalLogin() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, 4, loopback)) {
            int port = socket.getLocalPort();
            AtomicInteger registers = new AtomicInteger();
            MockNode node = MockNode.serve(socket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(port));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    int attempt = registers.incrementAndGet();
                    int returnedUserId = attempt == 1 ? 1 : 99;
                    ByteBuf body = Unpooled.buffer()
                            .writeIntLE(0)
                            .writeIntLE(returnedUserId)
                            .writeLongLE(attempt)
                            .writeIntLE(12 << 10)
                            .writeByte(0);
                    return Response.success(OPERATION_REGISTER, body);
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .credentials("alice", "alice-password")
                    .requestTimeout(Duration.ofSeconds(3))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.login().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(client.hasRememberedLogin()).isTrue();

                // Drop connection and reject BindSession so automatic sign-in replays Register and gets userId 99.
                node.rejectBindings = true;
                node.dropConnections();

                assertThatThrownBy(
                                () -> client.system().getClusterMetadata().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                IggyServerException.class,
                                err -> assertThat(err.getRawErrorCode())
                                        .isEqualTo(IggyErrorCode.UNAUTHENTICATED.getCode()));
                AsyncIggyTcpClientEventLoopGroupTest.await(
                        () -> !client.hasRememberedLogin(),
                        "remembered login forgotten after userId mismatch",
                        TIMEOUT);
                assertThat(registers.get()).isGreaterThanOrEqualTo(2);
            } finally {
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                node.close();
            }
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static ByteBuf routeBody(int primaryReplica, long partitionsCount) {
        return Unpooled.buffer(25)
                .writeLongLE(1L)
                .writeLongLE(1L)
                .writeIntLE(1)
                .writeIntLE((int) partitionsCount)
                .writeByte(primaryReplica);
    }

    private static ByteBuf emptyPollBody() {
        return Unpooled.buffer(40)
                .writeIntLE(0)
                .writeLongLE(0L)
                .writeIntLE(0)
                .writeLongLE(1L)
                .writeLongLE(0L)
                .writeLongLE(1L);
    }

    private static final class PausedRedial extends AsyncIggyTcpClient {
        private final CompletableFuture<Void> scheduled = new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();

        PausedRedial(String host, int port) {
            super(host, port);
        }

        @Override
        CompletableFuture<Void> redialDelay(Duration delay) {
            scheduled.complete(null);
            return resume;
        }
    }
}
