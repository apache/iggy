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

import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.message.SendMessagesResponse;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientRawRequestTest.rawDeleteOffset;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientRawRequestTest.rawStoreOffset;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GROUP_SYNC_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.POLL_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.TRANSIENT_NOT_ACCEPTED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.emptyPoll;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.partitionRoute;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.poll;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.pollRoute;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncIggyTcpClientPartitionContextTest {
    private static final int OPERATION_SEND_MESSAGES = 160;
    private static final int OPERATION_STORE_CONSUMER_OFFSET = 161;
    private static final int OPERATION_DELETE_CONSUMER_OFFSET = 162;
    private static final int STORE_OFFSET_CODE = 121;
    private static final int DELETE_OFFSET_CODE = 122;
    private static final int GET_PARTITION_ROUTE_CODE = 105;
    private static final int GET_OFFSET_ROUTING_CODE = 105;
    private static final int HISTORY_UNAVAILABLE = 87;
    private static final int LIFECYCLE_BUSY = IggyErrorCode.LIFECYCLE_BUSY.getCode();
    private static final int PARTITION_NOT_OWNED = 5009;
    private static final int CONSUMER_OFFSET_NOT_FOUND = 3021;
    private static final int SHADOW_STREAM_READ_ONLY = IggyErrorCode.SHADOW_STREAM_READ_ONLY.getCode();
    private static final int ASSIGNED_PARTITION = 7;
    private static final int DEFERRED_PARAMETERS_BYTES = 2 * Long.BYTES + 2 * Integer.BYTES;
    // An offset write status of the fake primary: the write is stored.
    private static final int STORED = 0;
    private static final long ROUTE_INCARNATION = 1;
    private static final PartitionContext CALLER_CONTEXT =
            new PartitionContext(BigInteger.valueOf(41), BigInteger.valueOf(42), BigInteger.valueOf(43));
    private static final PartitionContext CALLER_CONTEXT_WITHOUT_INCARNATION =
            new PartitionContext(BigInteger.ZERO, BigInteger.valueOf(9), BigInteger.valueOf(100));

    @Test
    void shouldKeepCoordinatorWhenAPlainPollIsCanceledDuringContextDiscovery() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger polls = new AtomicInteger();
            CompletableFuture<Void> routing = new CompletableFuture<>();
            CompletableFuture<Void> releaseRoute = new CompletableFuture<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    routing.complete(null);
                    releaseRoute.join();
                    return Response.success(
                            OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, coordinatorSocket.getLocalPort()));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    polls.incrementAndGet();
                    return Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                CompletableFuture<PolledMessages> canceled = poll(client, Optional.of(0L), false);
                routing.get(5, TimeUnit.SECONDS);
                assertThat(canceled.cancel(false)).isTrue();
                releaseRoute.complete(null);
                poll(client, Optional.of(0L), false).get(5, TimeUnit.SECONDS);
                assertThat(polls).hasValue(1);
            } finally {
                releaseRoute.complete(null);
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    void shouldTryAnotherReadyReplicaWhenRouteDiscoveryIsRefused() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket oldLeaderSocket = new ServerSocket(0, 1, loopback);
                ServerSocket newLeaderSocket = new ServerSocket(0, 1, loopback)) {
            int oldPort = oldLeaderSocket.getLocalPort();
            int newPort = newLeaderSocket.getLocalPort();
            AtomicInteger denials = new AtomicInteger();
            AtomicInteger sends = new AtomicInteger();
            CompletableFuture<Void> oldLeader = serve(oldLeaderSocket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            clusterMetadata(oldPort, newPort, denials.get() > 0 ? newPort : oldPort));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return denials.incrementAndGet() == 1
                            ? Response.error(OPERATION_NON_REPLICATED, TRANSIENT_NOT_ACCEPTED)
                            : Response.success(OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, newPort));
                }
                throw new IllegalStateException("Unexpected request to old leader: " + request);
            });
            CompletableFuture<Void> newLeader = serve(newLeaderSocket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, clusterMetadata(oldPort, newPort, newPort));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(2));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, newPort));
                }
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    sends.incrementAndGet();
                    return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
                }
                throw new IllegalStateException("Unexpected request to new leader: " + request);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(oldPort)
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(10))
                    .build();
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                send(client).get(10, TimeUnit.SECONDS);
                assertThat(client.getConnectionInfo().port()).isEqualTo(oldPort);
                assertThat(denials).hasValue(1);
                assertThat(sends).hasValue(1);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            oldLeader.get(5, TimeUnit.SECONDS);
            newLeader.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldAskMetadataPrimaryWhenRecreatedTopicHitsLaggingCoordinator() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback);
                ServerSocket metadataLeaderSocket = new ServerSocket(0, 4, loopback)) {
            int coordinatorPort = coordinatorSocket.getLocalPort();
            int leaderPort = metadataLeaderSocket.getLocalPort();
            AtomicInteger currentLeaderPort = new AtomicInteger(coordinatorPort);
            AtomicLong currentIncarnation = new AtomicLong(1);
            List<Long> primarySentIncarnations = new CopyOnWriteArrayList<>();
            AtomicInteger coordinatorLookups = new AtomicInteger();
            AtomicInteger leaderLookups = new AtomicInteger();

            CompletableFuture<Void> coordinatorServed = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            clusterMetadata(coordinatorPort, leaderPort, currentLeaderPort.get()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    coordinatorLookups.incrementAndGet();
                    // Coordinator lags behind and still reports the old incarnation 1.
                    return Response.success(OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, leaderPort, 1));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            CompletableFuture<Void> leaderServed = serve(metadataLeaderSocket, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            clusterMetadata(coordinatorPort, leaderPort, currentLeaderPort.get()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    leaderLookups.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED, pollRoute(request, 1, 1, leaderPort, currentIncarnation.get()));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    primarySentIncarnations.add(request.incarnation());
                    return request.incarnation() == currentIncarnation.get()
                            ? Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER)
                            : Response.error(OPERATION_SEND_MESSAGES, HISTORY_UNAVAILABLE);
                }
                throw new IllegalStateException("Unexpected metadata leader request: " + request);
            });

            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);

                // First send warms the route with incarnation 1 while coordinator leads.
                send(client).get(5, TimeUnit.SECONDS);
                assertThat(primarySentIncarnations).containsExactly(1L);

                // Metadata leadership moves to the other node, which recreates the topic at incarnation 2.
                currentLeaderPort.set(leaderPort);
                client.findLeaderElsewhere(client.getConnectionInfo()).get(5, TimeUnit.SECONDS);
                currentIncarnation.set(2);

                // Send without caller context hits 87 for incarnation 1, must query metadata primary and store in 2.
                send(client).get(5, TimeUnit.SECONDS);
                assertThat(primarySentIncarnations).containsExactly(1L, 1L, 2L);
                assertThat(leaderLookups).hasValue(1);
                assertThat(coordinatorLookups).hasValue(1);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinatorServed.get(5, TimeUnit.SECONDS);
            leaderServed.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRefreshHistoryOnceAndReturnARepeatedRefusal() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicLong incarnation = new AtomicLong(1);
            AtomicLong discovered = new AtomicLong(1);
            AtomicInteger discoveries = new AtomicInteger();
            List<Long> sentIncarnations = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    discoveries.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED, partitionRoute(Unpooled.buffer(), discovered.get()));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    sentIncarnations.add(request.incarnation());
                    return request.incarnation() == incarnation.get()
                            ? Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER)
                            : Response.error(OPERATION_SEND_MESSAGES, HISTORY_UNAVAILABLE);
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                send(client).get(5, TimeUnit.SECONDS);
                send(client).get(5, TimeUnit.SECONDS);
                assertThat(discoveries).hasValue(1);

                incarnation.set(2);
                discovered.set(2);
                send(client).get(5, TimeUnit.SECONDS);
                assertThat(discoveries).hasValue(2);

                incarnation.set(3);
                assertServerError(send(client), HISTORY_UNAVAILABLE);
                assertThat(discoveries).hasValue(3);
                assertThat(sentIncarnations).containsExactly(1L, 1L, 1L, 2L, 2L, 2L);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldStoreAnOffsetWithTheCachedContextOrTheContextItWasPolledWith() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicLong incarnation = new AtomicLong(1);
            AtomicInteger discoveries = new AtomicInteger();
            List<Long> storedIncarnations = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_OFFSET_ROUTING_CODE, OPERATION_NON_REPLICATED)) {
                    discoveries.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), incarnation.get()));
                }
                if (request.operation() == OPERATION_STORE_CONSUMER_OFFSET) {
                    storedIncarnations.add(request.incarnation());
                    return request.incarnation() == incarnation.get()
                            ? Response.success(
                                    OPERATION_STORE_CONSUMER_OFFSET,
                                    Unpooled.buffer().writeIntLE(0))
                            : Response.error(OPERATION_STORE_CONSUMER_OFFSET, HISTORY_UNAVAILABLE);
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                storeOffset(client, 1).get(5, TimeUnit.SECONDS);
                storeOffset(client, 2).get(5, TimeUnit.SECONDS);
                assertThat(discoveries).hasValue(1);

                incarnation.set(2);
                assertServerError(storeOffset(client, 3), HISTORY_UNAVAILABLE);
                assertThat(discoveries).hasValue(1);
                storeOffset(client, 4).get(5, TimeUnit.SECONDS);
                assertThat(discoveries).hasValue(2);
                var polledBeforeTheChange = new PartitionContext(BigInteger.ONE, BigInteger.ZERO, BigInteger.ZERO);
                assertServerError(
                        client.consumerOffsets()
                                .storeConsumerOffset(
                                        StreamId.of(1L),
                                        TopicId.of(1L),
                                        0L,
                                        Consumer.of(7L),
                                        BigInteger.valueOf(5),
                                        polledBeforeTheChange),
                        HISTORY_UNAVAILABLE);
                assertThat(discoveries).hasValue(2);
                assertThat(storedIncarnations).containsExactly(1L, 1L, 1L, 2L, 1L);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldStampTheCallerPollContextOnEveryRetryInsteadOfADiscoveredOne() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger discoveries = new AtomicInteger();
            AtomicInteger polls = new AtomicInteger();
            List<PartitionContext> stamped = new CopyOnWriteArrayList<>();
            List<Long> requestIds = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    discoveries.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), ROUTE_INCARNATION));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    stamped.add(stampedContext(request));
                    requestIds.add(request.requestId());
                    // A refusal replays the same frame, a lifecycle refusal encodes a new one.
                    return switch (polls.incrementAndGet()) {
                        case 1 -> Response.error(OPERATION_NON_REPLICATED, TRANSIENT_NOT_ACCEPTED);
                        case 2 -> Response.error(OPERATION_NON_REPLICATED, LIFECYCLE_BUSY);
                        default -> Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                    };
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                pollPartition(client, PollingStrategy.next().withContext(CALLER_CONTEXT))
                        .get(5, TimeUnit.SECONDS);
                pollPartition(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);
                assertThat(stamped)
                        .containsExactly(
                                CALLER_CONTEXT, CALLER_CONTEXT, CALLER_CONTEXT, routeContext(ROUTE_INCARNATION));
                assertThat(discoveries).hasValue(2);
                assertThat(requestIds.get(1)).isEqualTo(requestIds.get(0));
                assertThat(requestIds.get(2)).isGreaterThan(requestIds.get(1));
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldDropTheCachedPollRouteWhenAPollWithACallerContextFails() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger discoveries = new AtomicInteger();
            List<PartitionContext> stamped = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    discoveries.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), ROUTE_INCARNATION));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    PartitionContext context = stampedContext(request);
                    stamped.add(context);
                    return context.equals(CALLER_CONTEXT)
                            ? Response.error(OPERATION_NON_REPLICATED, HISTORY_UNAVAILABLE)
                            : Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                pollPartition(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);
                assertServerError(
                        pollPartition(client, PollingStrategy.next().withContext(CALLER_CONTEXT)), HISTORY_UNAVAILABLE);
                pollPartition(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);

                assertThat(stamped)
                        .containsExactly(
                                routeContext(ROUTE_INCARNATION), CALLER_CONTEXT, routeContext(ROUTE_INCARNATION));
                assertThat(discoveries).hasValue(2);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    /**
     * A reroute keeps the context of the first attempt. The server refuses incarnation 0, so a context with incarnation
     * 0 takes the incarnation of the first route, and a context that is all zero takes the whole context of that route.
     */
    @ParameterizedTest
    @MethodSource("callerPollContexts")
    void shouldKeepTheCallerPollContextWhenAPrimaryPollIsRerouted(
            PartitionContext caller, PartitionContext sent, boolean deferred) throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback);
                ServerSocket primarySocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger routes = new AtomicInteger();
            AtomicInteger polls = new AtomicInteger();
            List<PartitionContext> stamped = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            clusterMetadata(
                                    coordinatorSocket.getLocalPort(),
                                    primarySocket.getLocalPort(),
                                    coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    // Every route reports a newer incarnation, so the reroute offers another context.
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, primarySocket.getLocalPort(), routes.incrementAndGet()));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            CompletableFuture<Void> primary = serve(primarySocket, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)
                        || request.is(CommandCode.Messages.POLL_DEFERRED.getValue(), OPERATION_NON_REPLICATED)) {
                    stamped.add(stampedContext(request));
                    return polls.incrementAndGet() == 1
                            ? Response.error(OPERATION_NON_REPLICATED, TRANSIENT_NOT_ACCEPTED)
                            : Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                }
                throw new IllegalStateException("Unexpected primary request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                PollingStrategy strategy = PollingStrategy.next().withContext(caller);
                (deferred ? pollPartitionDeferred(client, strategy) : pollPartition(client, strategy))
                        .get(5, TimeUnit.SECONDS);
                assertThat(routes).hasValue(2);
                pollPartition(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);
                assertThat(routes).hasValue(2);
                assertThat(stamped).containsExactly(sent, sent, routeContext(2));
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
            primary.get(5, TimeUnit.SECONDS);
        }
    }

    static List<Arguments> callerPollContexts() {
        PartitionContext filled = new PartitionContext(
                routeContext(1).incarnation(),
                CALLER_CONTEXT_WITHOUT_INCARNATION.ownerGeneration(),
                CALLER_CONTEXT_WITHOUT_INCARNATION.metadataOp());
        return List.of(
                Arguments.of(CALLER_CONTEXT, CALLER_CONTEXT, false),
                Arguments.of(PartitionContext.EMPTY, routeContext(1), false),
                Arguments.of(CALLER_CONTEXT_WITHOUT_INCARNATION, filled, false),
                Arguments.of(CALLER_CONTEXT_WITHOUT_INCARNATION, filled, true));
    }

    @Test
    void shouldReturnPartitionNotOwnedWithoutRetryingAGroupPoll() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger syncs = new AtomicInteger();
            AtomicInteger polls = new AtomicInteger();
            List<PartitionContext> stamped = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GROUP_SYNC_CODE, OPERATION_NON_REPLICATED)) {
                    syncs.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            Unpooled.buffer().writeLongLE(1).writeIntLE(1).writeIntLE(0));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), ROUTE_INCARNATION));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    stamped.add(stampedContext(request));
                    return polls.incrementAndGet() <= 2
                            ? Response.error(OPERATION_NON_REPLICATED, PARTITION_NOT_OWNED)
                            : Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertServerError(
                        pollGroup(client, PollingStrategy.next().withContext(CALLER_CONTEXT)), PARTITION_NOT_OWNED);
                assertThat(polls).hasValue(1);
                assertServerError(pollGroup(client, PollingStrategy.next()), PARTITION_NOT_OWNED);
                assertThat(polls).hasValue(2);
                pollGroup(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);
                assertThat(polls).hasValue(3);
                assertThat(syncs).hasValue(3);
                assertThat(stamped)
                        .containsExactly(
                                CALLER_CONTEXT, routeContext(ROUTE_INCARNATION), routeContext(ROUTE_INCARNATION));
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldReturnShadowStreamReadOnlyWithoutRetryingASend() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger sends = new AtomicInteger();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, partitionRoute(Unpooled.buffer(), ROUTE_INCARNATION));
                }
                if (request.operation() == OPERATION_SEND_MESSAGES) {
                    sends.incrementAndGet();
                    return Response.error(OPERATION_SEND_MESSAGES, SHADOW_STREAM_READ_ONLY);
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertServerError(send(client), SHADOW_STREAM_READ_ONLY);
                assertThat(sends).hasValue(1);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = IggyErrorCode.class,
            names = {"TRANSIENT_NOT_ACCEPTED", "NOT_PRIMARY", "DEFERRED_POLL_CAPACITY_EXCEEDED"})
    void shouldReduceDeferredRetryBudgetsWithoutChangingIdentity(IggyErrorCode refusal) throws Exception {
        for (boolean progress : new boolean[] {false, true}) {
            InetAddress loopback = InetAddress.getLoopbackAddress();
            try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
                AtomicInteger routes = new AtomicInteger();
                List<Request> polls = new CopyOnWriteArrayList<>();
                CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                    if (request.operation() == OPERATION_REGISTER) {
                        return Response.success(OPERATION_REGISTER, registerBody(1));
                    }
                    if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                        return Response.success(
                                OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                    }
                    if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                        routes.incrementAndGet();
                        return Response.success(
                                OPERATION_NON_REPLICATED,
                                pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), ROUTE_INCARNATION)
                                        .setIntLE(2 * Long.BYTES, routes.get() - 1));
                    }
                    if (request.is(CommandCode.Messages.POLL_DEFERRED.getValue(), OPERATION_NON_REPLICATED)) {
                        polls.add(request);
                        return polls.size() == 1
                                ? Response.error(OPERATION_NON_REPLICATED, refusal.getCode())
                                : Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                    }
                    throw new IllegalStateException("Unexpected coordinator request: " + request);
                });
                AsyncIggyTcpClient client = client(coordinatorSocket);
                var options = DeferredPollOptions.defaults();
                try {
                    client.connect().get(5, TimeUnit.SECONDS);
                    client.login().get(5, TimeUnit.SECONDS);
                    client.messages()
                            .pollMessagesDeferred(
                                    StreamId.of(1L),
                                    TopicId.of(1L),
                                    Optional.of(0L),
                                    Consumer.of(7L),
                                    PollingStrategy.offset(BigInteger.ZERO),
                                    1L,
                                    progress,
                                    options)
                            .get(5, TimeUnit.SECONDS);
                    assertThat(polls).hasSize(2);
                    Request first = polls.get(0);
                    Request second = polls.get(1);
                    assertThat(second.requestId()).isEqualTo(first.requestId());
                    assertThat(second.clientLow()).isEqualTo(first.clientLow());
                    assertThat(second.clientHigh()).isEqualTo(first.clientHigh());
                    assertThat(stampedContext(second)).isEqualTo(stampedContext(first));
                    ByteBuffer firstBody = ByteBuffer.wrap(first.body()).order(ByteOrder.LITTLE_ENDIAN);
                    ByteBuffer secondBody = ByteBuffer.wrap(second.body()).order(ByteOrder.LITTLE_ENDIAN);
                    long firstWait = firstBody.getLong(firstBody.limit() - DEFERRED_PARAMETERS_BYTES);
                    long secondWait = secondBody.getLong(secondBody.limit() - DEFERRED_PARAMETERS_BYTES);
                    long firstBudget = firstBody.getLong(firstBody.limit() - Long.BYTES);
                    long secondBudget = secondBody.getLong(secondBody.limit() - Long.BYTES);
                    assertThat(secondWait).isLessThan(firstWait);
                    assertThat(secondBudget).isLessThan(firstBudget);
                    assertThat(secondBudget - secondWait)
                            .isEqualTo(options.requestTimeoutMicros() - options.maxWaitMicros());
                    assertThat(routes).hasValue(refusal == IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED ? 1 : 2);
                } finally {
                    client.close().get(5, TimeUnit.SECONDS);
                }
                coordinator.get(5, TimeUnit.SECONDS);
            }
        }
    }

    /** A 106 names one partition, so the client refuses a deferred group poll without one, as the server would. */
    @Test
    void shouldRefuseADeferredGroupPollWithoutAPartitionBeforeSendingIt() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);

                assertThatThrownBy(() -> client.messages()
                                .pollMessagesDeferred(
                                        StreamId.of(1L),
                                        TopicId.of(1L),
                                        Optional.empty(),
                                        Consumer.group(ConsumerId.of(7L)),
                                        PollingStrategy.next(),
                                        1L,
                                        false,
                                        DeferredPollOptions.defaults()))
                        .isInstanceOfSatisfying(IggyValidationException.class, error -> {
                            assertThat(error.getRawErrorCode()).isEqualTo(IggyErrorCode.INVALID_COMMAND.getCode());
                            assertThat(error.getMessage()).contains("partition reader");
                        });
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldSyncAnEmptyGroupAssignmentAgainOnTheNextPoll() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger syncs = new AtomicInteger();
            AtomicInteger polls = new AtomicInteger();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED, singleNodeMetadata(coordinatorSocket.getLocalPort()));
                }
                if (request.is(GROUP_SYNC_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            syncs.incrementAndGet() == 1
                                    ? Unpooled.buffer().writeLongLE(1).writeIntLE(0)
                                    : Unpooled.buffer()
                                            .writeLongLE(1)
                                            .writeIntLE(1)
                                            .writeIntLE(ASSIGNED_PARTITION));
                }
                if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            pollRoute(request, 1, 1, coordinatorSocket.getLocalPort(), ROUTE_INCARNATION));
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    polls.incrementAndGet();
                    return Response.success(OPERATION_NON_REPLICATED, emptyPoll(ASSIGNED_PARTITION));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                pollGroup(client, PollingStrategy.next()).get(5, TimeUnit.SECONDS);
                assertThat(polls).hasValue(0);
                assertThat(pollGroup(client, PollingStrategy.next())
                                .get(5, TimeUnit.SECONDS)
                                .partitionId())
                        .isEqualTo(ASSIGNED_PARTITION);
                assertThat(syncs).hasValue(2);
                assertThat(polls).hasValue(1);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldStoreOffsetsOnThePrimaryAndRouteAgainAfterARefusal() throws Exception {
        for (int refusal : new int[] {HISTORY_UNAVAILABLE, PARTITION_NOT_OWNED}) {
            try (OffsetCluster cluster = new OffsetCluster(1, STORED, refusal, STORED)) {
                AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
                try {
                    client.connect().get(5, TimeUnit.SECONDS);
                    client.login().get(5, TimeUnit.SECONDS);
                    storeOffset(client, 1).get(5, TimeUnit.SECONDS);
                    assertServerError(storeOffset(client, 2), refusal);
                    storeOffset(client, 3).get(5, TimeUnit.SECONDS);
                } finally {
                    client.close().get(5, TimeUnit.SECONDS);
                }
                cluster.awaitServed();
                assertThat(cluster.coordinatorWrites).isEmpty();
                assertThat(cluster.routings).hasSize(refusal == HISTORY_UNAVAILABLE ? 2 : 1);
                assertThat(cluster.primaryWrites)
                        .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                        .containsExactly(
                                routeContext(1), routeContext(1), routeContext(refusal == HISTORY_UNAVAILABLE ? 2 : 1));
                assertThat(cluster.binds).extracting(Request::connection).containsOnly(0);
                assertThat(cluster.routings)
                        .allSatisfy(routing -> assertThat(routing.body())
                                .isEqualTo(new byte[] {1, 4, 1, 0, 0, 0, 1, 4, 1, 0, 0, 0, 0, 0, 0, 0}));
            }
        }
    }

    @Test
    void shouldRetryPrimaryLifecycleRefusalsWithANewIdAndTheCapturedContext() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, LIFECYCLE_BUSY, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                storeOffset(client, 1, CALLER_CONTEXT).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.primaryWrites)
                    .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                    .containsExactly(CALLER_CONTEXT, CALLER_CONTEXT);
            assertThat(cluster.primaryWrites.get(1).requestId())
                    .isGreaterThan(cluster.primaryWrites.get(0).requestId());
            assertThat(cluster.routings).hasSize(1);
        }
    }

    @Test
    void shouldRetainAfterAnUnprovedLifecycleRefusalAndResolveTheSameRequest() throws Exception {
        try (OffsetCluster cluster =
                new OffsetCluster(1, AsyncTcpConnection.TRANSIENT_NOT_COMMITTED, LIFECYCLE_BUSY, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertThatThrownBy(() -> storeOffset(client, 1, CALLER_CONTEXT).join())
                        .hasCauseInstanceOf(IggyOperationException.class);
                assertThat(cluster.primaryWrites).hasSize(2);
                client.resolveOperation(cluster.primaryWrites.get(0).requestId(), Duration.ofSeconds(2))
                        .get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.primaryWrites)
                    .hasSize(3)
                    .extracting(Request::requestId)
                    .containsOnly(cluster.primaryWrites.get(0).requestId());
            assertThat(cluster.primaryWrites).extracting(Request::connection).containsOnly(0);
            assertThat(cluster.routings).hasSize(1);
        }
    }

    @Test
    void shouldKeepTheCallerOffsetContextWhenAPrimaryStoreIsRerouted() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, TRANSIENT_NOT_ACCEPTED, STORED, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                storeOffset(client, 1, CALLER_CONTEXT).get(5, TimeUnit.SECONDS);
                assertThat(cluster.routings).hasSize(2);
                storeOffset(client, 2).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.routings).hasSize(2);
            // Every route reports a newer incarnation, so the reroute offers another context.
            assertThat(cluster.primaryWrites)
                    .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                    .containsExactly(CALLER_CONTEXT, CALLER_CONTEXT, routeContext(2));
        }
    }

    /**
     * The server refuses an offset write that names incarnation 0. So a caller context without one takes the
     * incarnation of the route once and keeps its owner and op, and the attempt after a reroute names the same history.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldFillTheRouteIncarnationOfAnOffsetWriteContextWithoutOneOnce(boolean delete) throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, TRANSIENT_NOT_ACCEPTED, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                CompletableFuture<Void> write = delete
                        ? ((ConsumerOffsetsTcpClient) client.consumerOffsets())
                                .deleteConsumerOffset(
                                        StreamId.of(1L),
                                        TopicId.of(1L),
                                        0L,
                                        Consumer.of(7L),
                                        CALLER_CONTEXT_WITHOUT_INCARNATION)
                        : storeOffset(client, 1, CALLER_CONTEXT_WITHOUT_INCARNATION);
                write.get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.routings).hasSize(2);
            PartitionContext filled = new PartitionContext(
                    BigInteger.valueOf(ROUTE_INCARNATION),
                    CALLER_CONTEXT_WITHOUT_INCARNATION.ownerGeneration(),
                    CALLER_CONTEXT_WITHOUT_INCARNATION.metadataOp());
            assertThat(cluster.primaryWrites)
                    .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                    .containsExactly(filled, filled);
        }
    }

    @Test
    void shouldNumberPrimaryOffsetWritesFromTheCoordinatorSession() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, HISTORY_UNAVAILABLE, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                send(client).get(5, TimeUnit.SECONDS);
                assertServerError(storeOffset(client, 1), HISTORY_UNAVAILABLE);
                storeOffset(client, 2).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            // The partition deduplicates by client and request id, whichever connection carries them.
            long sent = cluster.primarySends.get(0).requestId();
            assertThat(cluster.coordinatorWrites).isEmpty();
            assertThat(cluster.primaryWrites).extracting(Request::connection).containsOnly(0);
            assertThat(cluster.primaryWrites)
                    .extracting(Request::requestId)
                    .isSorted()
                    .doesNotHaveDuplicates();
            assertThat(cluster.primaryWrites.get(0).requestId()).isGreaterThan(sent);
        }
    }

    @Test
    void shouldReturnALifecycleRefusalOfAnOffsetRouteWithoutRetryingIt() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, STORED)) {
            cluster.refuseFirstRoute(LIFECYCLE_BUSY);
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertServerError(storeOffset(client, 1), LIFECYCLE_BUSY);
                assertThat(cluster.routings).hasSize(1);
                storeOffset(client, 2).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.routings).hasSize(2);
            assertThat(cluster.primaryWrites).hasSize(1);
        }
    }

    @Test
    void shouldSendRawOffsetWritesOfAClusterToThePrimary() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, STORED, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                client.sendBinaryRequest(STORE_OFFSET_CODE, rawStoreOffset()).get(5, TimeUnit.SECONDS);
                client.sendBinaryRequest(DELETE_OFFSET_CODE, rawDeleteOffset()).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            assertThat(cluster.coordinatorWrites).isEmpty();
            cluster.awaitServed();
            assertThat(cluster.routings)
                    .singleElement()
                    .satisfies(routing -> assertThat(routing.body())
                            .isEqualTo(ByteBufUtil.getBytes(Unpooled.buffer()
                                    .writeByte(1)
                                    .writeByte(4)
                                    .writeIntLE(1)
                                    .writeByte(1)
                                    .writeByte(4)
                                    .writeIntLE(2)
                                    .writeIntLE(0))));
            assertThat(cluster.primaryWrites)
                    .extracting(Request::operation)
                    .containsExactly(OPERATION_STORE_CONSUMER_OFFSET, OPERATION_DELETE_CONSUMER_OFFSET);
            assertThat(cluster.primaryWrites)
                    .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                    .containsOnly(routeContext(1));
        }
    }

    /** A reader deletes with the context it captured, and a checkpoint with the context of the poll it came from. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldDeleteAnOffsetWithTheContextOfItsCaller(boolean fromCheckpoint) throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, STORED)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                deleteOffset(client, fromCheckpoint).get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.primaryWrites)
                    .extracting(Request::operation)
                    .containsExactly(OPERATION_DELETE_CONSUMER_OFFSET);
            assertThat(cluster.primaryWrites)
                    .extracting(AsyncIggyTcpClientPartitionContextTest::stampedContext)
                    .containsExactly(CALLER_CONTEXT);
        }
    }

    @Test
    void shouldReportTheDeleteOfAMissingOffsetAsConsumerOffsetNotFound() throws Exception {
        try (OffsetCluster cluster = new OffsetCluster(1, CONSUMER_OFFSET_NOT_FOUND)) {
            AsyncIggyTcpClient client = client(cluster.coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertThatThrownBy(() -> client.consumerOffsets()
                                .deleteConsumerOffset(StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(7L))
                                .get(5, TimeUnit.SECONDS))
                        .rootCause()
                        .isInstanceOfSatisfying(IggyServerException.class, error -> {
                            assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.CONSUMER_OFFSET_NOT_FOUND);
                            assertThat(error.getRawErrorCode()).isEqualTo(CONSUMER_OFFSET_NOT_FOUND);
                        });
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            cluster.awaitServed();
            assertThat(cluster.primaryWrites).hasSize(1);
        }
    }

    private static CompletableFuture<Void> deleteOffset(AsyncIggyTcpClient client, boolean fromCheckpoint) {
        if (!fromCheckpoint) {
            return ((ConsumerOffsetsTcpClient) client.consumerOffsets())
                    .deleteConsumerOffset(StreamId.of(1L), TopicId.of(1L), 0L, Consumer.of(7L), CALLER_CONTEXT);
        }
        Checkpoint checkpoint = new PolledMessages(
                        0L, BigInteger.ZERO, 1L, List.of(Message.of("polled")), CALLER_CONTEXT)
                .checkpoint()
                .orElseThrow();
        return client.consumerOffsets()
                .deleteConsumerPosition(StreamId.of(1L), TopicId.of(1L), Consumer.of(7L), checkpoint);
    }

    private static CompletableFuture<PolledMessages> pollPartition(
            AsyncIggyTcpClient client, PollingStrategy strategy) {
        return client.messages()
                .pollMessages(StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(7L), strategy, 1L, false);
    }

    private static CompletableFuture<PolledMessages> pollPartitionDeferred(
            AsyncIggyTcpClient client, PollingStrategy strategy) {
        return client.messages()
                .pollMessagesDeferred(
                        StreamId.of(1L),
                        TopicId.of(1L),
                        Optional.of(0L),
                        Consumer.of(7L),
                        strategy,
                        1L,
                        false,
                        DeferredPollOptions.defaults());
    }

    private static CompletableFuture<PolledMessages> pollGroup(AsyncIggyTcpClient client, PollingStrategy strategy) {
        return client.messages()
                .pollMessages(
                        StreamId.of(1L),
                        TopicId.of(1L),
                        Optional.empty(),
                        Consumer.group(ConsumerId.of(7L)),
                        strategy,
                        1L,
                        false);
    }

    private static PartitionContext stampedContext(Request request) {
        return new PartitionContext(
                BigInteger.valueOf(request.incarnation()),
                BigInteger.valueOf(request.ownerGeneration()),
                BigInteger.valueOf(request.metadataOp()));
    }

    private static PartitionContext routeContext(long incarnation) {
        return new PartitionContext(BigInteger.valueOf(incarnation), BigInteger.ZERO, BigInteger.ONE);
    }

    private static CompletableFuture<SendMessagesResponse> send(AsyncIggyTcpClient client) {
        return client.messages()
                .sendMessages(StreamId.of(1L), TopicId.of(1L), Partitioning.partitionId(0L), List.of(Message.of("m")));
    }

    private static CompletableFuture<Void> storeOffset(AsyncIggyTcpClient client, long offset) {
        return client.consumerOffsets()
                .storeConsumerOffset(
                        StreamId.of(1L), TopicId.of(1L), Optional.of(0L), Consumer.of(7L), BigInteger.valueOf(offset));
    }

    private static CompletableFuture<Void> storeOffset(
            AsyncIggyTcpClient client, long offset, PartitionContext context) {
        return client.consumerOffsets()
                .storeConsumerOffset(
                        StreamId.of(1L), TopicId.of(1L), 0L, Consumer.of(7L), BigInteger.valueOf(offset), context);
    }

    private static Response stored(int operation) {
        return Response.success(operation, Unpooled.buffer().writeIntLE(0));
    }

    private static boolean isOffsetWrite(Request request) {
        return request.operation() == OPERATION_STORE_CONSUMER_OFFSET
                || request.operation() == OPERATION_DELETE_CONSUMER_OFFSET;
    }

    /**
     * A coordinator that routes offset writes to a primary, each route reporting a newer
     * incarnation, and a primary that answers its offset writes with the given statuses.
     */
    private static final class OffsetCluster implements AutoCloseable {
        private final ServerSocket coordinatorSocket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
        private final ServerSocket primarySocket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
        private final List<Request> routings = new CopyOnWriteArrayList<>();
        private final List<Request> coordinatorWrites = new CopyOnWriteArrayList<>();
        private final List<Request> primaryWrites = new CopyOnWriteArrayList<>();
        private final List<Request> primarySends = new CopyOnWriteArrayList<>();
        private final List<Request> binds = new CopyOnWriteArrayList<>();
        private final int[] writeStatuses;
        private final CompletableFuture<Void> coordinator;
        private final CompletableFuture<Void> primary;
        private volatile int firstRouteRefusal = STORED;

        /** @param dataConnections how many connections the primary serves before it stops */
        OffsetCluster(int dataConnections, int... writeStatuses) throws IOException {
            this.writeStatuses = writeStatuses;
            coordinator = serve(coordinatorSocket, this::coordinate);
            primary = serve(primarySocket, dataConnections, this::answerOnPrimary);
        }

        void refuseFirstRoute(int status) {
            firstRouteRefusal = status;
        }

        void awaitServed() throws Exception {
            coordinator.get(5, TimeUnit.SECONDS);
            primary.get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws IOException {
            coordinatorSocket.close();
            primarySocket.close();
        }

        private Response coordinate(Request request) {
            if (request.operation() == OPERATION_REGISTER) {
                return Response.success(OPERATION_REGISTER, registerBody(1));
            }
            if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                return Response.success(
                        OPERATION_NON_REPLICATED,
                        clusterMetadata(
                                coordinatorSocket.getLocalPort(),
                                primarySocket.getLocalPort(),
                                coordinatorSocket.getLocalPort()));
            }
            if (request.is(GET_OFFSET_ROUTING_CODE, OPERATION_NON_REPLICATED)) {
                routings.add(request);
                return routings.size() == 1 && firstRouteRefusal != STORED
                        ? Response.error(OPERATION_NON_REPLICATED, firstRouteRefusal)
                        : Response.success(
                                OPERATION_NON_REPLICATED,
                                pollRoute(request, 1, 1, primarySocket.getLocalPort(), routings.size()));
            }
            if (request.operation() == OPERATION_SEND_MESSAGES) {
                coordinatorWrites.add(request);
                return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
            }
            if (isOffsetWrite(request)) {
                coordinatorWrites.add(request);
                return stored(request.operation());
            }
            throw new IllegalStateException("Unexpected coordinator request: " + request);
        }

        private Response answerOnPrimary(Request request) {
            if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                binds.add(request);
                return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
            }
            if (request.operation() == OPERATION_SEND_MESSAGES) {
                primarySends.add(request);
                return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
            }
            if (!isOffsetWrite(request) || primaryWrites.size() == writeStatuses.length) {
                throw new IllegalStateException("Unexpected primary request: " + request);
            }
            int status = writeStatuses[primaryWrites.size()];
            primaryWrites.add(request);
            return status == STORED ? stored(request.operation()) : Response.error(request.operation(), status);
        }
    }
}
