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
import io.netty.channel.ChannelOption;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.AsyncClientIntegrationTest.clientChannels;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.CREATE_STREAM_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_CREATE_STREAM;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.POLL_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.threeNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A request that replays after a lost link is not routed, so it belongs on the metadata primary. The replay tries
 * the primary that the roster names before the next node in roster order.
 */
class AsyncIggyTcpClientLostLinkReplayTest {
    private static final int TEST_TIMEOUT_SECONDS = 5;
    private static final int BACKLOG = 4;
    private static final int MAX_REPLAY_ROUNDS = 100;
    private static final int PING_CODE = CommandCode.System.PING.getValue();

    @Test
    void shouldReplayALostMutationOnTheMetadataPrimaryBeforeTheNextRosterNode() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket lostSocket = new ServerSocket(0, BACKLOG, loopback);
                ServerSocket nextSocket = new ServerSocket(0, BACKLOG, loopback);
                ServerSocket primarySocket = new ServerSocket(0, BACKLOG, loopback)) {
            AtomicBoolean moved = new AtomicBoolean();
            List<Request> lostMutations = new CopyOnWriteArrayList<>();
            List<Request> nextMutations = new CopyOnWriteArrayList<>();
            List<Request> primaryMutations = new CopyOnWriteArrayList<>();
            Supplier<ByteBuf> roster = () -> threeNodeMetadata(
                    lostSocket.getLocalPort(),
                    nextSocket.getLocalPort(),
                    primarySocket.getLocalPort(),
                    moved.get() ? primarySocket.getLocalPort() : lostSocket.getLocalPort());
            CompletableFuture<Void> lost = serve(lostSocket, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, roster.get());
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    lostMutations.add(request);
                    return Response.disconnect();
                }
                throw new IllegalStateException("Unexpected request to the lost node: " + request);
            });
            CompletableFuture<Void> next = serve(nextSocket, request -> {
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    nextMutations.add(request);
                    return Response.error(OPERATION_CREATE_STREAM, AsyncTcpConnection.NOT_PRIMARY);
                }
                return answerDataSlot(request, roster);
            });
            CompletableFuture<Void> primary = serve(primarySocket, request -> {
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    primaryMutations.add(request);
                    return Response.success(
                            OPERATION_CREATE_STREAM, Unpooled.buffer().writeIntLE(0));
                }
                return answerDataSlot(request, roster);
            });
            AsyncIggyTcpClient client = client(lostSocket);
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                moved.set(true);
                assertThat(client.findLeaderElsewhere(client.getConnectionInfo())
                                .get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                        .map(ConnectionInfo::port)
                        .contains(primarySocket.getLocalPort());

                client.sendBinaryRequest(CREATE_STREAM_CODE, new byte[0]).get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                assertThat(lostMutations).hasSize(1);
                assertThat(nextMutations).as("replays on the next roster node").isEmpty();
                assertThat(primaryMutations)
                        .singleElement()
                        .extracting(Request::requestId)
                        .isEqualTo(lostMutations.get(0).requestId());
            } finally {
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            lost.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            next.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            primary.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldPaceRepeatedLostLinksUntilTheMutationDeadline() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, BACKLOG, InetAddress.getLoopbackAddress())) {
            List<Request> writes = new CopyOnWriteArrayList<>();
            var serving = serve(socket, MAX_REPLAY_ROUNDS * 2, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata(socket.getLocalPort()));
                }
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    writes.add(request);
                    return Response.disconnect();
                }
                throw new IllegalStateException("Unexpected request " + request);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(socket.getInetAddress().getHostAddress())
                    .port(socket.getLocalPort())
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(1))
                    .heartbeatInterval(Duration.ofHours(1))
                    .build();
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                AsyncIggyTcpClientTransientFailoverTest.assertServerError(
                        client.sendBinaryRequest(CREATE_STREAM_CODE, new byte[0]),
                        IggyErrorCode.OPERATION_UNCERTAIN.getCode());
                assertThat(writes).hasSizeGreaterThan(1);
                assertThat(writes.size())
                        .as("paced replays inside one deadline")
                        .isLessThan(MAX_REPLAY_ROUNDS);
                assertThat(writes)
                        .extracting(Request::requestId)
                        .containsOnly(writes.get(0).requestId());
            } finally {
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            assertThat(serving).isNotCompletedExceptionally();
        }
    }

    /**
     * The link of the client drops, and the next one drops during the bind that a mutation waits for. The mutation
     * sent nothing, so it waits for another link within its deadline and goes out there once, as in Rust.
     */
    @Test
    void shouldSendAnUnsentMutationOnTheNextLinkWhenItsLinkDropsDuringTheBind() throws Exception {
        // The link of the sign-in, the link whose bind drops and the link that carries the mutation.
        int links = 3;
        try (ServerSocket socket = new ServerSocket(0, links, InetAddress.getLoopbackAddress())) {
            AtomicInteger binds = new AtomicInteger();
            List<Request> writes = new CopyOnWriteArrayList<>();
            var serving = serve(socket, links, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    return binds.incrementAndGet() == 1
                            ? Response.disconnect()
                            : Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    writes.add(request);
                    return Response.success(
                            OPERATION_CREATE_STREAM, Unpooled.buffer().writeIntLE(0));
                }
                return answerSignIn(request, socket);
            });
            AsyncIggyTcpClient client = client(socket);
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                dropTheLink(client);

                client.sendBinaryRequest(CREATE_STREAM_CODE, new byte[0]).get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                assertThat(binds).hasValue(2);
                assertThat(writes).hasSize(1);
            } finally {
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            serving.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    /** No link opens after the link of the client drops, so a mutation that sent nothing ends with 58 at its deadline. */
    @Test
    void shouldEndAnUnsentMutationWith58WhenNoLinkOpensBeforeItsDeadline() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, BACKLOG, InetAddress.getLoopbackAddress())) {
            List<Request> writes = new CopyOnWriteArrayList<>();
            var serving = serve(socket, request -> {
                if (request.operation() == OPERATION_CREATE_STREAM) {
                    writes.add(request);
                    return Response.success(
                            OPERATION_CREATE_STREAM, Unpooled.buffer().writeIntLE(0));
                }
                return answerSignIn(request, socket);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(socket.getInetAddress().getHostAddress())
                    .port(socket.getLocalPort())
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(1))
                    .heartbeatInterval(Duration.ofHours(1))
                    .build();
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                dropTheLink(client);
                serving.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                socket.close();

                AsyncIggyTcpClientTransientFailoverTest.assertServerError(
                        client.sendBinaryRequest(CREATE_STREAM_CODE, new byte[0]),
                        IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode());
                assertThat(writes).isEmpty();
            } finally {
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    /** A frame whose write fails mid-flight never reached the server as a whole, so it ends with 58, not 14006. */
    @Test
    void shouldEndWith58InsteadOfUncertainWhenLargeWriteResetsMidFlight() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, BACKLOG, loopback)) {
            int port = socket.getLocalPort();
            CompletableFuture<Void> serverDone = CompletableFuture.runAsync(() -> {
                try (Socket clientSocket = socket.accept()) {
                    clientSocket.setReceiveBufferSize(4096);
                    InputStream in = clientSocket.getInputStream();
                    OutputStream out = clientSocket.getOutputStream();
                    // Serve REGISTER and GET_CLUSTER_METADATA, then read only the 256-byte header of CREATE_STREAM
                    // and hard-reset the TCP connection while the 16 MiB body is still being written.
                    while (true) {
                        byte[] header = in.readNBytes(256);
                        if (header.length < 256) {
                            return;
                        }
                        ByteBuffer hdr = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN);
                        int size = hdr.getInt(48);
                        long reqId = hdr.getLong(168);
                        int op = hdr.getInt(176);
                        if (op == OPERATION_CREATE_STREAM) {
                            clientSocket.setSoLinger(true, 0);
                            clientSocket.close();
                            socket.close();
                            return;
                        }
                        int bodyLen = size - 256;
                        if (bodyLen > 0) {
                            in.readNBytes(bodyLen);
                        }
                        ByteBuf replyBody = op == OPERATION_REGISTER
                                ? registerBody(1)
                                : AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata(port);
                        byte[] replyBytes = new byte[replyBody.readableBytes()];
                        replyBody.readBytes(replyBytes);
                        replyBody.release();
                        byte[] replyHeader = new byte[256];
                        ByteBuffer reply = ByteBuffer.wrap(replyHeader).order(ByteOrder.LITTLE_ENDIAN);
                        reply.putInt(48, 256 + replyBytes.length);
                        reply.put(60, (byte) 8);
                        reply.putLong(200, reqId);
                        reply.putInt(208, op);
                        reply.putInt(216, 0);
                        out.write(replyHeader);
                        out.write(replyBytes);
                        out.flush();
                    }
                } catch (IOException ignored) {
                    // Expected after socket close / reset.
                }
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(1))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                byte[] largePayload = new byte[16 * 1024 * 1024];
                AsyncIggyTcpClientTransientFailoverTest.assertServerError(
                        client.sendBinaryRequest(CREATE_STREAM_CODE, largePayload),
                        IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode());
                serverDone.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } finally {
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * When a peer stops reading and Netty's outbound buffer holds queued writes without draining, a committing read
     * queued while the channel is still writable must settle within ~2x requestTimeout without calling close(),
     * closing the wedged link with IggyConnectionException and leaving no retained OPERATION_UNCERTAIN ticket.
     */
    @Test
    void shouldSettleRequestsAndCloseWithinTimeoutWhenPeerFreezesWithFullOutboundBuffer() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        CompletableFuture<Void> freezePeer = new CompletableFuture<>();
        CompletableFuture<Void> releasePeer = new CompletableFuture<>();
        Duration requestTimeout = Duration.ofMillis(400);
        try (ServerSocket socket = new ServerSocket(0, BACKLOG, loopback)) {
            int port = socket.getLocalPort();
            CompletableFuture<Void> serverDone = startFreezingServer(socket, port, freezePeer, releasePeer);
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .credentials("iggy", "iggy")
                    .requestTimeout(requestTimeout)
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                var channel = clientChannels(client).get(0);
                assertThat(channel.config().setOption(ChannelOption.SO_SNDBUF, 4096))
                        .isTrue();
                // Warm route cache, then peer freezes and stops reading from socket.
                client.messages()
                        .pollMessages(
                                org.apache.iggy.identifier.StreamId.of(1L),
                                org.apache.iggy.identifier.TopicId.of(1L),
                                Optional.of(0L),
                                org.apache.iggy.consumergroup.Consumer.of(1L),
                                org.apache.iggy.message.PollingStrategy.offset(java.math.BigInteger.ZERO),
                                1L,
                                false)
                        .get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                freezePeer.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                // Queue pings to saturate the kernel TCP buffers while staying under Netty's 4 MiB high water mark so
                // the committing poll is queued in the outbound buffer rather than held at the writability gate.
                byte[] chunk = new byte[64 * 1024];
                List<CompletableFuture<?>> pings = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    pings.add(client.sendBinaryRequest(PING_CODE, chunk));
                }
                long pollStartNanos = System.nanoTime();
                CompletableFuture<?> committingPoll = client.messages()
                        .pollMessages(
                                org.apache.iggy.identifier.StreamId.of(1L),
                                org.apache.iggy.identifier.TopicId.of(1L),
                                Optional.of(0L),
                                org.apache.iggy.consumergroup.Consumer.of(1L),
                                org.apache.iggy.message.PollingStrategy.offset(java.math.BigInteger.ZERO),
                                1L,
                                true);

                var sibling = client.system().getClusterMetadata();

                // Do not call close(): the stalled write must settle on its own within ~2x requestTimeout.
                assertThatThrownBy(() -> committingPoll.get(requestTimeout.toMillis() * 3, TimeUnit.MILLISECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .satisfies(error -> {
                            assertThat(error.getCause()).isNotInstanceOf(IggyOperationException.class);
                            assertThat(error.getCause())
                                    .isInstanceOfAny(IggyTimeoutException.class, IggyConnectionException.class);
                        });
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - pollStartNanos);
                assertThat(elapsedMs).isLessThan(requestTimeout.toMillis() * 3);

                CompletableFuture.allOf(pings.toArray(CompletableFuture[]::new))
                        .handle((ignored, error) -> null)
                        .get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                long undone = pings.stream().filter(call -> !call.isDone()).count();
                assertThat(undone)
                        .as("every queued call must settle after stall close")
                        .isZero();
                assertThatThrownBy(() -> sibling.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                        .as("closing the wedged channel must fail the pending metadata request")
                        .hasCauseInstanceOf(IggyConnectionException.class);
                assertThat(channel.isOpen()).isFalse();
            } finally {
                releasePeer.complete(null);
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                serverDone.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    private static CompletableFuture<Void> startFreezingServer(
            ServerSocket socket, int port, CompletableFuture<Void> freezePeer, CompletableFuture<Void> releasePeer) {
        return CompletableFuture.runAsync(() -> {
            try (Socket clientSocket = socket.accept()) {
                clientSocket.setReceiveBufferSize(4096);
                InputStream in = clientSocket.getInputStream();
                OutputStream out = clientSocket.getOutputStream();
                while (!freezePeer.isDone()) {
                    byte[] header = in.readNBytes(256);
                    if (header.length < 256) {
                        return;
                    }
                    ByteBuffer hdr = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN);
                    int size = hdr.getInt(48);
                    long reqId = hdr.getLong(168);
                    int op = hdr.getInt(176);
                    int code = hdr.getInt(196);
                    int bodyLen = size - 256;
                    if (bodyLen > 0) {
                        in.readNBytes(bodyLen);
                    }
                    writeFreezingReply(out, port, reqId, op, code);
                    if (code == POLL_CODE) {
                        freezePeer.complete(null);
                        break;
                    }
                }
                releasePeer.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (IOException | InterruptedException | ExecutionException | TimeoutException ignored) {
                // Expected on socket shutdown.
            }
        });
    }

    private static void writeFreezingReply(OutputStream out, int port, long reqId, int op, int code)
            throws IOException {
        ByteBuf replyBody;
        if (op == OPERATION_REGISTER) {
            replyBody = registerBody(1);
        } else if (code == GET_CLUSTER_METADATA_CODE) {
            replyBody = AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata(port);
        } else if (code == GET_PARTITION_ROUTE_CODE) {
            replyBody = AsyncIggyTcpClientTransientFailoverTest.partitionRoute(Unpooled.buffer(), 1);
        } else if (code == POLL_CODE) {
            replyBody = AsyncIggyTcpClientTransientFailoverTest.emptyPoll(0);
        } else {
            replyBody = Unpooled.EMPTY_BUFFER;
        }
        byte[] replyBytes = new byte[replyBody.readableBytes()];
        replyBody.readBytes(replyBytes);
        replyBody.release();
        byte[] replyHeader = new byte[256];
        ByteBuffer reply = ByteBuffer.wrap(replyHeader).order(ByteOrder.LITTLE_ENDIAN);
        reply.putInt(48, 256 + replyBytes.length);
        reply.put(60, (byte) 8);
        reply.putLong(200, reqId);
        reply.putInt(208, op);
        reply.putInt(216, 0);
        out.write(replyHeader);
        out.write(replyBytes);
        out.flush();
    }

    @Test
    void shouldWaitForChannelWritabilityAndSucceedOnceOutboundBufferDrains() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        CompletableFuture<Void> pauseReading = new CompletableFuture<>();
        CompletableFuture<Void> resumeReading = new CompletableFuture<>();
        try (ServerSocket socket = new ServerSocket(0, BACKLOG, loopback)) {
            socket.setReceiveBufferSize(65536);
            int port = socket.getLocalPort();
            CompletableFuture<Void> serverDone = CompletableFuture.runAsync(() -> {
                try (Socket clientSocket = socket.accept()) {
                    InputStream in = clientSocket.getInputStream();
                    OutputStream out = clientSocket.getOutputStream();
                    while (true) {
                        byte[] header = in.readNBytes(256);
                        if (header.length < 256) {
                            return;
                        }
                        ByteBuffer hdr = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN);
                        int size = hdr.getInt(48);
                        long reqId = hdr.getLong(168);
                        int op = hdr.getInt(176);
                        int code = hdr.getInt(196);
                        int bodyLen = size - 256;
                        if (bodyLen > 0) {
                            in.readNBytes(bodyLen);
                        }
                        ByteBuf replyBody;
                        if (op == OPERATION_REGISTER) {
                            replyBody = registerBody(1);
                        } else if (code == GET_CLUSTER_METADATA_CODE) {
                            replyBody = AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata(port);
                        } else {
                            replyBody = Unpooled.EMPTY_BUFFER;
                        }
                        byte[] replyBytes = new byte[replyBody.readableBytes()];
                        replyBody.readBytes(replyBytes);
                        replyBody.release();
                        byte[] replyHeader = new byte[256];
                        ByteBuffer reply = ByteBuffer.wrap(replyHeader).order(ByteOrder.LITTLE_ENDIAN);
                        reply.putInt(48, 256 + replyBytes.length);
                        reply.put(60, (byte) 8);
                        reply.putLong(200, reqId);
                        reply.putInt(208, op);
                        reply.putInt(216, 0);
                        out.write(replyHeader);
                        out.write(replyBytes);
                        out.flush();
                        if (code == GET_CLUSTER_METADATA_CODE) {
                            pauseReading.complete(null);
                            resumeReading.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        }
                    }
                } catch (IOException | InterruptedException | ExecutionException | TimeoutException ignored) {
                    // Expected on socket shutdown.
                }
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(port)
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(5))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                client.login().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                pauseReading.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                // Push past the 4 MiB high water mark, then resume reading; every call must wait and succeed without
                // returning a synthetic 58.
                byte[] chunk = new byte[64 * 1024];
                List<CompletableFuture<byte[]>> pings = new ArrayList<>();
                for (int i = 0; i < 120; i++) {
                    pings.add(client.sendBinaryRequest(PING_CODE, chunk));
                }
                resumeReading.complete(null);
                CompletableFuture.allOf(pings.toArray(CompletableFuture[]::new))
                        .get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } finally {
                resumeReading.complete(null);
                client.close().get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                serverDone.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    /** Sends a ping that the node answers by dropping the link. The ping went out, so it fails at once. */
    private static void dropTheLink(AsyncIggyTcpClient client) {
        assertThatThrownBy(() ->
                        client.sendBinaryRequest(PING_CODE, new byte[0]).get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
    }

    private static Response answerSignIn(Request request, ServerSocket socket) {
        if (request.operation() == OPERATION_REGISTER) {
            return Response.success(OPERATION_REGISTER, registerBody(1));
        }
        if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(
                    OPERATION_NON_REPLICATED,
                    AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata(socket.getLocalPort()));
        }
        if (request.is(PING_CODE, OPERATION_NON_REPLICATED)) {
            return Response.disconnect();
        }
        throw new IllegalStateException("Unexpected request " + request);
    }

    private static Response answerDataSlot(Request request, Supplier<ByteBuf> roster) {
        if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
        }
        if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, roster.get());
        }
        throw new IllegalStateException("Unexpected request to a data slot: " + request);
    }
}
