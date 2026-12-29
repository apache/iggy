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
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientFetchMessagesTest.assertGoldenBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.POLL_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.TRANSIENT_NOT_ACCEPTED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.emptyPoll;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.readRequest;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.transientResult;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.writeResponse;
import static org.apache.iggy.client.async.tcp.FetchMessagesTest.GOLDEN_LIMITS;
import static org.apache.iggy.client.async.tcp.FetchMessagesTest.GOLDEN_MAX_BYTES;
import static org.apache.iggy.client.async.tcp.FetchMessagesTest.GOLDEN_REQUEST;
import static org.apache.iggy.serde.BytesSerializer.encodeMessagesBatchInto;
import static org.apache.iggy.serde.BytesSerializer.toBytes;
import static org.apache.iggy.serde.BytesSerializer.toBytesAsU64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncIggyTcpClientRawRequestTest {
    private static final int SEND_CODE = 101;
    private static final int GET_PARTITION_ROUTE_CODE = 105;
    private static final int POLL_DEFERRED_CODE = 106;
    private static final int CANCEL_DEFERRED_REQUEST_CODE = 108;
    private static final int FETCH_MESSAGES_CODE = 109;
    private static final int STORE_OFFSET_CODE = 121;
    private static final int DELETE_OFFSET_CODE = 122;
    private static final int GET_OFFSET_ROUTING_CODE = 105;
    private static final int OPERATION_SEND_MESSAGES = 160;
    private static final int OPERATION_STORE_CONSUMER_OFFSET = 161;
    private static final int OPERATION_DELETE_CONSUMER_OFFSET = 162;
    private static final int INVALID_COMMAND = 3;
    private static final int FEATURE_UNAVAILABLE = 5;
    private static final int HISTORY_UNAVAILABLE = 87;
    private static final int GET_OFFSET_CODE = 120;
    private static final int OPTIONAL_PARTITION_BYTES = 5;
    private static final int REPLY_COMMITTED_RESULT_OFFSET = 220;
    private static final long INCARNATION = 5;
    private static final long OWNER_GENERATION = 0;
    private static final long METADATA_OP = 7;
    private static final StreamId STREAM = StreamId.of(1L);
    private static final TopicId TOPIC = TopicId.of(2L);
    private static final DeferredPollOptions DEFERRED = DeferredPollOptions.defaults();
    // Replicated commands travel under their operation and carry no command code.
    private static final Map<Integer, Integer> REPLICATED_CODES = Map.of(
            OPERATION_SEND_MESSAGES, SEND_CODE,
            OPERATION_STORE_CONSUMER_OFFSET, STORE_OFFSET_CODE,
            OPERATION_DELETE_CONSUMER_OFFSET, DELETE_OFFSET_CODE);

    @Test
    void shouldRefuseRawSessionCommandsBeforeLookingForAConnection() throws Exception {
        AsyncIggyTcpClient client = AsyncIggyTcpClient.builder().build();
        try {
            for (CommandCode command : List.of(
                    CommandCode.User.LOGIN,
                    CommandCode.User.LOGOUT,
                    CommandCode.User.LOGIN_REGISTER,
                    CommandCode.PersonalAccessToken.LOGIN,
                    CommandCode.PersonalAccessToken.LOGIN_REGISTER)) {
                assertServerError(
                        client.sendBinaryRequest(command.getValue(), new byte[0]),
                        IggyErrorCode.INVALID_COMMAND.getCode());
            }
        } finally {
            client.close().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldStampARawSendToAnExplicitPartitionWithACachedSendContext() throws Exception {
        AtomicInteger sendAttempts = new AtomicInteger();
        assertRawRequests(
                request -> {
                    if (code(request) == SEND_CODE && sendAttempts.getAndIncrement() == 0) {
                        return Response.error(OPERATION_SEND_MESSAGES, TRANSIENT_NOT_ACCEPTED);
                    }
                    return null;
                },
                (client, requests) -> {
                    client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)))
                            .get(5, TimeUnit.SECONDS);
                    client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)))
                            .get(5, TimeUnit.SECONDS);

                    assertThat(requests)
                            .extracting(AsyncIggyTcpClientRawRequestTest::code)
                            .containsExactly(
                                    GET_PARTITION_ROUTE_CODE,
                                    SEND_CODE,
                                    GET_PARTITION_ROUTE_CODE,
                                    SEND_CODE,
                                    SEND_CODE);
                    assertThat(requests.get(0).body())
                            .isEqualTo(bytes(
                                    toBytes(STREAM),
                                    toBytes(TOPIC),
                                    Unpooled.buffer().writeIntLE(3)));
                    assertCapturedContext(requests.stream()
                            .filter(request -> code(request) == SEND_CODE)
                            .toList());
                });
    }

    @Test
    void shouldStopUnprovedTerminalRefusalsAfterAnUncertainSend() throws Exception {
        final int partitionNotOwned = 5009;
        for (int status : List.of(
                IggyErrorCode.REQUEST_TOO_OLD.getCode(),
                HISTORY_UNAVAILABLE,
                IggyErrorCode.LIFECYCLE_BUSY.getCode(),
                partitionNotOwned)) {
            AtomicInteger sends = new AtomicInteger();
            assertRawRequests(
                    request -> {
                        if (code(request) != SEND_CODE) {
                            return null;
                        }
                        return switch (sends.incrementAndGet()) {
                            case 1 ->
                                Response.error(OPERATION_SEND_MESSAGES, AsyncTcpConnection.TRANSIENT_NOT_COMMITTED);
                            case 2 -> Response.error(OPERATION_SEND_MESSAGES, status);
                            default -> null;
                        };
                    },
                    (client, requests) -> {
                        assertServerError(
                                client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L))),
                                IggyErrorCode.OPERATION_UNCERTAIN.getCode());
                        var attempts = requests.stream()
                                .filter(request -> code(request) == SEND_CODE)
                                .toList();
                        assertThat(attempts).hasSize(2);
                        long operation = attempts.get(0).requestId();
                        assertThat(attempts.get(1).requestId()).isEqualTo(operation);
                        assertServerError(
                                client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L))),
                                IggyErrorCode.LANE_BLOCKED.getCode());
                        client.resolveOperation(operation, Duration.ofSeconds(1))
                                .get(5, TimeUnit.SECONDS);
                        assertThat(requests.stream().filter(request -> code(request) == SEND_CODE))
                                .hasSize(3)
                                .extracting(Request::requestId)
                                .containsOnly(operation);
                    });
        }
    }

    @Test
    void shouldRediscoverAfterNotPrimaryEvenWhenTheSendWasUncertain() throws Exception {
        AtomicInteger sends = new AtomicInteger();
        assertRawRequests(
                request -> {
                    if (code(request) == GET_PARTITION_ROUTE_CODE) {
                        return Response.success(
                                OPERATION_NON_REPLICATED,
                                Unpooled.buffer()
                                        .writeLongLE(INCARNATION)
                                        .writeLongLE(METADATA_OP)
                                        .writeIntLE(sends.get() >= 2 ? 1 : 0)
                                        .writeIntLE(1)
                                        .writeByte(0));
                    }
                    if (code(request) != SEND_CODE) {
                        return null;
                    }
                    return switch (sends.incrementAndGet()) {
                        case 1 -> Response.error(OPERATION_SEND_MESSAGES, AsyncTcpConnection.TRANSIENT_NOT_COMMITTED);
                        case 2 -> Response.error(OPERATION_SEND_MESSAGES, AsyncTcpConnection.NOT_PRIMARY);
                        default -> null;
                    };
                },
                (client, requests) -> {
                    client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)))
                            .get(5, TimeUnit.SECONDS);
                    var attempts = requests.stream()
                            .filter(request -> code(request) == SEND_CODE)
                            .toList();
                    assertThat(attempts)
                            .hasSize(3)
                            .extracting(Request::requestId)
                            .containsOnly(attempts.get(0).requestId());
                    assertThat(requests.stream().filter(request -> code(request) == GET_PARTITION_ROUTE_CODE))
                            .hasSize(2);
                });
    }

    @Test
    void shouldKeepARefusedMutationAheadOfQueuedWritesInItsLane() throws Exception {
        var firstReceived = new CompletableFuture<Void>();
        var refuseFirst = new CompletableFuture<Void>();
        AtomicInteger sends = new AtomicInteger();
        assertRawRequests(
                request -> {
                    if (code(request) == SEND_CODE && sends.incrementAndGet() == 1) {
                        firstReceived.complete(null);
                        refuseFirst.join();
                        return Response.error(OPERATION_SEND_MESSAGES, TRANSIENT_NOT_ACCEPTED);
                    }
                    return null;
                },
                (client, requests) -> {
                    var first = client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)));
                    firstReceived.get(5, TimeUnit.SECONDS);
                    var second = client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)));
                    refuseFirst.complete(null);
                    CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
                    var mutations = requests.stream()
                            .filter(request -> code(request) == SEND_CODE)
                            .toList();
                    assertThat(mutations).hasSize(3);
                    assertThat(mutations.get(1).requestId())
                            .isEqualTo(mutations.get(0).requestId());
                    assertThat(mutations.get(2).requestId())
                            .isGreaterThan(mutations.get(0).requestId());
                    assertThat(mutations.get(1).body())
                            .isEqualTo(mutations.get(0).body());
                });
    }

    @Test
    void shouldKeepTheRequestIdAndContextWhenARawSendIsRefusedByThePrimary() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket coordinatorSocket = new ServerSocket(0, 4, loopback);
                ServerSocket primarySocket = new ServerSocket(0, 4, loopback)) {
            List<Request> sends = new CopyOnWriteArrayList<>();
            List<Request> controls = new CopyOnWriteArrayList<>();
            AtomicInteger routes = new AtomicInteger();
            CompletableFuture<Void> coordinator = serve(coordinatorSocket, request -> {
                controls.add(request);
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
                if (code(request) == GET_PARTITION_ROUTE_CODE) {
                    routes.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            Unpooled.buffer()
                                    .writeLongLE(INCARNATION + routes.get() - 1)
                                    .writeLongLE(METADATA_OP)
                                    .writeIntLE(routes.get())
                                    .writeIntLE(1)
                                    .writeByte(1));
                }
                throw new IllegalStateException("Unexpected coordinator request: " + request);
            });
            CompletableFuture<Void> primary = serve(primarySocket, request -> {
                if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
                    controls.add(request);
                    return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
                }
                if (code(request) == GET_PARTITION_ROUTE_CODE) {
                    controls.add(request);
                    routes.incrementAndGet();
                    return Response.success(
                            OPERATION_NON_REPLICATED,
                            Unpooled.buffer()
                                    .writeLongLE(INCARNATION)
                                    .writeLongLE(METADATA_OP)
                                    .writeIntLE(routes.get())
                                    .writeIntLE(1)
                                    .writeByte(1));
                }
                if (code(request) == SEND_CODE) {
                    sends.add(request);
                    return sends.size() == 1
                            ? Response.error(OPERATION_SEND_MESSAGES, AsyncTcpConnection.NOT_PRIMARY)
                            : respond(request);
                }
                throw new IllegalStateException("Unexpected primary request: " + request);
            });
            AsyncIggyTcpClient client = client(coordinatorSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(3L)))
                        .get(5, TimeUnit.SECONDS);
                assertThat(client.getConnectionInfo().port()).isEqualTo(coordinatorSocket.getLocalPort());
                assertThat(routes).hasValue(2);
                assertThat(sends).hasSize(2);
                assertThat(sends)
                        .extracting(Request::requestId)
                        .containsOnly(sends.get(0).requestId());
                assertCapturedContext(sends);
                assertThat(controls.stream()
                                .filter(request -> request.requestId() != 0)
                                .map(Request::requestId)
                                .toList())
                        .doesNotHaveDuplicates()
                        .doesNotContain(sends.get(0).requestId());
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            coordinator.get(5, TimeUnit.SECONDS);
            primary.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRouteRawPollsLikeTypedPollsAndRouteAgainAfterARefusal() throws Exception {
        AtomicInteger polls = new AtomicInteger();
        assertRawRequests(
                request -> request.is(POLL_CODE, OPERATION_NON_REPLICATED) && polls.incrementAndGet() == 2
                        ? Response.error(OPERATION_NON_REPLICATED, HISTORY_UNAVAILABLE)
                        : null,
                (client, requests) -> {
                    client.sendBinaryRequest(POLL_CODE, rawPoll()).get(5, TimeUnit.SECONDS);
                    assertServerError(client.sendBinaryRequest(POLL_CODE, rawPoll()), HISTORY_UNAVAILABLE);
                    client.sendBinaryRequest(POLL_CODE, rawPoll()).get(5, TimeUnit.SECONDS);

                    assertThat(requests)
                            .extracting(AsyncIggyTcpClientRawRequestTest::code)
                            .containsExactly(
                                    GET_PARTITION_ROUTE_CODE,
                                    POLL_CODE,
                                    POLL_CODE,
                                    GET_PARTITION_ROUTE_CODE,
                                    POLL_CODE);
                    assertThat(requests.get(0).body())
                            .isEqualTo(bytes(
                                    toBytes(STREAM),
                                    toBytes(TOPIC),
                                    Unpooled.buffer().writeIntLE(0)));
                    assertCapturedContext(List.of(requests.get(1), requests.get(2), requests.get(4)));
                });
    }

    @Test
    void shouldRouteRawDeferredPollsLikeTypedDeferredPolls() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            client.sendBinaryRequest(
                            POLL_DEFERRED_CODE,
                            deferred(rawPoll(), DEFERRED.minCount(), DEFERRED.requestTimeoutMicros()))
                    .get(5, TimeUnit.SECONDS);

            assertThat(requests)
                    .extracting(AsyncIggyTcpClientRawRequestTest::code)
                    .containsExactly(GET_PARTITION_ROUTE_CODE, POLL_DEFERRED_CODE);
            assertCapturedContext(List.of(requests.get(1)));
            // The budget counts down from the request timeout in the payload, so routing time comes off it.
            ByteBuffer body = ByteBuffer.wrap(requests.get(1).body()).order(ByteOrder.LITTLE_ENDIAN);
            assertThat(body.getLong(body.limit() - Long.BYTES))
                    .isLessThan(DEFERRED.requestTimeoutMicros())
                    .isGreaterThan(DEFERRED.requestTimeoutMicros() / 2);
        });
    }

    @Test
    void shouldRouteRawFetchesLikeTypedFetches() throws Exception {
        ByteBuf sections = Unpooled.buffer().writeIntLE(0);
        assertRawRequests(
                request -> code(request) == FETCH_MESSAGES_CODE
                        ? Response.success(OPERATION_NON_REPLICATED, sections.retainedDuplicate())
                        : null,
                (client, requests) -> {
                    byte[] reply = client.sendBinaryRequest(
                                    FETCH_MESSAGES_CODE, HexFormat.of().parseHex(GOLDEN_REQUEST))
                            .get(5, TimeUnit.SECONDS);

                    assertThat(reply).isEqualTo(bytes(sections));
                    assertThat(requests)
                            .extracting(AsyncIggyTcpClientRawRequestTest::code)
                            .containsExactly(GET_PARTITION_ROUTE_CODE, FETCH_MESSAGES_CODE);
                    Request fetch = requests.get(1);
                    // The targets keep the fences and caps of the payload, so the header carries no fence.
                    assertGoldenBody(fetch.body(), GOLDEN_REQUEST, GOLDEN_LIMITS, GOLDEN_LIMITS + Long.BYTES);
                    assertThat(List.of(fetch.incarnation(), fetch.ownerGeneration()))
                            .containsOnly(0L);
                });
    }

    @Test
    void shouldRejectMalformedRawFetchesWithoutSendingThem() throws Exception {
        int limits = GOLDEN_LIMITS;
        int targets = limits + FetchMessages.LIMITS_BYTES;
        int second = targets + FetchMessages.TARGET_BYTES;
        byte[] golden = HexFormat.of().parseHex(GOLDEN_REQUEST);
        assertRawRequests(request -> null, (client, requests) -> {
            assertMalformed(client.sendBinaryRequest(FETCH_MESSAGES_CODE, Arrays.copyOf(golden, golden.length - 1)));
            ByteBuf noTargets = Unpooled.wrappedBuffer(Arrays.copyOf(golden, targets));
            assertMalformed(client.sendBinaryRequest(
                    FETCH_MESSAGES_CODE, bytes(noTargets.setIntLE(limits + FetchMessages.TARGETS_COUNT_OFFSET, 0))));
            assertMalformed(client.sendBinaryRequest(FETCH_MESSAGES_CODE, bytes(golden().setIntLE(second, 1))));
            assertMalformed(client.sendBinaryRequest(
                    FETCH_MESSAGES_CODE,
                    bytes(golden().setByte(second + FetchMessages.STRATEGY_KIND_OFFSET, PollingKind.First.asCode()))));
            assertMalformed(client.sendBinaryRequest(
                    FETCH_MESSAGES_CODE,
                    bytes(golden().setIntLE(
                                    targets + FetchMessages.TARGET_MAX_BYTES_OFFSET, (int) GOLDEN_MAX_BYTES + 1))));
            assertMalformed(client.sendBinaryRequest(
                    FETCH_MESSAGES_CODE,
                    bytes(golden().setIntLE(
                                    targets + FetchMessages.TARGET_MAX_BYTES_OFFSET,
                                    (int) DeferredPollOptions.MIN_MAX_BYTES - 1))));
            assertMalformed(client.sendBinaryRequest(
                    FETCH_MESSAGES_CODE, bytes(golden().setIntLE(limits + FetchMessages.COUNT_OFFSET, 0))));
            long replyMarginMicros = TimeUnit.NANOSECONDS.toMicros(DeferredPollOptions.REPLY_MARGIN.toNanos());
            for (long timeout : List.of(replyMarginMicros - 1, replyMarginMicros)) {
                assertMalformed(client.sendBinaryRequest(
                        FETCH_MESSAGES_CODE,
                        bytes(golden().setLongLE(limits, 0).setLongLE(limits + Long.BYTES, timeout))));
            }
            assertThat(requests).isEmpty();
        });
    }

    @Test
    void shouldRefuseRawDeferredCancelsWithoutSendingThem() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            assertServerError(client.sendBinaryRequest(CANCEL_DEFERRED_REQUEST_CODE, new byte[0]), INVALID_COMMAND);
            assertThat(requests).isEmpty();
        });
    }

    @Test
    void shouldRouteRawOffsetWritesLikeTypedOffsetWrites() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            client.sendBinaryRequest(STORE_OFFSET_CODE, rawStoreOffset()).get(5, TimeUnit.SECONDS);
            client.sendBinaryRequest(DELETE_OFFSET_CODE, rawDeleteOffset()).get(5, TimeUnit.SECONDS);

            assertThat(requests)
                    .extracting(AsyncIggyTcpClientRawRequestTest::code)
                    .containsExactly(GET_OFFSET_ROUTING_CODE, STORE_OFFSET_CODE, DELETE_OFFSET_CODE);
            assertThat(requests.get(0).body())
                    .isEqualTo(bytes(
                            toBytes(STREAM), toBytes(TOPIC), Unpooled.buffer().writeIntLE(0)));
            assertCapturedContext(List.of(requests.get(1), requests.get(2)));
        });
    }

    @Test
    void shouldSendTheOffsetCallsOfAnExternalGroupAndRefuseItsPolls() throws Exception {
        Consumer external = Consumer.externalGroup(ConsumerId.of(7L));
        assertRawRequests(request -> null, (client, requests) -> {
            client.consumerOffsets()
                    .storeConsumerOffset(STREAM, TOPIC, Optional.of(0L), external, BigInteger.TEN)
                    .get(5, TimeUnit.SECONDS);
            client.consumerOffsets()
                    .getConsumerOffset(STREAM, TOPIC, Optional.of(0L), external)
                    .get(5, TimeUnit.SECONDS);
            byte[] rawDelete = rawDeleteOffset();
            rawDelete[0] = (byte) Consumer.Kind.ExternalGroup.asCode();
            client.sendBinaryRequest(DELETE_OFFSET_CODE, rawDelete).get(5, TimeUnit.SECONDS);

            assertThat(requests)
                    .filteredOn(request -> code(request) != GET_PARTITION_ROUTE_CODE)
                    .extracting(AsyncIggyTcpClientRawRequestTest::code)
                    .containsExactly(STORE_OFFSET_CODE, GET_OFFSET_CODE, DELETE_OFFSET_CODE);
            assertThat(requests)
                    .filteredOn(request -> code(request) != GET_PARTITION_ROUTE_CODE)
                    .allSatisfy(request ->
                            assertThat(request.body()[0]).isEqualTo((byte) Consumer.Kind.ExternalGroup.asCode()));
            requests.clear();

            assertThatThrownBy(() -> client.messages()
                            .pollMessages(STREAM, TOPIC, Optional.of(0L), external, PollingStrategy.next(), 1L, false))
                    .isInstanceOf(IggyOperationNotSupportedException.class);
            assertThatThrownBy(() -> client.reader(STREAM, TOPIC, external))
                    .isInstanceOf(IggyOperationNotSupportedException.class);
            byte[] rawPoll = rawPoll();
            rawPoll[0] = (byte) Consumer.Kind.ExternalGroup.asCode();
            assertMalformed(client.sendBinaryRequest(POLL_CODE, rawPoll));
            assertThat(requests).isEmpty();
        });
    }

    @Test
    void shouldAcceptRawNoAckOffsetSuccessAndReleaseItsLane() throws Exception {
        assertUnmarkedOffsetReplies(false);
    }

    @Test
    void shouldKeepRawNoAckOffsetUncertainWithoutCommittedProof() throws Exception {
        assertUnmarkedOffsetReplies(true);
    }

    @Test
    void shouldShareOneRouteAcrossEveryPartitionCommand() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            client.sendBinaryRequest(SEND_CODE, rawSend(Partitioning.partitionId(0L)))
                    .get(5, TimeUnit.SECONDS);
            client.sendBinaryRequest(POLL_CODE, rawPoll()).get(5, TimeUnit.SECONDS);
            client.sendBinaryRequest(GET_OFFSET_CODE, bytes(offsetTarget())).get(5, TimeUnit.SECONDS);
            client.sendBinaryRequest(STORE_OFFSET_CODE, rawStoreOffset()).get(5, TimeUnit.SECONDS);
            client.sendBinaryRequest(DELETE_OFFSET_CODE, rawDeleteOffset()).get(5, TimeUnit.SECONDS);
            assertThat(requests)
                    .extracting(AsyncIggyTcpClientRawRequestTest::code)
                    .containsExactly(
                            GET_PARTITION_ROUTE_CODE,
                            SEND_CODE,
                            POLL_CODE,
                            GET_OFFSET_CODE,
                            STORE_OFFSET_CODE,
                            DELETE_OFFSET_CODE);
            assertCapturedContext(requests.subList(1, requests.size()));
        });
    }

    @Test
    void shouldRejectMissingMutationAndGroupPartitionsLocally() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            byte[] groupPoll = rawPoll();
            groupPoll[0] = 2;
            groupPoll[bytes(offsetTarget()).length - OPTIONAL_PARTITION_BYTES] = 0;
            byte[] store = rawStoreOffset();
            store[bytes(offsetTarget()).length - OPTIONAL_PARTITION_BYTES] = 0;
            byte[] delete = rawDeleteOffset();
            delete[bytes(offsetTarget()).length - OPTIONAL_PARTITION_BYTES] = 0;
            assertMalformed(client.sendBinaryRequest(POLL_CODE, groupPoll));
            assertMalformed(client.sendBinaryRequest(
                    POLL_DEFERRED_CODE, deferred(groupPoll, DEFERRED.minCount(), DEFERRED.requestTimeoutMicros())));
            assertMalformed(client.sendBinaryRequest(STORE_OFFSET_CODE, store));
            assertMalformed(client.sendBinaryRequest(DELETE_OFFSET_CODE, delete));
            assertThat(requests).isEmpty();
        });
    }

    @Test
    void shouldRefuseRawBalancedAndMessagesKeySendsWithoutSendingThem() throws Exception {
        assertRawRequests(request -> null, (client, requests) -> {
            for (Partitioning partitioning : List.of(Partitioning.balanced(), Partitioning.messagesKey("key"))) {
                CompletableFuture<byte[]> sent = client.sendBinaryRequest(SEND_CODE, rawSend(partitioning));
                assertServerError(sent, FEATURE_UNAVAILABLE);
                assertThatThrownBy(sent::join).rootCause().hasMessageContaining("explicit partition id");
            }
            assertThat(requests).isEmpty();
        });
    }

    @Test
    void shouldRejectMalformedRawPartitionPayloadsWithoutSendingThem() throws Exception {
        byte[] send = rawSend(Partitioning.partitionId(3L));
        byte[] poll = rawPoll();
        byte[] store = rawStoreOffset();
        byte[] delete = rawDeleteOffset();
        assertRawRequests(request -> null, (client, requests) -> {
            assertMalformed(client.sendBinaryRequest(SEND_CODE, Arrays.copyOf(send, 3)));
            // A numeric stream id claiming five value bytes.
            byte[] badIdentifier = send.clone();
            badIdentifier[Integer.BYTES + 1] = 5;
            assertMalformed(client.sendBinaryRequest(SEND_CODE, badIdentifier));
            assertMalformed(client.sendBinaryRequest(POLL_CODE, Arrays.copyOf(poll, poll.length - 1)));
            // No deferred limits, a minimum above the poll's count of one, and no request budget.
            assertMalformed(client.sendBinaryRequest(POLL_DEFERRED_CODE, poll));
            assertMalformed(client.sendBinaryRequest(
                    POLL_DEFERRED_CODE, deferred(poll, DEFERRED.minCount() + 1, DEFERRED.requestTimeoutMicros())));
            assertMalformed(client.sendBinaryRequest(POLL_DEFERRED_CODE, deferred(poll, DEFERRED.minCount(), 0)));
            assertMalformed(client.sendBinaryRequest(STORE_OFFSET_CODE, bytes(offsetTarget())));
            assertMalformed(client.sendBinaryRequest(DELETE_OFFSET_CODE, Arrays.copyOf(delete, delete.length + 1)));
            assertMalformed(client.sendBinaryRequest(STORE_OFFSET_CODE, Arrays.copyOf(store, 2)));
            assertThat(requests).isEmpty();
        });
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private static void assertUnmarkedOffsetReplies(boolean initiallyUncertain) throws Exception {
        try (ServerSocket serverSocket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            List<Request> offsets = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> server = new CompletableFuture<>();
            Thread serving = new Thread(
                    () -> {
                        try (Socket socket = serverSocket.accept()) {
                            Request request;
                            while ((request = readRequest(socket.getInputStream(), 0)) != null) {
                                Response response;
                                boolean offset =
                                        code(request) == STORE_OFFSET_CODE || code(request) == DELETE_OFFSET_CODE;
                                if (request.operation() == OPERATION_REGISTER) {
                                    response = Response.success(OPERATION_REGISTER, registerBody(1));
                                } else if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                                    response = Response.success(
                                            OPERATION_NON_REPLICATED, singleNodeMetadata(serverSocket.getLocalPort()));
                                } else {
                                    if (offset) {
                                        offsets.add(request);
                                    }
                                    response = offset && initiallyUncertain && offsets.size() == 1
                                            ? Response.success(
                                                    request.operation(),
                                                    transientResult(AsyncTcpConnection.TRANSIENT_NOT_COMMITTED))
                                            : respond(request);
                                }
                                ByteArrayOutputStream encoded = new ByteArrayOutputStream();
                                writeResponse(encoded, request, response);
                                byte[] frame = encoded.toByteArray();
                                if (offset) {
                                    frame[REPLY_COMMITTED_RESULT_OFFSET] = 0;
                                }
                                socket.getOutputStream().write(frame);
                                socket.getOutputStream().flush();
                            }
                            server.complete(null);
                        } catch (IOException | RuntimeException | AssertionError error) {
                            server.completeExceptionally(error);
                        }
                    },
                    "mock-unmarked-offsets");
            serving.setDaemon(true);
            serving.start();
            AsyncIggyTcpClient client = client(serverSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                byte[] store = rawStoreOffset();
                store[store.length - 1] = 0;
                byte[] delete = rawDeleteOffset();
                delete[delete.length - 1] = 0;
                CompletableFuture<byte[]> sent = client.sendBinaryRequest(STORE_OFFSET_CODE, store);
                if (initiallyUncertain) {
                    assertServerError(sent, IggyErrorCode.OPERATION_UNCERTAIN.getCode());
                    assertThat(offsets).hasSize(2);
                    long operation = offsets.get(0).requestId();
                    assertServerError(
                            client.sendBinaryRequest(DELETE_OFFSET_CODE, delete), IggyErrorCode.LANE_BLOCKED.getCode());
                    assertThat(offsets).hasSize(2);
                    assertServerError(
                            client.resolveOperation(operation, Duration.ofSeconds(1)),
                            IggyErrorCode.OPERATION_UNCERTAIN.getCode());
                    assertThat(offsets)
                            .hasSize(3)
                            .extracting(Request::requestId)
                            .containsOnly(operation);
                    client.abandonOperation(operation).get(5, TimeUnit.SECONDS);
                } else {
                    sent.get(5, TimeUnit.SECONDS);
                    assertThat(offsets).hasSize(1);
                    client.sendBinaryRequest(DELETE_OFFSET_CODE, delete).get(5, TimeUnit.SECONDS);
                    assertThat(offsets.get(1).requestId())
                            .isNotEqualTo(offsets.get(0).requestId());
                }
                assertThat(offsets)
                        .allSatisfy(request -> assertThat(request.body()[request.body().length - 1])
                                .isZero());
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    private static void assertRawRequests(RawResponder override, RawScenario scenario) throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket serverSocket = new ServerSocket(0, 4, loopback)) {
            List<Request> requests = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> server = serve(serverSocket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(serverSocket.getLocalPort()));
                }
                requests.add(request);
                Response response = override.respond(request);
                return response != null ? response : respond(request);
            });
            AsyncIggyTcpClient client = client(serverSocket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                scenario.run(client, requests);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    private static Response respond(Request request) {
        return switch (code(request)) {
            case GET_PARTITION_ROUTE_CODE ->
                Response.success(
                        OPERATION_NON_REPLICATED,
                        Unpooled.buffer()
                                .writeLongLE(INCARNATION)
                                .writeLongLE(METADATA_OP)
                                .writeIntLE(0)
                                .writeIntLE(1)
                                .writeByte(0));
            case GET_OFFSET_CODE -> Response.success(OPERATION_NON_REPLICATED, Unpooled.EMPTY_BUFFER);
            case SEND_CODE -> Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
            case POLL_CODE, POLL_DEFERRED_CODE -> Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
            case STORE_OFFSET_CODE, DELETE_OFFSET_CODE ->
                Response.success(request.operation(), Unpooled.buffer().writeIntLE(0));
            default -> Response.error(request.operation(), INVALID_COMMAND);
        };
    }

    private static int code(Request request) {
        return REPLICATED_CODES.getOrDefault(request.operation(), request.commandCode());
    }

    private static ByteBuf context(ByteBuf body) {
        return body.writeLongLE(INCARNATION).writeLongLE(OWNER_GENERATION).writeLongLE(METADATA_OP);
    }

    private static void assertCapturedContext(List<Request> requests) {
        assertThat(requests)
                .isNotEmpty()
                .allSatisfy(request -> assertThat(
                                List.of(request.incarnation(), request.ownerGeneration(), request.metadataOp()))
                        .containsExactly(INCARNATION, OWNER_GENERATION, METADATA_OP));
    }

    private static void assertMalformed(CompletableFuture<byte[]> sent) {
        assertThatThrownBy(() -> sent.get(5, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(IggyInvalidArgumentException.class);
    }

    private static byte[] rawSend(Partitioning partitioning) {
        ByteBuf payload = Unpooled.buffer();
        payload.writeIntLE(STREAM.getSize() + TOPIC.getSize() + partitioning.getSize() + Integer.BYTES);
        payload.writeBytes(toBytes(STREAM));
        payload.writeBytes(toBytes(TOPIC));
        payload.writeBytes(toBytes(partitioning));
        payload.writeIntLE(1);
        encodeMessagesBatchInto(payload, List.of(Message.of("m")));
        return bytes(payload);
    }

    private static byte[] rawPoll() {
        ByteBuf payload = offsetTarget();
        payload.writeBytes(toBytes(PollingStrategy.next()));
        payload.writeIntLE(1);
        payload.writeByte(0);
        return bytes(payload);
    }

    private static byte[] deferred(byte[] poll, long minCount, long requestTimeoutMicros) {
        return bytes(
                Unpooled.wrappedBuffer(poll),
                Unpooled.buffer()
                        .writeLongLE(DEFERRED.maxWaitMicros())
                        .writeIntLE((int) minCount)
                        .writeIntLE((int) DEFERRED.maxBytes())
                        .writeLongLE(requestTimeoutMicros));
    }

    static byte[] rawStoreOffset() {
        return bytes(
                offsetTarget(), toBytesAsU64(BigInteger.TEN), Unpooled.buffer().writeByte(1));
    }

    static byte[] rawDeleteOffset() {
        return bytes(offsetTarget(), Unpooled.buffer().writeByte(1));
    }

    static ByteBuf offsetTarget() {
        ByteBuf target = toBytes(Consumer.of(7L));
        target.writeBytes(toBytes(STREAM));
        target.writeBytes(toBytes(TOPIC));
        target.writeBytes(toBytes(Optional.of(0L)));
        return target;
    }

    private static ByteBuf golden() {
        return Unpooled.wrappedBuffer(HexFormat.of().parseHex(GOLDEN_REQUEST));
    }

    private static byte[] bytes(ByteBuf... parts) {
        ByteBuf payload = Unpooled.wrappedBuffer(parts);
        try {
            return ByteBufUtil.getBytes(payload);
        } finally {
            payload.release();
        }
    }

    @FunctionalInterface
    private interface RawResponder {
        Response respond(Request request);
    }

    @FunctionalInterface
    private interface RawScenario {
        void run(AsyncIggyTcpClient client, List<Request> requests) throws Exception;
    }
}
