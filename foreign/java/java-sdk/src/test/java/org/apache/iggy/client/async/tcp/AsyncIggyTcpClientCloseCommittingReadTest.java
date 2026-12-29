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
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncIggyTcpClientCloseCommittingReadTest {
    private static final int ROUTE_CODE = CommandCode.Messages.GET_PARTITION_ROUTE.getValue();
    private static final int POLL_CODE = CommandCode.Messages.POLL.getValue();
    private static final int CANCEL_CODE = CommandCode.Messages.CANCEL_DEFERRED_REQUEST.getValue();
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Test
    void shouldRefuseSecondCommittingPollBeforeSendingWhileCloseWaits() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, 4, loopback)) {
            AtomicInteger pollsSeen = new AtomicInteger();
            CompletableFuture<Void> firstPollArrived = new CompletableFuture<>();
            CompletableFuture<Void> releaseFirstPoll = new CompletableFuture<>();
            serve(socket, 2, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(socket.getLocalPort()));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, routeBody());
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    int n = pollsSeen.incrementAndGet();
                    if (n == 1) {
                        firstPollArrived.complete(null);
                        releaseFirstPoll.join();
                        return Response.success(OPERATION_NON_REPLICATED, emptyPollBody());
                    }
                    return Response.noReply();
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(socket.getLocalPort())
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(3))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.login().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                var first = client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Optional.of(0L),
                                Consumer.of(1L),
                                PollingStrategy.offset(BigInteger.ZERO),
                                10L,
                                true);
                firstPollArrived.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                CompletableFuture<Void> closing = client.close();
                assertThat(closing).isNotDone();

                // Second committing poll on another partition while close() is waiting must be refused before send.
                var second = client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Optional.of(1L),
                                Consumer.of(1L),
                                PollingStrategy.offset(BigInteger.ZERO),
                                10L,
                                true);
                assertThatThrownBy(() -> second.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                IggyServerException.class,
                                err -> assertThat(err.getRawErrorCode())
                                        .isEqualTo(IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode()));

                releaseFirstPoll.complete(null);
                first.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                closing.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                assertThat(pollsSeen)
                        .as("second committing poll must never reach server")
                        .hasValue(1);
            } finally {
                releaseFirstPoll.complete(null);
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void shouldWaitUntilCancelledCommittingPollReplySettlesBeforeCloseFinishes() throws Exception {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket socket = new ServerSocket(0, 4, loopback)) {
            CompletableFuture<Void> pollArrived = new CompletableFuture<>();
            CompletableFuture<Void> releasePoll = new CompletableFuture<>();
            serve(socket, 2, request -> {
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(socket.getLocalPort()));
                }
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, routeBody());
                }
                if (request.is(CANCEL_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.noReply();
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    pollArrived.complete(null);
                    releasePoll.join();
                    return Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode());
                }
                return Response.success(request.operation(), Unpooled.EMPTY_BUFFER);
            });
            AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                    .host(loopback.getHostAddress())
                    .port(socket.getLocalPort())
                    .credentials("iggy", "iggy")
                    .requestTimeout(Duration.ofSeconds(3))
                    .heartbeatInterval(Duration.ofHours(1))
                    .shutdownQuietPeriod(Duration.ZERO)
                    .build();
            try {
                client.connect().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                client.login().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                var poll = client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of(1L),
                                Optional.of(0L),
                                Consumer.of(1L),
                                PollingStrategy.offset(BigInteger.ZERO),
                                10L,
                                true);
                pollArrived.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

                assertThat(poll.cancel(false)).isTrue();
                CompletableFuture<Void> closing = client.close();
                assertThatThrownBy(() -> closing.get(100, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);

                releasePoll.complete(null);
                closing.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } finally {
                releasePoll.complete(null);
                client.close().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
        }
    }

    private static ByteBuf routeBody() {
        return Unpooled.buffer(25)
                .writeLongLE(1L)
                .writeLongLE(1L)
                .writeIntLE(1)
                .writeIntLE(2)
                .writeByte(0);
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
}
