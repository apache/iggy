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
import org.apache.iggy.exception.IggyEmptyResponseException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.iggy.client.async.tcp.TcpConnectionSupport.shouldRetryTransient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TcpConnectionSupportTest {
    @ParameterizedTest
    @EnumSource(
            value = IggyErrorCode.class,
            names = {"TRANSIENT_NOT_COMMITTED", "TRANSIENT_NOT_ACCEPTED", "DEFERRED_POLL_CAPACITY_EXCEEDED"})
    void shouldLeaveRetryOfRouteLookupsAndRoutedReadsToTheRouter(IggyErrorCode refusal) {
        IggyServerException error = new IggyServerException(refusal.getCode());
        for (CommandCode lookup : List.of(
                CommandCode.System.GET_CLUSTER_METADATA,
                CommandCode.System.BIND_SESSION,
                CommandCode.Messages.GET_PARTITION_ROUTE,
                CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE)) {
            assertThat(shouldRetryTransient(lookup.getValue(), error, Long.MAX_VALUE, Long.MAX_VALUE, false))
                    .as("lookup %s", lookup)
                    .isFalse();
        }
        for (CommandCode read : List.of(
                CommandCode.Messages.POLL,
                CommandCode.Messages.POLL_DEFERRED,
                CommandCode.Messages.FETCH_MESSAGES,
                CommandCode.ConsumerOffset.GET)) {
            assertThat(shouldRetryTransient(read.getValue(), error, Long.MAX_VALUE, Long.MAX_VALUE, true))
                    .as("routed %s", read)
                    .isFalse();
            assertThat(shouldRetryTransient(read.getValue(), error, Long.MAX_VALUE, Long.MAX_VALUE, false))
                    .as("direct %s", read)
                    .isTrue();
            assertThat(shouldRetryTransient(read.getValue(), error, Long.MIN_VALUE, Long.MIN_VALUE, false))
                    .as("expired %s", read)
                    .isFalse();
        }
    }

    @Test
    void shouldUseTheShortRetryBudgetOnlyForDefiniteRefusals() {
        int send = CommandCode.Messages.SEND.getValue();
        var unknown = new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_COMMITTED);
        var refused = new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
        assertThat(shouldRetryTransient(send, unknown, Long.MAX_VALUE, Long.MIN_VALUE, true))
                .isTrue();
        assertThat(shouldRetryTransient(send, refused, Long.MAX_VALUE, Long.MIN_VALUE, false))
                .isFalse();
        assertThat(shouldRetryTransient(send, refused, Long.MAX_VALUE, Long.MAX_VALUE, true))
                .isFalse();
        assertThat(shouldRetryTransient(send, new TimeoutException(), Long.MAX_VALUE, Long.MAX_VALUE, false))
                .isFalse();
        var capacity = new IggyServerException(IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED.getCode());
        assertThat(shouldRetryTransient(
                        CommandCode.Messages.SEND.getValue(), capacity, Long.MAX_VALUE, Long.MAX_VALUE, true))
                .isFalse();
    }

    @Test
    void shouldDistinguishPoolTimeoutFromClosedPoolAndPassOtherFailuresThrough() {
        TimeoutException timeout = new TimeoutException();
        assertThat(TcpConnectionSupport.mapAcquireException(timeout))
                .isInstanceOf(IggyTimeoutException.class)
                .hasCause(timeout);
        assertThat(TcpConnectionSupport.mapAcquireException(new IllegalStateException()))
                .isInstanceOf(IggyNotConnectedException.class);
        IllegalArgumentException other = new IllegalArgumentException();
        assertThat(TcpConnectionSupport.mapAcquireException(other)).isSameAs(other);
    }

    @Test
    void shouldSaturateTimeoutsThatOverflowNanoseconds() {
        assertThat(TcpConnectionSupport.toTimeoutNanos(Duration.ofSeconds(Long.MAX_VALUE)))
                .isEqualTo(Long.MAX_VALUE);
        assertThat(TcpConnectionSupport.toTimeoutNanos(Duration.ofMillis(1))).isEqualTo(1_000_000L);
    }

    @Test
    void shouldStartWithATlsHandshakeBeforeWritingAnIggyRequest() throws Exception {
        try (var listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            listener.setSoTimeout(5000);
            AsyncTcpConnection connection = new AsyncTcpConnection(
                    listener.getInetAddress().getHostAddress(),
                    listener.getLocalPort(),
                    true,
                    Optional.empty(),
                    new AsyncTcpConnection.TcpConnectionPoolConfig(),
                    Optional.empty());
            try {
                var connecting = connection.connect();
                try (var peer = listener.accept()) {
                    peer.setSoTimeout(5000);
                    byte[] header = peer.getInputStream().readNBytes(6);
                    // The TLS handshake record starts with 22 and its first message is a ClientHello.
                    assertThat(header).hasSize(6).startsWith(22, 3);
                    assertThat(header[5]).isOne();
                    connecting.get(5, TimeUnit.SECONDS);
                }
            } finally {
                connection.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void shouldPreserveUncertaintyOnlyWhenARequestFailed() {
        var timeout = new TimeoutException();
        assertThat(TcpConnectionSupport.preserveUncertainOutcome(null, true)).isNull();
        assertThat(TcpConnectionSupport.preserveUncertainOutcome(timeout, false))
                .isSameAs(timeout);
        assertThat(TcpConnectionSupport.preserveUncertainOutcome(timeout, true))
                .isInstanceOfSatisfying(
                        IggyServerException.class,
                        error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.TRANSIENT_NOT_COMMITTED));
    }

    @Test
    void shouldReleaseALateReplyWithoutDecodingItAfterExternalCompletion() {
        CompletableFuture<ByteBuf> pending = new CompletableFuture<>();
        CompletableFuture<Integer> decoded = TcpConnectionSupport.mapResponse(pending, ignored -> {
            throw new AssertionError("late response reached the decoder");
        });
        decoded.complete(17);
        ByteBuf response = Unpooled.buffer().writeIntLE(23);
        pending.complete(response);
        assertThat(decoded).isCompletedWithValue(17);
        assertThat(response.refCnt()).isZero();
    }

    @Test
    void shouldReleaseAnEmptyResponseAndFailOnlyWhenAnEntityIsRequired() {
        ByteBuf required = Unpooled.buffer();
        var result = TcpConnectionSupport.exchangeForEntity(
                CommandCode.User.GET, CompletableFuture.completedFuture(required), ByteBuf::readIntLE);
        assertThatThrownBy(result::join).hasCauseInstanceOf(IggyEmptyResponseException.class);
        assertThat(required.refCnt()).isZero();

        ByteBuf optional = Unpooled.buffer();
        assertThat(TcpConnectionSupport.exchangeForOptional(
                                CompletableFuture.completedFuture(optional), ByteBuf::readIntLE)
                        .join())
                .isEmpty();
        assertThat(optional.refCnt()).isZero();
    }

    @Test
    void shouldReleaseTheResponseWhenTheDecoderRejectsIt() {
        ByteBuf response = Unpooled.buffer().writeByte(1);
        var result = TcpConnectionSupport.exchangeForOptional(
                CompletableFuture.completedFuture(response), ByteBuf::readIntLE);
        assertThatThrownBy(result::join).hasCauseInstanceOf(IndexOutOfBoundsException.class);
        assertThat(response.refCnt()).isZero();
    }
}
