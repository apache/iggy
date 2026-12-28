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

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.pool.ChannelHealthChecker;
import io.netty.channel.pool.FixedChannelPool;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.exception.IggyEmptyResponseException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.exception.IggyTlsException;
import org.apache.iggy.serde.CommandCode;

import javax.net.ssl.SSLException;
import java.io.File;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;

/** Channel-pool bootstrap and pure command/error helpers for {@link AsyncTcpConnection}. */
final class TcpConnectionSupport {
    private static final int WRITE_BUFFER_LOW_WATER_MARK = 1024 * 1024;
    private static final int WRITE_BUFFER_HIGH_WATER_MARK = 4 * 1024 * 1024;

    private TcpConnectionSupport() {}

    @SuppressWarnings("checkstyle:ParameterNumber")
    static FixedChannelPool createChannelPool(
            String host,
            int port,
            boolean enableTls,
            Optional<File> tlsCertificate,
            AsyncTcpConnection.TcpConnectionPoolConfig poolConfig,
            Optional<Duration> connectionTimeout,
            Duration defaultConnectionTimeout,
            EventLoop eventLoop,
            ConsensusSession consensusSession,
            int maxVsrFrameSize,
            IntConsumer sessionEvicted,
            Consumer<Channel> channelCreated,
            Consumer<InetSocketAddress> addressReached) {
        SslContext sslContext = null;
        if (enableTls) {
            try {
                SslContextBuilder sslBuilder = SslContextBuilder.forClient();
                tlsCertificate.ifPresent(sslBuilder::trustManager);
                sslContext = sslBuilder.build();
            } catch (SSLException e) {
                throw new IggyTlsException("Failed to build SSL context for AsyncTcpConnection", e);
            }
        }
        long dialTimeoutMillis =
                connectionTimeout.orElse(defaultConnectionTimeout).toMillis();
        var bootstrap = new Bootstrap()
                .group(eventLoop)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) dialTimeoutMillis)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(
                        ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(WRITE_BUFFER_LOW_WATER_MARK, WRITE_BUFFER_HIGH_WATER_MARK))
                .option(ChannelOption.RECVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(2048, 65536, 2 * 1024 * 1024))
                .remoteAddress(host, port);
        // A replica link owns one multiplexed channel. The session supplies request IDs across all links.
        return new FixedChannelPool(
                bootstrap,
                new PoolChannelHandler(
                        host,
                        port,
                        enableTls,
                        sslContext,
                        dialTimeoutMillis,
                        consensusSession,
                        maxVsrFrameSize,
                        sessionEvicted,
                        channelCreated,
                        addressReached),
                ChannelHealthChecker.ACTIVE,
                FixedChannelPool.AcquireTimeoutAction.FAIL,
                poolConfig.getAcquireTimeoutMillis(),
                1,
                poolConfig.getMaxPendingAcquires());
    }

    static Throwable mapAcquireException(Throwable cause) {
        if (cause instanceof IllegalStateException) {
            return new IggyNotConnectedException("Connection pool is closed");
        }
        if (cause instanceof TimeoutException) {
            return new IggyTimeoutException("Timed out acquiring a connection from the pool", cause);
        }
        return cause;
    }

    static boolean isRefusal(IggyServerException serverError) {
        return serverError != null
                && (serverError.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED
                        || serverError.getRawErrorCode() == AsyncTcpConnection.NOT_PRIMARY
                        || serverError.getRawErrorCode() == IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED.getCode());
    }

    static boolean isLoginCode(int commandCode) {
        return commandCode == CommandCode.User.LOGIN.getValue()
                || commandCode == CommandCode.PersonalAccessToken.LOGIN.getValue();
    }

    static boolean isPollRoutingCode(int commandCode) {
        return commandCode == CommandCode.System.GET_CLUSTER_METADATA.getValue()
                || commandCode == CommandCode.System.BIND_SESSION.getValue()
                || commandCode == CommandCode.Messages.GET_PARTITION_ROUTE.getValue()
                || commandCode == CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE.getValue();
    }

    static boolean isPartitionCommand(int code) {
        return code == CommandCode.Messages.SEND.getValue()
                || code == CommandCode.Messages.POLL.getValue()
                || code == CommandCode.Messages.POLL_DEFERRED.getValue()
                || code == CommandCode.Messages.FETCH_MESSAGES.getValue()
                || code == CommandCode.ConsumerOffset.GET.getValue()
                || code == CommandCode.ConsumerOffset.STORE.getValue()
                || code == CommandCode.ConsumerOffset.DELETE.getValue();
    }

    static boolean mutatesSessionState(int commandCode) {
        return isLoginCode(commandCode) || commandCode == CommandCode.User.LOGOUT.getValue();
    }

    static boolean isUncertainOutcome(IggyServerException error) {
        return error != null && error.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_COMMITTED;
    }

    static Throwable preserveUncertainOutcome(Throwable error, boolean uncertain) {
        if (uncertain && error != null) {
            return IggyServerException.fromTcpResponse(AsyncTcpConnection.TRANSIENT_NOT_COMMITTED, new byte[0]);
        }
        return error;
    }

    static IggyTimeoutException responseTimeout(int commandCode) {
        return new IggyTimeoutException("Timed out waiting for a response to command code " + commandCode);
    }

    static IggyServerException findServerError(Throwable error) {
        Throwable cause = error;
        while (cause != null) {
            if (cause instanceof IggyServerException serverError) {
                return serverError;
            }
            cause = cause.getCause();
        }
        return null;
    }

    static void releaseIfPresent(ByteBuf payload) {
        if (payload != null) {
            payload.release();
        }
    }

    static void completeWithResponse(CompletableFuture<ByteBuf> future, ByteBuf response, Throwable error) {
        if (error != null) {
            future.completeExceptionally(error);
        } else {
            completeWithResponse(future, response);
        }
    }

    static void completeWithResponse(CompletableFuture<ByteBuf> future, ByteBuf response) {
        if (!future.complete(response)) {
            response.release();
        }
    }

    static long toTimeoutNanos(Duration timeout) {
        try {
            return timeout.toNanos();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    static boolean shouldRetryTransient(
            int commandCode, Throwable error, long deadlineNanos, long notAcceptedDeadlineNanos, boolean routed) {
        if (!(error instanceof IggyServerException serverError)) {
            return false;
        }
        if (isPollRoutingCode(commandCode)
                || (routed
                        && (commandCode == CommandCode.Messages.POLL.getValue()
                                || commandCode == CommandCode.Messages.POLL_DEFERRED.getValue()
                                || commandCode == CommandCode.Messages.FETCH_MESSAGES.getValue()
                                || commandCode == CommandCode.ConsumerOffset.GET.getValue()))) {
            return false;
        }
        if (serverError.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_COMMITTED) {
            return System.nanoTime() < deadlineNanos;
        }
        if (serverError.getRawErrorCode() == IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED.getCode()) {
            return !routed && System.nanoTime() < deadlineNanos;
        }
        if (serverError.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED) {
            return !routed && System.nanoTime() < notAcceptedDeadlineNanos;
        }
        return false;
    }

    static <T> CompletableFuture<T> exchangeForEntity(
            CommandCode commandCode, CompletableFuture<ByteBuf> responseFuture, Function<ByteBuf, T> func) {
        return mapResponse(responseFuture, response -> {
            try {
                if (!response.isReadable()) {
                    throw new IggyEmptyResponseException(commandCode.toString());
                }
                return func.apply(response);
            } finally {
                response.release();
            }
        });
    }

    static <T> CompletableFuture<Optional<T>> exchangeForOptional(
            CompletableFuture<ByteBuf> responseFuture, Function<ByteBuf, T> func) {
        return mapResponse(responseFuture, response -> {
            try {
                if (response.isReadable()) {
                    return Optional.of(func.apply(response));
                }
                return Optional.empty();
            } finally {
                response.release();
            }
        });
    }

    static CompletableFuture<Void> sendAndRelease(CompletableFuture<ByteBuf> responseFuture) {
        return mapResponse(responseFuture, response -> {
            response.release();
            return null;
        });
    }

    static <T> CompletableFuture<T> mapResponse(CompletableFuture<ByteBuf> input, Function<ByteBuf, T> decode) {
        CompletableFuture<T> result = new CompletableFuture<>();
        result.whenComplete((response, error) -> {
            if (result.isCancelled()) {
                input.cancel(false);
            }
        });
        input.whenComplete((response, error) -> {
            if (error != null) {
                result.completeExceptionally(error);
            } else if (result.isDone()) {
                response.release();
            } else {
                try {
                    result.complete(decode.apply(response));
                } catch (RuntimeException | Error decodeError) {
                    result.completeExceptionally(decodeError);
                }
            }
        });
        return result;
    }

    static byte[] responsePayload(ByteBuf response) {
        try {
            if (response.readableBytes() <= 1) {
                return new byte[0];
            }
            byte[] payload = new byte[response.readableBytes()];
            response.readBytes(payload);
            return payload;
        } finally {
            response.release();
        }
    }

    static boolean isSessionControlCode(int code) {
        return code == CommandCode.User.LOGIN.getValue()
                || code == CommandCode.User.LOGOUT.getValue()
                || code == CommandCode.User.LOGIN_REGISTER.getValue()
                || code == CommandCode.PersonalAccessToken.LOGIN.getValue()
                || code == CommandCode.PersonalAccessToken.LOGIN_REGISTER.getValue();
    }
}
