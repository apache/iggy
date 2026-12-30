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
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.client.async.tcp.AsyncTcpConnection.TransientFailoverState;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrResponseHandler;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.connection;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncTcpConnectionSessionTest {

    @Test
    void shouldNotReplayARefusedReadAfterTheCallerSignsOut() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var link = connection(socket);
            AtomicInteger reads = new AtomicInteger();
            var server = serve(socket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                assertThat(request.commandCode()).isEqualTo(CommandCode.System.GET_STATS.getValue());
                reads.incrementAndGet();
                link.sessionOwner().endLineage();
                return Response.error(OPERATION_NON_REPLICATED, AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
            });
            try {
                login(link);
                var result = link.send(CommandCode.System.GET_STATS, Unpooled.EMPTY_BUFFER);
                assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(
                                IggyServerException.class,
                                error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.UNAUTHENTICATED));
            } finally {
                link.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
            assertThat(reads).hasValue(1);
        }
    }

    @Test
    void shouldWaitForThePhysicalLinkEvenWhenAnotherLinkRegisteredTheSession() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var owner = connection(socket);
            var follower = connection(socket);
            var server = serve(socket, request -> {
                assertThat(request.operation()).isEqualTo(OPERATION_REGISTER);
                return Response.success(OPERATION_REGISTER, registerBody(1));
            });
            try {
                follower.followSession(owner.sessionOwner());
                var state = new TransientFailoverState();
                state.startIn(follower.sessionOwner());
                var waiting = IggyAuthenticator.awaitAuthentication(
                        follower, follower.operationDeadline(), state, () -> true);
                var registered = owner.awaitAuthenticated(state.lineage(), owner.operationDeadline());

                login(owner);
                registered.get(5, TimeUnit.SECONDS);
                follower.eventLoop().submit(() -> {}).get(5, TimeUnit.SECONDS);
                assertThat(waiting).isNotDone();
                owner.sessionOwner().endLineage();
                assertServerError(waiting, IggyErrorCode.UNAUTHENTICATED.getCode());
            } finally {
                follower.close().get(5, TimeUnit.SECONDS);
                owner.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRegisterDirectlyWhenThePreviousSessionWasLostBeforeASecondLogin() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var link = connection(socket);
            List<Integer> operations = new ArrayList<>();
            var server = serve(socket, request -> {
                operations.add(request.operation());
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(operations.size()));
                }
                assertThat(request.commandCode()).isEqualTo(CommandCode.System.GET_STATS.getValue());
                return Response.success(
                        OPERATION_NON_REPLICATED, Unpooled.buffer().writeIntLE(42));
            });
            try {
                login(link);
                var owner = link.sessionOwner();
                long firstLineage = owner.lineage();
                long[] original = owner.identity();
                assertThat(owner.replaceLostSession(original[0], original[1])).isTrue();
                new UsersTcpClient(() -> link).login("other", "other-password").get(5, TimeUnit.SECONDS);
                assertThat(owner.lineage()).isGreaterThan(firstLineage);
                assertThat(link.awaitAuthenticated(owner.lineage(), link.operationDeadline()))
                        .isCompleted();
                var reply =
                        link.exchangeForEntity(CommandCode.System.GET_STATS, Unpooled.EMPTY_BUFFER, ByteBuf::readIntLE);
                assertThat(reply.get(5, TimeUnit.SECONDS)).isEqualTo(42);
            } finally {
                link.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
            assertThat(operations).containsExactly(OPERATION_REGISTER, OPERATION_REGISTER, OPERATION_NON_REPLICATED);
        }
    }

    @Test
    void shouldReleaseACancelledRequestBeforeWritingItsAdmittedFrame() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var link = connection(socket);
            var channel = new EmbeddedChannel();
            try {
                ByteBuf payload = Unpooled.buffer().writeIntLE(42);
                var caller = new CompletableFuture<ByteBuf>();
                var response = new CompletableFuture<ByteBuf>();
                caller.cancel(false);

                link.sendAdmittedFrame(
                        channel,
                        payload,
                        CommandCode.User.GET.getValue(),
                        response,
                        caller,
                        link.operationDeadline(),
                        new TransientFailoverState());

                assertThatThrownBy(response::join).hasCauseInstanceOf(IggyTimeoutException.class);
                assertThat(payload.refCnt()).isZero();
                assertThat(channel.outboundMessages()).isEmpty();
            } finally {
                channel.finishAndReleaseAll();
                link.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldBlockACommittingPollOnlyWhenItsFrameCouldHaveReachedTheServer(boolean written) throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var link = connection(socket);
            var server = serve(socket, request -> Response.success(OPERATION_REGISTER, registerBody(1)));
            var owner = link.sessionOwner();
            var failure = new IggyConnectionException("write failed");
            var channel = new EmbeddedChannel(new VsrResponseHandler(owner, ignored -> {}));
            try {
                login(link);
                if (!written) {
                    channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
                        @Override
                        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                            ((ByteBuf) message).release();
                            promise.setFailure(failure);
                        }
                    });
                }
                var state = new TransientFailoverState();
                state.startIn(owner);
                var lane = new ConsensusSession.LaneKey(7, 0, true);
                state.setLanes(List.of(lane));
                ByteBuf payload = PollRouterTest.pollPayload();
                payload.setByte(payload.writerIndex() - 1, 1);
                var result = new CompletableFuture<ByteBuf>();
                link.sendFrame(
                        channel,
                        payload,
                        CommandCode.Messages.POLL.getValue(),
                        result,
                        new CompletableFuture<>(),
                        link.operationDeadline(),
                        state);
                if (written) {
                    assertThat(channel.outboundMessages()).hasSize(1);
                    channel.close();
                    var recovery = owner.unresolvedFetch();
                    assertThat(recovery).isNotNull();
                    assertThat(recovery.getErrorCode()).isEqualTo(IggyErrorCode.FETCH_PROGRESS_UNCERTAIN);
                    assertThatThrownBy(result::join).hasCauseInstanceOf(IggyOperationException.class);
                    assertThatThrownBy(() -> owner.checkRetained(lane, false))
                            .isInstanceOf(IggyOperationException.class);
                    owner.abandon(recovery.getOperationId());
                } else {
                    assertThatThrownBy(result::join).hasCause(failure);
                    state.ticket().complete();
                }
                assertThat(owner.unresolvedFetch()).isNull();
                owner.checkRetained(lane, false);
            } finally {
                channel.finishAndReleaseAll();
                link.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    private static void login(AsyncTcpConnection link) throws Exception {
        link.connect().get(5, TimeUnit.SECONDS);
        new UsersTcpClient(() -> link).login("alice", "initial-password").get(5, TimeUnit.SECONDS);
    }
}
