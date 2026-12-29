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
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.iggy.client.async.tcp.AsyncTcpConnection.AuthenticationSnapshot;
import org.apache.iggy.client.async.tcp.AsyncTcpConnection.TransientFailoverState;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggyAuthenticatorTest {
    private final AsyncTcpConnection connection = new AsyncTcpConnection(
            "127.0.0.1",
            8090,
            false,
            Optional.empty(),
            new AsyncTcpConnection.TcpConnectionPoolConfig(),
            Optional.empty());
    private final EmbeddedChannel channel = new EmbeddedChannel();

    @AfterEach
    void close() throws Exception {
        channel.finishAndReleaseAll();
        connection.close().get(5, TimeUnit.SECONDS);
    }

    @Test
    void shouldReleaseLoginAndLeaveTheChannelUnauthenticatedAfterASynchronousFailure() {
        var generation = new AtomicLong(1);
        ByteBuf failed = Unpooled.buffer().writeByte(1);
        var failure = new IllegalStateException("login refused");
        var first = IggyAuthenticator.ensureAuthenticated(channel, failed, generation, ignored -> {
            throw failure;
        });
        assertThatThrownBy(first::join).hasCause(failure);
        assertThat(failed.refCnt()).isZero();

        ByteBuf response = Unpooled.buffer().writeIntLE(42);
        IggyAuthenticator.ensureAuthenticated(channel, Unpooled.buffer(), generation, payload -> {
                    payload.release();
                    return CompletableFuture.completedFuture(response);
                })
                .join();
        assertThat(response.refCnt()).isZero();
        ByteBuf duplicate = Unpooled.buffer().writeByte(2);
        IggyAuthenticator.ensureAuthenticated(channel, duplicate, generation, ignored -> {
                    throw new AssertionError("duplicate login in the same generation");
                })
                .join();
        assertThat(duplicate.refCnt()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldMarkMissingSessionForALogoutThatCannotWaitForALogin(boolean signingIn) {
        if (signingIn) {
            connection.sessionOwner().beginSignIn();
        }
        var state = startCall();
        state.keepsLineage();
        var result =
                IggyAuthenticator.awaitAuthentication(connection, connection.operationDeadline(), state, () -> false);
        if (signingIn) {
            assertServerError(result, IggyErrorCode.UNAUTHENTICATED.getCode());
        } else {
            assertThatThrownBy(result::join).hasCauseInstanceOf(IggyNotConnectedException.class);
        }
        assertThat(state.isLocalNoSession()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRefuseChannelAuthenticationWithoutASnapshot(boolean keepsLineage) {
        var state = startCall();
        if (keepsLineage) {
            state.keepsLineage();
        }
        var result = IggyAuthenticator.authenticate(connection, channel, connection.operationDeadline(), state);
        assertThatThrownBy(result::join).hasCauseInstanceOf(IggyNotConnectedException.class);
        assertThat(state.isLocalNoSession()).isEqualTo(keepsLineage);
        assertThat(channel.outboundMessages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDiscardThePreparedLoginIfTheSessionCannotBeRecreated(boolean signedOut) {
        var state = startCall();
        if (signedOut) {
            connection.sessionOwner().endLineage();
        } else {
            state.keepsLineage();
        }
        ByteBuf payload = Unpooled.buffer().writeByte(1);
        var snapshot = new AuthenticationSnapshot(CommandCode.User.LOGIN.getValue(), payload, 1);
        var result = IggyAuthenticator.sendAuthenticationFrame(
                connection, channel, snapshot, connection.operationDeadline(), state);
        if (signedOut) {
            assertServerError(result, IggyErrorCode.UNAUTHENTICATED.getCode());
        } else {
            assertThatThrownBy(result::join).hasCauseInstanceOf(IggyNotConnectedException.class);
            assertThat(state.isLocalNoSession()).isTrue();
        }
        assertThat(payload.refCnt()).isZero();
        assertThat(channel.outboundMessages()).isEmpty();
    }

    @Test
    void shouldEndPendingAuthenticationOnSignOutAndRejectThePreviousCall() {
        var state = startCall();
        var waiting = connection.awaitAuthenticated(state.lineage(), connection.operationDeadline());
        assertThat(waiting).isNotDone();
        connection.sessionOwner().endLineage();
        assertServerError(waiting, IggyErrorCode.UNAUTHENTICATED.getCode());

        ByteBuf request = Unpooled.buffer().writeByte(1);
        var result = new CompletableFuture<ByteBuf>();
        var call = new AsyncTcpConnection.Call(
                CommandCode.User.GET.getValue(), null, connection.operationDeadline(), result, state);
        IggyAuthenticator.attempt(connection, call, request, 0);
        assertServerError(result, IggyErrorCode.UNAUTHENTICATED.getCode());
        assertThat(request.refCnt()).isZero();
    }

    @Test
    void shouldEndConnectionAuthenticationAtItsDeadlineOrOnClose() throws Exception {
        long lineage = connection.sessionOwner().lineage();
        var expired = connection.awaitAuthenticated(lineage, System.nanoTime());
        assertServerError(expired, AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
        var pending = connection.awaitAuthenticated(lineage, connection.operationDeadline());
        connection.close().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(IggyNotConnectedException.class);
        assertThatThrownBy(() -> connection
                        .awaitAuthenticated(lineage, connection.operationDeadline())
                        .join())
                .hasCauseInstanceOf(IggyNotConnectedException.class);
    }

    @Test
    void shouldKeepNewerCredentialsAfterARefusedAutomaticLogin() {
        var state = startCall();
        SessionLogin login = connection.sessionLogin();
        login.set(CommandCode.PersonalAccessToken.LOGIN.getValue(), new byte[] {1, 'a'});
        long attempted = login.version();
        login.set(CommandCode.PersonalAccessToken.LOGIN.getValue(), new byte[] {1, 'b'});
        connection.forgetRefusedSignIn(
                connection.sessionOwner().generation(),
                attempted,
                state,
                startCall(),
                new IggyServerException(IggyErrorCode.INVALID_CREDENTIALS.getCode()));

        var retained = login.snapshot().orElseThrow();
        try {
            assertThat(retained.payload().readUnsignedByte()).isOne();
            assertThat(retained.payload().readByte()).isEqualTo((byte) 'b');
            assertThat(state.signedOut()).isFalse();
        } finally {
            retained.payload().release();
        }
    }

    private TransientFailoverState startCall() {
        var state = new TransientFailoverState();
        state.startIn(connection.consensusSession());
        return state;
    }
}
