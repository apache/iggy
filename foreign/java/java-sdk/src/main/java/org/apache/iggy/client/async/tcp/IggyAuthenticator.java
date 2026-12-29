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
import io.netty.channel.Channel;
import io.netty.util.AttributeKey;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.serde.CommandCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

final class IggyAuthenticator {
    private static final Logger log = LoggerFactory.getLogger(IggyAuthenticator.class);
    private static final AttributeKey<Long> AUTH_GENERATION_KEY = AttributeKey.valueOf("AUTH_GENERATION");

    private IggyAuthenticator() {}

    /**
     * Ensures the channel is authenticated for the current authentication generation.
     * If the channel's stored generation matches the current one, it is already authenticated.
     * Otherwise, sends a login command on the channel and updates the generation on success.
     *
     * @param channel           the channel to authenticate
     * @param loginPayload      the login payload to send (will be released by this method)
     * @param currentGeneration the current authentication generation counter
     * @param login             sends the login payload through the connection's retry path
     * @return a future that completes when authentication is done
     */
    static CompletableFuture<Void> ensureAuthenticated(
            Channel channel,
            ByteBuf loginPayload,
            AtomicLong currentGeneration,
            Function<ByteBuf, CompletableFuture<ByteBuf>> login) {
        Long channelGeneration = channel.attr(AUTH_GENERATION_KEY).get();
        long requiredGeneration = currentGeneration.get();

        if (channelGeneration != null && channelGeneration == requiredGeneration) {
            loginPayload.release();
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<ByteBuf> loginFuture;
        try {
            loginFuture = login.apply(loginPayload);
        } catch (RuntimeException loginError) {
            loginPayload.release();
            return CompletableFuture.failedFuture(loginError);
        }

        return loginFuture.thenAccept(result -> {
            try {
                channel.attr(AUTH_GENERATION_KEY).set(currentGeneration.get());
                log.debug("Channel {} authenticated successfully", channel.id());
            } finally {
                result.release();
            }
        });
    }

    static void attempt(
            AsyncTcpConnection connection,
            AsyncTcpConnection.Call call,
            ByteBuf payload,
            long requiredSessionGeneration) {
        var state = call.state();
        if (state.signedOut()) {
            payload.release();
            call.fail(state.lineageEnded(null));
        } else if (connection.isAuthenticated()
                || TcpConnectionSupport.isLoginCode(call.commandCode())
                || connection.isAllowedBeforeAuthentication(call.commandCode())) {
            connection.acquireForCall(call, payload, requiredSessionGeneration);
        } else {
            connection.awaitAuthentication(call.deadline(), state).whenComplete((ignored, error) -> {
                if (error != null || call.over()) {
                    payload.release();
                    call.fail(error != null ? error : AsyncTcpConnection.notAccepted());
                } else {
                    attempt(connection, call, payload, requiredSessionGeneration);
                }
            });
        }
    }

    static CompletableFuture<Void> awaitAuthentication(
            AsyncTcpConnection connection,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            BooleanSupplier signInOwed) {
        if (connection.isAuthenticated()) {
            return CompletableFuture.completedFuture(null);
        }
        if (connection.sessionOwner().signingIn()) {
            if (state.isKeepingLineage() && !connection.consensusSession().isBound()) {
                state.markLocalNoSession();
            }
            return CompletableFuture.failedFuture(new IggyServerException(IggyErrorCode.UNAUTHENTICATED.getCode()));
        }
        if (!signInOwed.getAsBoolean()) {
            if (state.isKeepingLineage() && !connection.consensusSession().isBound()) {
                state.markLocalNoSession();
            }
            return CompletableFuture.failedFuture(notSignedIn(connection));
        }
        // Wait for the shared session when unbound, then wait for this connection itself to become authenticated
        // (or closed / lineage-ended) so a bound session on another connection never spins the event loop.
        if (!connection.sessionOwner().isBound()) {
            return connection
                    .sessionOwner()
                    .awaitSession(state.lineage(), deadline, connection.eventLoop())
                    .thenComposeAsync(
                            ignored -> connection.isAuthenticated()
                                    ? CompletableFuture.completedFuture(null)
                                    : connection.awaitAuthenticated(state.lineage(), deadline),
                            connection.eventLoop());
        }
        return connection.awaitAuthenticated(state.lineage(), deadline);
    }

    static CompletableFuture<Void> authenticate(
            AsyncTcpConnection connection,
            Channel channel,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        if (state.isKeepingLineage() && !connection.consensusSession().isBound()) {
            state.markLocalNoSession();
            return CompletableFuture.failedFuture(notSignedIn(connection));
        }
        if (connection.isAuthenticated()) {
            Long channelGeneration = channel.attr(AUTH_GENERATION_KEY).get();
            if (channelGeneration != null
                    && channelGeneration
                            == connection.authenticationGeneration().get()) {
                return CompletableFuture.completedFuture(null);
            }
        }
        var authentication = connection.authenticationSnapshot();
        if (authentication.isEmpty()) {
            if (state.isKeepingLineage() && !connection.consensusSession().isBound()) {
                state.markLocalNoSession();
            }
            return CompletableFuture.failedFuture(notSignedIn(connection));
        }
        var snapshot = authentication.get();
        return ensureAuthenticated(
                channel,
                snapshot.payload(),
                connection.authenticationGeneration(),
                ignored -> sendAuthenticationFrame(connection, channel, snapshot, deadline, state));
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    static CompletableFuture<ByteBuf> sendAuthenticationFrame(
            AsyncTcpConnection connection,
            Channel channel,
            AsyncTcpConnection.AuthenticationSnapshot authentication,
            long requestDeadlineNanos,
            AsyncTcpConnection.TransientFailoverState callerState) {
        ConsensusSession consensusSession = connection.consensusSession();
        ByteBuf payload = authentication.payload();
        if (consensusSession.isBound()) {
            long[] identity = consensusSession.identity();
            ByteBuf binding = connection.vsrEncoder().bindSession(channel.alloc());
            CompletableFuture<ByteBuf> bindingFuture = new CompletableFuture<>();
            AsyncTcpConnection.TransientFailoverState bindState = new AsyncTcpConnection.TransientFailoverState();
            bindState.startIn(consensusSession);
            connection.sendFrame(
                    channel,
                    binding,
                    CommandCode.System.BIND_SESSION.getValue(),
                    bindingFuture,
                    bindingFuture,
                    requestDeadlineNanos,
                    bindState);
            return bindingFuture
                    .handle((response, error) -> {
                        if (error == null) {
                            payload.release();
                            return CompletableFuture.completedFuture(response);
                        }
                        IggyServerException serverError = TcpConnectionSupport.findServerError(error);
                        if (serverError != null) {
                            // A stale client eviction drops the link and keeps the session, so the request
                            // binds it again on a new link.
                            if (serverError.getRawErrorCode() == IggyErrorCode.STALE_CLIENT.getCode()
                                    && AsyncTcpConnection.lostLink(bindState, serverError)) {
                                payload.release();
                                return CompletableFuture.<ByteBuf>failedFuture(new IggyConnectionException(
                                        "The server dropped the link during BindSession", serverError));
                            }
                            if (serverError.getRawErrorCode() == IggyErrorCode.UNAUTHENTICATED.getCode()
                                    || serverError.getRawErrorCode() == IggyErrorCode.STALE_CLIENT.getCode()) {
                                payload.release();
                                if (callerState.signedOut() || bindState.signedOut()) {
                                    return CompletableFuture.<ByteBuf>failedFuture(
                                            callerState.signedOut()
                                                    ? callerState.lineageEnded(error)
                                                    : bindState.lineageEnded(error));
                                }
                                connection.resetRefusedSession(identity[0], identity[1], serverError.getRawErrorCode());
                                if (callerState.isKeepingLineage()) {
                                    callerState.markLocalNoSession();
                                    return CompletableFuture.<ByteBuf>failedFuture(notSignedIn(connection));
                                }
                                return signInAfterRefusedBind(connection, channel, requestDeadlineNanos, callerState);
                            }
                        }
                        payload.release();
                        return CompletableFuture.<ByteBuf>failedFuture(error);
                    })
                    .thenCompose(Function.identity());
        }
        if (callerState.signedOut()) {
            payload.release();
            return CompletableFuture.failedFuture(callerState.lineageEnded(null));
        }
        if (callerState.isKeepingLineage()) {
            payload.release();
            callerState.markLocalNoSession();
            return CompletableFuture.failedFuture(notSignedIn(connection));
        }
        long generation = consensusSession.owner().generation();
        OptionalLong expectedUserId = connection.sessionLogin().expectedUserId();
        CompletableFuture<ByteBuf> loginFuture = new CompletableFuture<>();
        AsyncTcpConnection.TransientFailoverState signInState = new AsyncTcpConnection.TransientFailoverState();
        signInState.startIn(consensusSession);
        connection.sendFrame(
                channel,
                payload,
                authentication.commandCode(),
                loginFuture,
                loginFuture,
                requestDeadlineNanos,
                signInState);
        return loginFuture
                .handle((response, error) -> {
                    if (error == null && expectedUserId.isPresent() && response.readableBytes() >= Integer.BYTES) {
                        long returnedUserId = response.getUnsignedIntLE(response.readerIndex());
                        if (returnedUserId != expectedUserId.getAsLong()) {
                            response.release();
                            IggyServerException mismatch =
                                    new IggyServerException(IggyErrorCode.UNAUTHENTICATED.getCode());
                            long currentGeneration = consensusSession.owner().generation();
                            connection.forgetRefusedSignIn(
                                    currentGeneration, authentication.version(), signInState, callerState, mismatch);
                            connection.discardAuthentication();
                            consensusSession.reset();
                            return CompletableFuture.<ByteBuf>failedFuture(mismatch);
                        }
                    }
                    if (error != null) {
                        connection.forgetRefusedSignIn(
                                generation, authentication.version(), signInState, callerState, error);
                        return CompletableFuture.<ByteBuf>failedFuture(error);
                    }
                    return CompletableFuture.completedFuture(response);
                })
                .thenCompose(Function.identity());
    }

    /** Uses credentials after any change that committed while the refused bind awaited its reply. */
    private static CompletableFuture<ByteBuf> signInAfterRefusedBind(
            AsyncTcpConnection connection,
            Channel channel,
            long requestDeadlineNanos,
            AsyncTcpConnection.TransientFailoverState callerState) {
        if (callerState.signedOut()) {
            return CompletableFuture.failedFuture(callerState.lineageEnded(null));
        }
        if (!channel.isActive()) {
            return CompletableFuture.failedFuture(
                    new IggyConnectionException("The server dropped the link during BindSession"));
        }
        return connection
                .authenticationSnapshot()
                .map(current ->
                        sendAuthenticationFrame(connection, channel, current, requestDeadlineNanos, callerState))
                .orElseGet(() -> CompletableFuture.failedFuture(notSignedIn(connection)));
    }

    /** Logs out first because a bound connection would replay its original Register identity. */
    static CompletableFuture<ByteBuf> logoutThenLogin(
            AsyncTcpConnection connection, int commandCode, ByteBuf payload, long deadline) {
        ConsensusSession consensusSession = connection.consensusSession();
        // A sign-in ends the lineage once, as in Rust. The client already did it for a link that follows its session.
        if (consensusSession.owner() == consensusSession) {
            consensusSession.endLineage();
        }
        AsyncTcpConnection.TransientFailoverState signInState = new AsyncTcpConnection.TransientFailoverState();
        signInState.startIn(consensusSession);
        signInState.skipLogout();
        if (!consensusSession.isBound() || !connection.isAuthenticated()) {
            if (signInState.signedOut()) {
                payload.release();
                return CompletableFuture.failedFuture(signInState.lineageEnded(null));
            }
            return connection.send(commandCode, payload, deadline, signInState);
        }
        AsyncTcpConnection.TransientFailoverState logout = signInState.nextHistory();
        logout.keepsLineage();
        return connection
                .send(CommandCode.User.LOGOUT.getValue(), Unpooled.EMPTY_BUFFER, deadline, logout)
                .handle((logoutResponse, logoutError) -> {
                    if (logoutError == null) {
                        logoutResponse.release();
                        return null;
                    }
                    if (!signInState.signedOut() && logout.isLocalNoSession()) {
                        return null;
                    }
                    payload.release();
                    throw new CompletionException(logoutError);
                })
                .thenCompose(ignored -> {
                    if (signInState.signedOut()) {
                        payload.release();
                        return CompletableFuture.failedFuture(signInState.lineageEnded(null));
                    }
                    return connection.send(commandCode, payload, deadline, signInState);
                });
    }

    /**
     * The error of a call that needs a session while no sign-in can bring one: 40 once the caller began a sign-in,
     * as in Rust, so after a logout, a refused automatic sign-in or a failed sign-in. Before that, the caller has to
     * sign in first.
     */
    static RuntimeException notSignedIn(AsyncTcpConnection connection) {
        return connection.sessionOwner().beganSignIn()
                ? new IggyServerException(IggyErrorCode.UNAUTHENTICATED.getCode())
                : new IggyNotConnectedException(AsyncTcpConnection.NOT_AUTHENTICATED);
    }

    static void setAuthGeneration(Channel channel, long generation) {
        channel.attr(AUTH_GENERATION_KEY).set(generation);
    }

    static void clearAuthGeneration(Channel channel) {
        channel.attr(AUTH_GENERATION_KEY).set(null);
    }
}
