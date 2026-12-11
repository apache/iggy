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
import io.netty.channel.Channel;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.serde.CommandCode;

import java.util.concurrent.CompletableFuture;

final class SessionProtocol {
    private static final int REGISTER_RESPONSE_MIN_BYTES = 17;
    private volatile int version = VsrRequestEncoder.MIN_PROTOCOL_VERSION;

    int version() {
        return version;
    }

    CompletableFuture<ByteBuf> register(
            AsyncTcpConnection connection,
            VsrRequestEncoder encoder,
            Channel channel,
            long deadline,
            CompletableFuture<ByteBuf> result,
            boolean login) {
        var owner = connection.sessionOwner();
        long generation = owner.generation() + (login ? 1 : 0);
        var registered = new CompletableFuture<ByteBuf>();
        registered.whenComplete((response, failure) -> {
            if (failure != null) {
                result.completeExceptionally(failure);
                return;
            }
            try {
                if (!current(connection, owner, generation)) {
                    throw new IggyNotConnectedException("Session changed before protocol negotiation");
                }
                long session = owner.boundSession();
                validate(response, session);
                int declared = VsrRequestEncoder.negotiatedProtocol(
                        response.getIntLE(response.readerIndex() + Integer.BYTES + Long.BYTES));
                CompletableFuture<Integer> negotiated = declared == VsrRequestEncoder.MIN_PROTOCOL_VERSION
                        ? CompletableFuture.completedFuture(declared)
                        : bind(connection, encoder, channel, deadline, session, declared);
                negotiated.whenComplete((protocol, error) -> {
                    if (error != null || !current(connection, owner, generation)) {
                        response.release();
                        result.completeExceptionally(
                                error != null
                                        ? error
                                        : new IggyNotConnectedException("Session changed during protocol negotiation"));
                    } else {
                        version = protocol;
                        AsyncTcpConnection.completeWithResponse(result, response, null);
                    }
                });
            } catch (RuntimeException error) {
                response.release();
                result.completeExceptionally(error);
            }
        });
        return registered;
    }

    private static CompletableFuture<Integer> bind(
            AsyncTcpConnection connection,
            VsrRequestEncoder encoder,
            Channel channel,
            long deadline,
            long session,
            int version) {
        var result = new CompletableFuture<ByteBuf>();
        var state = new AsyncTcpConnection.TransientFailoverState();
        state.startIn(connection.sessionOwner());
        connection.sendAdmittedFrame(
                channel,
                encoder.bindSession(channel.alloc(), version),
                CommandCode.System.BIND_SESSION.getValue(),
                result,
                result,
                deadline,
                state);
        return result.thenApply(response -> {
                    try {
                        validate(response, session);
                        return version;
                    } finally {
                        response.release();
                    }
                })
                .exceptionallyCompose(error -> {
                    var server = AsyncTcpConnection.findServerError(error);
                    if (version != VsrRequestEncoder.MIN_PROTOCOL_VERSION
                            && server != null
                            && server.getRawErrorCode() == IggyErrorCode.INCOMPATIBLE_PROTOCOL_VERSION.getCode()) {
                        return bind(
                                connection,
                                encoder,
                                channel,
                                deadline,
                                session,
                                VsrRequestEncoder.MIN_PROTOCOL_VERSION);
                    }
                    return CompletableFuture.failedFuture(error);
                });
    }

    private static boolean current(AsyncTcpConnection connection, ConsensusSession owner, long generation) {
        return owner == connection.sessionOwner() && generation == owner.generation();
    }

    private static void validate(ByteBuf response, long session) {
        if (response.readableBytes() < REGISTER_RESPONSE_MIN_BYTES
                || response.getLongLE(response.readerIndex() + Integer.BYTES) != session) {
            throw new IggyNotConnectedException("BindSession returned a different session epoch");
        }
    }
}
