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

package org.apache.iggy.client.async.tcp.vsr;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.CommandCode;

import java.security.SecureRandom;
import java.util.Arrays;

/**
 * Encodes a (code, payload) command into a VSR request frame:
 * a 256-byte {@code RequestHeader} followed by the unchanged command payload.
 * Login codes are rewritten to the {@code LoginRegister} exchange; every
 * other payload is passed through byte-identical.
 *
 * <p>Mirrors {@code encode_request_header} in {@code core/sdk/src/vsr.rs}.
 */
public final class VsrRequestEncoder {

    public static final int MIN_PROTOCOL_VERSION = VsrLoginCodec.MIN_PROTOCOL_VERSION;
    public static final int PLACEMENT_PROTOCOL = VsrLoginCodec.PLACEMENT_PROTOCOL;
    public static final int ROUTES_BY_EPOCH = VsrLoginCodec.ROUTES_BY_EPOCH;

    private static final int LOGIN_USER_CODE = 38;
    private static final int LOGIN_REGISTER_CODE = 40;
    private static final int LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE = 44;
    private static final int LOGIN_REGISTER_WITH_PAT_CODE = 45;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final byte[] ZERO_IDENTIFIER = new byte[16];

    private final ConsensusSession session;

    public VsrRequestEncoder(ConsensusSession session) {
        this.session = session;
    }

    public static int negotiatedProtocol(int advertised) {
        int version = Math.min(advertised & ~ROUTES_BY_EPOCH, VsrLoginCodec.PROTOCOL_VERSION);
        return version < VsrLoginCodec.PLACEMENT_PROTOCOL ? MIN_PROTOCOL_VERSION : version | ROUTES_BY_EPOCH;
    }

    public static ByteBuf bindSession(
            ByteBufAllocator alloc, long clientLow, long clientHigh, long session, long watermark, byte[] bindSecret) {
        return VsrLoginCodec.bindSession(alloc, clientLow, clientHigh, session, watermark, bindSecret);
    }

    public ByteBuf bindSession(ByteBufAllocator alloc, int protocol) {
        ByteBuf body = bindSession(alloc);
        body.setIntLE(body.readerIndex(), protocol);
        return body;
    }

    public ByteBuf bindSession(ByteBufAllocator alloc) {
        synchronized (session) {
            return bindSession(
                    alloc,
                    session.clientIdLow(),
                    session.clientIdHigh(),
                    session.boundSession(),
                    session.metadataWatermark(),
                    session.bindSecret());
        }
    }

    /**
     * Builds the full request frame. The caller keeps ownership of
     * {@code payload}; its reader index is not advanced.
     */
    public ByteBuf encode(ByteBufAllocator alloc, int commandCode, ByteBuf payload) {
        return encode(alloc, commandCode, payload, PartitionContext.EMPTY);
    }

    public ByteBuf encode(ByteBufAllocator alloc, int commandCode, ByteBuf payload, PartitionContext context) {
        return encode(alloc, commandCode, payload, context, 0);
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    public ByteBuf encode(
            ByteBufAllocator alloc,
            int commandCode,
            ByteBuf payload,
            PartitionContext context,
            long retainedRequestId) {
        int operation;
        long requestId;
        long sessionId;
        ByteBuf body;
        boolean releaseBody = false;

        if (commandCode == LOGIN_USER_CODE || commandCode == LOGIN_REGISTER_CODE) {
            requestId = session.beginRegister();
            body = VsrLoginCodec.rewriteUserLogin(alloc, payload, session.bindSecret());
            releaseBody = true;
            operation = VsrOperation.REGISTER;
            sessionId = 0;
        } else if (commandCode == LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE
                || commandCode == LOGIN_REGISTER_WITH_PAT_CODE) {
            requestId = session.beginRegister();
            body = VsrLoginCodec.rewritePatLogin(alloc, payload, session.bindSecret());
            releaseBody = true;
            operation = VsrOperation.REGISTER;
            sessionId = 0;
        } else {
            body = payload;
            operation = VsrOperation.operationForCode(commandCode);
            if (operation == VsrOperation.NON_REPLICATED) {
                // Non-replicated ops bypass dedup but still need a unique
                // correlation id. Bootstrap ping and cluster metadata remain
                // sessionless before login.
                requestId = retainedRequestId != 0 ? retainedRequestId : session.nextCorrelationId();
                sessionId = session.sessionOrZero();
            } else {
                // Partition ops consume the dedup counter too: dedup needs each
                // send to carry a distinct number, and the metadata watermark
                // tolerates the gaps.
                sessionId = session.boundSession();
                requestId = retainedRequestId != 0 ? retainedRequestId : session.nextRequestId();
            }
        }

        try {
            int totalSize = VsrHeaders.HEADER_SIZE + body.readableBytes();
            ByteBuf frame = alloc.buffer(totalSize);
            frame.writeZero(VsrHeaders.HEADER_SIZE);
            frame.setIntLE(VsrHeaders.SIZE_OFFSET, totalSize);
            frame.setByte(VsrHeaders.COMMAND_OFFSET, VsrHeaders.COMMAND_REQUEST);
            frame.setLongLE(VsrHeaders.REQUEST_CLIENT_OFFSET, session.clientIdLow());
            frame.setLongLE(VsrHeaders.REQUEST_CLIENT_OFFSET + 8, session.clientIdHigh());
            stampRequestIdentifier(frame, operation);
            frame.setLongLE(VsrHeaders.REQUEST_ID_OFFSET, requestId);
            frame.setByte(VsrHeaders.REQUEST_OPERATION_OFFSET, operation);
            frame.setLongLE(VsrHeaders.REQUEST_SESSION_OFFSET, sessionId);
            // Each fetch target carries its own fence. The header names only the metadata the session saw, so a
            // replica that has not applied it answers 58 instead of judging the targets against older group state.
            if (commandCode == CommandCode.Messages.FETCH_MESSAGES.getValue()
                    || commandCode == CommandCode.Messages.FETCH_MESSAGES_FROM_REPLICA.getValue()) {
                frame.setLongLE(VsrHeaders.REQUEST_METADATA_OP_OFFSET, session.metadataWatermark());
            } else {
                frame.setLongLE(
                        VsrHeaders.REQUEST_INCARNATION_OFFSET,
                        context.incarnation().longValue());
                frame.setLongLE(
                        VsrHeaders.REQUEST_OWNER_GENERATION_OFFSET,
                        context.ownerGeneration().longValue());
                frame.setLongLE(
                        VsrHeaders.REQUEST_METADATA_OP_OFFSET,
                        context.equals(PartitionContext.EMPTY)
                                ? session.metadataWatermark()
                                : context.metadataOp().longValue());
            }
            if (operation == VsrOperation.NON_REPLICATED) {
                frame.setIntLE(VsrHeaders.REQUEST_RESERVED_CODE_OFFSET, commandCode);
            }
            frame.writeBytes(body, body.readerIndex(), body.readableBytes());
            return frame;
        } finally {
            if (releaseBody) {
                body.release();
            }
        }
    }

    private void stampRequestIdentifier(ByteBuf frame, int operation) {
        if (operation == VsrOperation.REGISTER) {
            frame.setLongLE(VsrHeaders.REQUEST_CHECKSUM_OFFSET, session.registerIdentifierLow());
            frame.setLongLE(VsrHeaders.REQUEST_CHECKSUM_OFFSET + 8, session.registerIdentifierHigh());
        } else if (operation != VsrOperation.NON_REPLICATED && operation < VsrOperation.SEND_MESSAGES) {
            byte[] identifier = new byte[16];
            do {
                RANDOM.nextBytes(identifier);
            } while (Arrays.equals(identifier, ZERO_IDENTIFIER));
            frame.setBytes(VsrHeaders.REQUEST_CHECKSUM_OFFSET, identifier);
        }
    }
}
