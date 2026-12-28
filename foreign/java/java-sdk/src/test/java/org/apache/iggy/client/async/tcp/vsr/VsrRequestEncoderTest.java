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
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VsrRequestEncoderTest {

    private static final int LOGIN_USER_CODE = 38;
    private static final int PING_CODE = 1;
    private static final int GET_CLUSTER_METADATA_CODE = 12;
    private static final int CREATE_STREAM_CODE = 202;
    private static final int SEND_MESSAGES_CODE = 101;

    private final ConsensusSession session = new ConsensusSession();
    private final VsrRequestEncoder encoder = new VsrRequestEncoder(session);
    private final ByteBufAllocator alloc = ByteBufAllocator.DEFAULT;

    @Test
    void shouldKeepGeneratedClientIdsOutsideServerRangeAfterReset() {
        int samples = 64;
        for (int sample = 0; sample < samples; sample++) {
            assertThat(session.clientIdHigh()).isNotNegative();
            assertThat(session.clientIdLow() | session.clientIdHigh()).isNotZero();
            session.reset();
        }
    }

    @Test
    void shouldBuildRegisterFrameForLogin() {
        ByteBuf payload = loginUserPayload();
        ByteBuf frame = encoder.encode(alloc, LOGIN_USER_CODE, payload);
        payload.release();

        try {
            assertThat(frame.getUnsignedByte(VsrHeaders.COMMAND_OFFSET)).isEqualTo((short) VsrHeaders.COMMAND_REQUEST);
            assertThat(frame.getUnsignedByte(VsrHeaders.REQUEST_OPERATION_OFFSET))
                    .isEqualTo((short) VsrOperation.REGISTER);
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isZero();
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isZero();
            assertThat(frame.getUnsignedIntLE(VsrHeaders.SIZE_OFFSET)).isEqualTo(frame.readableBytes());

            // Body starts with the ClientVersionInfo prefix.
            int bodyStart = VsrHeaders.HEADER_SIZE;
            assertThat(frame.getIntLE(bodyStart)).isEqualTo(VsrLoginCodec.MIN_PROTOCOL_VERSION);
            int sdkNameLength = frame.getUnsignedByte(bodyStart + 4);
            byte[] sdkName = new byte[sdkNameLength];
            frame.getBytes(bodyStart + 5, sdkName);
            assertThat(new String(sdkName, StandardCharsets.UTF_8)).isEqualTo(VsrLoginCodec.SDK_NAME);
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldStampCodeAndZeroSessionForPing() {
        ByteBuf frame = encoder.encode(alloc, PING_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(frame.getUnsignedByte(VsrHeaders.REQUEST_OPERATION_OFFSET))
                    .isEqualTo((short) VsrOperation.NON_REPLICATED);
            assertThat(frame.getIntLE(VsrHeaders.REQUEST_RESERVED_CODE_OFFSET)).isEqualTo(PING_CODE);
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isZero();
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldKeepPreAuthClusterMetadataSessionlessWithAUniqueRequestId() {
        ByteBuf frame = encoder.encode(alloc, GET_CLUSTER_METADATA_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(frame.getUnsignedByte(VsrHeaders.REQUEST_OPERATION_OFFSET))
                    .isEqualTo((short) VsrOperation.NON_REPLICATED);
            assertThat(frame.getIntLE(VsrHeaders.REQUEST_RESERVED_CODE_OFFSET)).isEqualTo(GET_CLUSTER_METADATA_CODE);
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(1);
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isZero();
            assertThat(session.currentRequestId()).isEqualTo(2);
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldRejectReplicatedCommandBeforeLogin() {
        assertThatThrownBy(() -> encoder.encode(alloc, CREATE_STREAM_CODE, Unpooled.EMPTY_BUFFER))
                .isInstanceOf(IggyNotConnectedException.class);
    }

    @Test
    void shouldAdvanceRequestIdsForReplicatedCommands() {
        session.beginRegister();
        session.bind(42);

        ByteBuf first = encoder.encode(alloc, CREATE_STREAM_CODE, Unpooled.EMPTY_BUFFER);
        ByteBuf second = encoder.encode(alloc, CREATE_STREAM_CODE, Unpooled.EMPTY_BUFFER);
        try {
            byte[] firstIdentifier = new byte[16];
            byte[] secondIdentifier = new byte[16];
            first.getBytes(VsrHeaders.REQUEST_CHECKSUM_OFFSET, firstIdentifier);
            second.getBytes(VsrHeaders.REQUEST_CHECKSUM_OFFSET, secondIdentifier);
            assertThat(firstIdentifier).isNotEqualTo(new byte[16]);
            assertThat(firstIdentifier).isNotEqualTo(secondIdentifier);
            ByteBuf retry = first.retainedDuplicate();
            try {
                byte[] retryIdentifier = new byte[16];
                retry.getBytes(VsrHeaders.REQUEST_CHECKSUM_OFFSET, retryIdentifier);
                assertThat(retryIdentifier).isEqualTo(firstIdentifier);
            } finally {
                retry.release();
            }
            assertThat(first.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(1);
            assertThat(second.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(2);
            assertThat(second.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isEqualTo(42);
        } finally {
            first.release();
            second.release();
        }
    }

    @Test
    void shouldConsumeTheDedupRequestIdForPartitionOps() {
        // Dedup identity requires each send to carry a distinct number, so
        // partition ops advance the dedup counter exactly like metadata ops
        // and the two planes interleave on one sequence.
        session.beginRegister();
        session.bind(42);

        ByteBuf firstPayload = sendMessagesPayload(2, 3, 4);
        ByteBuf secondPayload = sendMessagesPayload(2, 3, 4);
        ByteBuf first = encoder.encode(alloc, SEND_MESSAGES_CODE, firstPayload);
        ByteBuf second = encoder.encode(alloc, SEND_MESSAGES_CODE, secondPayload);
        firstPayload.release();
        secondPayload.release();
        ByteBuf metadata = encoder.encode(alloc, CREATE_STREAM_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(first.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(1);
            assertThat(second.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(2);
            assertThat(metadata.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(3);
            assertThat(session.currentRequestId()).isEqualTo(4);
        } finally {
            first.release();
            second.release();
            metadata.release();
        }
    }

    @Test
    void shouldPassPartitioningThroughForTheServerToResolve() {
        // The client no longer inspects the payload to route: balanced partitioning
        // reaches the server byte-identical instead of failing at encode time.
        session.beginRegister();
        session.bind(42);

        ByteBuf payload = balancedSendMessagesPayload(2, 3);
        ByteBuf frame = encoder.encode(alloc, SEND_MESSAGES_CODE, payload);
        try {
            assertThat(frame.getUnsignedIntLE(VsrHeaders.SIZE_OFFSET)).isEqualTo(frame.readableBytes());
            byte[] encodedBody = new byte[payload.readableBytes()];
            frame.getBytes(VsrHeaders.HEADER_SIZE, encodedBody);
            byte[] originalBody = new byte[payload.readableBytes()];
            payload.getBytes(payload.readerIndex(), originalBody);
            assertThat(encodedBody).isEqualTo(originalBody);
        } finally {
            frame.release();
            payload.release();
        }
    }

    @Test
    void shouldStampPartitionContextAtTheRequestHeaderOffsets() {
        session.beginRegister();
        session.bind(42);
        PartitionContext context =
                new PartitionContext(BigInteger.valueOf(17), BigInteger.valueOf(9), BigInteger.valueOf(52));

        ByteBuf payload = sendMessagesPayload(2, 3, 4);
        ByteBuf frame = encoder.encode(alloc, SEND_MESSAGES_CODE, payload, context);
        payload.release();
        try {
            // Literal offsets pin the Rust RequestHeader layout, so a wrong VsrHeaders constant fails here.
            assertThat(frame.getLongLE(200)).isEqualTo(17);
            assertThat(frame.getLongLE(208)).isEqualTo(9);
            assertThat(frame.getLongLE(216)).isEqualTo(52);
            byte[] reservedTail = new byte[32];
            frame.getBytes(224, reservedTail);
            assertThat(reservedTail).isEqualTo(new byte[32]);
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldNameOnlyTheSessionWatermarkInTheFetchHeaderAndKeepTheTargetFences() {
        session.bind(42);
        session.observeMetadata(52);
        ConsensusSession shared = new ConsensusSession();
        shared.bindShared(session, session.clientIdLow(), session.clientIdHigh(), 42, session.bindSecret());
        VsrRequestEncoder primary = new VsrRequestEncoder(shared);
        PartitionContext context =
                new PartitionContext(BigInteger.valueOf(17), BigInteger.valueOf(9), BigInteger.valueOf(49));
        ByteBuf payload = fetchPayload(4, 17, 9);
        byte[] originalBody = new byte[payload.readableBytes()];
        payload.getBytes(payload.readerIndex(), originalBody);

        try {
            for (PartitionContext supplied : List.of(PartitionContext.EMPTY, context)) {
                ByteBuf frame =
                        primary.encode(alloc, CommandCode.Messages.FETCH_MESSAGES.getValue(), payload, supplied);
                try {
                    assertThat(frame.getLongLE(VsrHeaders.REQUEST_INCARNATION_OFFSET))
                            .isZero();
                    assertThat(frame.getLongLE(VsrHeaders.REQUEST_OWNER_GENERATION_OFFSET))
                            .isZero();
                    assertThat(frame.getLongLE(VsrHeaders.REQUEST_METADATA_OP_OFFSET))
                            .isEqualTo(52);
                    assertThat(frame.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET))
                            .isEqualTo(42);
                    byte[] encodedBody = new byte[originalBody.length];
                    frame.getBytes(VsrHeaders.HEADER_SIZE, encodedBody);
                    assertThat(encodedBody).isEqualTo(originalBody);
                } finally {
                    frame.release();
                }
            }
        } finally {
            payload.release();
        }
    }

    @Test
    void shouldKeepMetadataFencesForDeferredPollsAndMetadataReads() {
        session.bind(42);
        session.observeMetadata(52);
        PartitionContext context =
                new PartitionContext(BigInteger.valueOf(17), BigInteger.valueOf(9), BigInteger.valueOf(49));
        ByteBuf fencedPoll =
                encoder.encode(alloc, CommandCode.Messages.POLL_DEFERRED.getValue(), Unpooled.EMPTY_BUFFER, context);
        ByteBuf poll = encoder.encode(alloc, CommandCode.Messages.POLL_DEFERRED.getValue(), Unpooled.EMPTY_BUFFER);
        ByteBuf metadata = encoder.encode(alloc, GET_CLUSTER_METADATA_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(fencedPoll.getLongLE(VsrHeaders.REQUEST_INCARNATION_OFFSET))
                    .isEqualTo(17);
            assertThat(fencedPoll.getLongLE(VsrHeaders.REQUEST_OWNER_GENERATION_OFFSET))
                    .isEqualTo(9);
            assertThat(fencedPoll.getLongLE(VsrHeaders.REQUEST_METADATA_OP_OFFSET))
                    .isEqualTo(49);
            assertThat(poll.getLongLE(VsrHeaders.REQUEST_METADATA_OP_OFFSET)).isEqualTo(52);
            assertThat(metadata.getLongLE(VsrHeaders.REQUEST_METADATA_OP_OFFSET))
                    .isEqualTo(52);
            assertThat(metadata.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isEqualTo(42);
        } finally {
            fencedPoll.release();
            poll.release();
            metadata.release();
        }
    }

    @Test
    void shouldRetainClientIdAndSecretWhenRegistrationIsRepeated() {
        ByteBuf firstLogin = loginUserPayload();
        encoder.encode(alloc, LOGIN_USER_CODE, firstLogin).release();
        firstLogin.release();
        long firstLow = session.clientIdLow();
        long firstHigh = session.clientIdHigh();
        byte[] firstSecret = session.bindSecret();
        session.bind(7);
        long firstGeneration = session.generation();

        ByteBuf secondLogin = loginUserPayload();
        encoder.encode(alloc, LOGIN_USER_CODE, secondLogin).release();
        secondLogin.release();

        assertThat(session.isBound()).isTrue();
        assertThat(session.clientIdLow()).isEqualTo(firstLow);
        assertThat(session.clientIdHigh()).isEqualTo(firstHigh);
        assertThat(session.bindSecret()).isEqualTo(firstSecret);
        assertThat(session.generation()).isEqualTo(firstGeneration);
    }

    @Test
    void shouldKeepUnsignedSharedEpochInEncodedRequest() {
        ConsensusSession parent = new ConsensusSession();
        parent.bind(Long.MIN_VALUE);
        byte[] secret = parent.bindSecret();
        session.bindShared(parent, parent.clientIdLow(), parent.clientIdHigh(), Long.MIN_VALUE, secret);
        ByteBuf frame = encoder.encode(alloc, PING_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(frame.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isEqualTo(Long.MIN_VALUE);
            assertThat(session.bindSecret(parent.clientIdLow(), parent.clientIdHigh(), Long.MIN_VALUE))
                    .isEqualTo(secret);
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldShareOneCounterAcrossCoordinatorReadsBindsAndPrimaryWrites() {
        session.bind(7);
        ConsensusSession shared = new ConsensusSession();
        shared.bindShared(session, session.clientIdLow(), session.clientIdHigh(), 7, session.bindSecret());
        VsrRequestEncoder primary = new VsrRequestEncoder(shared);
        ByteBuf read = encoder.encode(alloc, GET_CLUSTER_METADATA_CODE, Unpooled.EMPTY_BUFFER);
        ByteBuf bind = primary.encode(alloc, 20, Unpooled.EMPTY_BUFFER);
        ByteBuf payload = sendMessagesPayload(2, 3, 4);
        ByteBuf write = primary.encode(alloc, SEND_MESSAGES_CODE, payload);
        ByteBuf nextRead = encoder.encode(alloc, PING_CODE, Unpooled.EMPTY_BUFFER);
        try {
            assertThat(read.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(1);
            assertThat(bind.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(2);
            assertThat(write.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(3);
            assertThat(nextRead.getLongLE(VsrHeaders.REQUEST_ID_OFFSET)).isEqualTo(4);
            assertThat(write.getLongLE(VsrHeaders.REQUEST_CLIENT_OFFSET)).isEqualTo(session.clientIdLow());
            assertThat(write.getLongLE(VsrHeaders.REQUEST_SESSION_OFFSET)).isEqualTo(7);
        } finally {
            read.release();
            bind.release();
            write.release();
            nextRead.release();
            payload.release();
        }
    }

    @Test
    void shouldComposeDirectBodyWithoutCopyingAndPreserveWireLayout() {
        session.bind(42);
        int bodySize = 4096;
        ByteBuf directPayload = alloc.directBuffer(bodySize);
        ByteBuf heapPayload = Unpooled.buffer(bodySize);
        for (int index = 0; index < bodySize; index++) {
            byte value = (byte) (index * 31 + 7);
            directPayload.writeByte(value);
            heapPayload.writeByte(value);
        }
        ByteBuf directFrame = encoder.encode(alloc, SEND_MESSAGES_CODE, directPayload, PartitionContext.EMPTY, 99L);
        ByteBuf heapFrame = encoder.encode(alloc, SEND_MESSAGES_CODE, heapPayload, PartitionContext.EMPTY, 99L);
        try {
            assertThat(directFrame).isInstanceOf(CompositeByteBuf.class);
            assertThat(directPayload.refCnt()).isEqualTo(2);
            assertThat(directFrame.readableBytes()).isEqualTo(VsrHeaders.HEADER_SIZE + bodySize);
            byte[] directBytes = new byte[directFrame.readableBytes()];
            byte[] heapBytes = new byte[heapFrame.readableBytes()];
            directFrame.getBytes(directFrame.readerIndex(), directBytes);
            heapFrame.getBytes(heapFrame.readerIndex(), heapBytes);
            assertThat(directBytes).isEqualTo(heapBytes);

            directFrame.setLongLE(directFrame.readerIndex() + VsrHeaders.REQUEST_ID_OFFSET, 100L);
            assertThat(directFrame.getLongLE(directFrame.readerIndex() + VsrHeaders.REQUEST_ID_OFFSET))
                    .isEqualTo(100L);
            ByteBuf bodySlice = directFrame.slice(
                    directFrame.readerIndex() + VsrHeaders.HEADER_SIZE,
                    directFrame.readableBytes() - VsrHeaders.HEADER_SIZE);
            byte[] slicedBytes = new byte[bodySize];
            bodySlice.getBytes(bodySlice.readerIndex(), slicedBytes);
            byte[] expectedBody = new byte[bodySize];
            heapPayload.getBytes(heapPayload.readerIndex(), expectedBody);
            assertThat(slicedBytes).isEqualTo(expectedBody);
        } finally {
            directFrame.release();
            heapFrame.release();
            directPayload.release();
            heapPayload.release();
        }
        assertThat(directPayload.refCnt()).isZero();
    }

    private static ByteBuf loginUserPayload() {
        ByteBuf payload = Unpooled.buffer();
        payload.writeByte(4);
        payload.writeBytes("iggy".getBytes(StandardCharsets.UTF_8));
        payload.writeByte(4);
        payload.writeBytes("iggy".getBytes(StandardCharsets.UTF_8));
        payload.writeIntLE(0);
        payload.writeIntLE(0);
        return payload;
    }

    private static ByteBuf sendMessagesPayload(long streamId, long topicId, long partitionId) {
        ByteBuf payload = Unpooled.buffer();
        // metadata: stream ident (6) + topic ident (6) + partitioning (6) + count (4)
        payload.writeIntLE(22);
        writeNumericIdentifier(payload, streamId);
        writeNumericIdentifier(payload, topicId);
        payload.writeByte(2);
        payload.writeByte(4);
        payload.writeIntLE((int) partitionId);
        payload.writeIntLE(0);
        return payload;
    }

    private static ByteBuf balancedSendMessagesPayload(long streamId, long topicId) {
        ByteBuf payload = Unpooled.buffer();
        payload.writeIntLE(18);
        writeNumericIdentifier(payload, streamId);
        writeNumericIdentifier(payload, topicId);
        payload.writeByte(1);
        payload.writeByte(0);
        payload.writeIntLE(0);
        return payload;
    }

    private static ByteBuf fetchPayload(long partitionId, long incarnation, long ownerGeneration) {
        ByteBuf payload = Unpooled.buffer();
        // consumer group, stream, topic
        payload.writeByte(2);
        writeNumericIdentifier(payload, 7);
        writeNumericIdentifier(payload, 2);
        writeNumericIdentifier(payload, 3);
        // wait, request timeout, min_count, count, max_bytes, auto_commit, target count
        payload.writeLongLE(0);
        payload.writeLongLE(1_000_000);
        payload.writeIntLE(1);
        payload.writeIntLE(10);
        payload.writeIntLE(4096);
        payload.writeByte(0);
        payload.writeIntLE(1);
        // target: partition, next offset strategy, max_bytes, then the fence of the partition
        payload.writeIntLE((int) partitionId);
        payload.writeByte(5);
        payload.writeLongLE(0);
        payload.writeIntLE(4096);
        payload.writeLongLE(incarnation);
        payload.writeLongLE(ownerGeneration);
        return payload;
    }

    private static void writeNumericIdentifier(ByteBuf payload, long id) {
        payload.writeByte(1);
        payload.writeByte(4);
        payload.writeIntLE((int) id);
    }
}
