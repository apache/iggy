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
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.serde.CommandCode;

import java.io.IOException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

/** Binary layout helpers for routed poll, deferred poll, fetch and offset payloads. */
final class PollPayloads {
    private static final int DEFERRED_MIN_COUNT_OFFSET = Long.BYTES;
    private static final int DEFERRED_MAX_BYTES_OFFSET = Long.BYTES + Integer.BYTES;
    private static final int DEFERRED_TIMEOUT_OFFSET = Long.BYTES + 2 * Integer.BYTES;

    private PollPayloads() {}

    static byte[] partitionQuery(int command, ByteBuf request) {
        ByteBuf body = request.duplicate();
        try {
            int consumerKind = body.readUnsignedByte();
            skipIdentifier(body);
            int streamStart = body.readerIndex();
            skipIdentifier(body);
            skipIdentifier(body);
            int partitionStart = body.readerIndex();
            boolean explicit = body.readUnsignedByte() != 0;
            long partition = body.readUnsignedIntLE();
            if (!explicit) {
                if (command == CommandCode.ConsumerOffset.STORE.getValue()
                        || command == CommandCode.ConsumerOffset.DELETE.getValue()
                        || ((command == CommandCode.Messages.POLL.getValue()
                                        || command == CommandCode.Messages.POLL_DEFERRED.getValue())
                                && consumerKind == 2)) {
                    throw new IggyInvalidArgumentException("A group poll or offset mutation requires a partition id");
                }
                partition = 0;
                body.setByte(partitionStart, 1);
                body.setIntLE(partitionStart + 1, 0);
            }
            ByteBuf query = Unpooled.buffer(partitionStart - streamStart + Integer.BYTES);
            query.writeBytes(request, streamStart, partitionStart - streamStart).writeIntLE((int) partition);
            return takeBytes(query);
        } catch (IndexOutOfBoundsException error) {
            throw new IggyInvalidArgumentException("Truncated partition target");
        }
    }

    private static void skipIdentifier(ByteBuf body) {
        int kind = body.readUnsignedByte();
        int length = body.readUnsignedByte();
        if ((kind == 1 && length != Integer.BYTES) || (kind != 1 && kind != 2) || length == 0) {
            throw new IggyInvalidArgumentException("Invalid partition target identifier");
        }
        body.skipBytes(length);
    }

    static byte[] takeBytes(ByteBuf payload) {
        try {
            return ByteBufUtil.getBytes(payload);
        } finally {
            payload.release();
        }
    }

    /** Appends the limits that end a deferred poll request. */
    static void writeDeferredOptions(ByteBuf request, DeferredPollOptions options) {
        request.writeLongLE(options.maxWaitMicros())
                .writeIntLE((int) options.minCount())
                .writeIntLE((int) options.maxBytes())
                .writeLongLE(options.requestTimeoutMicros());
    }

    /** The limits that end a deferred poll request or frame, checked by the {@link DeferredPollOptions} constructor. */
    static DeferredPollOptions deferredOptions(ByteBuf request) {
        int parameters = deferredWait(request);
        return new DeferredPollOptions(
                Duration.of(request.getLongLE(parameters), ChronoUnit.MICROS),
                request.getUnsignedIntLE(parameters + DEFERRED_MIN_COUNT_OFFSET),
                deferredMaxBytes(request),
                Duration.of(request.getLongLE(deferredTimeout(request)), ChronoUnit.MICROS));
    }

    /** The index in a deferred poll request or frame of its wait, the first of the limits that end it. */
    static int deferredWait(ByteBuf request) {
        return request.writerIndex() - PollRouter.DEFERRED_PARAMETERS_BYTES;
    }

    /** The index in a deferred poll request or frame of its request timeout. */
    static int deferredTimeout(ByteBuf request) {
        return deferredWait(request) + DEFERRED_TIMEOUT_OFFSET;
    }

    /** The byte limit of a deferred poll request or frame, which also bounds its reply body. */
    static long deferredMaxBytes(ByteBuf request) {
        return request.getUnsignedIntLE(deferredWait(request) + DEFERRED_MAX_BYTES_OFFSET);
    }

    /** The wait and request timeout of a deferred request, checked by the {@link DeferredPollOptions} constructor. */
    static DeferredPollOptions deferredBudget(long waitMicros, long requestTimeoutMicros) {
        return new DeferredPollOptions(
                Duration.of(waitMicros, ChronoUnit.MICROS),
                DeferredPollOptions.DEFAULT_MIN_COUNT,
                DeferredPollOptions.DEFAULT_MAX_BYTES,
                Duration.of(requestTimeoutMicros, ChronoUnit.MICROS));
    }

    /**
     * The index in {@code request} of the wait of a fetch whose body starts at {@code body}. The consumer,
     * stream and topic lead the body, and the request timeout follows the wait.
     */
    static int waitParameters(ByteBuf request, int body) {
        ByteBuf fields = request.duplicate().readerIndex(body);
        fields.skipBytes(Byte.BYTES);
        skipIdentifier(fields);
        skipIdentifier(fields);
        skipIdentifier(fields);
        return fields.readerIndex();
    }

    /** The routing target of {@code partition}, which follows the encoded stream and topic identifiers. */
    static byte[] target(byte[] topic, long partition) {
        return takeBytes(
                Unpooled.buffer(topic.length + Integer.BYTES).writeBytes(topic).writeIntLE((int) partition));
    }

    /** Writes {@code partition} at {@code offset} of {@code target}, as {@link #target(byte[], long)} encodes it. */
    static void writePartition(byte[] target, int offset, long partition) {
        for (int index = 0; index < Integer.BYTES; index++) {
            target[offset + index] = (byte) (partition >>> (Byte.SIZE * index));
        }
    }

    static List<List<Long>> groupByPrimary(List<Long> partitions, Map<Long, PollRouter.Route> routes) {
        Map<ConnectionInfo, List<Long>> byPrimary = new LinkedHashMap<>();
        for (long partition : partitions) {
            byPrimary
                    .computeIfAbsent(routes.get(partition).endpoint(), primary -> new ArrayList<>())
                    .add(partition);
        }
        List<List<Long>> groups = new ArrayList<>();
        for (List<Long> group : byPrimary.values()) {
            for (int start = 0; start < group.size(); start += FetchMessages.MAX_PARTITIONS_PER_REQUEST) {
                int end = Math.min(group.size(), start + FetchMessages.MAX_PARTITIONS_PER_REQUEST);
                groups.add(List.copyOf(group.subList(start, end)));
            }
        }
        return List.copyOf(groups);
    }

    static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? unwrap(error.getCause()) : error;
    }

    static boolean isNotAccepted(Throwable error) {
        return unwrap(error) instanceof IggyServerException server
                && server.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED;
    }

    static boolean connectionFailed(Throwable error) {
        if (error instanceof AsyncTcpConnection.LinkFailure) {
            return true;
        }
        if (error instanceof CompletionException && error.getCause() != null) {
            return connectionFailed(error.getCause());
        }
        return error instanceof IggyConnectionException
                || error instanceof IggyNotConnectedException
                || error instanceof IggyTimeoutException
                || error instanceof IOException;
    }

    /**
     * Whether the primary refused for lack of room, deferred poll capacity or the free-space reserve of its data disk.
     * It committed nothing and is still the primary, so the route stays and the same primary is asked again.
     */
    static boolean isCapacityRefusal(IggyServerException refusal) {
        return refusal != null
                && (refusal.getErrorCode() == IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED
                        || refusal.getErrorCode() == IggyErrorCode.FREE_SPACE_RESERVE_REACHED);
    }
}
