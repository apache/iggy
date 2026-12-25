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
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.serde.CommandCode;

/**
 * The routing target of a partition request: the encoded stream and topic identifiers, then the partition id, as the
 * route of the partition is keyed.
 */
final class PartitionTargets {
    private PartitionTargets() {}

    /**
     * The routing target of the partition request with {@code command} whose body is {@code request}. A request without
     * a partition id targets partition 0, which the body then names.
     *
     * @throws IggyInvalidArgumentException if the body has no valid target, or a group poll or an offset mutation names
     *     no partition
     */
    static byte[] of(int command, ByteBuf request) {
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
            return PollRouter.takeBytes(query);
        } catch (IndexOutOfBoundsException error) {
            throw new IggyInvalidArgumentException("Truncated partition target");
        }
    }

    /** The routing target of {@code partition}, which follows the encoded stream and topic identifiers. */
    static byte[] of(byte[] topic, long partition) {
        return PollRouter.takeBytes(
                Unpooled.buffer(topic.length + Integer.BYTES).writeBytes(topic).writeIntLE((int) partition));
    }

    /** Writes {@code partition} at {@code offset} of {@code target}, as {@link #of(byte[], long)} encodes it. */
    static void writePartition(byte[] target, int offset, long partition) {
        for (int index = 0; index < Integer.BYTES; index++) {
            target[offset + index] = (byte) (partition >>> (Byte.SIZE * index));
        }
    }

    /** Reads past one encoded identifier of {@code body}. */
    static void skipIdentifier(ByteBuf body) {
        int kind = body.readUnsignedByte();
        int length = body.readUnsignedByte();
        if ((kind == 1 && length != Integer.BYTES) || (kind != 1 && kind != 2) || length == 0) {
            throw new IggyInvalidArgumentException("Invalid partition target identifier");
        }
        body.skipBytes(length);
    }
}
