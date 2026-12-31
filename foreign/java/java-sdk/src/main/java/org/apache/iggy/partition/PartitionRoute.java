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

package org.apache.iggy.partition;

import io.netty.buffer.ByteBuf;
import org.apache.iggy.exception.IggyMalformedResponseException;

import java.math.BigInteger;

/** A partition primary and history observed at a committed metadata frontier. */
public record PartitionRoute(
        BigInteger incarnation,
        BigInteger configurationEpoch,
        BigInteger metadataOp,
        long view,
        long partitionsCount,
        int primaryReplica) {
    public static final int ENCODED_SIZE = 25;

    public PartitionRoute(
            BigInteger incarnation, BigInteger metadataOp, long view, long partitionsCount, int primaryReplica) {
        this(incarnation, BigInteger.ZERO, metadataOp, view, partitionsCount, primaryReplica);
    }

    public static PartitionRoute decode(ByteBuf response) {
        return decode(response, false);
    }

    public static PartitionRoute decode(ByteBuf response, boolean byEpoch) {
        int size = ENCODED_SIZE + (byEpoch ? Long.BYTES : 0);
        if (response.readableBytes() != size) {
            throw new IggyMalformedResponseException("Partition route must contain exactly " + size + " bytes");
        }
        return new PartitionRoute(
                new BigInteger(Long.toUnsignedString(response.readLongLE())),
                byEpoch ? new BigInteger(Long.toUnsignedString(response.readLongLE())) : BigInteger.ZERO,
                new BigInteger(Long.toUnsignedString(response.readLongLE())),
                response.readUnsignedIntLE(),
                response.readUnsignedIntLE(),
                response.readUnsignedByte());
    }

    public PartitionContext context() {
        return new PartitionContext(incarnation, BigInteger.ZERO, metadataOp);
    }
}
