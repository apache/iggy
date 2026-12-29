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

package org.apache.iggy.serde;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.message.MessageId;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Decoded 128-bit message id kept as its two little-endian wire halves so reading a batch avoids
 * allocating and reversing a 16-byte array per message unless the caller asks for its numeric or
 * string form.
 */
final class DecodedMessageId implements MessageId {

    private final long low;
    private final long high;

    DecodedMessageId(long low, long high) {
        this.low = low;
        this.high = high;
    }

    long low() {
        return low;
    }

    long high() {
        return high;
    }

    boolean isZero() {
        return (low | high) == 0;
    }

    void writeTo(ByteBuffer out) {
        out.putLong(low);
        out.putLong(high);
    }

    void writeTo(ByteBuf out) {
        out.writeLongLE(low);
        out.writeLongLE(high);
    }

    @Override
    public BigInteger toBigInteger() {
        if (high == 0) {
            if (low >= 0) {
                return BigInteger.valueOf(low);
            }
            return new BigInteger(1, bigEndianBytes());
        }
        return new BigInteger(1, bigEndianBytes());
    }

    @Override
    public ByteBuf toBytes() {
        var buffer = Unpooled.buffer(16, 16);
        buffer.writeLongLE(low);
        buffer.writeLongLE(high);
        return buffer;
    }

    @Override
    public String toString() {
        return Arrays.toString(bigEndianBytes());
    }

    private byte[] bigEndianBytes() {
        return new byte[] {
            (byte) (high >>> 56),
            (byte) (high >>> 48),
            (byte) (high >>> 40),
            (byte) (high >>> 32),
            (byte) (high >>> 24),
            (byte) (high >>> 16),
            (byte) (high >>> 8),
            (byte) high,
            (byte) (low >>> 56),
            (byte) (low >>> 48),
            (byte) (low >>> 40),
            (byte) (low >>> 32),
            (byte) (low >>> 24),
            (byte) (low >>> 16),
            (byte) (low >>> 8),
            (byte) low
        };
    }
}
