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

package org.apache.iggy.system;

import org.apache.iggy.exception.IggyMalformedResponseException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * A system snapshot containing the ZIP archive bytes the server returns.
 */
public final class Snapshot {
    private final byte[] data;

    public Snapshot(byte[] data) {
        this(ByteBuffer.wrap(data));
    }

    /** Copies the remaining bytes without advancing the source buffer. */
    public Snapshot(ByteBuffer source) {
        data = new byte[source.remaining()];
        source.get(source.position(), data);
    }

    /** Reads the archive without closing the stream. A negative length means that the size is unknown. */
    public Snapshot(InputStream source, long length, int maxBytes) throws IOException {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("The snapshot size limit must be positive");
        }
        if (length > maxBytes) {
            throw oversized(maxBytes);
        }
        if (length < 0) {
            data = source.readNBytes(maxBytes);
            if (data.length == maxBytes && source.read() != -1) {
                throw oversized(maxBytes);
            }
        } else {
            data = new byte[(int) length];
            if (source.readNBytes(data, 0, data.length) != data.length) {
                throw new IggyMalformedResponseException("Snapshot response is shorter than its declared length");
            }
        }
        if (data.length == 0) {
            throw new IggyMalformedResponseException("Snapshot response is empty");
        }
    }

    private static IggyMalformedResponseException oversized(int maxBytes) {
        return new IggyMalformedResponseException("Snapshot response exceeds the limit of " + maxBytes + " bytes");
    }

    /** Returns a copy of the ZIP archive bytes. */
    public byte[] data() {
        return data.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Snapshot snapshot && Arrays.equals(data, snapshot.data);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(data);
    }

    @Override
    public String toString() {
        return "Snapshot[" + data.length + " bytes]";
    }
}
