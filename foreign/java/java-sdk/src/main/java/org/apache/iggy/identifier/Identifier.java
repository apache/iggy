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

package org.apache.iggy.identifier;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.commons.lang3.StringUtils;
import org.apache.iggy.exception.IggyInvalidArgumentException;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;

public abstract class Identifier {

    /** Server-side cap on a wire name, in UTF-8 bytes, matching its u8 length prefix. */
    private static final int MAX_NAME_LENGTH = 255;

    /** The wire carries a numeric id as a u32. */
    private static final long MAX_ID = 0xFFFF_FFFFL;

    private final String name;
    private final byte[] encodedName;
    private final Long id;

    protected Identifier(@Nullable String name, @Nullable Long id) {
        if (StringUtils.isBlank(name) && id == null) {
            throw new IggyInvalidArgumentException("Name and id cannot be blank");
        }
        if (StringUtils.isNotBlank(name) && id != null) {
            throw new IggyInvalidArgumentException("Name and id cannot be both present");
        }
        if (StringUtils.isNotBlank(name)) {
            byte[] encoded = name.getBytes(StandardCharsets.UTF_8);
            // The UTF-8 encoder turns an unpaired surrogate into '?', which names another resource.
            if (!name.equals(new String(encoded, StandardCharsets.UTF_8))) {
                throw new IggyInvalidArgumentException("Name must be valid Unicode");
            }
            if (encoded.length > MAX_NAME_LENGTH) {
                throw new IggyInvalidArgumentException(
                        "Name must be at most " + MAX_NAME_LENGTH + " bytes, got " + encoded.length);
            }
            this.name = name;
            this.encodedName = encoded;
            this.id = null;
        } else {
            if (id < 0 || id > MAX_ID) {
                throw new IggyInvalidArgumentException("Id must be between 0 and " + MAX_ID + ", got " + id);
            }
            this.name = null;
            this.encodedName = null;
            this.id = id;
        }
    }

    @Override
    public String toString() {
        if (StringUtils.isNotBlank(name)) {
            return name;
        }
        return id.toString();
    }

    public int getKind() {
        if (id != null) {
            return 1;
        }
        return 2;
    }

    public Long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    /** Wire encoding: kind, u8 length, then the u32 little-endian id or the UTF-8 name. */
    public ByteBuf toBytes() {
        ByteBuf buffer = Unpooled.buffer(getSize());
        buffer.writeByte(getKind());
        if (id != null) {
            buffer.writeByte(4);
            buffer.writeIntLE(id.intValue());
        } else {
            buffer.writeByte(encodedName.length);
            buffer.writeBytes(encodedName);
        }
        return buffer;
    }

    public int getSize() {
        if (id != null) {
            // kind, 1 byte + length, 1 byte + id, 4 bytes
            return 6;
        } else {
            // kind, 1 byte + length, 1 byte + encoded name bytes
            return 2 + encodedName.length;
        }
    }
}
