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

package org.apache.iggy.message;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import io.netty.buffer.ByteBuf;

import java.math.BigInteger;

/**
 * A 128-bit message identifier.
 *
 * <p>Messages decoded from server responses use an internal {@link MessageId} implementation rather than
 * {@link BytesMessageId}; callers should read identifiers through {@link #toBigInteger()} or {@link #toBytes()}
 * instead of casting to a concrete class.
 */
public interface MessageId {

    static MessageId serverGenerated() {
        return BigIntegerMessageId.defaultId();
    }

    @JsonCreator
    static MessageId from(BigInteger bigInteger) {
        return new BigIntegerMessageId(bigInteger);
    }

    @JsonValue
    BigInteger toBigInteger();

    ByteBuf toBytes();
}
