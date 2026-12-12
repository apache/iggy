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

package org.apache.iggy.cluster;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;

import java.math.BigInteger;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Optional;

public record ClusterRequestId(BigInteger value) {
    private static final SecureRandom RANDOM = new SecureRandom();

    public ClusterRequestId {
        if (value == null || value.signum() <= 0 || value.bitLength() > 128) {
            throw new IggyValidationException(
                    IggyErrorCode.INVALID_COMMAND,
                    IggyErrorCode.INVALID_COMMAND.getCode(),
                    "A request ID must be a nonzero unsigned 128-bit value",
                    Optional.empty(),
                    Optional.empty());
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static ClusterRequestId parse(String text) {
        if (text == null || text.length() != 32 || !text.chars().allMatch(HexFormat::isHexDigit)) {
            throw new IggyValidationException(
                    IggyErrorCode.INVALID_FORMAT,
                    IggyErrorCode.INVALID_FORMAT.getCode(),
                    "A request ID must contain 32 hex characters",
                    Optional.empty(),
                    Optional.empty());
        }
        return new ClusterRequestId(new BigInteger(text, 16));
    }

    public static ClusterRequestId generate() {
        BigInteger value;
        do {
            value = new BigInteger(128, RANDOM);
        } while (value.signum() == 0);
        return new ClusterRequestId(value);
    }

    @JsonValue
    @Override
    public String toString() {
        return "%032x".formatted(value);
    }
}
