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
import org.apache.iggy.exception.IggyInvalidArgumentException;

import java.math.BigInteger;
import java.util.HexFormat;

public record ClusterId(BigInteger value) {

    private static final int BITS = 128;
    private static final int TEXT_LENGTH = 32;

    public ClusterId {
        if (value == null || value.signum() < 0 || value.bitLength() > BITS) {
            throw new IggyInvalidArgumentException("A cluster ID must be an unsigned 128-bit value");
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static ClusterId parse(String text) {
        if (text == null || text.length() != TEXT_LENGTH || !text.chars().allMatch(HexFormat::isHexDigit)) {
            throw new IggyInvalidArgumentException("A cluster ID is 32 hex characters");
        }
        return new ClusterId(new BigInteger(text, 16));
    }

    @JsonValue
    @Override
    public String toString() {
        String hex = value.toString(16);
        return "0".repeat(TEXT_LENGTH - hex.length()) + hex;
    }
}
