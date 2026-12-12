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

/**
 * The id of a cluster: the id of its metadata change log, which every node holds with the same value and which
 * survives restarts. Two clusters with the same names cannot share it.
 *
 * <p>The text form is exactly 32 lowercase hex characters, which is also how the HTTP API carries it.
 *
 * @param value the id as an unsigned 128-bit number
 */
public record ClusterUid(BigInteger value) {

    private static final int BITS = 128;
    private static final int TEXT_LENGTH = 32;

    public ClusterUid {
        if (value == null || value.signum() < 0 || value.bitLength() > BITS) {
            throw new IggyInvalidArgumentException("A cluster uid must be an unsigned 128-bit value");
        }
    }

    /**
     * Parses the 32 hex characters of a cluster uid, in either case.
     *
     * @throws IggyInvalidArgumentException for any other text, a sign included
     */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static ClusterUid parse(String text) {
        if (text == null || text.length() != TEXT_LENGTH || !text.chars().allMatch(HexFormat::isHexDigit)) {
            throw new IggyInvalidArgumentException("A cluster uid is 32 hex characters");
        }
        return new ClusterUid(new BigInteger(text, 16));
    }

    /** The 32 lowercase hex characters of the id. */
    @JsonValue
    @Override
    public String toString() {
        String hex = value.toString(16);
        return "0".repeat(TEXT_LENGTH - hex.length()) + hex;
    }
}
