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

import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

final class ClusterRequestValidation {
    private ClusterRequestValidation() {}

    static void unsigned(BigInteger value) {
        check(value != null && value.signum() >= 0 && value.bitLength() <= 64);
    }

    static void name(String value) {
        if (value == null
                || value.isEmpty()
                || value.getBytes(StandardCharsets.UTF_8).length > 255
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw invalid(IggyErrorCode.INVALID_FORMAT, "Cluster names must contain 1 to 255 UTF-8 bytes");
        }
    }

    static IggyValidationException invalid(IggyErrorCode code, String reason) {
        return new IggyValidationException(code, code.getCode(), reason, Optional.empty(), Optional.empty());
    }

    static void check(boolean valid) {
        if (!valid) {
            throw invalid(IggyErrorCode.INVALID_COMMAND, "Cluster request argument out of range");
        }
    }
}
