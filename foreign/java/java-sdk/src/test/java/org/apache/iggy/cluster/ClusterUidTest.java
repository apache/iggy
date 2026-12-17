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

import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ClusterUidTest {

    private static final BigInteger U128_MAX = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);

    @Test
    void shouldPrintExactly32LowercaseHexCharacters() {
        assertThat(new ClusterUid(BigInteger.ZERO)).hasToString("00000000000000000000000000000000");
        assertThat(new ClusterUid(BigInteger.valueOf(0x0102))).hasToString("00000000000000000000000000000102");
        assertThat(new ClusterUid(U128_MAX.subtract(BigInteger.TWO))).hasToString("fffffffffffffffffffffffffffffffd");
    }

    @Test
    void shouldParseTheTextItPrints() {
        for (BigInteger value : new BigInteger[] {BigInteger.ZERO, BigInteger.valueOf(0x0102), U128_MAX}) {
            var clusterUid = new ClusterUid(value);

            assertThat(ClusterUid.parse(clusterUid.toString())).isEqualTo(clusterUid);
        }
    }

    @Test
    void shouldParseUppercaseHexToTheSameUid() {
        assertThat(ClusterUid.parse("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFD"))
                .isEqualTo(new ClusterUid(U128_MAX.subtract(BigInteger.TWO)));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(
            strings = {
                "",
                "7",
                "0000000000000000000000000000007",
                "000000000000000000000000000000007",
                "+0000000000000000000000000000007",
                "-0000000000000000000000000000007",
                "0000000000000000000000000000000g",
                "0x000000000000000000000000000007"
            })
    void shouldRefuseTextThatIsNot32HexCharacters(String text) {
        assertThatThrownBy(() -> ClusterUid.parse(text)).isInstanceOf(IggyInvalidArgumentException.class);
    }

    @Test
    void shouldRefuseAValueOutsideAnUnsigned128BitNumber() {
        for (BigInteger value : new BigInteger[] {BigInteger.ONE.negate(), U128_MAX.add(BigInteger.ONE)}) {
            assertThatThrownBy(() -> new ClusterUid(value)).isInstanceOf(IggyInvalidArgumentException.class);
        }
    }
}
