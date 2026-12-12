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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;

public final class JoinGrant {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int[] IV = {
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
    };
    private static final int[] PERMUTATION = {2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8};
    private static final int DERIVE_KEY_CONTEXT = 32;
    private static final int DERIVE_KEY_MATERIAL = 64;
    private static final int[] CONTEXT_KEY =
            compress("apache.iggy join grant v1".getBytes(StandardCharsets.UTF_8), IV, DERIVE_KEY_CONTEXT);

    private JoinGrant() {}

    public static Secret generateSecret() {
        byte[] secret = new byte[32];
        RANDOM.nextBytes(secret);
        return new Secret(secret);
    }

    public static String deriveJoinGrantVerifier(ClusterId clusterId, Secret secret) {
        return deriveJoinGrantVerifier(clusterId, secret.bytes);
    }

    public static String deriveJoinGrantVerifier(ClusterId clusterId, byte[] secret) {
        if (secret.length != 32) {
            throw new IggyInvalidArgumentException("A join grant secret must contain 32 bytes");
        }
        byte[] material = ByteBuffer.allocate(48)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(clusterId.value().longValue())
                .putLong(clusterId.value().shiftRight(Long.SIZE).longValue())
                .put(secret)
                .array();
        int[] digest = compress(material, CONTEXT_KEY, DERIVE_KEY_MATERIAL);
        Arrays.fill(material, (byte) 0);
        ByteBuffer verifier = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
        verifier.asIntBuffer().put(digest);
        return HexFormat.of().formatHex(verifier.array());
    }

    private static int[] compress(byte[] input, int[] key, int mode) {
        ByteBuffer block = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
        block.put(input).rewind();
        int[] words = new int[16];
        block.asIntBuffer().get(words);
        int[] state = Arrays.copyOf(key, 16);
        System.arraycopy(IV, 0, state, 8, 4);
        state[14] = input.length;
        state[15] = mode | 1 | 2 | 8;
        int[] next = new int[16];
        for (int round = 0; round < 7; round++) {
            mix(state, 0, 4, 8, 12, words[0], words[1]);
            mix(state, 1, 5, 9, 13, words[2], words[3]);
            mix(state, 2, 6, 10, 14, words[4], words[5]);
            mix(state, 3, 7, 11, 15, words[6], words[7]);
            mix(state, 0, 5, 10, 15, words[8], words[9]);
            mix(state, 1, 6, 11, 12, words[10], words[11]);
            mix(state, 2, 7, 8, 13, words[12], words[13]);
            mix(state, 3, 4, 9, 14, words[14], words[15]);
            for (int index = 0; index < 16; index++) {
                next[index] = words[PERMUTATION[index]];
            }
            System.arraycopy(next, 0, words, 0, 16);
        }
        int[] result = new int[8];
        for (int index = 0; index < 8; index++) {
            result[index] = state[index] ^ state[index + 8];
        }
        Arrays.fill(block.array(), (byte) 0);
        Arrays.fill(words, 0);
        Arrays.fill(next, 0);
        Arrays.fill(state, 0);
        return result;
    }

    private static void mix(int[] state, int a, int b, int c, int d, int first, int second) {
        state[a] += state[b] + first;
        state[d] = Integer.rotateRight(state[d] ^ state[a], 16);
        state[c] += state[d];
        state[b] = Integer.rotateRight(state[b] ^ state[c], 12);
        state[a] += state[b] + second;
        state[d] = Integer.rotateRight(state[d] ^ state[a], 8);
        state[c] += state[d];
        state[b] = Integer.rotateRight(state[b] ^ state[c], 7);
    }

    public static final class Secret {
        private final byte[] bytes;

        private Secret(byte[] bytes) {
            this.bytes = bytes;
        }

        public String exposeHex() {
            return HexFormat.of().formatHex(bytes);
        }

        @Override
        public String toString() {
            return "JoinGrantSecret(<redacted>)";
        }
    }
}
