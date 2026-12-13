// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

public struct JoinGrantSecret: Sendable, CustomStringConvertible, CustomDebugStringConvertible, CustomReflectable {
    fileprivate let bytes: [UInt8]

    public var description: String { "JoinGrantSecret(<redacted>)" }
    public var debugDescription: String { description }
    public var customMirror: Mirror { Mirror(self, children: [:]) }

    public func exposeBytes() -> [UInt8] { bytes }

    public func exposeHex() -> String {
        let digits = Array("0123456789abcdef".utf8)
        var hex: [UInt8] = []
        hex.reserveCapacity(bytes.count * 2)
        for byte in bytes {
            hex.append(digits[Int(byte >> 4)])
            hex.append(digits[Int(byte & 15)])
        }
        return String(decoding: hex, as: UTF8.self)
    }
}

public enum JoinGrant {
    private static let iv: [UInt32] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ]
    private static let permutation = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]

    public static func generateSecret() -> JoinGrantSecret {
        var generator = SystemRandomNumberGenerator()
        return JoinGrantSecret(bytes: (0..<32).map { _ in UInt8.random(in: .min ... .max, using: &generator) })
    }

    public static func deriveJoinGrantVerifier(clusterID: UInt128Value, secret: JoinGrantSecret) throws -> [UInt8] {
        try deriveJoinGrantVerifier(clusterID: clusterID, secret: secret.bytes)
    }

    public static func deriveJoinGrantVerifier(clusterID: UInt128Value, secret: [UInt8]) throws -> [UInt8] {
        guard secret.count == 32 else { throw IggyError(.invalidFormat) }
        let contextKey = compress(key: iv, block: Array("apache.iggy join grant v1".utf8), mode: 32)
        let words = compress(key: contextKey, block: clusterID.littleEndianBytes + secret, mode: 64)
        return words.flatMap { word in
            withUnsafeBytes(of: word.littleEndian) { Array($0) }
        }
    }

    private static func compress(key: [UInt32], block: [UInt8], mode: UInt32) -> [UInt32] {
        var state = key + Array(iv.prefix(4)) + [0, 0, UInt32(block.count), mode | 1 | 2 | 8]
        var message = [UInt32](repeating: 0, count: 16)
        for (index, byte) in block.enumerated() {
            message[index / 4] |= UInt32(byte) << (8 * (index % 4))
        }
        for _ in 0..<7 {
            mix(&state, 0, 4, 8, 12, message[0], message[1])
            mix(&state, 1, 5, 9, 13, message[2], message[3])
            mix(&state, 2, 6, 10, 14, message[4], message[5])
            mix(&state, 3, 7, 11, 15, message[6], message[7])
            mix(&state, 0, 5, 10, 15, message[8], message[9])
            mix(&state, 1, 6, 11, 12, message[10], message[11])
            mix(&state, 2, 7, 8, 13, message[12], message[13])
            mix(&state, 3, 4, 9, 14, message[14], message[15])
            message = permutation.map { message[$0] }
        }
        return (0..<8).map { state[$0] ^ state[$0 + 8] }
    }

    private static func mix(_ state: inout [UInt32], _ a: Int, _ b: Int, _ c: Int, _ d: Int, _ first: UInt32, _ second: UInt32) {
        func rotate(_ word: UInt32, _ count: Int) -> UInt32 { (word >> count) | (word << (32 - count)) }
        state[a] = state[a] &+ state[b] &+ first
        state[d] = rotate(state[d] ^ state[a], 16)
        state[c] = state[c] &+ state[d]
        state[b] = rotate(state[b] ^ state[c], 12)
        state[a] = state[a] &+ state[b] &+ second
        state[d] = rotate(state[d] ^ state[a], 8)
        state[c] = state[c] &+ state[d]
        state[b] = rotate(state[b] ^ state[c], 7)
    }
}
