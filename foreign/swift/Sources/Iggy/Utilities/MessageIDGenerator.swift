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

import NIOConcurrencyHelpers

/// Mints unique, non-zero 128-bit message identifiers in batch blocks without
/// invoking OS RNG syscalls per message.
///
/// The generator draws a 192-bit random seed once from
/// `SystemRandomNumberGenerator` (a 64-bit high prefix, a 64-bit counter
/// start, and a 64-bit mixing key). Each batch reserves a contiguous counter
/// range under one lock acquisition and applies a bijective SplitMix64
/// permutation to each counter value, guaranteeing uniqueness across all
/// 2^128 identifiers with zero collisions and zero per-message syscalls.
enum MessageIDGenerator {
    private struct State {
        var high: UInt64
        var counter: UInt64
        let mixKey: UInt64
    }

    private static let state: NIOLockedValueBox<State> = {
        var rng = SystemRandomNumberGenerator()
        let rawHigh = rng.next()
        return NIOLockedValueBox(State(high: rawHigh == 0 ? 1 : rawHigh, counter: rng.next(), mixKey: rng.next()))
    }()

    /// Replaces every zero message identifier in `messages` with a freshly
    /// minted non-zero identifier in one lock acquisition.
    static func fillZeroIDs(in messages: inout [IggyMessage]) {
        var needed: UInt64 = 0
        for index in messages.indices where messages[index].id.isZero {
            needed &+= 1
        }
        guard needed > 0 else {
            return
        }
        let (baseHigh, startCounter, mixKey) = reserve(count: needed)
        var counter = startCounter
        var high = baseHigh
        for index in messages.indices where messages[index].id.isZero {
            let low = mix64(counter ^ mixKey)
            messages[index].id = UInt128Value(low: low, high: high)
            let (nextCounter, wrapped) = counter.addingReportingOverflow(1)
            counter = nextCounter
            if wrapped {
                high &+= 1
                if high == 0 { high = 1 }
            }
        }
    }

    /// Mints a single unique, non-zero 128-bit identifier.
    static func next() -> UInt128Value {
        let (high, counter, mixKey) = reserve(count: 1)
        return UInt128Value(low: mix64(counter ^ mixKey), high: high)
    }

    private static func reserve(count: UInt64) -> (high: UInt64, startCounter: UInt64, mixKey: UInt64) {
        state.withLockedValue { state in
            let high = state.high
            let start = state.counter
            let (next, wrapped) = start.addingReportingOverflow(count)
            state.counter = next
            if wrapped {
                state.high &+= 1
                if state.high == 0 { state.high = 1 }
            }
            return (high, start, state.mixKey)
        }
    }

    /// Bijective 64-bit finalizer (SplitMix64): maps distinct inputs to
    /// distinct outputs with full avalanche across all 64 bits.
    @inline(__always)
    private static func mix64(_ input: UInt64) -> UInt64 {
        var z = input &+ 0x9E37_79B9_7F4A_7C15
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }
}
