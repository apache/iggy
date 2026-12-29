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
import NIOCore

/// Bounded per-client LIFO pool of reusable `ByteBuffer` instances for
/// pre-framed send batches.
///
/// Reusing warm buffers keeps backing pages resident and avoids repeated
/// `mmap`/`munmap` syscalls and kernel page faults on batches above glibc's
/// malloc mmap threshold. Buffers larger than ``maxBufferCapacity`` are not
/// retained so outlier sends cannot pin memory.
final class SendBufferPool: Sendable {
    static let maxBuffers = 16
    static let minBufferCapacity = 4 * 1024
    static let maxBufferCapacity = 4 * 1024 * 1024

    private let buffers = NIOLockedValueBox<[ByteBuffer]>([])

    func acquire(minimumCapacity: Int) -> ByteBuffer {
        if var reused = buffers.withLockedValue({ pool -> ByteBuffer? in
            guard !pool.isEmpty else { return nil }
            // Prefer the most recently released buffer that already fits
            // without reallocating (hot in L2/L3 cache).
            for index in pool.indices.reversed() where pool[index].capacity >= minimumCapacity {
                return pool.remove(at: index)
            }
            return pool.popLast()
        }) {
            reused.clear(minimumCapacity: minimumCapacity)
            return reused
        }
        return ByteBufferAllocator().buffer(capacity: minimumCapacity)
    }

    func release(_ buffer: ByteBuffer) {
        let capacity = buffer.capacity
        guard capacity >= Self.minBufferCapacity, capacity <= Self.maxBufferCapacity else {
            return
        }
        buffers.withLockedValue { pool in
            if pool.count < Self.maxBuffers {
                pool.append(buffer)
            }
        }
    }

    func clear() {
        buffers.withLockedValue { $0.removeAll() }
    }
}
