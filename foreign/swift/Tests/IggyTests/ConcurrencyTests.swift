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

import Foundation
import NIOCore
import NIOPosix
import Testing

@testable import Iggy

@Suite("Concurrency helpers")
struct ConcurrencyTests {
    @Test func cancelledWaiterLeavesTheQueueWithoutTheLock() async throws {
        let mutex = AsyncMutex()
        try await mutex.lock()
        let cancelled = Task { try await mutex.lock() }
        let waiting = Task {
            try await mutex.lock()
            return true
        }
        cancelled.cancel()
        // Returns although the lock is still held.
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        mutex.unlock()
        #expect(try await waiting.value)
        mutex.unlock()
        // Released twice by its two holders, so it is free again.
        try await mutex.lock()
        mutex.unlock()
    }

    @Test func mutexSerializesItsHolders() async throws {
        let mutex = AsyncMutex()
        let inside = Locked(0)
        let overlaps = Locked(0)
        try await withThrowingTaskGroup(of: Void.self) { group in
            for _ in 0..<50 {
                group.addTask {
                    try await mutex.lock()
                    defer { mutex.unlock() }
                    let holders = inside.withLock {
                        $0 += 1
                        return $0
                    }
                    if holders != 1 {
                        overlaps.withLock { $0 += 1 }
                    }
                    await Task.yield()
                    inside.withLock { $0 -= 1 }
                }
            }
            try await group.waitForAll()
        }
        #expect(overlaps.withLock { $0 } == 0)
    }

    /// A wait with a deadline gives up then without the lock, and the lock
    /// still goes to the waiters in order.
    @Test func aMutexWaitEndsAtItsDeadline() async throws {
        let mutex = AsyncMutex()
        #expect(try await mutex.lock(deadline: .now + .seconds(5)))
        let clock = ContinuousClock()
        var taken = true
        let elapsed = try await clock.measure {
            taken = try await mutex.lock(deadline: .now + .milliseconds(50))
        }
        #expect(!taken && elapsed < .seconds(2))
        let waiting = Task { try await mutex.lock(deadline: .now + .seconds(5)) }
        try await Task.sleep(for: .milliseconds(20))

        mutex.unlock()

        #expect(try await waiting.value)
        #expect(!mutex.tryLock())
        mutex.unlock()
        // A cancelled caller does not take a free lock either.
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await mutex.lock(deadline: .now + .seconds(5))
        }
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        #expect(mutex.tryLock())
        mutex.unlock()
    }

    @Test func callersShareOneFlight() async throws {
        let gate = SingleFlight<Void>()
        let runs = Locked(0)
        let release = Locked(false)
        try await withThrowingTaskGroup(of: Void.self) { group in
            for _ in 0..<5 {
                group.addTask {
                    try await gate.run {
                        runs.withLock { $0 += 1 }
                        while !release.withLock({ $0 }) {
                            try await Task.sleep(for: .milliseconds(2))
                        }
                    }
                }
            }
            #expect(await eventually { gate.isActive })
            try await Task.sleep(for: .milliseconds(20))
            release.withLock { $0 = true }
            try await group.waitForAll()
        }
        #expect(runs.withLock { $0 } == 1)
        #expect(!gate.isActive)
    }

    @Test func flightSurvivesWhileACallerRemains() async throws {
        let gate = SingleFlight<Void>()
        let release = Locked(false)
        let work: SingleFlight<Void>.Work = {
            while !release.withLock({ $0 }) {
                try await Task.sleep(for: .milliseconds(2))
            }
        }
        let leaving = Task { try await gate.run(work) }
        #expect(await eventually { gate.isActive })
        let staying = Task { try await gate.run(work) }
        try await Task.sleep(for: .milliseconds(20))
        leaving.cancel()
        await #expect(throws: CancellationError.self) { try await leaving.value }
        // The flight was not cancelled with the caller that left.
        release.withLock { $0 = true }
        try await staying.value
    }

    @Test func flightIsCancelledWhenItsLastCallerLeaves() async throws {
        let gate = SingleFlight<Void>()
        let sawCancellation = Locked(false)
        let caller = Task {
            try await gate.run {
                do {
                    try await Task.sleep(for: .seconds(600))
                } catch {
                    sawCancellation.withLock { $0 = true }
                    throw error
                }
            }
        }
        #expect(await eventually { gate.isActive })
        caller.cancel()
        await #expect(throws: CancellationError.self) { try await caller.value }
        #expect(await eventually { sawCancellation.withLock { $0 } })
        #expect(await eventually { !gate.isActive })
    }

    /// A caller that arrives while an abandoned flight unwinds must not share
    /// its cancellation: it gets a flight of its own once that one has ended.
    @Test func callerArrivingDuringUnwindingStartsANewFlight() async throws {
        let gate = SingleFlight<Void>()
        let unwound = Locked(false)
        let runs = Locked(0)
        let first = Task {
            try await gate.run {
                runs.withLock { $0 += 1 }
                // Ignores cancellation until it is told to unwind.
                while !unwound.withLock({ $0 }) {
                    try? await Task.sleep(for: .milliseconds(2))
                    await Task.yield()
                }
            }
        }
        #expect(await eventually { gate.isActive })
        first.cancel()
        await #expect(throws: CancellationError.self) { try await first.value }
        let second = Task {
            try await gate.run { runs.withLock { $0 += 1 } }
        }
        try await Task.sleep(for: .milliseconds(20))
        #expect(runs.withLock { $0 } == 1)
        unwound.withLock { $0 = true }
        try await second.value
        #expect(runs.withLock { $0 } == 2)
    }

    @Test func deadlineEndsAWaitThatHonoursCancellation() async throws {
        let late = try await withDeadline(ContinuousClock.now + .milliseconds(50)) {
            try await Task.sleep(for: .seconds(600))
            return 1
        }
        #expect(late == nil)
        let inTime = try await withDeadline(ContinuousClock.now + .seconds(600)) { 2 }
        #expect(inTime == 2)
        await #expect(throws: IggyError(.invalidCommand)) {
            _ = try await withDeadline(ContinuousClock.now + .seconds(600)) { () async throws -> Int in throw IggyError(.invalidCommand) }
        }
    }

    /// A peer that accepts the connection and never answers the ClientHello
    /// must not hold the dial open past the connect timeout.
    @Test func stalledTLSHandshakeEndsAtTheConnectTimeout() async throws {
        let silent = try await ServerBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .serverChannelOption(.socketOption(.so_reuseaddr), value: 1)
            .bind(host: "127.0.0.1", port: 0).get()
        defer { silent.close(promise: nil) }
        let port = try #require(silent.localAddress?.port)
        let endpoint = try Endpoint(parsing: "127.0.0.1:\(port)")
        let clock = ContinuousClock()
        let elapsed = await clock.measure {
            await expectCode(.cannotEstablishConnection) {
                _ = try await TCPConnection.connect(to: endpoint, tls: TLSOptions(validateCertificate: false), timeout: .milliseconds(300), noDelay: true)
            }
        }
        #expect(elapsed >= .milliseconds(250) && elapsed < .seconds(10))
    }

    @Test func retryOutcomeTurnsLaterRefusalsIntoUnknown() {
        var outcome = RetryOutcome()
        #expect(outcome.observe(IggyError(.transientNotAccepted)).code == .transientNotAccepted)
        #expect(outcome.observe(IggyError(.unauthenticated)).code == .unauthenticated)
        #expect(outcome.observe(IggyError(.transientNotCommitted)).code == .transientNotCommitted)
        #expect(outcome.isUncertain)
        for refusal: IggyErrorCode in [
            .transientNotAccepted, .historyUnavailable, .unauthorized, .unauthenticated, .staleClient, .notConnected, .cannotEstablishConnection,
            .topicIdNotFound, .streamNameNotFound, .disconnected, .streamNameAlreadyExists,
        ] {
            #expect(outcome.observe(IggyError(refusal)).code == .transientNotCommitted)
        }
        #expect(outcome.observe(IggyError(.streamNameAlreadyExists), committed: true).code == .streamNameAlreadyExists)
        #expect(!outcome.isUncertain)
    }

    @Test func aSemaphoreServesWaitersInOrder() async throws {
        let semaphore = AsyncSemaphore(permits: 5)
        #expect(try await semaphore.acquire(5))
        let large = Task { try await semaphore.acquire(3) }
        #expect(await eventually { !semaphore.tryAcquire(0) })
        let small = Task { try await semaphore.acquire(1) }
        semaphore.release(1)
        // The small waiter fits but queues behind the large one.
        try await Task.sleep(for: .milliseconds(30))
        #expect(semaphore.availablePermits == 1)
        semaphore.release(3)
        #expect(try await large.value)
        #expect(try await small.value)
        #expect(semaphore.availablePermits == 0)
    }

    @Test func aSemaphoreWaitEndsAtItsDeadlineOrCancellation() async throws {
        let semaphore = AsyncSemaphore(permits: 1)
        #expect(semaphore.tryAcquire(1))
        #expect(try await !semaphore.acquire(1, deadline: .now + .milliseconds(30)))
        #expect(try await !semaphore.acquire(1, deadline: .now - .milliseconds(1)))
        let cancelled = Task { try await semaphore.acquire(1) }
        try await Task.sleep(for: .milliseconds(20))
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        semaphore.release(1)
        // Nobody who gave up holds a permit.
        #expect(semaphore.availablePermits == 1)
    }

    /// A write that waits for its lane leaves at its deadline or once it is
    /// cancelled, and the next one gets the turn.
    @Test func aWaitForAWriteLaneEndsAtItsDeadlineOrCancellation() async throws {
        let writes = RetainedWrites()
        try await writes.enter(.metadata, deadline: .now + .seconds(5))
        await expectCode(.transientNotAccepted) { try await writes.enter(.metadata, deadline: .now + .milliseconds(30)) }
        let cancelled = Task { try await writes.enter(.metadata, deadline: .now + .seconds(5)) }
        try await Task.sleep(for: .milliseconds(20))
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        // Another lane does not wait.
        let partition = RetainedWrites.Lane.partition(incarnation: 1, partitionID: 0)
        try await writes.enter(partition, deadline: .now)
        writes.leave(partition)

        writes.leave(.metadata)

        try await writes.enter(.metadata, deadline: .now)
        writes.leave(.metadata)
    }

    /// The turn of a busy lane passes to its waiting writes in arrival
    /// order, also past one that gave up meanwhile, and the free lane takes
    /// the next write at once.
    @Test func aLaneHandsItsTurnToItsWaitingWritesInOrder() async throws {
        let writes = RetainedWrites()
        try await writes.enter(.metadata, deadline: .now + .seconds(5))
        let gaveUp = Task { try await writes.enter(.metadata, deadline: .now + .milliseconds(60)) }
        try await Task.sleep(for: .milliseconds(10))
        let order = Locked<[Int]>([])
        var waiting: [Task<Void, any Error>] = []
        for index in 0..<3 {
            waiting.append(
                Task {
                    try await writes.enter(.metadata, deadline: .now + .seconds(5))
                    order.withLock { $0.append(index) }
                    writes.leave(.metadata)
                })
            try await Task.sleep(for: .milliseconds(10))
        }
        await expectCode(.transientNotAccepted) { try await gaveUp.value }

        writes.leave(.metadata)

        for task in waiting {
            try await task.value
        }
        #expect(order.withLock { $0 } == [0, 1, 2])
        try await writes.enter(.metadata, deadline: .now)
        writes.leave(.metadata)
    }

    /// A write takes one of the pending operations and the bytes of its
    /// frame, as in the Rust SDK. A kept write holds them until it leaves the
    /// client.
    @Test func aWriteWaitsForRoomAmongThePendingWrites() async throws {
        let writes = RetainedWrites(limits: PendingOperationsOptions(maxOperations: 2, maxBytes: 1000))
        await expectCode(.invalidSizeBytes) { _ = try await writes.reserve(bytes: 1001, deadline: .now + .seconds(5)) }
        let first = try await writes.reserve(bytes: 600, deadline: .now + .seconds(5))
        await expectCode(.transientNotAccepted) { _ = try await writes.reserve(bytes: 500, deadline: .now + .milliseconds(30)) }
        let second = try await writes.reserve(bytes: 300, deadline: .now + .seconds(5))
        await expectCode(.transientNotAccepted) { _ = try await writes.reserve(bytes: 1, deadline: .now + .milliseconds(30)) }
        let waiting = Task { try await writes.reserve(bytes: 450, deadline: .now + .seconds(5)) }
        try await Task.sleep(for: .milliseconds(20))

        writes.free(first)

        let third = try await waiting.value
        var session = ConsensusSession()
        try session.bind(1)
        let frame = try VSRFrame.encodeRequest(session: &session, code: CommandCode.deleteStream.rawValue, payload: [])
        _ = writes.retain(
            RetainedWrites.Write(request: frame, code: CommandCode.deleteStream.rawValue, payload: [], context: .empty, lane: .metadata, reservation: third),
            cause: IggyError(.disconnected))
        writes.free(second)
        await expectCode(.transientNotAccepted) { _ = try await writes.reserve(bytes: 600, deadline: .now + .milliseconds(30)) }
        #expect(writes.release(UInt128Value(frame.requestID)))
        writes.free(try await writes.reserve(bytes: 1000, deadline: .now + .seconds(5)))
    }

    /// A resolution that no longer finds a write finds what the replay of it
    /// proved, as the registry forgets the write and records its outcome
    /// under one lock. Resolutions that look the write up while the replay
    /// proves it never see it as not kept.
    @Test func aResolutionThatMissesTheWriteFindsItsProvedOutcome() async throws {
        var session = ConsensusSession()
        try session.bind(1)
        for _ in 0..<200 {
            let writes = RetainedWrites()
            let frame = try VSRFrame.encodeRequest(session: &session, code: CommandCode.deleteStream.rawValue, payload: [])
            let reservation = try await writes.reserve(bytes: frame.bytes.count, deadline: .now + .seconds(1))
            _ = writes.retain(
                RetainedWrites.Write(
                    request: frame, code: CommandCode.deleteStream.rawValue, payload: [], context: .empty, lane: .metadata, reservation: reservation),
                cause: IggyError(.disconnected))
            let id = UInt128Value(frame.requestID)
            let replayed = try #require(try await writes.resume(id, deadline: .now + .seconds(1)))
            let misses = try await withThrowingTaskGroup(of: Int.self) { group in
                for _ in 0..<4 {
                    group.addTask {
                        while true {
                            do {
                                return try await writes.resume(id, deadline: .now) == nil ? 0 : 1
                            } catch let error as IggyError where error.code == .operationUncertain {
                                // A miss does not suspend: without the yield the resolutions keep
                                // every thread of a small pool and the replay never proves the write.
                                await Task.yield()
                                continue
                            } catch {
                                return 1
                            }
                        }
                    }
                }
                group.addTask {
                    try await Task.sleep(for: .microseconds(200))
                    writes.prove(replayed, refusal: nil)
                    writes.leave(.metadata)
                    return 0
                }
                return try await group.reduce(0, +)
            }
            #expect(misses == 0)
        }
    }

    /// The server took a later request of the session first, so an earlier
    /// attempt of this one may have committed.
    @Test func retryOutcomeReportsARequestTooOldAsUnknown() {
        var outcome = RetryOutcome()
        #expect(outcome.observe(IggyError(.requestTooOld)).code == .transientNotCommitted)
        #expect(outcome.isUncertain)
    }
}
