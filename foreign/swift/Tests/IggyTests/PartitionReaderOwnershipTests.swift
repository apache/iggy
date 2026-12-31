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
import Logging
import Testing

@testable import Iggy

/// A retry interval that no test outlives, so a partition whose read failed
/// stays paused. The background check of the ownership skips a paused
/// partition, so after a session change only the call under test checks it.
private let unendingRetryInterval: Duration = .seconds(3600)

/// A script that fails every fetch after the first one.
private func failingFetchesAhead() -> @Sendable (FakeVSRServer.Request) async -> FakeVSRServer.Reply? {
    let fetched = Locked(false)
    return { request in
        guard request.code == CommandCode.fetchMessages.rawValue, fetched.exchange(true) else {
            return nil
        }
        return .status(IggyErrorCode.cannotReadMessage.rawValue)
    }
}

/// Holds the replies to offset lookups until the test releases them.
private final class HeldLookups: Sendable {
    private let holds = Locked<[(release: AsyncSemaphore, answersFirst: Bool)]>([])
    private let held = AsyncSemaphore(permits: 0)

    /// Holds the next lookup that no earlier call holds, until the semaphore
    /// has a permit. With `answersFirst` its reply carries the offset from
    /// before the hold.
    func holdNext(answersFirst: Bool = false) -> AsyncSemaphore {
        let release = AsyncSemaphore(permits: 0)
        holds.withLock { $0.append((release, answersFirst)) }
        return release
    }

    /// Waits until the server holds one more lookup.
    func waitForNext() async throws {
        try #require(await held.acquire(1, deadline: .now + .seconds(3)))
    }

    /// The script of the server for `topic`.
    func reply(to request: FakeVSRServer.Request, from topic: FakeTopic) async -> FakeVSRServer.Reply? {
        guard request.code == CommandCode.getConsumerOffset.rawValue,
            let hold = holds.withLock({ $0.isEmpty ? nil : $0.removeFirst() })
        else {
            return nil
        }
        let reply = hold.answersFirst ? await topic.reply(to: request) : nil
        held.release(1)
        _ = try? await hold.release.acquire(1, deadline: .now + .seconds(3))
        return reply
    }
}

@Suite("Partition reader ownership, commits and seeks", .serialized, .timeLimit(.minutes(1)))
struct PartitionReaderOwnershipTests {
    @Test func ownershipLookupStopsAtARecreatedPartition() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let recreated = Locked(false)
        let old = FakeVSRServer.routeContext.incarnation
        await serve(server, topic: topic) { request in
            guard recreated.withLock({ $0 }) else { return nil }
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getPartitionRoute:
                let next = PartitionContext(incarnation: old + 1, ownerGeneration: 0, metadataOp: sessionChangeOp)
                return .ok(FakeVSRServer.partitionRouteBody(next))
            case .getConsumerOffset where request.context.incarnation == old:
                return .status(IggyErrorCode.historyUnavailable.rawValue)
            default: return nil
            }
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await member(client, commit: .manual)
        let batch = try #require(try await reader.next())
        try await reader.commit(try #require(batch.checkpoint))
        topic.deleteStored(for: 1)
        recreated.withLock { $0 = true }
        try await changeSession(of: client, topic, owner: 3)
        let failure = try #require(await readError(reader))
        #expect(failure.stopsPartition)
        #expect(failure.error.code == .historyUnavailable)
        let lookup = try #require(await requests(server, .getConsumerOffset).last)
        #expect(lookup.context.incarnation == old)
        #expect(lookup.context.ownerGeneration == 0)
        try await reader.close()
    }

    @Test(arguments: [false, true])
    func onReadSeekToNextProtectsTheHeldBatch(refused: Bool) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 12])
        let release = AsyncSemaphore(permits: 0)
        let intercepted = Locked(false)
        defer { release.release(1) }
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.storeConsumerOffset.rawValue, !intercepted.exchange(true) {
                _ = try? await release.acquire(1, deadline: .now + .seconds(10))
                if refused { return .status(IggyErrorCode.invalidOffset.rawValue) }
            }
            return nil
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await standalone(client, start: .first, count: 4, commit: .onRead)
        let batch = try #require(try await reader.nextBatch())
        let first = try #require(try await reader.takeFromHeldBatch(batch, at: 0, counting: .onNext))
        #expect(first.offset == 0)
        let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
        try #require(await eventually { release.hasWaiters })
        let second = try #require(batch.checkpoint(at: 1))
        #expect(await !reader.handOver(second, endsBatch: false, counting: .onNext))
        let taking = Task { try await reader.takeFromHeldBatch(batch, at: 1, counting: .onNext) }
        release.release(1)
        if refused {
            await expectCode(.invalidOffset) { try await seeking.value }
            #expect(try await taking.value?.offset == 1)
        } else {
            try await seeking.value
            #expect(try await taking.value == nil)
            let resumed = try #require(try await reader.nextBatch())
            #expect(resumed.messages.first?.offset == 1)
            _ = try await reader.takeFromHeldBatch(resumed, at: 0, counting: .onNext)
        }
        try await reader.close()
        #expect(topic.stored[1] == 1)
    }

    @Test func aFailedOffsetLookupKeepsStaleMessagesQueued() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let refuse = Locked(false)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, refuse.exchange(false) {
                return .status(IggyErrorCode.deferredPollCapacityExceeded.rawValue)
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        #expect(try await batches(reader, 1) == [[0, 1]])
        #expect(await eventually { await requests(server, .fetchMessages).count > 1 })
        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)
        refuse.withLock { $0 = true }
        #expect(try await batches(reader, 1) == [[8, 9]])
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    @Test func cancellationDuringTheOffsetCheckEndsTheRewindRetry() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 7], losesReply: 1)
        topic.store(4, for: 1)
        let refused = Locked(false)
        let lookup = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.storeConsumerOffset.rawValue, !refused.exchange(true) {
                return .status(IggyErrorCode.consumerGroupPartitionNotOwned.rawValue)
            }
            if request.code == CommandCode.getConsumerOffset.rawValue, refused.withLock({ $0 }) {
                _ = try? await lookup.acquire(1, deadline: .now + .seconds(3))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        let pending = Task { try? await reader.next() }
        #expect(await eventually { topic.stored[1] == 6 })
        pending.cancel()
        _ = await pending.value
        let closing = Task { try await reader.close() }
        #expect(await eventually { lookup.hasWaiters })
        closing.cancel()
        lookup.release(1)
        await expectCode(.consumerGroupPartitionNotOwned) { try await closing.value }
        #expect(await requests(server, .storeConsumerOffset).count == 1)
        await client.shutdown()
        await server.stop()
    }

    @Test func aNewSessionPreservesAnExplicitStartWithAnExistingOffset() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        topic.store(7, for: 1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual, start: .first)
        #expect(try await batches(reader, 1) == [[0, 1]])
        try await changeSession(of: client, topic, owner: 2)
        #expect(try await batches(reader, 1) == [[2, 3]])
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    @Test func aGroupReadReportsShutdownWhileOwnershipNeedsVerification() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        #expect(try await batches(reader, 1) == [[0, 1]])
        await client.shutdown()
        #expect(await readError(reader)?.error.code == .clientShutdown)
        try? await reader.close()
        await server.stop()
    }

    @Test func aNewSessionRechecksBufferedGroupMessages() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollOptions: PollOptions(count: 2, maxWait: .milliseconds(200), commit: .manual), pollingRetryInterval: readerRetryInterval))
        try await consumer.initialize()
        #expect(try await read(consumer, 1) == [0])
        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)
        #expect(try await read(consumer, 1) == [8])
        await consumer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// When a partition moves to another member, advances its stored offset,
    /// and returns between two assignment checks, committing an earlier
    /// checkpoint must not rewind the server offset below the other member's
    /// progress.
    @Test func anUnseenPartitionBounceDoesNotUndoAnotherMembersCommit() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], assignment: [1])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        let first = try #require(try await reader.next())
        let staleCheckpoint = try #require(first.checkpoint)
        #expect(staleCheckpoint.offset == 1)

        // Partition bounces A -> B (commits 7) -> A (owner 3) between syncs.
        topic.installOwner(2)
        topic.store(7, for: 1)
        topic.installOwner(3)

        _ = try? await reader.commit(staleCheckpoint)
        #expect(topic.stored[1] == 7, "the stale commit rewound another member's offset")
        try await reader.close()
        #expect(topic.stored[1] == 7)
        await client.shutdown()
        await server.stop()
    }

    /// After a session change in which another member advanced the stored
    /// offset, neither a manual commit of an old checkpoint nor an automatic
    /// flush on close may move the stored offset back.
    @Test(arguments: [false, true])
    func aNewSessionDoesNotUndoAnotherMembersProgress(flushes: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], assignment: [1])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(
            client, commit: flushes ? .auto(AutoCommit(interval: unendingCommitInterval, after: .delivery)) : .manual)
        let first = try #require(try await reader.next())
        let staleCheckpoint = try #require(first.checkpoint)
        #expect(staleCheckpoint.offset == 1)

        // Session ends, another member commits 7, then this client rejoins under owner 3.
        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)

        if flushes {
            // Reading again after the session change must resume after 7, not continue at 2 and flush 3.
            let nextBatch = try #require(try await reader.next())
            #expect(nextBatch.messages.map(\.offset) == [8, 9], "reader continued from stale offset instead of resuming after 7")
            try await reader.close()
            #expect(topic.stored[1] == 9)
        } else {
            _ = try? await reader.commit(staleCheckpoint)
            try await reader.close()
            #expect(topic.stored[1] == 7, "the stale commit rewound another member's offset after a session change")
        }
        await client.shutdown()
        await server.stop()
    }

    /// Under onRead, closing after an unseen partition bounce where another
    /// member advanced the offset must not rewind the offset to the earlier
    /// member's delivered position.
    @Test func anOnReadCloseAfterAnUnseenBounceDoesNotUndoAnotherMembersProgress() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], assignment: [1])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollOptions: PollOptions(count: 4, maxWait: .milliseconds(200), commit: .onRead), pollingRetryInterval: readerRetryInterval))
        try await consumer.initialize()
        // Deliver offset 0 while offsets 1..3 stay buffered undelivered (server stored 3).
        #expect(try await read(consumer, 1) == [0])
        #expect(topic.stored[1] == 3)

        // Bounce to another member that commits 7 and back to this member under owner 3.
        topic.installOwner(2)
        topic.store(7, for: 1)
        topic.installOwner(3)

        await consumer.shutdown()
        #expect(topic.stored[1] == 7, "onRead shutdown rewound another member's offset")
        await client.shutdown()
        await server.stop()
    }

    /// Committing an older checkpoint from an earlier owner generation after a
    /// newer checkpoint has already been committed under a higher owner
    /// generation must not move the stored offset backward.
    @Test func anOldCheckpointDoesNotOverwriteANewerCommitUnderANewerOwner() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], assignment: [1])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        let batch1 = try #require(try await reader.next())
        let staleCheckpoint = try #require(batch1.checkpoint)
        #expect(staleCheckpoint.offset == 1)

        // Session changes with no external progress. Reader continues and commits offset 9 under owner 2.
        try await changeSession(of: client, topic, owner: 2)
        var latest = staleCheckpoint
        while latest.offset < 9 {
            let nextBatch = try #require(try await reader.next())
            latest = try #require(nextBatch.checkpoint)
        }
        try await reader.commit(latest)
        #expect(topic.stored[1] == 9)

        try await reader.commit(staleCheckpoint)
        #expect(topic.stored[1] == 9, "committing an earlier-owner checkpoint rewound this reader's own newer commit")
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    @Test func aLostSeekDoesNotExplainAnotherMembersHigherOffset() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        await serve(server, topic: topic, script: firstWriteWithUnknownOutcome(topic))
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await member(client, commit: .onRead)
        #expect(try await batches(reader, 2) == [[0, 1], [2, 3]])
        await expectCode(.transientNotCommitted) {
            try await reader.seek(partitionID: 1, to: .offset(2))
        }
        topic.store(7, for: 1)
        topic.installOwner(3)
        try await reader.close()
        #expect(topic.stored[1] == 7)
    }

    @Test func aSeekDuringOwnerLookupInvalidatesTheWaitingCommit() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let hold = Locked(false)
        let started = AsyncSemaphore(permits: 0)
        let resume = AsyncSemaphore(permits: 0)
        let failFetchAhead = failingFetchesAhead()
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, hold.exchange(false) {
                started.release(1)
                _ = try? await resume.acquire(1)
            }
            return await failFetchAhead(request)
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await member(client, commit: .manual, retryInterval: unendingRetryInterval)
        let old = try #require(try await reader.next()?.checkpoint)
        await #expect(throws: ReadError.self) { try await reader.next() }
        try await changeSession(of: client, topic, owner: 2)
        hold.withLock { $0 = true }
        let commit = Task { try await reader.commit(old) }
        try #require(await started.acquire(1, deadline: .now + .seconds(3)))
        try await reader.seek(partitionID: 1, to: .offset(6))
        resume.release(1)
        try await commit.value
        #expect(await requests(server, .storeConsumerOffset).isEmpty)
        #expect(topic.stored[1] == nil)
        try await reader.close()
    }

    /// A seek before any batch has been delivered must carry the owner
    /// generation learned by `findStart` instead of owner generation 0.
    @Test func aSeekBeforeTheFirstDeliveredBatchNamesTheOwnerFromFindStart() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10], assignment: [1])
        topic.installOwner(1)
        topic.store(9, for: 1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)

        // Start a read so findStart learns the baseline (and owner 1), with no messages past 9.
        let pending = Task { try? await reader.next() }
        #expect(await eventually { await requests(server, .fetchMessages).count >= 1 })
        pending.cancel()
        _ = await pending.value

        try await reader.seek(partitionID: 1, to: .offset(3))
        let stores = await requests(server, .storeConsumerOffset)
        #expect(stores.count == 1)
        #expect(stores.first?.context.ownerGeneration == 1, "seek before first delivered batch sent ownerGeneration 0 instead of 1")
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// An automatic commit flush that waits while storing an earlier partition
    /// must re-check whether a later partition's counted checkpoint is still
    /// of the current generation after acquiring its write lock, so a seek and
    /// newer commit in the meantime are not overwritten.
    @Test func aWaitingAutoFlushDoesNotOverwriteANewerSeekCommit() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 15, 2: 15])
        let holdP1 = Locked(true)
        let p1Attempted = Locked(false)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.storeConsumerOffset.rawValue, storedPartition(request) == 1, holdP1.withLock({ $0 }) else {
                return nil
            }
            p1Attempted.withLock { $0 = true }
            return .status(IggyErrorCode.transientNotAccepted.rawValue)
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(
            client, partitions: [1, 2], start: .first, count: 2,
            commit: .auto(AutoCommit(interval: .milliseconds(60), after: .delivery)))
        var seen: Set<UInt32> = []
        while seen.count < 2, let batch = try await reader.next() {
            seen.insert(batch.partitionID)
        }
        #expect(await eventually { p1Attempted.withLock { $0 } })

        // Seek partition 2 forward and store offset 10 directly on the server while flushCounted is stuck on partition 1.
        try await reader.seek(partitionID: 2, to: .offset(10))
        topic.store(10, for: 2)
        holdP1.withLock { $0 = false }

        #expect(await eventually { topic.stored[1] == 1 })
        try await reader.close()
        #expect(topic.stored[2] == 10, "stale queued auto-commit overwrote partition 2 after seek")
        await client.shutdown()
        await server.stop()
    }

    /// Overlapping interval and message-count auto-commits must not subtract
    /// `sinceStore` twice and delay the next message-count flush.
    @Test func overlappingAutoCommitsDoNotDoubleSubtractTheMessageCounter() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        let firstStoreInFlight = Locked(false)
        let releaseFirstStore = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.storeConsumerOffset.rawValue, storedOffset(request) == 3, !firstStoreInFlight.exchange(true) else {
                return nil
            }
            _ = try? await releaseFirstStore.acquire(1)
            return await topic.reply(to: request)
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(
            client, start: .first, count: 2,
            commit: .auto(AutoCommit(interval: unendingCommitInterval, every: .messages(4), after: .delivery)))

        // Read 4 messages -> triggers message-count flush for offset 3, held on server.
        #expect(try await batches(reader, 2) == [[0, 1], [2, 3]])
        #expect(await eventually { firstStoreInFlight.withLock { $0 } })
        let interval = Task { await reader.flushOnTick() }
        #expect(await eventually { await reader.storesWaiting[1] == 2 })
        #expect(try await batches(reader, 1) == [[4, 5]])
        releaseFirstStore.release(1)
        #expect(await interval.value)
        #expect(await eventually { await reader.storesWaiting[1] == nil })
        #expect(topic.stored[1] == 3)
        #expect(try await batches(reader, 1) == [[6, 7]])
        #expect(await eventually { topic.stored[1] == 7 })
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// A seek whose partition leaves and returns while the seek awaits its
    /// write must fail with `invalidCommand` and not overwrite the newer
    /// owner's stored offset or move the reader back.
    @Test func aSeekWhosePartitionLeavesAndReturnsDuringWriteFailsAndDoesNotMove() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 20, 2: 20], assignment: [1, 2])
        topic.installOwner(1)
        let holdStore = Locked(true)
        let storeAttempted = Locked(false)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.storeConsumerOffset.rawValue, storedPartition(request) == 1 else {
                return nil
            }
            storeAttempted.withLock { $0 = true }
            if holdStore.withLock({ $0 }) {
                return .status(IggyErrorCode.transientNotAccepted.rawValue)
            }
            return .ok([])
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        _ = try await batches(reader, 1)

        let seeking = Task { try await reader.seek(partitionID: 1, to: .offset(5)) }
        #expect(await eventually { storeAttempted.withLock { $0 } })
        let waiting = Task { try await reader.seek(partitionID: 1, to: .next) }
        #expect(await eventually { await reader.storesWaiting[1] == 2 })

        // Partition 1 leaves, another member commits 10, then partition 1 returns.
        topic.assign([2])
        client.core.groupState.invalidateAssignment(memberGroupKey)
        let syncing = Task {
            while !Task.isCancelled {
                _ = try? await reader.next()
            }
        }
        #expect(await eventually { await reader.partitions == [2] })
        topic.store(10, for: 1)
        topic.assign([1, 2])
        client.core.groupState.invalidateAssignment(memberGroupKey)
        #expect(await eventually { await reader.partitions == [1, 2] })
        syncing.cancel()
        _ = await syncing.value

        holdStore.withLock { $0 = false }
        let error = await #expect(throws: IggyError.self) { try await seeking.value }
        #expect(error?.code == .invalidCommand)
        await expectCode(.invalidCommand) { try await waiting.value }
        try await reader.close()
        #expect(topic.stored[1] == 10, "a late seek reply moved the reader and rewound another member's offset on close")
        await client.shutdown()
        await server.stop()
    }

    /// A background ownership check can find the progress of another member
    /// while a seek to `.next` makes its own check or waits for an earlier
    /// seek. The reader still holds the partition, so the seek must continue
    /// after that progress.
    @Test(arguments: [false, true])
    func anOnReadSeekToNextContinuesAfterProgressThatABackgroundCheckFound(waitsForAnEarlierSeek: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let lookups = HeldLookups()
        await serve(server, topic: topic) { await lookups.reply(to: $0, from: topic) }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        // Without a recorded delivery the seek has messages to restore, so it checks the ownership.
        #expect(try await reader.nextBatch()?.messages.map(\.offset) == [0, 1])

        topic.store(7, for: 1)
        let background = lookups.holdNext()
        let own = waitsForAnEarlierSeek ? nil : lookups.holdNext()
        try await changeSession(of: client, topic, owner: 3)
        let next = Task { try await reader.next() }
        try await lookups.waitForNext()
        var earlier: Task<Void, any Error>?
        if waitsForAnEarlierSeek {
            earlier = Task { try await reader.seek(partitionID: 1, to: .offset(5)) }
            #expect(await eventually { await reader.storesWaiting[1] == 1 })
        }
        let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
        if waitsForAnEarlierSeek {
            #expect(await eventually { await reader.storesWaiting[1] == 2 })
        } else {
            try await lookups.waitForNext()
        }
        background.release(1)
        #expect(await eventually { await reader.overtakenBefore[1] != nil })
        own?.release(1)
        try await seeking.value
        if let earlier {
            await expectCode(.consumerGroupPartitionNotOwned) { try await earlier.value }
        }

        #expect(try await next.value?.messages.map(\.offset) == [8, 9])
        try await reader.close()
        #expect(topic.stored[1] == 9)
        await client.shutdown()
        await server.stop()
    }

    /// A seek that names a position must not overwrite the progress that a
    /// background check found while the seek waited. The caller can seek again.
    @Test(arguments: [.offset(5), .first, .last, .timestamp(IggyTimestamp(microseconds: 6))] as [PollingStrategy])
    func anOnReadSeekToAPositionThrowsWhenABackgroundCheckFoundExternalProgress(start: PollingStrategy) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let lookups = HeldLookups()
        await serve(server, topic: topic) { await lookups.reply(to: $0, from: topic) }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])

        topic.store(7, for: 1)
        let release = lookups.holdNext()
        try await changeSession(of: client, topic, owner: 3)
        let next = Task { try await reader.next() }
        try await lookups.waitForNext()
        // A seek to `.last` stores nothing, so it waits only for an earlier seek.
        let earlier = Task { try await reader.seek(partitionID: 1, to: .offset(3)) }
        #expect(await eventually { await reader.storesWaiting[1] == 1 })
        let seeking = Task { try await reader.seek(partitionID: 1, to: start) }
        #expect(await eventually { await reader.storesWaiting[1] == 2 })
        release.release(1)
        await expectCode(.consumerGroupPartitionNotOwned) { try await earlier.value }
        await expectCode(.consumerGroupPartitionNotOwned) { try await seeking.value }

        #expect(try await next.value?.messages.map(\.offset) == [8, 9])
        try await reader.seek(partitionID: 1, to: .offset(5))
        #expect(topic.stored[1] == 4)
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// The background check can also find the progress after the read that the
    /// seek waits for ended, but before the seek runs again.
    @available(macOS 15.0, iOS 18.0, tvOS 18.0, watchOS 11.0, visionOS 2.0, *)
    @Test func anOnReadSeekToNextThatWakesLateAfterAReadContinuesAfterProgressThatABackgroundCheckFound() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let heldOnce = Locked(false)
        let held = AsyncSemaphore(permits: 0)
        let release = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit, topic.stored[1] == 1, !heldOnce.exchange(true) else { return nil }
            let reply = await topic.reply(to: request)
            held.release(1)
            _ = try? await release.acquire(1, deadline: .now + .seconds(3))
            return reply
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])
        let next = Task { try await reader.next() }
        try #require(await held.acquire(1, deadline: .now + .seconds(3)))
        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)
        let seeking = Task(executorPreference: SlowExecutor()) { try await reader.seek(partitionID: 1, to: .next) }
        #expect(await eventually { await reader.storesWaiting[1] == 1 })
        release.release(1)
        try await seeking.value
        #expect(try await next.value?.messages.map(\.offset) == [2, 3])
        #expect(try await batches(reader, 1) == [[8, 9]])
        try await reader.close()
        #expect(topic.stored[1] == 9)
        await client.shutdown()
        await server.stop()
    }

    /// The own check of a seek to `.next` can find no progress, and a
    /// background check that holds the write lock can then find some.
    @Test func anOnReadSeekToNextContinuesAfterProgressFoundWhileItWaitsForTheWriteLock() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let lookups = HeldLookups()
        await serve(server, topic: topic) { await lookups.reply(to: $0, from: topic) }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        // Without a recorded delivery the seek has messages to restore, so it checks the ownership.
        #expect(try await reader.nextBatch()?.messages.map(\.offset) == [0, 1])
        let own = lookups.holdNext(answersFirst: true)
        let background = lookups.holdNext()
        try await changeSession(of: client, topic, owner: 3)
        let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
        try await lookups.waitForNext()
        let next = Task { try await reader.next() }
        try await lookups.waitForNext()
        topic.store(7, for: 1)
        own.release(1)
        // The seek must wait for the lock before the background check ends.
        try await Task.sleep(for: .milliseconds(30))
        background.release(1)
        try await seeking.value
        #expect(try await next.value?.messages.map(\.offset) == [8, 9])
        try await reader.close()
        #expect(topic.stored[1] == 9)
        await client.shutdown()
        await server.stop()
    }

    /// A seek to `.next` cannot move the stored offset back behind the progress
    /// of another member. So it must keep the batch that the server stored for
    /// this reader before that progress, also when the background check ends
    /// before the seek starts.
    @Test(arguments: [false, true])
    func anOnReadSeekToNextKeepsTheBatchStoredBeforeExternalProgress(startsAfterTheCheck: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let heldOnce = Locked(false)
        let held = AsyncSemaphore(permits: 0)
        let release = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit, topic.stored[1] == 1, !heldOnce.exchange(true) else { return nil }
            let reply = await topic.reply(to: request)
            held.release(1)
            _ = try? await release.acquire(1, deadline: .now + .seconds(3))
            return reply
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])
        let pending = Task { try? await reader.next() }
        try #require(await held.acquire(1, deadline: .now + .seconds(3)))
        #expect(topic.stored[1] == 3)
        pending.cancel()
        #expect(await pending.value == nil)

        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)
        if startsAfterTheCheck {
            release.release(1)
            #expect(await eventually { await reader.overtakenBefore[1] != nil })
            try await reader.seek(partitionID: 1, to: .next)
        } else {
            let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
            #expect(await eventually { await reader.storesWaiting[1] == 1 })
            release.release(1)
            try await seeking.value
        }

        #expect(try await batches(reader, 1) == [[2, 3]], "the seek lost a batch that the server stored for this reader")
        #expect(try await batches(reader, 1) == [[8, 9]])
        try await reader.close()
        #expect(topic.stored[1] == 9)
        await client.shutdown()
        await server.stop()
    }

    /// Under onRead, seeking to `.next` while a committing read is in flight
    /// must wait for that read and preserve its undelivered messages instead of
    /// dropping them.
    @Test(arguments: [false, true])
    func anOnReadSeekToNextWaitsForRunningReadAndPreservesUndeliveredMessages(losesReply: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10])
        let secondFetchHeld = Locked(false)
        let releaseSecondFetch = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit, topic.stored[1] == 1, !secondFetchHeld.exchange(true) else {
                return nil
            }
            _ = try? await releaseSecondFetch.acquire(1)
            let reply = await topic.reply(to: request)
            return losesReply ? .close : reply
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 2, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])

        let pending = Task { try? await reader.next() }
        #expect(await eventually { secondFetchHeld.withLock { $0 } })
        pending.cancel()
        _ = await pending.value

        let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
        #expect(await eventually { await reader.storesWaiting[1] != nil })
        releaseSecondFetch.release(1)
        try await seeking.value

        let nextBatch = try #require(try await reader.next())
        #expect(nextBatch.messages.map(\.offset) == [2, 3], "seek to .next lost messages of the running committing read")
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Under onRead, seeking to `.last` while a committing read is in flight
    /// must wait for that read so `close()` keeps the new position instead of
    /// rewinding to the old read's start.
    @Test func anOnReadSeekToLastWaitsForRunningReadAndCloseKeepsTheNewPosition() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 8])
        let secondFetchHeld = Locked(false)
        let releaseSecondFetch = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit, topic.stored[1] == 1, !secondFetchHeld.exchange(true) else {
                return nil
            }
            _ = try? await releaseSecondFetch.acquire(1)
            return await topic.reply(to: request)
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 2, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])

        let pending = Task { try? await reader.next() }
        #expect(await eventually { secondFetchHeld.withLock { $0 } })
        pending.cancel()
        _ = await pending.value

        let seeking = Task { try await reader.seek(partitionID: 1, to: .last) }
        #expect(await eventually { await reader.storesWaiting[1] != nil })
        releaseSecondFetch.release(1)
        try await seeking.value

        // Close without reading further: if the running read [2, 3] arrived AFTER seek(to: .last) moved,
        // it recorded stored[1] = 2...3 in the new generation and close() rewinds stored[1] back to 1!
        // With the fix, seek waits for [2, 3] before moving, so move() clears stored[1] and close() leaves 3 intact.
        try await reader.close()
        #expect(topic.stored[1] == 3, "close rewound past the .last seek because the earlier read landed after move()")
        await client.shutdown()
        await server.stop()
    }

    /// Cancelling an onRead seek after its store has gone out still finishes
    /// the seek in the reader, so the consumer's replay filter must not drop
    /// the messages from the new position.
    @Test func aCancelledOnReadSeekStillDeliversMessagesFromTheNewPosition() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10])
        let storeInFlight = Locked(false)
        let releaseStore = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.storeConsumerOffset.rawValue, !storeInFlight.exchange(true) else {
                return nil
            }
            _ = try? await releaseStore.acquire(1)
            return await topic.reply(to: request)
        }
        let client = try await signedInClient(server)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first, pollOptions: PollOptions(count: 4, maxWait: .milliseconds(200), commit: .onRead)))
        try await consumer.initialize()
        #expect(try await read(consumer, 4) == [0, 1, 2, 3])

        let seeking = Task { try await consumer.seek(partitionID: 1, to: .offset(1)) }
        #expect(await eventually { storeInFlight.withLock { $0 } })
        seeking.cancel()
        _ = await seeking.result
        releaseStore.release(1)
        #expect(await eventually { topic.stored[1] == 0 })
        // Give the background seek task a moment to complete move().
        let reader = try #require(await consumer.reader)
        #expect(await eventually { await reader.storesWaiting[1] == nil })

        let replayed = try await read(consumer, 3)
        #expect(replayed == [1, 2, 3], "cancelled onRead seek caused skipReplayed to drop messages from the new position")
        await consumer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// Seeking while another task is waiting in `next()` must neither skip
    /// replayed messages from before the seek nor wipe the newly buffered
    /// post-seek batch.
    @Test(arguments: [UInt64(0), 5])
    func aSeekDuringAWaitingNextDeliversAllMessagesFromTheNewPosition(target: UInt64) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 3])
        let holdingFetch = Locked(false)
        let resumeFetch = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if let fetch = try? request.fetch, fetch.targets.first?.value == 3, !holdingFetch.exchange(true) {
                _ = try? await resumeFetch.acquire(1)
            }
            return nil
        }
        let client = try await signedInClient(server)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first, pollOptions: PollOptions(count: 3, maxWait: .seconds(5))))
        try await consumer.initialize()
        #expect(try await read(consumer, 3) == [0, 1, 2])
        let waiting = Task { try await consumer.next() }
        #expect(await eventually { holdingFetch.withLock { $0 } })
        topic.append(5, to: 1)

        try await consumer.seek(partitionID: 1, to: .offset(target))
        resumeFetch.release(1)
        let firstAfterSeek = try #require(try await waiting.value)
        let rest = try await read(consumer, 2)
        #expect([firstAfterSeek.message.offset] + rest == [target, target + 1, target + 2])
        await consumer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// When a partition is stopped (with a multi-message batch buffered in the
    /// consumer before a subsequent stop error stops the partition) and a
    /// session change requires ownership verification, `holds()` must verify
    /// the stopped partition without spinning the reader actor and deliver the
    /// buffered message before the stop error.
    @Test func holdsDoesNotSpinOnStoppedPartitionAfterSessionChangeAndDeliversPrefix() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 6])
        topic.installOwner(1)
        let fetchCount = Locked(0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.fetchMessages.rawValue {
                let n = fetchCount.withLock { count -> Int in
                    count += 1
                    return count
                }
                if n == 2 {
                    // Second prefetched batch stops partition 1 while [0, 1] is buffered in consumer.
                    return .ok(FakeVSRServer.fetchedBody([FakeVSRServer.FetchedSection(partitionID: 1, status: IggyErrorCode.tieredReadFailed.rawValue)]))
                }
            }
            return nil
        }
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 2, maxWait: .milliseconds(50), commit: .manual),
                pollingRetryInterval: .milliseconds(20)))
        try await consumer.initialize()
        // First fetch returns valid batch [0, 1]; consumer delivers 0 and keeps
        // offset 1 buffered while the prefetched second fetch stops partition 1.
        let first = try #require(try await consumer.next())
        #expect(first.message.offset == 0)
        #expect(await eventually { fetchCount.withLock { $0 } >= 2 })
        try await changeSession(of: client, topic, owner: 3)

        // consumer.next() must enter reader.holds() for the buffered batch [0, 1]
        // while partition 1 is stopped, verify ownership without spinning, and
        // deliver offset 1 before the stop error.
        let second = try #require(try await consumer.next())
        #expect(second.message.offset == 1, "buffered prefix before stop error was lost after session change")
        let stopError = await #expect(throws: ReadError.self) {
            _ = try await consumer.next()
        }
        #expect(stopError?.stopsPartition == true)
        #expect(stopError?.error.code == .tieredReadFailed)

        await consumer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// When a partition is awaiting a group lookup (e.g. after a `notPrimary`
    /// refusal) and a buffered batch is rechecked through `holds()`, `holds()`
    /// must wait for the lookup to succeed rather than spinning the reader actor.
    @Test func holdsDoesNotSpinWhileAwaitingGroupLookup() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 6])
        topic.installOwner(1)
        let refusePrimaryOnce = Locked(false)
        let delayRouteLookup = Locked(false)
        let routeStarted = AsyncSemaphore(permits: 0)
        let releaseRoute = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.fetchMessages.rawValue, refusePrimaryOnce.exchange(false) {
                return .status(IggyErrorCode.notPrimary.rawValue)
            }
            if request.code == CommandCode.getPartitionRoute.rawValue, delayRouteLookup.withLock({ $0 }) {
                routeStarted.release(1)
                _ = try? await releaseRoute.acquire(1, deadline: .now + .seconds(3))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 2, maxWait: .milliseconds(50), commit: .manual),
                pollingRetryInterval: .milliseconds(20)))
        try await consumer.initialize()
        let first = try #require(try await consumer.next())
        #expect(first.message.offset == 0)
        // Offset 1 is buffered inside consumer. Force a notPrimary refusal on
        // the next fetch while delaying the subsequent route lookup, then change session.
        delayRouteLookup.withLock { $0 = true }
        refusePrimaryOnce.withLock { $0 = true }
        try #require(await routeStarted.acquire(1, deadline: .now + .seconds(2)))
        try await changeSession(of: client, topic, owner: 3)

        let nextTask = Task { try await consumer.next() }
        try await Task.sleep(for: .milliseconds(40))
        delayRouteLookup.withLock { $0 = false }
        releaseRoute.release(1)

        let second = try #require(try await nextTask.value)
        #expect(second.message.offset == 1)

        await consumer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// A stop error for partition `p` queued behind held batches of `p` must
    /// wait until those batches are verified and delivered instead of
    /// overtaking them.
    @Test func stopErrorDoesNotOvertakeHeldBatchesAfterSessionChange() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 8], undecodable: [3])
        topic.installOwner(1)
        let holdVerify = Locked(false)
        let verifyWaiting = AsyncSemaphore(permits: 0)
        let releaseVerify = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, holdVerify.withLock({ $0 }) {
                verifyWaiting.release(1)
                _ = try? await releaseVerify.acquire(1, deadline: .now + .seconds(3))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await client.reader(
            streamID: 1, topicID: 2, consumer: .group(3),
            configuration: ReaderConfiguration(
                start: .next, options: PollOptions(count: 4, maxWait: .milliseconds(200), commit: .manual),
                retryInterval: readerRetryInterval))
        // First read fetches [0..3], isolation splits valid [0], [1], [2] and stops at 3.
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [0])
        // Let the reader isolate offsets 1, 2 and queue the stop error for offset 3.
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count >= 4 })

        holdVerify.withLock { $0 = true }
        try await changeSession(of: client, topic, owner: 3)

        let nextBatch = Task { try await reader.next() }
        try #require(await verifyWaiting.acquire(1, deadline: .now + .seconds(3)))
        releaseVerify.release(1)
        holdVerify.withLock { $0 = false }

        let b1 = try #require(try await nextBatch.value)
        #expect(b1.messages.map(\.offset) == [1], "stop error overtook held batch [1]")
        let b2 = try #require(try await reader.next())
        #expect(b2.messages.map(\.offset) == [2], "stop error overtook held batch [2]")
        let stopError = await #expect(throws: ReadError.self) {
            _ = try await reader.next()
        }
        #expect(stopError?.stopsPartition == true)
        #expect(stopError?.offset == 3)
        let skip = try #require(stopError?.skip)
        try await reader.seek(partitionID: 1, to: skip)
        let afterSkip = try #require(try await reader.next())
        #expect(afterSkip.messages.map(\.offset) == [4, 5, 6, 7])

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// An uncertain commit whose store actually landed on the server must be
    /// recognized as this reader's own possible offset after a new session so
    /// already-delivered messages are not replayed.
    @Test func uncertainCommitIsNotTreatedAsExternalProgressAfterNewSession() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10])
        topic.installOwner(1)
        let loseFirstStore = Locked(true)
        let failBindOnce = Locked(false)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.storeConsumerOffset.rawValue, loseFirstStore.exchange(false) {
                // Server persists the store, drops the connection, and ends the old session
                // so the commit fails as transientNotCommitted.
                _ = await topic.reply(to: request)
                failBindOnce.withLock { $0 = true }
                return .close
            }
            if request.code == CommandCode.bindSession.rawValue, failBindOnce.exchange(false) {
                return .status(IggyErrorCode.unauthenticated.rawValue)
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [0, 1])
        let b1 = try #require(try await reader.next())
        #expect(b1.messages.map(\.offset) == [2, 3])
        let b2 = try #require(try await reader.next())
        #expect(b2.messages.map(\.offset) == [4, 5])

        // Commit b1's checkpoint (offset 3) after b2 ([4, 5]) was delivered.
        // Adopting 3 as external progress would rewind to [4, 5], whereas
        // recognizing our own uncertain commit keeps our position and reads [6, 7].
        let checkpoint = try #require(b1.checkpoint)
        await expectCode(.transientNotCommitted) {
            try await reader.commit(checkpoint)
        }
        #expect(topic.stored[1] == 3)

        // New session: verifyOwnership checks server stored offset (3) and must
        // recognize it as our own uncertain commit rather than external progress.
        topic.installOwner(3)
        let b3 = try #require(try await reader.next())
        #expect(b3.messages.map(\.offset) == [6, 7], "reader replayed [4, 5] after treating its own uncertain commit as external progress")

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Ownership verifications after a session change must run concurrently
    /// across partitions and release each partition as soon as its own lookup
    /// completes rather than stalling all partitions for N*RTT.
    @Test func ownershipVerificationRunsConcurrentlyAndReleasesFastPartitionFirst() async throws {
        let server = try await FakeVSRServer.started()
        let parts: [UInt32] = [1, 2, 3, 4, 5, 6]
        let topic = FakeTopic(ends: Dictionary(uniqueKeysWithValues: parts.map { ($0, UInt64(6)) }), assignment: parts)
        topic.installOwner(1)
        let delayLookups = Locked(false)
        let slowLookups = AsyncSemaphore(permits: 0)
        let release = AsyncSemaphore(permits: 0)
        defer { release.release(parts.count) }
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, delayLookups.withLock({ $0 }) {
                let target = try? RawRequest.consumerTarget(request.payload)
                if target?.partitionID != 1 {
                    slowLookups.release(1)
                    _ = try? await release.acquire(1, deadline: .now + .seconds(15))
                }
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        // Drain at least one batch per partition so every partition has prior ownership state.
        var seen: Set<UInt32> = []
        while seen.count < parts.count {
            let batch = try #require(try await reader.next())
            seen.insert(batch.partitionID)
        }

        delayLookups.withLock { $0 = true }
        try await changeSession(of: client, topic, owner: 3)

        let reading = Task { try await reader.next() }
        defer { reading.cancel() }
        try #require(await slowLookups.acquire(parts.count - 1, deadline: .now + .seconds(5)))
        let firstAfterReconnect = try #require(try await reading.value)
        #expect(firstAfterReconnect.partitionID == 1)
        #expect(release.hasWaiters)
        release.release(parts.count - 1)

        var seenAfter: Set<UInt32> = [firstAfterReconnect.partitionID]
        while seenAfter.count < parts.count {
            let batch = try #require(try await reader.next())
            seenAfter.insert(batch.partitionID)
        }

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// An explicit `commit()` under `.auto` must throw the ownership refusal
    /// on external progress just like under `.manual`, instead of returning
    /// quietly like a background auto-flush.
    @Test func explicitCommitUnderAutoPolicyThrowsOnExternalProgress() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 2])
        topic.installOwner(1)
        let refuseStore = Locked(false)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.storeConsumerOffset.rawValue, refuseStore.exchange(false) {
                return .status(IggyErrorCode.consumerGroupPartitionNotOwned.rawValue)
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(
            client, commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .marked)))
        let batch = try #require(try await reader.next())
        let checkpoint = try #require(batch.checkpoint)

        topic.store(7, for: 1)
        topic.installOwner(2)
        refuseStore.withLock { $0 = true }

        await expectCode(.consumerGroupPartitionNotOwned) {
            try await reader.commit(checkpoint)
        }

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// A `.next` read on a partition whose log starts above 0 (due to
    /// retention) with no stored offset on the server must not mistake `nil`
    /// for external progress after a reconnect and replay messages.
    @Test func nextReadWithRetentionAndNoStoredOffsetDoesNotReplayAfterReconnect() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 20])
        topic.installOwner(1)
        let firstFetch = Locked(true)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.fetchMessages.rawValue, firstFetch.exchange(false) {
                // Simulate log retention starting at offset 10 while server has no stored offset.
                let context = PartitionContext(
                    incarnation: FakeVSRServer.routeContext.incarnation, ownerGeneration: 1,
                    metadataOp: FakeVSRServer.routeContext.metadataOp)
                let section = FakeVSRServer.FetchedSection(
                    partitionID: 1, offsets: [10, 11], nextOffset: 12, currentOffset: 19, context: context)
                return .ok(FakeVSRServer.fetchedBody([section]))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual, start: .next)
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [10, 11])

        // Reconnect while stored offset is still nil on the server.
        try await changeSession(of: client, topic, owner: 3)
        let b1 = try #require(try await reader.next())
        #expect(b1.messages.map(\.offset) == [12, 13], "reader replayed messages when retention started above 0 with nil stored offset")

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// A `.next` read on a partition whose stored offset S is below log start F
    /// (due to retention removing S+1...F-1) must not mistake S for external
    /// progress after a reconnect and replay messages from F.
    @Test func nextReadWithRetentionAndStoredOffsetBelowLogStartDoesNotReplayAfterReconnect() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 20])
        topic.store(3, for: 1)
        topic.installOwner(1)
        let firstFetch = Locked(true)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.fetchMessages.rawValue, firstFetch.exchange(false) {
                // Retention deleted offsets 4..9 so first `.next` read starts at 10 while stored offset is 3.
                let context = PartitionContext(
                    incarnation: FakeVSRServer.routeContext.incarnation, ownerGeneration: 1,
                    metadataOp: FakeVSRServer.routeContext.metadataOp)
                let section = FakeVSRServer.FetchedSection(
                    partitionID: 1, offsets: [10, 11], nextOffset: 12, currentOffset: 19, context: context)
                return .ok(FakeVSRServer.fetchedBody([section]))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual, start: .next)
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [10, 11])

        // Reconnect while stored offset is still 3 (< 10 - 1 = 9).
        try await changeSession(of: client, topic, owner: 3)
        let b1 = try #require(try await reader.next())
        #expect(b1.messages.map(\.offset) == [12, 13], "reader replayed messages when retention moved log start above stored offset")

        // External progress past F-1 (e.g. offset 14) must still be detected and adopted.
        topic.store(14, for: 1)
        try await changeSession(of: client, topic, owner: 5)
        let b2 = try #require(try await reader.next())
        #expect(b2.messages.map(\.offset) == [15, 16], "reader missed genuine external progress above retention log start")

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Background ownership verification must serialize against `offsetWrites`
    /// so a stale lookup reply cannot race the reader's own commit, adopt the
    /// old offset, replay committed messages, or move the stored offset back.
    @Test func backgroundOwnershipCheckDoesNotRaceCommitAndRegressStoredOffset() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let holdFirstLookup = Locked(false)
        let lookupHeld = AsyncSemaphore(permits: 0)
        let releaseLookup = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, holdFirstLookup.exchange(false) {
                let staleReply = await topic.reply(to: request)
                lookupHeld.release(1)
                _ = try? await releaseLookup.acquire(1, deadline: .now + .seconds(3))
                return staleReply
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [0, 1])
        try await reader.commit(try #require(b0.checkpoint))
        #expect(topic.stored[1] == 1)

        let b1 = try #require(try await reader.next())
        #expect(b1.messages.map(\.offset) == [2, 3])
        let b2 = try #require(try await reader.next())
        #expect(b2.messages.map(\.offset) == [4, 5])

        // Trigger a session change and hold the first getConsumerOffset reply (carrying old offset 1).
        holdFirstLookup.withLock { $0 = true }
        try await changeSession(of: client, topic, owner: 3)

        // Start a background verification via next() and commit b2 (offset 5) concurrently.
        let nextTask = Task { try await reader.next() }
        try #require(await lookupHeld.acquire(1, deadline: .now + .seconds(3)))
        let commitTask = Task { try await reader.commit(try #require(b2.checkpoint)) }
        try await Task.sleep(for: .milliseconds(30))
        releaseLookup.release(1)

        try await commitTask.value
        #expect(topic.stored[1] == 5)
        let b3 = try #require(try await nextTask.value)
        #expect(b3.messages.map(\.offset) == [6, 7], "stale background lookup raced commit and replayed committed messages")
        try await reader.commit(try #require(b3.checkpoint))
        #expect(topic.stored[1] == 7, "stored offset moved backward after stale background lookup")

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// An explicit `commit()` that detects external progress during its
    /// pre-write ownership check (before sending `storeConsumerOffset`) must
    /// throw `consumerGroupPartitionNotOwned` under both `.manual` and `.auto`.
    @Test func explicitCommitThrowsOnPreWriteExternalProgressCheck() async throws {
        for policy in [CommitPolicy.manual, .auto(AutoCommit(interval: unendingCommitInterval, after: .marked))] {
            let server = try await FakeVSRServer.started()
            let topic = FakeTopic(ends: [1: 10])
            topic.installOwner(1)
            await serve(server, topic: topic, script: failingFetchesAhead())
            let client = try await signedInClient(server)
            let reader = try await member(client, commit: policy, retryInterval: unendingRetryInterval)
            let b0 = try #require(try await reader.next())
            let checkpoint = try #require(b0.checkpoint)
            await #expect(throws: ReadError.self) { try await reader.next() }

            // Another member advances stored offset to 7 before our new session.
            topic.store(7, for: 1)
            try await changeSession(of: client, topic, owner: 3)

            await expectCode(.consumerGroupPartitionNotOwned) {
                try await reader.commit(checkpoint)
            }
            #expect(topic.stored[1] == 7, "stale explicit commit overwrote external progress")

            try await reader.close()
            await client.shutdown()
            await server.stop()
        }
    }

    /// The background ownership check can find the progress of another member
    /// before the commit does. An explicit `commit()` that waits for that
    /// check, or that starts after it, must throw as well.
    @Test(arguments: [false, true])
    func explicitCommitThrowsWhenABackgroundCheckFoundExternalProgress(waitsForTheCheck: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let lookups = HeldLookups()
        await serve(server, topic: topic) { await lookups.reply(to: $0, from: topic) }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual)
        let stale = try #require(try await reader.next()?.checkpoint)
        #expect(stale.offset == 1)

        topic.store(7, for: 1)
        let release = lookups.holdNext()
        try await changeSession(of: client, topic, owner: 3)
        let next = Task { try await reader.next() }
        try await lookups.waitForNext()
        if waitsForTheCheck {
            let commit = Task { try await reader.commit(stale) }
            try await Task.sleep(for: .milliseconds(30))
            release.release(1)
            await expectCode(.consumerGroupPartitionNotOwned) { try await commit.value }
        } else {
            release.release(1)
        }
        let resumed = try #require(try await next.value)
        #expect(resumed.messages.map(\.offset) == [8, 9])
        await expectCode(.consumerGroupPartitionNotOwned) { try await reader.commit(stale) }
        #expect(topic.stored[1] == 7, "stale explicit commit overwrote external progress")
        try await reader.commit(try #require(resumed.checkpoint))
        #expect(topic.stored[1] == 9)

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// A new session during the ownership check of an explicit `commit()` ends
    /// that check, so nothing is stored. The commit must throw although its
    /// checkpoint is still current, and the caller can commit it again.
    @Test func explicitCommitThrowsWhenTheSessionChangesDuringItsCheck() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10])
        topic.installOwner(1)
        let lookups = HeldLookups()
        let failing = failingFetchesAhead()
        await serve(server, topic: topic) { request in
            if let reply = await lookups.reply(to: request, from: topic) {
                return reply
            }
            return await failing(request)
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual, retryInterval: unendingRetryInterval)
        let checkpoint = try #require(try await reader.next()?.checkpoint)
        await #expect(throws: ReadError.self) { try await reader.next() }

        let release = lookups.holdNext()
        try await changeSession(of: client, topic, owner: 2)
        let commit = Task { try await reader.commit(checkpoint) }
        try await lookups.waitForNext()
        try await changeSession(of: client, topic, owner: 3)
        release.release(1)
        await expectCode(.consumerGroupPartitionNotOwned) { try await commit.value }
        #expect(topic.stored[1] == nil)

        try await reader.commit(checkpoint)
        #expect(topic.stored[1] == checkpoint.offset)
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Adopting external progress must drop pre-adoption stop errors for that
    /// partition so a caller following an old `skip` cannot rewind behind the
    /// other member's progress.
    @Test func adoptExternalProgressDropsPreAdoptionStopError() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 10], undecodable: [1])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .manual, start: .next)
        let b0 = try #require(try await reader.next())
        #expect(b0.messages.map(\.offset) == [0])
        // Let the reader isolate offset 1 and queue its stop error while partition 1 is stopped.
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count >= 2 })

        // Another member advances stored offset past the undecodable record to 5.
        topic.store(5, for: 1)
        try await changeSession(of: client, topic, owner: 3)

        // The stale stop error for offset 1 must be dropped on adoption, and reading
        // must resume at [6, 7] without throwing the old stop error.
        let b1 = try #require(try await reader.next())
        #expect(b1.messages.map(\.offset) == [6, 7])

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// On a single node, `getConsumerOffset` (including ownership checks before
    /// commit and close flush) must reconnect and retry after a connection drop
    /// rather than failing with `transientNotCommitted`.
    @Test func singleNodeGetConsumerOffsetReconnectsAfterDroppedConnection() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 6])
        topic.store(1, for: 1)
        topic.installOwner(1)
        let dropOffsetRead = Locked(false)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, dropOffsetRead.exchange(false) {
                return .close
            }
            return nil
        }
        let client = try await signedInClient(server)

        // 1. Direct getConsumerOffset recovers after a single dropped connection.
        dropOffsetRead.withLock { $0 = true }
        let info = try await client.getConsumerOffset(consumer: .group(3), streamID: 1, topicID: 2, partitionID: 1)
        #expect(info?.storedOffset == 1)

        // 2. Ownership check before close() flush recovers and stores the final offset.
        let reader = try await member(
            client, commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .delivery)), start: .next)
        let batch = try #require(try await reader.next())
        #expect(batch.messages.map(\.offset) == [2, 3])
        try await changeSession(of: client, topic, owner: 3)
        dropOffsetRead.withLock { $0 = true }

        try await reader.close()
        #expect(topic.stored[1] == 3, "close() lost final offset when single-node getConsumerOffset dropped connection")

        await client.shutdown()
        await server.stop()
    }
}

/// Runs each job of a task 50 ms late, so other work on an actor comes first.
@available(macOS 15.0, iOS 18.0, tvOS 18.0, watchOS 11.0, visionOS 2.0, *)
private final class SlowExecutor: TaskExecutor {
    func enqueue(_ job: consuming ExecutorJob) {
        let job = UnownedJob(job)
        DispatchQueue.global().asyncAfter(deadline: .now() + .milliseconds(50)) {
            job.runSynchronously(on: self.asUnownedTaskExecutor())
        }
    }
}
