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

/// Builds a batch containing valid messages at `validOffsets` followed by a
/// truncated trailing record so decoding the whole section fails while the
/// prefix messages remain valid bytes.
private func sectionBytesWithTrailingCorruption(partitionID: UInt32, validOffsets: [UInt64]) -> [UInt8] {
    let validPolled = FakeVSRServer.polledBody(partitionID: partitionID, offsets: validOffsets)
    // Strip the 40-byte poll reply header to get raw batch bytes, then append a truncated header.
    let validRecords = Array(validPolled.dropFirst(40))
    return validRecords + [1, 2, 3, 4]
}

@Suite("Partition reader recovery, close and bad messages", .serialized, .timeLimit(.minutes(1)))
struct PartitionReaderRecoveryTests {
    @Test(arguments: [false, true])
    func aReassignmentDuringIsolationReportsTheUndecodedRange(hasPrefix: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 2, 2: 2], assignment: [1], undecodable: [1])
        let isolating = Locked(false)
        let release = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if hasPrefix, let fetch = try? request.fetch, fetch.autoCommit, fetch.targets.first?.partitionID == 1 {
                topic.store(1, for: 1)
                var section = FakeVSRServer.FetchedSection(partitionID: 1, offsets: [0, 1], nextOffset: 2, context: FakeVSRServer.routeContext)
                section.records = sectionBytesWithTrailingCorruption(partitionID: 1, validOffsets: [0])
                return .ok(FakeVSRServer.fetchedBody([section]))
            }
            if request.code == CommandCode.pollMessagesDeferred.rawValue, !isolating.exchange(true) {
                _ = try? await release.acquire(1, deadline: .now + .seconds(3))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        let pending = Task { try? await reader.next() }
        #expect(await eventually { isolating.withLock { $0 } })
        pending.cancel()
        _ = await pending.value
        topic.assign([2])
        client.core.groupState.invalidateAssignment(memberGroupKey)
        if hasPrefix {
            let prefix = try await withDeadline(.now + .seconds(2)) { try await reader.next() } ?? nil
            #expect(prefix?.partitionID == 1)
            #expect(prefix?.messages.map(\.offset) == [0])
        }
        let failure = await readError(reader)
        release.release(1)
        #expect(failure?.partitionID == 1)
        #expect(failure?.lost == (hasPrefix ? 1...1 : 0...1))
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    @Test func aShortRetryBeforeRejoiningRewindsTheUndeliveredTail() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let first = Locked(true)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit else { return nil }
            if first.exchange(false) {
                _ = await topic.reply(to: request)
                return .close
            }
            return .ok(FakeVSRServer.fetchedBody([.init(partitionID: 1, offsets: [5], nextOffset: 6, context: FakeVSRServer.routeContext)]))
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead, start: .offset(5))
        #expect(try await batches(reader, 1) == [[5]])
        #expect(topic.stored[1] == 6)
        try await changeSession(of: client, topic, owner: 2)
        try await reader.close()
        #expect(topic.stored[1] == 5)
        await client.shutdown()
        await server.stop()
    }

    /// A join drops the assignment that the client holds and keeps the member
    /// registered. A sync that ends then must not take the partitions from the
    /// reader, or the close moves no offset back and the group skips the batch.
    @Test func aSyncThatFindsNoCachedAssignmentKeepsTheUndeliveredBatch() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let fetching = Locked(false)
        let holds = Locked(true)
        let held = AsyncSemaphore(permits: 0)
        let release = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if let fetch = try? request.fetch, fetch.autoCommit {
                fetching.withLock { $0 = true }
                _ = try? await held.acquire(1, deadline: .now + .seconds(3))
            } else if request.code == CommandCode.syncConsumerGroup.rawValue, fetching.withLock({ $0 }), holds.exchange(false) {
                held.release(1)
                _ = try? await release.acquire(1, deadline: .now + .seconds(3))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        #expect(try await reader.nextBatch()?.messages.map(\.offset) == [0, 1])
        #expect(topic.stored[1] == 1)

        let state = client.core.groupState
        state.clearSessionScoped()
        state.applySync(memberGroupKey, member: (generation: 1, partitions: [1]), scope: state.sessionScope)
        state.invalidateAssignment(memberGroupKey)
        let syncs = await requests(server, .syncConsumerGroup).count
        release.release(1)
        #expect(await eventually { await requests(server, .syncConsumerGroup).count > syncs })
        try await reader.close()
        #expect(topic.stored[1] == nil)
        await client.shutdown()
        await server.stop()
    }

    @Test func aLostReadCannotAccountForAnOffsetBeyondItsBatch() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1]])
        topic.loseReplies(1)
        let pending = Task { try? await reader.next() }
        #expect(await eventually { topic.stored[1] == 3 })
        pending.cancel()
        _ = await pending.value
        topic.store(7, for: 1)
        topic.installOwner(3)
        try await reader.close()
        #expect(topic.stored[1] == 7)
        await client.shutdown()
        await server.stop()
    }

    @Test func aSeekToNextDuringOwnershipVerificationKeepsTheNewOwnersProgress() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        let checking = Locked(false)
        let release = AsyncSemaphore(permits: 0)
        defer { release.release(2) }
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue, checking.withLock({ $0 }) {
                _ = try? await release.acquire(1, deadline: .now + .seconds(5))
            }
            return nil
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await member(client, commit: .onRead)
        let batch = try #require(try await reader.nextBatch())
        let first = try await reader.takeFromHeldBatch(batch, at: 0, counting: .onNext)
        #expect(first?.offset == 0)
        topic.store(7, for: 1)
        checking.withLock { $0 = true }
        try await changeSession(of: client, topic, owner: 3)
        let pending = Task { try await reader.next() }
        try #require(await eventually { release.hasWaiters })
        pending.cancel()
        _ = await pending.result
        let seeking = Task { try await reader.seek(partitionID: 1, to: .next) }
        try #require(await eventually { await reader.storesWaiting[1] != nil })
        checking.withLock { $0 = false }
        release.release(2)
        try await seeking.value
        #expect(topic.stored[1] == 7)
        #expect(try await batches(reader, 1) == [[8, 9]])
        try await reader.close()
    }

    @Test func aSeekToNextAfterRejoiningPreservesTheNewOwnersProgress() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        topic.installOwner(1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollOptions: PollOptions(count: 4, maxWait: .milliseconds(200), commit: .onRead), pollingRetryInterval: readerRetryInterval))
        try await consumer.initialize()
        #expect(try await read(consumer, 1) == [0])
        topic.store(7, for: 1)
        try await changeSession(of: client, topic, owner: 3)
        try await consumer.seek(partitionID: 1, to: .next)
        #expect(topic.stored[1] == 7)
        // The server stored offset 3 for this consumer, so nobody else receives the messages up to it.
        #expect(try await read(consumer, 4) == [1, 2, 3, 8])
        await consumer.shutdown()
        #expect(topic.stored[1] == 8)
        await client.shutdown()
        await server.stop()
    }

    /// When one partition is blocked by another caller's uncertain committing
    /// read, the reader must stop and report only that partition and continue
    /// delivering messages from sibling partitions under both `onRead` and
    /// `manual` commit policies.
    @Test(arguments: [CommitPolicy.onRead, .manual, .auto(.default)])
    func aBlockedPartitionDoesNotStopSiblingPartitions(policy: CommitPolicy) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4, 2: 4])
        let dropFirstCommitPoll = Locked(true)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue,
                polledStrategy(request).autoCommit, dropFirstCommitPoll.exchange(false)
            else {
                return nil
            }
            return .close
        }
        let client = try await signedInClient(server)

        // Caller 1 loses a committing poll on partition 1, blocking partition 1's progress lane.
        let blockedOp = try await reportedError {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, consumer: .consumer(9), strategy: .next, count: 1, autoCommit: true,
                options: DeferredPollOptions(maxWait: .milliseconds(200), requestTimeout: .seconds(2)))
        }
        #expect(blockedOp.code == .fetchProgressUncertain)
        let operationID = try #require(blockedOp.operationID)

        // Caller 2 reads partitions [1, 2] on the same client.
        let reader = try await standalone(client, partitions: [1, 2], start: .next, count: 2, commit: policy)
        var reported: ReadError?
        var deliveredFrom2: [UInt64] = []
        for _ in 0..<6 {
            if reported != nil, !deliveredFrom2.isEmpty {
                break
            }
            do {
                if let batch = try await withDeadline(.now + .seconds(2), { try await reader.next() }) ?? nil {
                    if batch.partitionID == 2 {
                        deliveredFrom2.append(contentsOf: batch.messages.map(\.offset))
                    }
                }
            } catch let error as ReadError {
                reported = error
            }
        }

        let err = try #require(reported, "reader did not report partitionLaneBlocked")
        #expect(err.error.code == .partitionLaneBlocked)
        #expect(err.partitionID == 1, "partitionLaneBlocked did not name the blocked partition")
        #expect(err.stopsPartition == (policy == .onRead))
        #expect(deliveredFrom2 == [0, 1], "healthy sibling partition 2 was blocked by partition 1")

        // Abandoning the operation unblocks partition 1 automatically.
        try client.abandonOperation(operationID)
        var deliveredFrom1: [UInt64] = []
        for _ in 0..<4 where deliveredFrom1.isEmpty {
            if let batch = try await withDeadline(.now + .seconds(2), { try await reader.next() }) ?? nil, batch.partitionID == 1 {
                deliveredFrom1.append(contentsOf: batch.messages.map(\.offset))
            }
        }
        #expect(!deliveredFrom1.isEmpty)

        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Under `onRead`, starting from an explicit offset (or after a seek),
    /// losing a reply after the server stored offsets, and then delivering a
    /// smaller batch before `close()` must still reconcile the uncertain
    /// partition and rewind to the last delivered offset.
    @Test func closeReconcilesUncertainPartitionAfterDeliveringSmallerBatchFromOffsetStart() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12])
        let fetchNumber = Locked(0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit else {
                return nil
            }
            let n = fetchNumber.withLock { count in
                count += 1
                return count
            }
            if n == 1 {
                // First read after seek to 5 commits [5, 6, 7, 8] (stored -> 8), then loses its reply.
                _ = await topic.reply(to: request)
                return .close
            }
            if n == 2 {
                // Retry at offset 5 returns a smaller batch [5, 6] while server already stored 8!
                let section = FakeVSRServer.FetchedSection(
                    partitionID: 1, offsets: [5, 6], nextOffset: 7, context: FakeVSRServer.routeContext)
                return .ok(FakeVSRServer.fetchedBody([section]))
            }
            return nil
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 4, commit: .onRead)
        try await reader.seek(partitionID: 1, to: .offset(5))

        // Delivers the smaller retry batch [5, 6] after the lost read committed up to 8.
        #expect(try await batches(reader, 1) == [[5, 6]])
        #expect(topic.stored[1] == 8)

        try await reader.close()
        #expect(topic.stored[1] == 6, "close() skipped reconciling uncertain partition because rewindPoints had been cleared")
        await client.shutdown()
        await server.stop()
    }

    /// Under `onRead`, when the owner generation changes after `findStart`
    /// recorded the baseline and a later reply is lost before `close()`,
    /// `close()` must rewind to the last delivered offset rather than back to
    /// the initial baseline.
    @Test func closeAfterOwnerChangeAndLostReplyRewindsToLastDeliveredNotBaseline() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], assignment: [1])
        topic.installOwner(1)
        topic.store(4, for: 1)
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)

        // First read establishes baseline (next: 5, owner: 1) and delivers [5, 6] (owner: 1).
        #expect(try await batches(reader, 1) == [[5, 6]])
        // Owner changes to 2 (new session with no external progress), reader delivers [7, 8] (owner: 2).
        try await changeSession(of: client, topic, owner: 2)
        #expect(try await batches(reader, 1) == [[7, 8]])

        // Next committing read stores [9, 10] and loses its reply before close().
        topic.loseReplies(1)
        let pending = Task { try? await reader.next() }
        #expect(await eventually { topic.stored[1] == 10 })
        pending.cancel()
        _ = await pending.value

        try await reader.close()
        #expect(topic.stored[1] == 8, "close() ignored delivered offset 8 under owner 2 and rewound back to baseline 4")
        await client.shutdown()
        await server.stop()
    }

    /// A reader started with a saved continuation from a recreated partition
    /// must stop its partition with `historyUnavailable` on the first read
    /// instead of retrying forever.
    @Test func aSavedStartContinuationStopsOnHistoryUnavailable() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4])
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.fetchMessages.rawValue else {
                return nil
            }
            return .ok(FakeVSRServer.fetchedBody([.init(partitionID: 1, status: IggyErrorCode.historyUnavailable.rawValue)]))
        }
        let client = try await signedInClient(server)
        let saved = PollingStrategy.continuation(partitionID: 1, kind: .offset, value: 2, context: FakeVSRServer.routeContext)
        let reader = try await standalone(client, start: saved, count: 2, commit: .manual)

        let error = try #require(await readError(reader), "reader retried forever instead of stopping on historyUnavailable")
        #expect(error.partitionID == 1)
        #expect(error.error.code == .historyUnavailable)
        #expect(error.stopsPartition)
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// When a partition's history is recreated during single-message isolation,
    /// the reader must stop the partition with `historyUnavailable` and clear
    /// stale `stored` state so `close()` does not fail with `historyUnavailable`.
    @Test func historyUnavailableDuringIsolationStopsPartitionAndCloseSucceeds() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4], undecodable: [1])
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else {
                return nil
            }
            return .status(IggyErrorCode.historyUnavailable.rawValue)
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 3, commit: .onRead)

        let error = try #require(await readError(reader), "reader did not stop on historyUnavailable during isolation")
        #expect(error.partitionID == 1)
        #expect(error.error.code == .historyUnavailable)
        #expect(error.stopsPartition)
        // close() must not fail trying to rewind the old history.
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Under `onRead`, when a partition leaves the assignment while holding a
    /// fetched batch whose trailing message is undecodable, the reader must
    /// deliver the valid prefix messages and report the undecodable tail as
    /// lost instead of silently dropping the whole batch.
    @Test(arguments: [false, true])
    func aLeavingPartitionWithBadMessageDeliversValidPrefixAndReportsLostTail(maxOffset: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 3, 2: 3], assignment: [1])
        let fetch1Held = Locked(false)
        let releaseFetch1 = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard let fetch = try? request.fetch, fetch.autoCommit,
                fetch.targets.contains(where: { $0.partitionID == 1 }), !fetch1Held.exchange(true)
            else {
                return nil
            }
            _ = try? await releaseFetch1.acquire(1)
            topic.store(2, for: 1)
            var section = FakeVSRServer.FetchedSection(
                partitionID: 1, offsets: [0, 1, 2], nextOffset: 3, context: FakeVSRServer.routeContext)
            if maxOffset {
                let first = FakeVSRServer.polledBody(partitionID: 1, offsets: [0]).dropFirst(FakeVSRServer.polledHeadSize)
                section.records = Array(first) + sectionBytesWithTrailingCorruption(partitionID: 1, validOffsets: [.max])
            } else {
                section.records = sectionBytesWithTrailingCorruption(partitionID: 1, validOffsets: [0])
            }
            return .ok(FakeVSRServer.fetchedBody([section]))
        }
        let client = try await signedInClient(server)
        let reader = try await member(client, commit: .onRead)

        // Start fetch on partition 1, cancel caller while fetch is held, then rebalance away to partition 2.
        let pending = Task { try? await reader.next() }
        #expect(await eventually { fetch1Held.withLock { $0 } })
        pending.cancel()
        _ = await pending.value

        topic.assign([2])
        client.core.groupState.invalidateAssignment(memberGroupKey)
        // Drive assignment sync until partition 1 has left.
        let batchFrom2 = try #require(try await withDeadline(.now + .seconds(2)) { try await reader.next() } ?? nil)
        #expect(batchFrom2.partitionID == 2)

        // Now release partition 1's committed batch [0 (valid), 1..2 (corrupt)].
        releaseFetch1.release(1)

        var deliveredFrom1: [UInt64] = []
        var lostError: ReadError?
        for _ in 0..<5 {
            if !deliveredFrom1.isEmpty, lostError != nil {
                break
            }
            do {
                if let batch = try await withDeadline(.now + .seconds(2), { try await reader.next() }) ?? nil, batch.partitionID == 1 {
                    deliveredFrom1.append(contentsOf: batch.messages.map(\.offset))
                }
            } catch let error as ReadError {
                if error.partitionID == 1 {
                    lostError = error
                }
            }
        }

        #expect(deliveredFrom1 == [0], "good prefix message of leaving partition was dropped")
        let lost = try #require(lostError, "undecodable tail of leaving partition was not reported as lost")
        #expect(lost.error.code == .fetchProgressUncertain)
        #expect(lost.lost == 1...2)
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    @Test func aShortUnreadablePollDoesNotSkipFutureOffsets() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 10], oversized: [8])
        let replies = Locked(0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else { return nil }
            let step = replies.withLock { count in
                count += 1
                return count
            }
            if step == 1 { return .ok(Array(FakeVSRServer.polledBody(partitionID: 1, offsets: [8]).dropLast())) }
            if step == 2 { return .ok(FakeVSRServer.polledBody(partitionID: 1, context: FakeVSRServer.routeContext)) }
            let next = polledStrategy(request).value
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [max(9, next)]))
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await standalone(client, start: .offset(8), count: 4)
        let batch = try await withDeadline(.now + .seconds(2)) { try await reader.next() } ?? nil
        #expect(batch?.messages.first?.offset == 9)
        try await reader.close()
    }

    @Test func aTruncatedFirstRecordAfterReassignmentReportsTheLostRange() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 1, 2: 2], assignment: [1], oversized: [0])
        let held = AsyncSemaphore(permits: 0)
        let resume = AsyncSemaphore(permits: 0)
        let holdFirst = Locked(true)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue, polledStrategy(request).autoCommit,
                holdFirst.exchange(false)
            else { return nil }
            held.release(1)
            _ = try? await resume.acquire(1)
            topic.store(0, for: 1)
            return .ok(Array(FakeVSRServer.polledBody(partitionID: 1, offsets: [0]).dropLast()))
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let reader = try await member(client, commit: .onRead, start: .offset(0))
        let first = Task { try? await reader.next() }
        try #require(await held.acquire(1, deadline: .now + .seconds(3)))
        first.cancel()
        _ = await first.value
        topic.assign([2])
        client.core.groupState.invalidateAssignment(memberGroupKey)
        let moved = try await withDeadline(.now + .seconds(2)) { try await reader.next() } ?? nil
        resume.release(1)
        #expect(moved?.partitionID == 2)
        let error = try await withDeadline(.now + .seconds(2)) { await readError(reader) } ?? nil
        #expect(error?.lost == 0...0)
        try await reader.close()
    }

    /// Under `onRead`, when retention deletes the isolated gap range while the
    /// reader is isolating a bad message inside a gap, a reply past
    /// `isolation.last` must not be delivered out of order ahead of `gap.held` and
    /// the deleted offsets must be reported as lost and `gap.held` delivered
    /// cleanly in order.
    @Test func deletionDuringGapIsolationReportsLostAndPreservesOrder() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 9])
        let gapPollCount = Locked(0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue, !polledStrategy(request).autoCommit else {
                return nil
            }
            let n = gapPollCount.withLock { count in
                count += 1
                return count
            }
            if n == 1 {
                // Gap poll for 3..<6 returns an undecodable body, entering isolation 3...5.
                let body = FakeVSRServer.polledBody(partitionID: 1, offsets: [3, 4, 5])
                return .ok(Array(body.dropLast(4)))
            }
            // Retention deleted 3..5. Single poll for offset 3 returns offset 7 (> isolation.last 5).
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [7]))
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 3, commit: .onRead)
        #expect(try await batches(reader, 1) == [[0, 1, 2]])
        // Lose the read of [3, 4, 5], so the next fetch gets [6, 7, 8] and opens gap 3..<6 with held [6, 7, 8].
        topic.loseReplies(1)

        let lost = try #require(await readError(reader), "deleted isolated gap range was not reported as lost")
        #expect(lost.partitionID == 1)
        #expect(lost.error.code == .fetchProgressUncertain)
        #expect(lost.lost == 3...5)
        let after = try #require(try await reader.next())
        #expect(after.messages.map(\.offset) == [6, 7, 8], "held batch arrived out of order or duplicated")
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// Under `manual` commit, when read-ahead batches behind an undecodable
    /// batch are dropped during isolation and retention deletes the bad
    /// message, the reader must rewind its position so the dropped good
    /// messages are fetched again instead of skipped.
    @Test func deletionOfBadMessageDuringManualIsolationDoesNotSkipReadAheadMessages() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 12], undecodable: [4])
        let pollStep = Locked(0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else {
                return nil
            }
            let step = pollStep.withLock { count in
                count += 1
                return count
            }
            if step == 1 {
                // First isolation read delivers good message 3.
                return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [3]))
            }
            // Retention deleted 4..5. Single read for 4 jumps to offset 6 (> isolation.last 5).
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [6]))
        }
        let client = try await signedInClient(server)
        let reader = try await standalone(client, start: .first, count: 3, commit: .manual)

        // First batch [0, 1, 2]. Meanwhile read-ahead queues [3, 4, 5] (4 bad) and [6, 7, 8] (advancing position to 9).
        #expect(try await batches(reader, 1) == [[0, 1, 2]])
        #expect(await eventually { (try? await fetches(server).count) ?? 0 >= 3 })

        var delivered: [UInt64] = []
        while delivered.count < 7, let batch = try await withDeadline(.now + .seconds(2), { try await reader.next() }) ?? nil {
            delivered.append(contentsOf: batch.messages.map(\.offset))
        }
        #expect(delivered == [3, 6, 7, 8, 9, 10, 11], "messages 7 and 8 were skipped after isolation ended")
        try await reader.close()
        await client.shutdown()
        await server.stop()
    }

    /// A committing fetch that receives its reply after the caller signed in
    /// again must fail with `fetchProgressUncertain` instead of returning the
    /// old login's messages as a success.
    @Test func aCommittingFetchAnsweredAfterNewLoginIsUncertain() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4])
        let fetchInFlight = Locked(false)
        let releaseFetch = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.fetchMessages.rawValue, !fetchInFlight.exchange(true) else {
                return nil
            }
            _ = try? await releaseFetch.acquire(1)
            return await topic.reply(to: request)
        }
        let client = try await signedInClient(server)

        let fetching = Task {
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(partitionID: 1, strategy: .next)], consumer: .consumer(9),
                count: 2, autoCommit: true, options: DeferredPollOptions(maxWait: .seconds(5), requestTimeout: .seconds(10)))
        }
        #expect(await eventually { fetchInFlight.withLock { $0 } })

        // Sign in again (bumping lineage) while the committing fetch is still on the server.
        _ = try await client.login(username: "iggy", password: "iggy")
        releaseFetch.release(1)

        let error = await #expect(throws: IggyError.self) {
            _ = try await fetching.value
        }
        #expect(error?.code == .fetchProgressUncertain, "committing fetch after new login returned success instead of fetchProgressUncertain")
        #expect(error?.operationID != nil)
        await client.shutdown()
        await server.stop()
    }
}
