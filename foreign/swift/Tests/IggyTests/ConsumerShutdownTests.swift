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

/// A fake geo log consumer whose `takeHeld()` can pause until released, so
/// tests can deterministically hit `IggyGeoConsumer.shutdown()` racing a
/// `next()` hand-over.
private actor GatedGeoLog: GeoLogConsumer {
    let takeEntered = AsyncSemaphore(permits: 0)
    let allowTakeFinish = AsyncSemaphore(permits: 0)
    private let stopped = AsyncSemaphore(permits: 0)
    private let inner: IggyConsumer?
    private var hasMessage = true
    private(set) var shutdownCalled = false
    private(set) var shutdownBeforeTakeFinished = false
    private(set) var handed = 0
    private(set) var storedAtShutdown = 0

    init(inner: IggyConsumer? = nil) {
        self.inner = inner
    }

    func hold() async throws -> Bool {
        if hasMessage { return true }
        if !shutdownCalled {
            _ = try await stopped.acquire(1)
        }
        return false
    }

    func takeHeld() async -> ReceivedMessage? {
        guard hasMessage else {
            return nil
        }
        hasMessage = false
        takeEntered.release(1)
        _ = try? await allowTakeFinish.acquire(1)
        if shutdownCalled {
            shutdownBeforeTakeFinished = true
        }
        handed += 1
        return ReceivedMessage(
            message: IggyMessage("payload"), currentOffset: 0, partitionID: 1,
            checkpoint: Checkpoint(partitionID: 1, offset: 0, context: .empty))
    }

    func countUnprocessed() async {}
    func commit(_ checkpoint: Checkpoint) async throws {}
    func mark(_ checkpoint: Checkpoint) async throws {}
    func seek(partitionID: UInt32, to start: PollingStrategy) async throws {}

    func shutdown() async {
        await shutdown(deadline: .now + .seconds(5))
    }

    func shutdown(deadline: ContinuousClock.Instant) async {
        shutdownCalled = true
        stopped.release(1)
        storedAtShutdown = handed
        if let inner {
            await inner.shutdown(deadline: deadline)
        }
    }
}

private struct SingleLogGeoCatalog: GeoCatalog {
    let log: any GeoLogConsumer

    func findLocal() async throws -> LocalGeoTopic {
        LocalGeoTopic(names: GeoTopicNames(stream: "orders", topic: "payments"), shadowOrigin: nil, isGeo: true)
    }
    func openLocal() async throws -> any GeoLogConsumer { log }
    func findNames() async throws -> GeoTopicNames { GeoTopicNames(stream: "orders", topic: "payments") }
    func shadowStreams() async throws -> [ShadowStream] { [] }
    func findTopic(shadow: ShadowStream, topic: String) async throws -> ShadowTopic? { nil }
    func openShadow(_ shadow: ShadowStream, topic: String, found: ShadowTopic) async throws -> any GeoLogConsumer { log }
}

@Suite("Consumer and geo consumer shutdown", .serialized, .timeLimit(.minutes(1)))
struct ConsumerShutdownTests {
    @Test func aTaskFromAnEarlierHandlerWaitsForTheCurrentHandler() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 2])
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 2, commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .processing))),
                offsetDrainTimeout: .seconds(2)))
        try await consumer.initialize()
        let second = AsyncSemaphore(permits: 0)
        let child = Locked<Task<Void, Never>?>(nil)
        try await consumer.consumeMessages { received in
            if received.message.offset == 0 {
                child.withLock { task in
                    task = Task {
                        _ = try? await second.acquire(1)
                        await consumer.shutdown()
                    }
                }
            } else {
                second.release(1)
                #expect(await eventually { await consumer.isShutDown })
            }
        }
        await child.withLock { $0 }?.value
        #expect(topic.stored[1] == 1)
        await client.shutdown()
        await server.stop()
    }

    /// `shutdown()` must wait for an in-flight `consumeMessages` handler within
    /// `offsetDrainTimeout` so that `.processing` auto-commits store the
    /// handler's offset before closing the reader, and `mark()` / `commit()`
    /// throw `invalidCommand` after shutdown completes.
    @Test func shutdownWaitsForRunningHandlerAndStoresItsProcessingOffset() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4])
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(
                    count: 4, maxWait: .milliseconds(200),
                    commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .processing))),
                offsetDrainTimeout: .seconds(2)))
        try await consumer.initialize()

        let inHandler = Locked(false)
        let releaseHandler = AsyncSemaphore(permits: 0)
        let lastCheckpoint = Locked<Checkpoint?>(nil)
        let consuming = Task {
            try await consumer.consumeMessages { received in
                lastCheckpoint.withLock { $0 = received.checkpoint }
                if received.message.offset == 1 {
                    inHandler.withLock { $0 = true }
                    _ = try await releaseHandler.acquire(1)
                    await consumer.shutdown()
                }
            }
        }
        #expect(await eventually { inHandler.withLock { $0 } })

        let shutdownDone = Locked(false)
        let shuttingDown = Task {
            await consumer.shutdown()
            shutdownDone.withLock { $0 = true }
        }
        #expect(await eventually { await consumer.isShutDown })
        #expect(!shutdownDone.withLock { $0 }, "shutdown() returned before the running handler finished")

        releaseHandler.release(1)
        await shuttingDown.value
        try await consuming.value

        #expect(topic.stored[1] == 1, "offset of the running handler was not stored on shutdown")
        let cp = try #require(lastCheckpoint.withLock { $0 })
        await expectCode(.invalidCommand) { try await consumer.mark(cp) }
        await expectCode(.invalidCommand) { try await consumer.commit(cp) }
        await client.shutdown()
        await server.stop()
    }

    @Test func shutdownBoundsTheWaitForAStuckProcessingHandler() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 2])
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let timeout = Duration.milliseconds(250)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 1, maxWait: .zero, commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .processing))),
                offsetDrainTimeout: timeout))
        try await consumer.initialize()
        let release = AsyncSemaphore(permits: 0)
        defer { release.release(1) }
        let consuming = Task {
            try await consumer.consumeMessages { _ in
                _ = try await release.acquire(1)
            }
        }
        try #require(await eventually { release.hasWaiters })
        let started = ContinuousClock.now
        let finished = Locked(false)
        let closing = Task {
            await consumer.shutdown()
            finished.withLock { $0 = true }
        }
        try #require(await eventually(timeout: .seconds(3)) { finished.withLock { $0 } })
        #expect(ContinuousClock.now - started >= timeout)
        #expect(release.hasWaiters)
        release.release(1)
        await closing.value
        try await consuming.value
        #expect(topic.stored[1] == nil)
    }

    /// A handler that calls `shutdown()` on its own consumer must not deadlock.
    @Test func handlerCallingShutdownDoesNotDeadlock() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 3])
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 3, maxWait: .milliseconds(200), commit: .auto(AutoCommit(interval: unendingCommitInterval, after: .marked))),
                offsetDrainTimeout: .seconds(2)))
        try await consumer.initialize()

        let finished = try await withDeadline(.now + .seconds(2)) {
            try await consumer.consumeMessages { received in
                try await consumer.mark(received.checkpoint)
                await consumer.shutdown()
            }
            return true
        }
        #expect(finished == true, "self-shutdown inside consumeMessages handler deadlocked")
        #expect(topic.stored[1] == 0)
        await client.shutdown()
        await server.stop()
    }

    /// Every message returned by `next()` during a concurrent `shutdown()`
    /// must be reflected in the stored offset at shutdown (no message handed
    /// over after shutdown flushed offsets).
    @Test(arguments: [CommitAfter.delivery, .processing])
    func messageHandedOverDuringShutdownIsStoredOrNotReturned(after: CommitAfter) async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 200])
        await serve(server, topic: topic)
        let client = try await signedInClient(server)
        for _ in 0..<25 {
            topic.deleteStored(for: 1)
            let consumer = try client.consumer(
                name: "reader", streamID: 1, topicID: 2, partitions: [1],
                configuration: ConsumerConfiguration(
                    pollingStrategy: .first,
                    pollOptions: PollOptions(count: 50, maxWait: .milliseconds(200), commit: .auto(AutoCommit(interval: unendingCommitInterval, after: after))),
                    offsetDrainTimeout: .seconds(2)))
            try await consumer.initialize()

            let handingOver = AsyncSemaphore(permits: 0)
            let lastDelivered = Locked<UInt64?>(nil)
            let readerTask = Task {
                while let received = try await consumer.next() {
                    lastDelivered.withLock { $0 = received.message.offset }
                    if received.message.offset == 5 {
                        handingOver.release(1)
                    }
                }
            }
            try #require(await handingOver.acquire(1, deadline: .now + .seconds(3)))
            await consumer.shutdown()
            try await readerTask.value

            if let last = lastDelivered.withLock({ $0 }) {
                #expect(topic.stored[1] == last, "delivered offset \(last) was not stored on shutdown (stored: \(String(describing: topic.stored[1])))")
            }
        }
        await client.shutdown()
        await server.stop()
    }

    /// `IggyGeoConsumer.shutdown()` must wait for an in-flight `next()`
    /// hand-over before clearing `logs` and shutting down topic consumers so a
    /// handed message is never left unstored.
    @Test func geoConsumerShutdownWaitsForInFlightNextHandOver() async throws {
        let log = GatedGeoLog()
        let geo = IggyGeoConsumer(
            name: "billing", sources: .localOnly, discoveryInterval: .seconds(60),
            catalog: SingleLogGeoCatalog(log: log), commitsOnRead: false, countsAfterProcessing: true, logger: testLogger)
        try await geo.initialize()

        let reading = Task { try await geo.next() }
        _ = try await log.takeEntered.acquire(1)

        let shutdownDone = Locked(false)
        let shuttingDown = Task {
            await geo.shutdown()
            shutdownDone.withLock { $0 = true }
        }
        #expect(await eventually { await geo.isShutDown })
        #expect(!shutdownDone.withLock { $0 }, "geo shutdown returned before in-flight next() hand-over finished")

        log.allowTakeFinish.release(1)
        let received = try await reading.value
        await shuttingDown.value

        #expect(received != nil)
        #expect(await !log.shutdownBeforeTakeFinished, "geo shutdown shut down topic consumer before takeHeld finished")
        #expect(await log.storedAtShutdown == 1, "message handed over during geo shutdown was not counted before topic shutdown")
    }

    @Test func aLocalGeoLogClosesAfterInitializationIsCancelled() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let local = try client.consumer(name: "reader", streamID: 1, topicID: 2, partitions: [0])
        let catalog = ClientGeoCatalog(client: client, local: local, configuration: ConsumerConfiguration())
        let log = try await catalog.openLocal()
        let reader = try #require(await local.reader)
        await catalog.cancelInitWait()
        await log.shutdown()
        #expect(await reader.isClosed)
    }

    @Test func shutdownDuringGroupLookupDoesNotCreateOrJoinTheGroup() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let lookup = AsyncSemaphore(permits: 0)
        let resume = AsyncSemaphore(permits: 0)
        await server.respond { request in
            if request.code == CommandCode.getConsumerGroup.rawValue {
                lookup.release(1)
                _ = try? await resume.acquire(1)
                return .ok([])
            }
            if request.code == CommandCode.createConsumerGroup.rawValue {
                return .ok(GoldenFixture.shared.bytes("response.consumer_group_details"))
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let consumer = try client.consumerGroup(name: "group", streamID: 1, topicID: 2)
        let initializing = Task { try await consumer.initializeFound() }
        try #require(await lookup.acquire(1, deadline: .now + .seconds(3)))
        let closing = Task { await consumer.shutdown() }
        #expect(await eventually { await consumer.isShutDown })
        resume.release(1)
        await closing.value
        try await initializing.value
        #expect(await requests(server, .createConsumerGroup).isEmpty)
        #expect(await requests(server, .joinConsumerGroup).isEmpty)
    }

    /// Calling `shutdown()` while `initialize()` is retrying for a missing
    /// stream must wake the retry wait promptly and send no group create or
    /// join requests.
    @Test func shutdownInterruptsInitializeRetriesAndSkipsGroupJoin() async throws {
        let server = try await FakeVSRServer.started()
        let streamExists = Locked(false)
        let lookups = Locked(0)
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream:
                lookups.withLock { $0 += 1 }
                return streamExists.withLock { $0 } ? .ok(GoldenFixture.shared.bytes("response.get_stream")) : .ok([])
            case .getTopic:
                return .ok(GoldenFixture.shared.bytes("response.get_topic"))
            case .getConsumerGroup, .createConsumerGroup:
                return .ok(GoldenFixture.shared.bytes("response.consumer_group_details"))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        let consumer = try client.consumerGroup(
            name: "group", streamID: "orders", topicID: "created",
            configuration: ConsumerConfiguration(initRetries: 10, initRetryInterval: .milliseconds(250)))

        let initializing = Task { try await consumer.initialize() }
        #expect(await eventually { lookups.withLock { $0 } >= 1 })

        let started = ContinuousClock.now
        streamExists.withLock { $0 = true }
        await consumer.shutdown()
        let elapsed = ContinuousClock.now - started
        _ = try? await initializing.value

        #expect(elapsed < .milliseconds(500), "shutdown() waited \(elapsed) for initialize() retries instead of returning promptly")
        #expect(await requests(server, .joinConsumerGroup).isEmpty, "consumer still joined the group after shutdown()")
        #expect(await requests(server, .createConsumerGroup).isEmpty, "consumer still created the group after shutdown()")
        await client.shutdown()
        await server.stop()
    }

    /// When `reader.close()` fails after `offsetDrainTimeout` has already
    /// expired, `IggyConsumer.shutdown()` must still log the close error in
    /// addition to the timeout warning.
    @Test func shutdownLogsCloseErrorThatArrivesAfterOffsetDrainTimeout() async throws {
        let server = try await FakeVSRServer.started()
        let topic = FakeTopic(ends: [1: 4])
        let storeStarted = Locked(false)
        let resumeStore = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            guard request.code == CommandCode.storeConsumerOffset.rawValue else {
                return nil
            }
            storeStarted.withLock { $0 = true }
            _ = try? await resumeStore.acquire(1)
            return .status(IggyErrorCode.consumerGroupPartitionNotOwned.rawValue)
        }
        let records = Locked<[(level: Logger.Level, metadata: Logger.Metadata)]>([])
        let client = try await signedInClient(server, logger: Logger(label: "consumer") { _ in RecordingLogHandler(records: records) })
        let consumer = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 4, maxWait: .milliseconds(200), commit: .onRead),
                offsetDrainTimeout: .milliseconds(60)))
        try await consumer.initialize()
        // Deliver offset 0 while server stored 3, so shutdown() rewinds to 0 via storeConsumerOffset.
        #expect(try await read(consumer, 1) == [0])

        let reader = try #require(await consumer.reader)
        let closing = Task { await consumer.shutdown() }
        #expect(await eventually { reader.closeCancel.availablePermits > 0 })
        resumeStore.release(1)
        await closing.value
        #expect(storeStarted.withLock { $0 })
        let loggedError = records.withLock { records in
            records.contains { record in
                record.level >= .warning && "\(record.metadata["error"] ?? "")".contains("consumer_group_partition_not_owned")
            }
        }
        #expect(loggedError, "shutdown() dropped the close error after offsetDrainTimeout elapsed")
        await client.shutdown()
        await server.stop()
    }

    /// When geo `next()` is blocked inside `takeHeld()` (for example in
    /// `holds()` waiting for sign-in or ownership verification), geo
    /// `shutdown()` must bound its wait on `reading` by `offsetDrainTimeout`
    /// and shut down the log consumers instead of hanging indefinitely.
    @Test func geoConsumerShutdownBoundsReadingLockWaitByOffsetDrainTimeout() async throws {
        let log = GatedGeoLog()
        let geo = IggyGeoConsumer(
            name: "billing", sources: .localOnly, discoveryInterval: .seconds(60),
            catalog: SingleLogGeoCatalog(log: log), commitsOnRead: false, countsAfterProcessing: true,
            offsetDrainTimeout: .milliseconds(100), logger: testLogger)
        try await geo.initialize()

        let reading = Task { try await geo.next() }
        try #require(await log.takeEntered.acquire(1, deadline: .now + .seconds(2)))

        let started = ContinuousClock.now
        await geo.shutdown()
        let elapsed = ContinuousClock.now - started

        #expect(elapsed < .seconds(1), "geo shutdown took \(elapsed) with offsetDrainTimeout=100ms")
        #expect(await log.shutdownCalled, "geo shutdown did not close log consumer after offsetDrainTimeout")

        log.allowTakeFinish.release(1)
        _ = try? await reading.value
    }

    /// `IggyGeoConsumer.next()` must surface errors thrown by `reader.holds()`
    /// inside `takeHeld()` as a `GeoReadError` instead of dropping them with
    /// `try?`, and must preserve another partition's queued failure.
    @Test func geoConsumerSurfacesTakeHeldVerificationErrorAndPreservesOtherPartitionErrors() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 4, 2: 4], assignment: [1, 2])
        topic.installOwner(1)
        let failLookupForPartition = Locked<UInt32?>(nil)
        let failOtherPartition = Locked<UInt32?>(nil)
        let fetchFailedOnce = Locked(false)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.getConsumerOffset.rawValue,
                let target = try? RawRequest.consumerTarget(request.payload),
                let failPart = failLookupForPartition.withLock({ $0 }),
                target.partitionID == failPart
            {
                return .status(IggyErrorCode.cannotReadMessage.rawValue)
            }
            if let fetch = try? request.fetch,
                let otherPart = failOtherPartition.withLock({ $0 }),
                fetch.targets.contains(where: { $0.partitionID == otherPart }),
                !fetchFailedOnce.exchange(true)
            {
                let sections = fetch.targets.map { target -> FakeVSRServer.FetchedSection in
                    if target.partitionID == otherPart {
                        return FakeVSRServer.FetchedSection(partitionID: otherPart, status: IggyErrorCode.tieredReadFailed.rawValue)
                    }
                    return FakeVSRServer.FetchedSection(
                        partitionID: target.partitionID, offsets: [], nextOffset: 4, currentOffset: 3, context: FakeVSRServer.routeContext)
                }
                return .ok(FakeVSRServer.fetchedBody(sections))
            }
            return nil
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let local = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 2, maxWait: .milliseconds(50), commit: .manual),
                pollingRetryInterval: .milliseconds(20)))
        try await local.initialize()
        let geo = IggyGeoConsumer(
            name: "group", sources: .localOnly, discoveryInterval: .seconds(60),
            catalog: SingleLogGeoCatalog(log: local), commitsOnRead: false, countsAfterProcessing: false,
            offsetDrainTimeout: .seconds(1), logger: testLogger)
        try await geo.initialize()

        // Take one message so we know which partition is currently held in the
        // buffer (the second message of the 2-message batch stays buffered).
        let first = try #require(try await geo.next())
        let heldPart = first.partitionID
        let otherPart: UInt32 = heldPart == 1 ? 2 : 1

        failLookupForPartition.withLock { $0 = heldPart }
        failOtherPartition.withLock { $0 = otherPart }
        try await changeSession(of: client, topic, owner: 3)

        let thrown = await #expect(throws: GeoReadError.self) {
            _ = try await geo.next()
        }
        #expect(thrown?.origin == .local)
        let readError = thrown?.error as? ReadError
        #expect(readError?.error.code == .cannotReadMessage)

        // Allow lookups to succeed and verify the other partition's tieredReadFailed
        // error is still preserved and surfaced as a GeoReadError.
        failLookupForPartition.withLock { $0 = nil }
        var sawTiered = false
        for _ in 0..<10 {
            do {
                _ = try await geo.next()
            } catch let geoErr as GeoReadError {
                if let re = geoErr.error as? ReadError, re.partitionID == otherPart, re.error.code == .tieredReadFailed {
                    sawTiered = true
                    break
                }
            }
        }
        #expect(sawTiered, "other partition's tieredReadFailed error was lost")
        await geo.shutdown()
    }

    /// Geo shutdown must share a single `offsetDrainTimeout` deadline across
    /// waiting on `reading` and shutting down log consumers, and must wake a
    /// stuck `next()` inside `holds()` / `waitForSignIn()` immediately rather
    /// than waiting up to `requestTimeout`.
    @Test func geoConsumerShutdownSharesSingleDeadlineAndWakesWaitForSignIn() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 4], assignment: [1])
        topic.installOwner(1)
        let stallRegister = Locked(false)
        let releaseRegister = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.operation == .register, stallRegister.withLock({ $0 }) {
                _ = try? await releaseRegister.acquire(1, deadline: .now + .seconds(10))
                return .close
            }
            return nil
        }
        var config = ClientConfiguration(address: server.address)
        config.autoLogin = .usernamePassword(username: "iggy", password: "iggy")
        config.requestTimeout = .seconds(5)
        config.reconnection = ReconnectionOptions(enabled: true, maxRetries: nil, interval: .milliseconds(50), reestablishAfter: .zero)
        config.heartbeatInterval = .zero
        let client = IggyClient(configuration: config, logger: testLogger)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let local = try client.consumerGroup(
            name: "group", streamID: 1, topicID: 2,
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 2, maxWait: .milliseconds(50), commit: .manual),
                pollingRetryInterval: .milliseconds(20),
                offsetDrainTimeout: .milliseconds(150)))
        try await local.initialize()
        let geo = IggyGeoConsumer(
            name: "group", sources: .localOnly, discoveryInterval: .seconds(60),
            catalog: SingleLogGeoCatalog(log: local), commitsOnRead: false, countsAfterProcessing: false,
            offsetDrainTimeout: .milliseconds(150), logger: testLogger)
        try await geo.initialize()

        // Take offset 0 so offset 1 stays buffered inside `local`.
        let first = try #require(try await geo.next())
        #expect(first.message.offset == 0)

        // Disconnect and stall re-authentication so geo.next() blocks in holds() -> waitForSignIn().
        stallRegister.withLock { $0 = true }
        await client.core.disconnectTransport(resettingSession: true)
        let stuckNext = Task { try await geo.next() }
        try await Task.sleep(for: .milliseconds(60))

        let started = ContinuousClock.now
        let shuttingDown = Task { await geo.shutdown() }
        // stuckNext must exit promptly when geo.shutdown() signals the reader
        // to stop waiting, without waiting for the 5s requestTimeout.
        _ = try? await stuckNext.value
        let nextElapsed = ContinuousClock.now - started
        // Allow leaveGroup() to complete once stuckNext has already returned.
        stallRegister.withLock { $0 = false }
        releaseRegister.release(10)
        await shuttingDown.value
        let shutdownElapsed = ContinuousClock.now - started

        #expect(nextElapsed < .milliseconds(500), "stuck geo.next() stayed pending \(nextElapsed) after shutdown")
        #expect(shutdownElapsed < .milliseconds(500), "geo shutdown took \(shutdownElapsed) with 150ms offsetDrainTimeout and 5s requestTimeout")
    }

    /// When `takeHeld()` holds `reading` for the full `offsetDrainTimeout` and
    /// the log consumer's own drain would also block up to `offsetDrainTimeout`,
    /// `IggyGeoConsumer.shutdown()` must share a single deadline so shutdown
    /// takes ~1x `offsetDrainTimeout` rather than ~2x.
    @Test func geoConsumerShutdownDoesNotDoubleOffsetDrainTimeout() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let topic = FakeTopic(ends: [1: 4])
        let releaseStore = AsyncSemaphore(permits: 0)
        await serve(server, topic: topic) { request in
            if request.code == CommandCode.storeConsumerOffset.rawValue {
                _ = try? await releaseStore.acquire(1, deadline: .now + .seconds(2))
                return .status(IggyErrorCode.consumerGroupPartitionNotOwned.rawValue)
            }
            return nil
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let local = try client.consumer(
            name: "reader", streamID: 1, topicID: 2, partitions: [1],
            configuration: ConsumerConfiguration(
                pollingStrategy: .first,
                pollOptions: PollOptions(count: 4, maxWait: .milliseconds(50), commit: .onRead),
                offsetDrainTimeout: .milliseconds(150)))
        try await local.initialize()
        // Deliver offset 0 so local.shutdown() needs a storeConsumerOffset rewind.
        #expect(try await read(local, 1) == [0])

        let log = GatedGeoLog(inner: local)
        let geo = IggyGeoConsumer(
            name: "billing", sources: .localOnly, discoveryInterval: .seconds(60),
            catalog: SingleLogGeoCatalog(log: log), commitsOnRead: false, countsAfterProcessing: false,
            offsetDrainTimeout: .milliseconds(150), logger: testLogger)
        try await geo.initialize()

        let reading = Task { try await geo.next() }
        try #require(await log.takeEntered.acquire(1, deadline: .now + .seconds(2)))

        let started = ContinuousClock.now
        let shuttingDown = Task { await geo.shutdown() }
        // Release the blocked store once closeCancel fires after the shared deadline expires.
        let reader = try #require(await local.reader)
        #expect(await eventually { reader.closeCancel.availablePermits > 0 })
        releaseStore.release(1)
        await shuttingDown.value
        let elapsed = ContinuousClock.now - started

        log.allowTakeFinish.release(1)
        _ = try? await reading.value

        // With a shared 150ms deadline, shutdown must finish well before 2x (300ms).
        #expect(elapsed < .milliseconds(260), "geo shutdown took \(elapsed), indicating double offsetDrainTimeout")
    }
}
