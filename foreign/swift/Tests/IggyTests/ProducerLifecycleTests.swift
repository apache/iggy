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
import Testing

@testable import Iggy

private func message(at microseconds: UInt64, payload: String) throws -> IggyMessage {
    var message = try IggyMessage(payload)
    message.originTimestamp = IggyTimestamp(microseconds: microseconds)
    return message
}

@Suite("Producer initialization, shutdown, chunking and validation", .serialized, .timeLimit(.minutes(1)))
struct ProducerLifecycleTests {
    @Test(arguments: [false, true])
    func closingBeforeCapacityIsAvailablePreventsCreation(streamExists: Bool) async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream: return .ok(streamExists ? GoldenFixture.shared.bytes("response.get_stream") : [])
            case .getTopic: return .ok([])
            case .createTopic: return .ok(GoldenFixture.shared.bytes("response.get_topic"))
            case .createStream: return .ok(GoldenFixture.shared.bytes("response.get_stream"))
            default: return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let configuration = ClientConfiguration(
            address: server.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"),
            pendingOperations: PendingOperationsOptions(maxOperations: 1))
        let client = IggyClient(configuration: configuration, connector: NIOConnector(), logger: testLogger)
        try await client.connect()
        let producer = try client.producer(streamID: "orders", topicID: "created")
        let writes = client.core.retainedWrites
        let reservation = try await writes.reserve(bytes: 1, deadline: .now + .seconds(2))
        let initializing = Task { try await producer.initialize() }
        #expect(await eventually { writes.hasWaitingOperations })
        await producer.shutdown()
        writes.free(reservation)
        await expectCode(.producerClosed) { try await initializing.value }
        #expect(await requests(server, .createStream).isEmpty)
        #expect(await requests(server, .createTopic).isEmpty)
        await client.shutdown()
        await server.stop()
    }

    /// Shutting down a producer while `initialize()` awaits the stream lookup
    /// must prevent creating the stream or topic and fail `initialize()` with
    /// `producerClosed`.
    @Test func shutdownDuringInitializeStopsCreationAndThrowsProducerClosed() async throws {
        let server = try await FakeVSRServer.started()
        let lookupInFlight = Locked(false)
        let releaseLookup = AsyncSemaphore(permits: 0)
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream:
                lookupInFlight.withLock { $0 = true }
                _ = try? await releaseLookup.acquire(1)
                return .ok([])
            case .createStream:
                return .ok(GoldenFixture.shared.bytes("response.get_stream"))
            case .getTopic:
                return .ok([])
            case .createTopic:
                return .ok(GoldenFixture.shared.bytes("response.get_topic"))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        let producer = try client.producer(streamID: "orders", topicID: "created")

        let initializing = Task { try await producer.initialize() }
        #expect(await eventually { lookupInFlight.withLock { $0 } })
        await producer.shutdown()
        releaseLookup.release(1)

        await expectCode(.producerClosed) { try await initializing.value }
        #expect(await requests(server, .createStream).isEmpty, "stream was created after shutdown()")
        #expect(await requests(server, .createTopic).isEmpty, "topic was created after shutdown()")
        await client.shutdown()
        await server.stop()
    }

    @Test func shutdownLetsAnAlreadySentCreateStreamFinish() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let release = AsyncSemaphore(permits: 0)
        defer { release.release(1) }
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream: return .ok([])
            case .createStream:
                _ = try? await release.acquire(1, deadline: .now + .seconds(10))
                return .committed(GoldenFixture.shared.bytes("response.get_stream"), commit: 81)
            default: return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let producer = try client.producer(streamID: "orders", topicID: "created")
        let initializing = Task { try await producer.initialize() }
        try #require(await eventually { release.hasWaiters })
        await producer.shutdown()
        #expect(client.core.currentMetadataWatermark < 81)
        release.release(1)
        await expectCode(.producerClosed) { try await initializing.value }
        #expect(client.core.currentMetadataWatermark == 81)
        #expect(await requests(server, .createStream).count == 1)
        #expect(await requests(server, .getTopic).isEmpty)
        #expect(await requests(server, .createTopic).isEmpty)
    }

    @Test(arguments: [false, true])
    func configuredPartitionerOverridesAnInvalidPerCallKey(background: Bool) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let configuration = ProducerConfiguration(partitioner: { _, _, _ in 1 }, mode: background ? .background : .direct)
        let producer = try client.producer(streamID: 1, topicID: 2, configuration: configuration)
        try await producer.send(["one"], partitioning: .messagesKey([]))
        await producer.shutdown()
        let sends = await requests(server, .sendMessages)
        #expect(sends.count == 1)
        let request = try #require(sends.first)
        #expect(try RawRequest.sendTarget(request.payload).partitionID == 1)
    }

    /// Concurrent `initialize()` calls on the same producer must share one run
    /// so each lookup and create request goes out only once.
    @Test func concurrentInitializeCallsShareOneRun() async throws {
        let server = try await FakeVSRServer.started()
        let lookupHeld = Locked(false)
        let releaseLookup = AsyncSemaphore(permits: 0)
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream:
                if !lookupHeld.exchange(true) {
                    _ = try? await releaseLookup.acquire(1)
                }
                return .ok([])
            case .createStream:
                return .ok(GoldenFixture.shared.bytes("response.get_stream"))
            case .getTopic:
                return .ok([])
            case .createTopic:
                return .ok(GoldenFixture.shared.bytes("response.get_topic"))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        let producer = try client.producer(streamID: "orders", topicID: "created")

        let first = Task { try await producer.initialize() }
        #expect(await eventually { lookupHeld.withLock { $0 } })
        let second = Task { try await producer.initialize() }
        #expect(await eventually { producer.core.initializationFlight.callerCount == 2 })
        releaseLookup.release(1)

        try await first.value
        try await second.value

        #expect(await requests(server, .getStream).count == 1, "concurrent initialize sent duplicate getStream")
        #expect(await requests(server, .createStream).count == 1, "concurrent initialize sent duplicate createStream")
        #expect(await requests(server, .getTopic).count == 1, "concurrent initialize sent duplicate getTopic")
        #expect(await requests(server, .createTopic).count == 1, "concurrent initialize sent duplicate createTopic")
        await producer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// When `initialize()` fails, the producer must tear down its event
    /// subscription and keep `canSend` open so a later send after logout fails
    /// immediately with `unauthenticated` instead of retrying into
    /// `cannotSendMessagesDueToClientDisconnection`.
    @Test func failedInitializeDoesNotLeaveEventSubscriptionClosingTheGate() async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getStream:
                return .ok(GoldenFixture.shared.bytes("response.get_stream"))
            case .getTopic:
                return .ok([])
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        var configuration = ProducerConfiguration(createTopicIfNotExists: false, sendRetries: 3, sendRetryInterval: .milliseconds(30))
        configuration.partitioning = .partition(1)
        let producer = try client.producer(streamID: "orders", topicID: "missing", configuration: configuration)

        await expectCode(.topicNameNotFound) { try await producer.initialize() }
        try await client.logout()

        let error = await #expect(throws: ProducerSendError.self) {
            _ = try await producer.send(["hello"])
        }
        #expect(
            error?.cause.code == .unauthenticated,
            "send after failed initialize and logout reported \(String(describing: error?.cause.code)) instead of unauthenticated")
        await producer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    @Test(arguments: [false, true])
    func closingDuringTopicDiscoveryPreventsTheFirstWrite(clustered: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let other = try await FakeVSRServer.started()
        defer {
            Task {
                await server.stop()
                await other.stop()
            }
        }
        let lookup = AsyncSemaphore(permits: 0)
        let resume = AsyncSemaphore(permits: 0)
        let roster = FakeVSRServer.rosterBody([server.address, other.address])
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getClusterMetadata where clustered: return .ok(roster)
            case .getTopic:
                lookup.release(1)
                _ = try? await resume.acquire(1)
                return .ok(FakeVSRServer.topicBody(contexts: [FakeVSRServer.routeContext]))
            case .getPartitionRoute:
                return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, partitionsCount: 1, primaryReplica: 1))
            default: return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let producer = try client.producer(streamID: 1, topicID: 2)
        let sending = Task { try await producer.send(["one"]) }
        try #require(await lookup.acquire(1, deadline: .now + .seconds(3)))
        await producer.shutdown()
        resume.release(1)
        let error = await #expect(throws: ProducerSendError.self) { _ = try await sending.value }
        #expect(error?.cause.code == .producerClosed)
        #expect(await requests(server, .sendMessages).isEmpty)
        #expect(await requests(other, .sendMessages).isEmpty)
    }

    /// Shutting down a direct producer while a send waits in `lingerTime` must
    /// prevent the first request from being sent and fail with `producerClosed`.
    @Test func shutdownDuringLingerStopsDirectSendBeforeFirstRequest() async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        var configuration = ProducerConfiguration(
            partitioning: .partition(1),
            mode: .direct(DirectSendOptions(batchLength: 10, lingerTime: .seconds(30))))
        configuration.sendRetries = 0
        let producer = try client.producer(streamID: 1, topicID: 2, configuration: configuration)
        _ = try await producer.send(["first"])
        #expect(await requests(server, .sendMessages).count == 1)

        let sending = Task { try await producer.send(["second"]) }
        #expect(await eventually { producer.core.shutdownSignal.hasWaiters })
        await producer.shutdown()

        let error = await #expect(throws: ProducerSendError.self) {
            _ = try await sending.value
        }
        #expect(error?.cause.code == .producerClosed, "direct send wrote after shutdown() during lingerTime")
        #expect(await requests(server, .sendMessages).count == 1, "first chunk was sent after shutdown()")
        await client.shutdown()
        await server.stop()
    }

    /// Shutting down a direct producer while a send pauses between retries of
    /// a `transientNotAccepted` refusal must stop retrying and throw
    /// `producerClosed`.
    @Test func shutdownDuringRetryPauseStopsDirectSend() async throws {
        let server = try await FakeVSRServer.started()
        let attempts = Locked(0)
        await server.respond { request in
            if request.code == CommandCode.sendMessages.rawValue {
                attempts.withLock { $0 += 1 }
                return .status(IggyErrorCode.transientNotAccepted.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        var clientConfig = ClientConfiguration(address: server.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
        clientConfig.requestTimeout = .milliseconds(80)
        clientConfig.heartbeatInterval = .seconds(60)
        let client = IggyClient(configuration: clientConfig, connector: NIOConnector(), logger: testLogger)
        try await client.connect()
        var configuration = ProducerConfiguration(partitioning: .partition(1), sendRetries: 5, sendRetryInterval: .seconds(30))
        configuration.mode = .direct(DirectSendOptions())
        let producer = try client.producer(streamID: 1, topicID: 2, configuration: configuration)

        let sending = Task { try await producer.send(["retry-me"]) }
        #expect(await eventually { producer.core.shutdownSignal.hasWaiters })
        let before = attempts.withLock { $0 }
        await producer.shutdown()

        let error = await #expect(throws: ProducerSendError.self) {
            _ = try await sending.value
        }
        #expect(error?.cause.code == .producerClosed)
        #expect(attempts.withLock { $0 } == before)
        await client.shutdown()
        await server.stop()
    }

    /// A direct producer must split messages whose `originTimestamp` values
    /// span more than `Batch.maxTimestampDelta` (~71 minutes) into multiple
    /// send requests instead of failing with `invalidMessageTimestampDelta`.
    @Test func directSendSplitsMessagesSpanningMoreThanMaxTimestampDelta() async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        var configuration = ProducerConfiguration(partitioning: .partition(1), sendRetries: 0)
        configuration.mode = .direct(DirectSendOptions(batchLength: 100))
        let producer = try client.producer(streamID: 1, topicID: 2, configuration: configuration)

        let base: UInt64 = 1_000_000_000
        let twoHours: UInt64 = 2 * 3_600 * 1_000_000
        let messages = [
            try message(at: base, payload: "m0"),
            try message(at: base + 1_000, payload: "m1"),
            try message(at: base + twoHours, payload: "m2"),
        ]

        _ = try await producer.send(messages)
        #expect(await requests(server, .sendMessages).count == 2, "messages spanning 2 hours were not split into two requests")
        await producer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// `chunkEnd` handles unsorted timestamps spanning more than
    /// `Batch.maxTimestampDelta` without underflow.
    @Test func chunkEndHandlesUnsortedTimestampsWithoutUnderflow() throws {
        let base: UInt64 = 10_000_000_000
        let span = Batch.maxTimestampDelta + 10
        let messages = [
            try message(at: base + span, payload: "a"),
            try message(at: base, payload: "b"),
        ]
        #expect(ProducerCore.chunkEnd(messages, from: 0, length: 10, budget: 10_000) == 1)
    }

    /// Building a producer with an invalid `messagesKey` partitioning, sending
    /// with one in background mode, or queueing a background batch whose
    /// timestamps span more than `Batch.maxTimestampDelta` must throw at once
    /// before consuming buffer budget.
    @Test func backgroundProducerValidatesPartitioningAndTimestampSpanOnDispatch() async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)

        // Invalid key in ProducerConfiguration fails on producer construction.
        let emptyKeyConfig = ProducerConfiguration(partitioning: .messagesKey([]), mode: .background)
        await expectCode(.invalidKeyValueLength) {
            _ = try client.producer(streamID: 1, topicID: 2, configuration: emptyKeyConfig)
        }
        let longKeyConfig = ProducerConfiguration(partitioning: .messagesKey(Array(repeating: 1, count: 256)), mode: .background)
        await expectCode(.invalidKeyValueLength) {
            _ = try client.producer(streamID: 1, topicID: 2, configuration: longKeyConfig)
        }

        // Valid background producer refuses per-call invalid key and >71min timestamp span synchronously on send().
        let producer = try client.producer(streamID: 1, topicID: 2, configuration: ProducerConfiguration(mode: .background))
        await expectCode(.invalidKeyValueLength) {
            _ = try await producer.send(["a"], partitioning: .messagesKey([]))
        }
        let base: UInt64 = 1_000_000_000
        let twoHours: UInt64 = 2 * 3_600 * 1_000_000
        let wideBatch = [
            try message(at: base, payload: "a"),
            try message(at: base + twoHours, payload: "b"),
        ]
        await expectCode(.invalidMessageTimestampDelta) {
            _ = try await producer.send(wideBatch)
        }

        #expect(await requests(server, .sendMessages).isEmpty)
        await producer.shutdown()
        await client.shutdown()
        await server.stop()
    }

    /// A late `openGate` call after a closing event arrived must leave
    /// `canSend` closed instead of overwriting the newer logout or disconnect.
    @Test func lateOpenGateDoesNotOverwriteNewerClosingEvent() async throws {
        let server = try await FakeVSRServer.started()
        await server.respond { request in
            FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let producer = try client.producer(streamID: 1, topicID: 2)
        await producer.core.observe(.disconnected)
        let snapshot = await producer.core.gateState()
        #expect(!snapshot.canSend)

        // A newer closing event (e.g. logout) arrives while waiting to open the gate.
        await producer.core.observe(.signedOut)
        await producer.core.openGate(ifCloseGeneration: snapshot.closeGeneration)
        #expect(await !producer.core.canSend, "stale openGate reopened the gate over a newer closing event")

        // An openGate matching the latest close generation succeeds.
        let latest = await producer.core.gateState()
        await producer.core.openGate(ifCloseGeneration: latest.closeGeneration)
        #expect(await producer.core.canSend)
        await producer.shutdown()
        await client.shutdown()
        await server.stop()
    }
}
