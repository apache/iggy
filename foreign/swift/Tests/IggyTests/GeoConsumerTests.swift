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

import Testing

@testable import Iggy

private let discovery: Duration = .milliseconds(10)

private struct TestFailure: Error, Equatable {
    let name: String
}

/// The consumer of one topic. Its items are the partitions of messages, and
/// errors.
private actor FakeLog: GeoLogConsumer {
    enum Item: Sendable {
        case message(UInt32)
        case failure(any Error)
    }

    /// A hold found a message, and only then one is handed over.
    private(set) var isHeld = false
    private(set) var handed = 0
    private(set) var counted = 0
    private(set) var commits = 0
    private(set) var shutdowns = 0
    private var items: [Item]
    private var isShutdownHeld: Bool

    init(_ items: [Item] = [], holdingShutdown: Bool = false) {
        self.items = items
        isShutdownHeld = holdingShutdown
    }

    func push(_ item: Item) {
        items.append(item)
    }

    func releaseShutdown() {
        isShutdownHeld = false
    }

    func hold() async throws -> Bool {
        while shutdowns == 0 {
            switch items.first {
            case .message:
                isHeld = true
                return true
            case .failure(let error):
                items.removeFirst()
                throw error
            case nil:
                try await Task.sleep(for: .milliseconds(1))
            }
        }
        return false
    }

    func takeHeld() async -> ReceivedMessage? {
        guard isHeld, case .message(let partition)? = items.first else {
            isHeld = false
            return nil
        }
        items.removeFirst()
        handed += 1
        return ReceivedMessage(
            message: IggyMessage("payload"), currentOffset: 0, partitionID: partition,
            checkpoint: Checkpoint(partitionID: partition, offset: 0, context: .empty))
    }

    func countUnprocessed() async {
        counted = handed
    }

    func commit(_ checkpoint: Checkpoint) async throws {
        commits += 1
    }

    func mark(_ checkpoint: Checkpoint) async throws {
        commits += 1
    }

    /// Drops the messages, as a seek of the only partition of a topic does.
    func seek(partitionID: UInt32, to start: PollingStrategy) async throws {
        items = []
    }

    func shutdown() async {
        while isShutdownHeld {
            try? await Task.sleep(for: .milliseconds(1))
        }
        shutdowns += 1
    }
}

/// Serves the topic payments of the stream orders, and its shadows by the
/// name of their origin.
private actor FakeCatalog: GeoCatalog {
    /// The id of the stream of the one shadow that a test has.
    private static let shadowID: UInt32 = 7

    private let local: FakeLog
    private var stream: String
    /// The name of the stream in the names of its shadows.
    private var shadowedStream: String
    private let isGeo: Bool
    private let shadowOrigin: String?
    private var shadows: [String: FakeLog]
    private var topic = "payments"
    private var isTopicGone = false
    private var createdAt: UInt64 = 0
    private var listFailure: TestFailure?
    private var openFailure: TestFailure?
    /// Replaces the shadows once the next one opened.
    private var shadowsAfterOpen: [String: FakeLog]?
    private(set) var opened = 0

    init(
        local: FakeLog = FakeLog(), shadows: [String: FakeLog] = [:], isGeo: Bool = true, shadowOrigin: String? = nil, listFailure: TestFailure? = nil,
        openFailure: TestFailure? = nil, stream: String = "orders", shadowedStream: String = "orders"
    ) {
        self.local = local
        self.stream = stream
        self.shadowedStream = shadowedStream
        self.shadows = shadows
        self.isGeo = isGeo
        self.shadowOrigin = shadowOrigin
        self.listFailure = listFailure
        self.openFailure = openFailure
    }

    func set(shadow origin: String, _ log: FakeLog?) {
        shadows[origin] = log
    }

    func rename(topic: String, shadow origin: String, _ log: FakeLog) {
        self.topic = topic
        shadows[origin] = log
    }

    /// Renames the stream in both clusters.
    func rename(stream: String, shadow origin: String, _ log: FakeLog) {
        self.stream = stream
        shadowedStream = stream
        shadows[origin] = log
    }

    func replaceTopic(shadow origin: String, _ log: FakeLog) {
        createdAt += 1
        shadows[origin] = log
    }

    func replaceShadowsAfterOpen(_ shadows: [String: FakeLog]) {
        shadowsAfterOpen = shadows
    }

    func loseTopic() {
        isTopicGone = true
    }

    func recover() {
        listFailure = nil
        openFailure = nil
    }

    func findNames() async throws -> GeoTopicNames {
        GeoTopicNames(stream: stream, topic: topic)
    }

    func findLocal() async throws -> LocalGeoTopic {
        LocalGeoTopic(names: GeoTopicNames(stream: stream, topic: topic), shadowOrigin: shadowOrigin, isGeo: isGeo)
    }

    func openLocal() async throws -> any GeoLogConsumer {
        local
    }

    func shadowStreams() async throws -> [ShadowStream] {
        if let listFailure {
            throw listFailure
        }
        let other = ShadowStream(id: 99, name: "__shadow_dc-z_invoices", origin: "dc-z")
        return [other] + shadows.keys.map { ShadowStream(id: Self.shadowID, name: "__shadow_\($0)_\(shadowedStream)", origin: $0) }
    }

    func findTopic(shadow: ShadowStream, topic: String) async throws -> ShadowTopic? {
        guard !isTopicGone, shadow.id == Self.shadowID, shadows[shadow.origin] != nil else {
            return nil
        }
        return ShadowTopic(id: 0, createdAt: IggyTimestamp(microseconds: createdAt))
    }

    func openShadow(_ shadow: ShadowStream, topic: String, found: ShadowTopic) async throws -> any GeoLogConsumer {
        opened += 1
        if let openFailure {
            throw openFailure
        }
        guard let log = shadows.values.first else {
            throw IggyError(.streamIdNotFound)
        }
        if let shadowsAfterOpen {
            shadows = shadowsAfterOpen
            self.shadowsAfterOpen = nil
        }
        return log
    }
}

private func start(_ catalog: FakeCatalog, sources: GeoSources = .both, commitsOnRead: Bool = false) async throws -> IggyGeoConsumer {
    let consumer = IggyGeoConsumer(
        name: "billing", sources: sources, discoveryInterval: discovery, catalog: catalog, commitsOnRead: commitsOnRead,
        countsAfterProcessing: true, logger: testLogger)
    try await consumer.initialize()
    return consumer
}

/// The next message, or a failed requirement after ten seconds without one.
private func receive(_ consumer: IggyGeoConsumer) async throws -> GeoReceivedMessage {
    let received = try await withDeadline(.now + .seconds(10)) { try await consumer.next() }
    return try #require(received ?? nil)
}

/// The error that the consumer throws next.
private func readError(_ consumer: IggyGeoConsumer) async throws -> GeoReadError {
    var reported: GeoReadError?
    do {
        _ = try await receive(consumer)
    } catch let error as GeoReadError {
        reported = error
    }
    return try #require(reported)
}

private func reads(_ consumer: IggyGeoConsumer, _ origins: [GeoOrigin]) async -> Bool {
    await eventually { await consumer.origins == origins }
}

private let missingTopic = ReadError(partitionID: 0, error: IggyError(.topicNameNotFound))

@Suite("Geo consumer")
struct GeoConsumerTests {
    @Test func takesTurnsBetweenTheTopicInThisClusterAndItsShadows() async throws {
        let local = FakeLog(Array(repeating: .message(0), count: 3))
        let shadow = FakeLog(Array(repeating: .message(1), count: 3))
        let consumer = try await start(FakeCatalog(local: local, shadows: ["dc-b": shadow]))
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))
        // The logs hold their messages a moment after they open.
        try await Task.sleep(for: .milliseconds(100))

        var origins: [GeoOrigin] = []
        for _ in 0..<6 {
            let received = try await receive(consumer)
            #expect(received.partitionID == (received.origin == .local ? 0 : 1))
            origins.append(received.origin)
        }

        #expect(origins == [.local, .shadow("dc-b"), .local, .shadow("dc-b"), .local, .shadow("dc-b")])
        await consumer.shutdown()
    }

    @Test(arguments: [(GeoSources.localOnly, GeoOrigin.local), (.shadowsOnly, .shadow("dc-b"))])
    func readsOnlyTheSourcesItWasGiven(sources: GeoSources, origin: GeoOrigin) async throws {
        let consumer = try await start(FakeCatalog(shadows: ["dc-b": FakeLog()]), sources: sources)
        #expect(await reads(consumer, [origin]))
        try await Task.sleep(for: discovery * 3)
        #expect(await consumer.origins == [origin])
        await consumer.shutdown()
    }

    @Test func refusesAnOrdinaryTopicAndAShadowStream() async throws {
        await expectCode(.invalidConfiguration) { _ = try await start(FakeCatalog(isGeo: false)) }
        await expectCode(.invalidConfiguration) { _ = try await start(FakeCatalog(shadowOrigin: "dc-b")) }
    }

    @Test func refusesABadIntervalAndAGroupItDoesNotJoin() async throws {
        let client = IggyClient(configuration: ClientConfiguration(address: "127.0.0.1:1"), logger: testLogger)
        await expectCode(.invalidConfiguration) {
            _ = try client.geoConsumerGroup(name: "billing", streamID: "orders", topicID: "payments", discoveryInterval: .zero)
        }
        await expectCode(.invalidConfiguration) {
            _ = try client.geoConsumerGroup(
                name: "billing", streamID: "orders", topicID: "payments", configuration: ConsumerConfiguration(autoJoinConsumerGroup: false))
        }
    }

    @Test func followsAShadowThatAppearsAndGoesAway() async throws {
        let local = FakeLog()
        let shadow = FakeLog([.message(1)])
        let catalog = FakeCatalog(local: local)
        let consumer = try await start(catalog)
        await catalog.set(shadow: "dc-b", shadow)
        let received = try await receive(consumer)
        #expect(received.origin == .shadow("dc-b"))

        await catalog.set(shadow: "dc-b", nil)
        #expect(await reads(consumer, [.local]))
        // The application still works on the message, which a shutdown would count.
        try await consumer.commit(received.checkpoint)
        #expect(await shadow.shutdowns == 0)
        await local.push(.message(0))
        #expect(try await receive(consumer).origin == .local)

        #expect(await eventually { await shadow.shutdowns == 1 })
        await expectCode(.invalidCommand) { try await consumer.commit(received.checkpoint) }
        await consumer.shutdown()
    }

    @Test func shutdownShutsDownADroppedTopicWhoseMessageWasTheLast() async throws {
        let shadow = FakeLog([.message(1)])
        let catalog = FakeCatalog(shadows: ["dc-b": shadow])
        let consumer = try await start(catalog)
        _ = try await receive(consumer)
        await catalog.set(shadow: "dc-b", nil)
        #expect(await reads(consumer, [.local]))

        await consumer.shutdown()

        #expect(await shadow.shutdowns == 1)
    }

    @Test func reopensATopicThatReturnedUnderTheSameName() async throws {
        let old = FakeLog()
        let catalog = FakeCatalog(shadows: ["dc-b": old])
        let consumer = try await start(catalog)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))

        await catalog.replaceTopic(shadow: "dc-b", FakeLog([.message(1)]))

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        #expect(await old.shutdowns == 1)
        await consumer.shutdown()
    }

    @Test func leavesAShadowWhoseStreamIDWentToAnotherOrigin() async throws {
        let old = FakeLog([.message(1)])
        let catalog = FakeCatalog(shadows: ["dc-b": old])
        await catalog.replaceShadowsAfterOpen(["dc-c": FakeLog([.message(2)])])
        let consumer = try await start(catalog)

        #expect(try await receive(consumer).origin == .shadow("dc-c"))
        #expect(await old.handed == 0)
        #expect(await old.shutdowns == 1)
        await consumer.shutdown()
    }

    @Test func ignoresAShadowOfAStreamWhoseNameHasOtherBytes() async throws {
        let composed = "caf\u{e9}"
        let decomposed = "cafe\u{301}"
        #expect(composed == decomposed)
        let catalog = FakeCatalog(shadows: ["dc-b": FakeLog([.message(1)])], stream: composed, shadowedStream: decomposed)
        let consumer = try await start(catalog)

        try await Task.sleep(for: discovery * 3)

        #expect(await consumer.origins == [.local])
        #expect(await catalog.opened == 0)
        await consumer.shutdown()
    }

    @Test func readsOnDemandOnlyWhenAReadStoresOffsets() async throws {
        let local = FakeLog()
        let shadow = FakeLog([.message(1)])
        let consumer = try await start(FakeCatalog(local: local, shadows: ["dc-b": shadow]), commitsOnRead: true)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))
        try await Task.sleep(for: discovery * 3)
        #expect(await !shadow.isHeld)

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        // The wait of the other topic ends a moment after the message.
        try await Task.sleep(for: discovery * 3)
        await local.push(.message(0))
        try await Task.sleep(for: discovery * 3)
        #expect(await !local.isHeld)

        #expect(try await receive(consumer).origin == .local)
        await consumer.shutdown()
    }

    @Test func joinsAReturnedShadowOnlyAfterItsOldConsumerLeft() async throws {
        let old = FakeLog(holdingShutdown: true)
        let catalog = FakeCatalog(shadows: ["dc-b": old])
        let consumer = try await start(catalog)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))
        await catalog.set(shadow: "dc-b", nil)
        #expect(await reads(consumer, [.local]))

        await catalog.set(shadow: "dc-b", FakeLog())
        try await Task.sleep(for: discovery * 3)
        #expect(await catalog.opened == 1)
        await old.releaseShutdown()

        #expect(await reads(consumer, [.local, .shadow("dc-b")]))
        await consumer.shutdown()
    }

    @Test func namesTheTopicOfAReadErrorAndReadsOn() async throws {
        let failure = ReadError(partitionID: 3, error: IggyError(.unauthorized), stopsPartition: true)
        let consumer = try await start(FakeCatalog(shadows: ["dc-b": FakeLog([.failure(failure), .message(3)])]))

        let error = try await readError(consumer)

        #expect(error.origin == .shadow("dc-b"))
        #expect(error.stream == "__shadow_dc-b_orders")
        #expect(error.readError?.partitionID == 3)
        #expect(try await receive(consumer).partitionID == 3)
        await consumer.shutdown()
    }

    @Test func reportsAShadowThatItCannotOpenOnceAndTriesItAgain() async throws {
        let catalog = FakeCatalog(shadows: ["dc-b": FakeLog([.message(1)])], openFailure: TestFailure(name: "refused"))
        let consumer = try await start(catalog)
        #expect(try await readError(consumer).error as? TestFailure == TestFailure(name: "refused"))
        #expect(await eventually { await catalog.opened >= 3 })

        await catalog.recover()

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        await consumer.shutdown()
    }

    @Test func reportsAFailedListingOnceAndFindsTheShadowsLater() async throws {
        let catalog = FakeCatalog(shadows: ["dc-b": FakeLog([.message(1)])], listFailure: TestFailure(name: "refused"))
        let consumer = try await start(catalog)
        let error = try await readError(consumer)
        #expect(error.origin == nil)
        try await Task.sleep(for: discovery * 3)

        await catalog.recover()

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        await consumer.shutdown()
    }

    @Test func dropsAShadowWhoseTopicIsGoneWithoutAnError() async throws {
        let local = FakeLog()
        let shadow = FakeLog()
        let catalog = FakeCatalog(local: local, shadows: ["dc-b": shadow])
        let consumer = try await start(catalog)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))

        await catalog.loseTopic()
        await shadow.push(.failure(missingTopic))
        #expect(await reads(consumer, [.local]))
        await local.push(.message(0))

        #expect(try await receive(consumer).origin == .local)
        await consumer.shutdown()
    }

    @Test func reportsAMissingErrorOfAShadowThatStillHoldsItsTopic() async throws {
        let consumer = try await start(FakeCatalog(shadows: ["dc-b": FakeLog([.failure(missingTopic), .message(1)])]))
        #expect(try await readError(consumer).readError?.error.code == .topicNameNotFound)
        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        await consumer.shutdown()
    }

    @Test func followsARenameOfTheTopic() async throws {
        let old = FakeLog()
        let catalog = FakeCatalog(shadows: ["dc-b": old])
        let consumer = try await start(catalog)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))

        await catalog.rename(topic: "invoices", shadow: "dc-b", FakeLog([.message(1)]))

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        #expect(await old.shutdowns == 1)
        await consumer.shutdown()
    }

    @Test func opensAShadowStreamThatBothClustersRenamedAgain() async throws {
        let old = FakeLog()
        let catalog = FakeCatalog(shadows: ["dc-b": old])
        let consumer = try await start(catalog)
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))

        await catalog.rename(stream: "invoices", shadow: "dc-b", FakeLog([.message(1)]))

        #expect(try await receive(consumer).origin == .shadow("dc-b"))
        #expect(await old.shutdowns == 1)
        #expect(await catalog.opened == 2)
        await consumer.shutdown()
    }

    @Test func commitsAndMarksInTheTopicThatHandedTheMessageOver() async throws {
        let local = FakeLog()
        let shadow = FakeLog([.message(1)])
        let consumer = try await start(FakeCatalog(local: local, shadows: ["dc-b": shadow]))
        let other = try await start(FakeCatalog())
        let checkpoint = try await receive(consumer).checkpoint

        try await consumer.commit(checkpoint)
        try await consumer.mark(checkpoint)

        #expect(await local.commits == 0)
        #expect(await shadow.commits == 2)
        await expectCode(.invalidCommand) { try await other.mark(checkpoint) }
        await consumer.shutdown()
        await other.shutdown()
    }

    @Test func countsAMessageOnlyOnceTheNextOneIsAskedFor() async throws {
        let local = FakeLog([.message(0), .message(0)])
        let consumer = try await start(FakeCatalog(local: local))
        _ = try await receive(consumer)
        #expect(await local.handed == 1)
        #expect(await local.counted == 0)
        _ = try await receive(consumer)
        #expect(await local.counted == 1)
        await consumer.shutdown()
    }

    @Test func readsOnAfterASeekDropsTheMessagesThatATopicHolds() async throws {
        let shadow = FakeLog([.message(1), .message(1)])
        let consumer = try await start(FakeCatalog(shadows: ["dc-b": shadow]))
        let origin = try await receive(consumer).origin

        try await consumer.seek(origin: origin, partitionID: 1, to: .offset(0))
        async let next = receive(consumer)
        try await Task.sleep(for: discovery)
        await shadow.push(.message(1))

        let received = try await next
        #expect(received.origin == origin)
        await expectCode(.invalidCommand) { try await consumer.seek(origin: .shadow("dc-x"), partitionID: 1, to: .next) }
        await consumer.shutdown()
    }

    @Test func shutdownShutsEveryTopicDownAndEndsTheReading() async throws {
        let local = FakeLog()
        let shadow = FakeLog()
        let consumer = try await start(FakeCatalog(local: local, shadows: ["dc-b": shadow]))
        #expect(await reads(consumer, [.local, .shadow("dc-b")]))
        async let next = consumer.next()
        try await Task.sleep(for: discovery)

        await consumer.shutdown()
        await consumer.shutdown()

        let received = try await next
        #expect(received == nil)
        #expect(await local.shutdowns == 1)
        #expect(await shadow.shutdowns == 1)
    }
}
