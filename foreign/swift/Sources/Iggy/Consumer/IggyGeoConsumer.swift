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

import Logging

/// Reads a geo topic and its shadow topics as one consumer, through one
/// consumer group name.
///
/// A geo topic exists in each datacenter under the same stream and topic
/// name. The messages written in another datacenter are in a read-only
/// shadow topic of the same name. Each topic is a separate log, with its own
/// group of that name, offsets and partition assignment, and commits as the
/// ``CommitPolicy`` says. Order holds within one origin and partition only.
///
/// Build one with
/// ``IggyClient/geoConsumerGroup(name:streamID:topicID:sources:discoveryInterval:configuration:)``
/// and call ``initialize()`` once:
///
/// ```swift
/// let consumer = try client.geoConsumerGroup(name: "billing", streamID: "orders", topicID: "payments")
/// try await consumer.initialize()
/// while let received = try await consumer.next() {
///     print(received.origin, received.message.offset)
///     try await consumer.commit(received.checkpoint)
/// }
/// ```
///
/// The consumer takes turns between the topics that have messages. Every
/// discovery interval it lists the streams that the user may read, starts to
/// read each new shadow topic and stops reading each one that is gone. A
/// shadow topic that it cannot open is reported once and tried again later.
///
/// A failed read or search is thrown as a ``GeoReadError`` and the consumer
/// can be read on. ``next()`` returns nil only after ``shutdown()``. Call
/// ``shutdown()`` when done: the consumer reads ahead until then.
public actor IggyGeoConsumer: AsyncSequence {
    public typealias Element = GeoReceivedMessage

    /// How often a consumer looks for shadow topics unless it was told
    /// otherwise.
    public static let defaultDiscoveryInterval: Duration = .seconds(5)
    /// A shadow stream is named `__shadow_{origin}_{stream}`. The name is the
    /// only link from it to the stream that it shadows.
    static let shadowStreamPrefix = "__shadow_"
    /// The wait before a shadow that keeps refusing is tried again grows to
    /// 2^4 discovery intervals.
    private static let maxRefusalBackoffShift = 4

    /// One topic that the consumer reads, through its own consumer.
    private struct Log {
        let token = GeoLogToken()
        let origin: GeoOrigin
        /// The name of the stream. That of the stream of the consumer
        /// follows a rename.
        var stream: String
        let topic: String
        /// The id of a shadow stream and its topic, nil for the topic in this
        /// cluster.
        let shadow: (streamID: UInt32, topic: ShadowTopic)?
        let consumer: any GeoLogConsumer
        /// Set while the log waits, with a message, an error or nothing, until
        /// ``next()`` needs more of it.
        var resume: AsyncStream<Void>.Continuation?
        /// The wait for messages of a log whose reads store offsets.
        var demand: Task<Bool, any Error>?
        /// Whether the consumer may hold a message, so a turn asks no consumer
        /// that holds none.
        var hasHeld = false
        var failure: GeoReadError?
        /// The error of a shadow whose stream or topic was missing. A check
        /// after the next search drops the log or reports the error.
        var missing: GeoReadError?
        var isChecking = false
        /// No ``next()`` waits for messages.
        var isPaused = true
        var isDropped = false
    }

    private struct Refusal {
        /// The stream that refused. Another stream that takes its id starts
        /// a record of its own.
        let name: String
        let origin: String
        var attempts: Int
        var retryAt: ContinuousClock.Instant

        func isOf(_ shadow: ShadowStream) -> Bool {
            name.hasSameBytes(as: shadow.name) && origin.hasSameBytes(as: shadow.origin)
        }
    }

    /// The name of the consumer group on each topic.
    public nonisolated let name: String
    public nonisolated let sources: GeoSources

    private let discoveryInterval: Duration
    private let catalog: any GeoCatalog
    /// A read stores the offset of its batch, so the topics read only while
    /// ``next()`` waits.
    private let commitsOnRead: Bool
    /// A message counts once ``next()`` is called again.
    private let countsAfterProcessing: Bool
    private let offsetDrainTimeout: Duration
    private let logger: Logger
    private let reading = AsyncMutex()
    private var initialization: Task<Void, any Error>?
    private var isInitialized = false
    private(set) var isShutDown = false
    private var shutdownTask: Task<Void, Never>?
    private var discovery: Task<Void, Never>?
    /// The joins and the shutdowns of topics, which the shutdown waits for.
    private var work: [UInt64: Task<Void, Never>] = [:]
    private var nextWorkID: UInt64 = 0
    private var names = GeoTopicNames(stream: "", topic: "")
    /// The shadow streams of the latest listing by id. A peer can rename a
    /// stream, so its id names it here and below.
    private var listed: [UInt32: ShadowStream] = [:]
    private var listingFailed = false
    private var logs: [Log] = []
    /// The index of the log that gets the next turn.
    private var turn = 0
    /// The log of the message that the application works on. When it is
    /// dropped, its shutdown waits for the next ``next()`` or ``shutdown()``,
    /// because the shutdown counts that message.
    private var lastHanded: Log?
    private var errors: [GeoReadError] = []
    private var joining: Set<UInt32> = []
    private var removing: Set<UInt32> = []
    private var refused: [UInt32: Refusal] = [:]
    /// Whether a log, an error or the shutdown changed since ``next()`` last
    /// started to look at the logs.
    private var hasChanged = false
    private var changed: AsyncStream<Void>.Continuation?

    init(
        name: String, sources: GeoSources, discoveryInterval: Duration, catalog: any GeoCatalog, commitsOnRead: Bool,
        countsAfterProcessing: Bool, offsetDrainTimeout: Duration = ConsumerConfiguration().offsetDrainTimeout, logger: Logger
    ) {
        self.name = name
        self.sources = sources
        self.discoveryInterval = discoveryInterval
        self.catalog = catalog
        self.commitsOnRead = commitsOnRead
        self.countsAfterProcessing = countsAfterProcessing
        self.offsetDrainTimeout = offsetDrainTimeout
        self.logger = logger
    }

    /// The origins of the topics that the consumer reads now, the topic in
    /// this cluster first.
    public var origins: [GeoOrigin] {
        logs.map(\.origin)
    }

    public nonisolated func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(consumer: self)
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        /// Nil once an error or nil ended the iteration, as the protocol
        /// requires. The consumer itself can be read on after an error.
        var consumer: IggyGeoConsumer?

        public mutating func next() async throws -> GeoReceivedMessage? {
            guard let consumer else {
                return nil
            }
            do {
                let received = try await consumer.next()
                if received == nil {
                    self.consumer = nil
                }
                return received
            } catch {
                self.consumer = nil
                throw error
            }
        }
    }

    // MARK: Lifecycle

    /// Checks the topic in this cluster, joins its group and starts to look
    /// for shadow topics. It waits for the first listing of the streams, and
    /// for no join of a shadow topic. Concurrent calls share one run, and
    /// calling it again after it succeeded, or after ``shutdown()``, does
    /// nothing.
    ///
    /// Throws ``IggyErrorCode/invalidConfiguration`` when the consumer reads
    /// the topic in this cluster and that is not a geo topic, or its stream
    /// is a shadow stream.
    public func initialize() async throws {
        if isInitialized || isShutDown {
            return
        }
        if let initialization {
            return try await initialization.value
        }
        let task = Task { try await self.start() }
        initialization = task
        defer { initialization = nil }
        try await task.value
    }

    private func start() async throws {
        do {
            if sources == .shadowsOnly {
                names = try await catalog.findNames()
                guard !isShutDown else {
                    return
                }
            } else {
                let local = try await catalog.findLocal()
                guard !isShutDown else {
                    return
                }
                guard local.shadowOrigin == nil else {
                    throw IggyError(.invalidConfiguration, context: "stream \(local.names.stream) is a shadow stream")
                }
                guard local.isGeo else {
                    throw IggyError(.invalidConfiguration, context: "topic \(local.names.topic) is not a geo topic")
                }
                let consumer = try await catalog.openLocal()
                guard !isShutDown else {
                    await consumer.shutdown()
                    return
                }
                names = local.names
                addLog(Log(origin: .local, stream: names.stream, topic: names.topic, shadow: nil, consumer: consumer))
            }
            if sources != .localOnly, !isShutDown {
                await search()
                if !isShutDown {
                    discovery = Task { await self.discover() }
                }
            }
            guard !isShutDown else {
                return
            }
            isInitialized = true
        } catch is ConsumerInitCancelledError {
            return
        }
    }

    /// Shuts down the consumer of each topic, as ``IggyConsumer/shutdown()``
    /// does, also of the shadow topics that still join or leave. Waits for an
    /// in-flight ``next()`` hand-over and log consumer drains within a shared
    /// ``ConsumerConfiguration/offsetDrainTimeout`` bound. Every caller waits
    /// for the same shutdown. Failures are logged.
    public func shutdown() async {
        if let shutdownTask {
            await shutdownTask.value
            return
        }
        isShutDown = true
        let task = Task { await self.drain() }
        shutdownTask = task
        await task.value
    }

    private func drain() async {
        signalChange()
        await catalog.cancelInitWait()
        if let initialization {
            _ = try? await initialization.value
        }
        discovery?.cancel()
        let deadline = ContinuousClock.now + offsetDrainTimeout
        // Interrupt any log reader waiting for sign-in or ownership retries
        // inside an in-flight `next()` -> `takeHeld()` without shutting down
        // the log consumer before a ready hand-over completes.
        var openBeforeWait = logs
        if let lastHanded, lastHanded.isDropped {
            openBeforeWait.append(lastHanded)
        }
        for log in openBeforeWait {
            await log.consumer.stopWaitingForShutdown()
        }
        let locked = (try? await reading.lock(deadline: deadline)) == true
        var open = logs
        if let lastHanded, lastHanded.isDropped {
            open.append(lastHanded)
        }
        logs = []
        lastHanded = nil
        if locked {
            reading.unlock()
        }
        for log in open {
            log.demand?.cancel()
            log.resume?.yield()
            let consumer = log.consumer
            track { await consumer.shutdown(deadline: deadline) }
        }
        while let task = work.values.first {
            await task.value
        }
    }

    // MARK: Reading

    /// The next message of any topic, or nil once the consumer is shut down.
    /// Throws a ``GeoReadError`` and can be called again after it threw.
    public func next() async throws -> GeoReceivedMessage? {
        try await reading.lock()
        defer { reading.unlock() }
        guard isInitialized || isShutDown else {
            throw IggyError(.invalidCommand, context: "the consumer is not initialized")
        }
        if let last = lastHanded {
            // Kept during the wait, so a drop meanwhile still finds it.
            if countsAfterProcessing {
                await last.consumer.countUnprocessed()
            }
            if let settled = lastHanded, settled.isDropped {
                retire(settled)
            }
            lastHanded = nil
        }
        defer { pause() }
        while !isShutDown {
            try Task.checkCancellation()
            // Cleared before the logs are looked at, so no change is lost
            // while that suspends.
            hasChanged = false
            if let received = try await take() {
                return received
            }
            demand()
            guard !hasChanged else {
                continue
            }
            let (wakeups, wakeup) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
            changed = wakeup
            defer { changed = nil }
            for await _ in wakeups {
                break
            }
        }
        return nil
    }

    /// The next message or error of the logs in turn, or nil when every log
    /// came back empty.
    private func take() async throws -> GeoReceivedMessage? {
        if !errors.isEmpty {
            throw errors.removeFirst()
        }
        var index = turn < logs.count ? turn : 0
        for _ in 0..<logs.count {
            // A drop during the last wait can have shortened the list.
            guard !logs.isEmpty else {
                return nil
            }
            index = index < logs.count ? index : 0
            guard logs[index].resume != nil, logs[index].missing == nil else {
                index += 1
                continue
            }
            if let failure = logs[index].failure {
                turn = index + 1
                logs[index].failure = nil
                resume(at: index)
                throw failure
            }
            guard logs[index].hasHeld else {
                resume(at: index)
                index += 1
                continue
            }
            let log = logs[index]
            turn = index + 1
            lastHanded = log
            let received: ReceivedMessage?
            do {
                received = try await log.consumer.takeHeld()
            } catch is CancellationError {
                if let dropped = lastHanded, dropped.isDropped {
                    retire(dropped)
                }
                lastHanded = nil
                throw CancellationError()
            } catch {
                if let dropped = lastHanded, dropped.isDropped {
                    retire(dropped)
                }
                lastHanded = nil
                let stayed = logs.indices.contains(index) && logs[index].token === log.token
                if let current = stayed ? index : position(of: log.token) {
                    logs[current].hasHeld = false
                    resume(at: current)
                }
                throw (error as? GeoReadError) ?? GeoReadError(origin: log.origin, stream: log.stream, error: error)
            }
            if let received {
                // Also when a search dropped the log meanwhile: the log then
                // stays open for the checkpoint of this message.
                return GeoReceivedMessage(
                    origin: log.origin, message: received.message, currentOffset: received.currentOffset, partitionID: received.partitionID,
                    checkpoint: GeoCheckpoint(origin: log.origin, checkpoint: received.checkpoint, log: log.token))
            }
            if let dropped = lastHanded, dropped.isDropped {
                retire(dropped)
            }
            lastHanded = nil
            // A drop during the wait moves the other logs.
            let stayed = logs.indices.contains(index) && logs[index].token === log.token
            if let current = stayed ? index : position(of: log.token) {
                logs[current].hasHeld = false
                resume(at: current)
                index = current + 1
            }
        }
        return nil
    }

    /// Keeps one message of a log ready for ``next()``. Before each wait for
    /// messages, and after a message or an error, it waits until ``next()``
    /// needs more of the log.
    private func hold(_ token: GeoLogToken, of consumer: any GeoLogConsumer) async {
        var waits = commitsOnRead
        while true {
            if waits {
                guard let index = position(of: token) else {
                    return
                }
                let (resumes, resume) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
                logs[index].resume = resume
                signalChange()
                for await _ in resumes {
                    break
                }
            }
            waits = true
            guard let index = position(of: token) else {
                return
            }
            let result: Result<Bool, any Error>
            if commitsOnRead {
                let holding = Task { try await consumer.hold() }
                if logs[index].isPaused {
                    holding.cancel()
                }
                logs[index].demand = holding
                result = await holding.result
            } else {
                do {
                    result = .success(try await consumer.hold())
                } catch {
                    result = .failure(error)
                }
            }
            guard let current = position(of: token) else {
                return
            }
            logs[current].demand = nil
            switch result {
            case .success(true):
                logs[current].hasHeld = true
            case .success(false):
                return
            case .failure(is CancellationError):
                // ``next()`` returned and no longer needs a message.
                break
            case .failure(let failure):
                let log = logs[current]
                let error = GeoReadError(origin: log.origin, stream: log.stream, error: failure)
                // A node that did not apply a new shadow yet answers not found
                // too, so a check after the next search decides whether the
                // shadow is gone.
                if log.origin != .local, Self.isMissing(failure) {
                    logs[current].missing = error
                } else {
                    logs[current].failure = error
                }
            }
        }
    }

    /// Lets a log that waits for ``next()`` read on. One whose reads store
    /// offsets waits on until ``demand()``.
    private func resume(at index: Int) {
        guard !commitsOnRead else {
            return
        }
        logs[index].resume?.yield()
        logs[index].resume = nil
    }

    /// Lets every log whose reads store offsets read until ``pause()``.
    private func demand() {
        guard commitsOnRead else {
            return
        }
        for index in logs.indices {
            logs[index].isPaused = false
            if logs[index].missing == nil, logs[index].failure == nil, let resume = logs[index].resume {
                logs[index].resume = nil
                resume.yield()
            }
        }
    }

    /// Ends the waits that ``demand()`` started. Otherwise a read could store
    /// offsets after ``next()`` returned.
    private func pause() {
        guard commitsOnRead else {
            return
        }
        for index in logs.indices {
            logs[index].isPaused = true
            logs[index].demand?.cancel()
        }
    }

    // MARK: Offsets

    /// Stores the offset of a checkpoint in the topic that handed it over, as
    /// ``IggyConsumer/commit(_:)`` does. Throws
    /// ``IggyErrorCode/invalidCommand`` for a checkpoint of another consumer
    /// and of a shadow topic that is gone.
    public func commit(_ checkpoint: GeoCheckpoint) async throws {
        try await consumer(of: checkpoint).commit(checkpoint.checkpoint)
    }

    /// Counts a checkpoint in the topic that handed it over, as
    /// ``IggyConsumer/mark(_:)`` does. It refuses the checkpoints that
    /// ``commit(_:)`` refuses.
    public func mark(_ checkpoint: GeoCheckpoint) async throws {
        try await consumer(of: checkpoint).mark(checkpoint.checkpoint)
    }

    /// Sets where a partition in the topic of `origin` reads next, as
    /// ``IggyConsumer/seek(partitionID:to:)`` does. Take `origin` from the
    /// ``GeoReadError`` that stopped the partition. Throws
    /// ``IggyErrorCode/invalidCommand`` when the consumer reads no topic of
    /// `origin`.
    public func seek(origin: GeoOrigin, partitionID: UInt32, to start: PollingStrategy) async throws {
        guard let log = logs.first(where: { $0.origin == origin }) else {
            throw IggyError(.invalidCommand, context: "the consumer reads no topic of origin \(origin)")
        }
        try await log.consumer.seek(partitionID: partitionID, to: start)
    }

    private func consumer(of checkpoint: GeoCheckpoint) throws -> any GeoLogConsumer {
        // A dropped topic still takes the checkpoint of the message that the
        // application works on.
        if let lastHanded, lastHanded.token === checkpoint.log {
            return lastHanded.consumer
        }
        guard let index = position(of: checkpoint.log) else {
            throw IggyError(.invalidCommand, context: "the checkpoint belongs to another consumer or to a topic that this one no longer reads")
        }
        return logs[index].consumer
    }

    // MARK: Discovery

    private func discover() async {
        while (try? await Task.sleep(for: discoveryInterval)) != nil {
            await search()
        }
    }

    private func search() async {
        do {
            let names = try await catalog.findNames()
            let shadows = try await catalog.shadowStreams()
            guard !isShutDown else {
                return
            }
            listingFailed = false
            follow(names, shadows)
        } catch {
            guard !isShutDown, !listingFailed else {
                return
            }
            listingFailed = true
            logger.warning("A geo consumer cannot list the streams to find the shadow topics", metadata: metadata(error: error))
            report(GeoReadError(origin: nil, stream: nil, error: error))
        }
    }

    private func follow(_ names: GeoTopicNames, _ found: [ShadowStream]) {
        rename(names)
        let shadows = found.filter { $0.name.hasSameBytes(as: "\(Self.shadowStreamPrefix)\($0.origin)_\(names.stream)") }
        listed = Dictionary(shadows.map { ($0.id, $0) }, uniquingKeysWith: { first, _ in first })
        refused = refused.filter { entry in listed[entry.key].map { entry.value.isOf($0) } ?? false }
        var opened: Set<UInt32> = []
        for log in logs {
            guard let opening = log.shadow else {
                continue
            }
            // The rejoin check of the reader knows the stream by the name that
            // it opened, so a renamed stream needs a new reader.
            guard let shadow = listed[opening.streamID], log.origin == .shadow(shadow.origin), shadow.name.hasSameBytes(as: log.stream) else {
                drop(log.token)
                continue
            }
            opened.insert(shadow.id)
            guard let index = position(of: log.token) else {
                continue
            }
            // A reader that owns no partition never reads, so only a check
            // finds that its topic is gone while another topic keeps the
            // shadow stream.
            if !log.isChecking {
                logs[index].isChecking = true
                let reports = log.missing != nil
                Task { await self.check(log.token, in: shadow, name: log.topic, topic: opening.topic, reports: reports) }
            }
        }
        for shadow in shadows {
            let id = shadow.id
            if opened.contains(id) || joining.contains(id) || removing.contains(id) {
                continue
            }
            if let refusal = refused[id], ContinuousClock.now < refusal.retryAt {
                continue
            }
            joining.insert(id)
            track { await self.join(shadow, topic: names.topic) }
        }
    }

    /// Keeps the names that a search found. They change when the caller named
    /// the stream or the topic by its id. A shadow stream can hold the topic
    /// under both names, so each reader of the old name stops, and a later
    /// search opens the new one.
    private func rename(_ names: GeoTopicNames) {
        guard names != self.names else {
            return
        }
        self.names = names
        for log in logs {
            if log.origin == .local {
                if let index = position(of: log.token) {
                    logs[index].stream = names.stream
                }
            } else if !log.topic.hasSameBytes(as: names.topic) {
                drop(log.token)
            }
        }
    }

    /// Opens the consumer of the topic in `shadow` when the stream holds it.
    private func join(_ shadow: ShadowStream, topic: String) async {
        do {
            if let found = try await catalog.findTopic(shadow: shadow, topic: topic), !isShutDown {
                let consumer = try await catalog.openShadow(shadow, topic: topic, found: found)
                let log = Log(origin: .shadow(shadow.origin), stream: shadow.name, topic: topic, shadow: (shadow.id, found), consumer: consumer)
                // Another stream or topic can have taken the id before the
                // consumer joined.
                let joined: ShadowTopic?
                do {
                    joined = try await catalog.findTopic(shadow: shadow, topic: topic)
                } catch {
                    retire(log)
                    throw error
                }
                if joined != found || isShutDown || !isCurrent(shadow, topic: topic) {
                    retire(log)
                } else {
                    refused[shadow.id] = nil
                    addLog(log)
                }
            }
        } catch {
            if !isShutDown, isCurrent(shadow, topic: topic), !Self.isMissing(error) {
                refuse(shadow, error)
            }
        }
        joining.remove(shadow.id)
    }

    /// Whether the latest search found `shadow` and `topic`. A search during a
    /// join can have found the stream or the topic renamed, or another stream
    /// under the id.
    private func isCurrent(_ shadow: ShadowStream, topic: String) -> Bool {
        guard let found = listed[shadow.id] else {
            return false
        }
        return found.name.hasSameBytes(as: shadow.name) && found.origin.hasSameBytes(as: shadow.origin) && topic.hasSameBytes(as: names.topic)
    }

    /// Reports the first refusal of `shadow`, and tries it again after a wait
    /// that grows with each refusal.
    private func refuse(_ shadow: ShadowStream, _ error: any Error) {
        let attempts = refused[shadow.id].flatMap { $0.isOf(shadow) ? $0.attempts : nil } ?? 0
        let backoff = 1 << Swift.min(attempts, Self.maxRefusalBackoffShift)
        refused[shadow.id] = Refusal(
            name: shadow.name, origin: shadow.origin, attempts: attempts + 1, retryAt: .now + discoveryInterval * backoff)
        if attempts == 0 {
            logger.warning("A geo consumer cannot read the shadow stream \(shadow.name)", metadata: metadata(error: error))
            report(GeoReadError(origin: .shadow(shadow.origin), stream: shadow.name, error: error))
        }
    }

    /// Drops a log when its shadow stream no longer holds its topic, or holds
    /// another one under its name, which has no group of this consumer. An error
    /// other than a missing one counts as holding it. `reports` says that a
    /// missing error waited for this check.
    private func check(_ token: GeoLogToken, in shadow: ShadowStream, name: String, topic: ShadowTopic, reports: Bool) async {
        let holds: Bool
        do {
            holds = try await catalog.findTopic(shadow: shadow, topic: name) == topic
        } catch {
            holds = !Self.isMissing(error)
        }
        guard let index = position(of: token) else {
            return
        }
        logs[index].isChecking = false
        if !holds {
            drop(token)
        } else if reports, let missing = logs[index].missing {
            logs[index].missing = nil
            logs[index].failure = missing
            signalChange()
        }
    }

    // MARK: Internals

    private func addLog(_ log: Log) {
        logs.append(log)
        Task { await self.hold(log.token, of: log.consumer) }
    }

    /// Stops reading a shadow whose stream or topic is gone or renamed.
    private func drop(_ token: GeoLogToken) {
        guard let index = position(of: token) else {
            return
        }
        let log = logs.remove(at: index)
        if index < turn {
            turn -= 1
        }
        log.demand?.cancel()
        log.resume?.yield()
        // A scan that this changes can have skipped a topic with a message.
        signalChange()
        if lastHanded?.token === token {
            lastHanded?.isDropped = true
            if let shadow = log.shadow {
                removing.insert(shadow.streamID)
            }
        } else {
            retire(log)
        }
    }

    /// Shuts down the consumer of a shadow stream, which is not joined again
    /// before this consumer left its group.
    private func retire(_ log: Log) {
        guard let streamID = log.shadow?.streamID else {
            return
        }
        removing.insert(streamID)
        let consumer = log.consumer
        track {
            await consumer.shutdown()
            await self.finishRetiring(streamID)
        }
    }

    private func finishRetiring(_ streamID: UInt32) {
        removing.remove(streamID)
    }

    private func track(_ operation: @escaping @Sendable () async -> Void) {
        nextWorkID &+= 1
        let id = nextWorkID
        work[id] = Task {
            await operation()
            self.work[id] = nil
        }
    }

    private func position(of token: GeoLogToken) -> Int? {
        logs.firstIndex { $0.token === token }
    }

    private func signalChange() {
        hasChanged = true
        changed?.yield()
    }

    private func report(_ error: GeoReadError) {
        errors.append(error)
        signalChange()
    }

    private func metadata(error: any Error) -> Logger.Metadata {
        ["consumer": "\(name)", "error": "\(error)"]
    }

    /// Whether `error` says that the stream or the topic of a log does not
    /// exist.
    private static func isMissing(_ error: any Error) -> Bool {
        switch ((error as? ReadError)?.error ?? error as? IggyError)?.code {
        case .streamIdNotFound, .streamNameNotFound, .topicIdNotFound, .topicNameNotFound: true
        default: false
        }
    }
}

extension IggyClient {
    /// A member of the consumer group `name` on a geo topic and on each of
    /// its shadow topics. `configuration` applies to the reader of each
    /// topic, and the consumer always creates a missing group on a shadow
    /// topic. Building it never talks to the server,
    /// ``IggyGeoConsumer/initialize()`` does. Throws
    /// ``IggyErrorCode/invalidConfiguration`` for an option out of range and
    /// without ``ConsumerConfiguration/autoJoinConsumerGroup``, because an
    /// application cannot join the group of a shadow topic before it appears.
    public func geoConsumerGroup(
        name: String, streamID: Identifier, topicID: Identifier, sources: GeoSources = .both,
        discoveryInterval: Duration = IggyGeoConsumer.defaultDiscoveryInterval, configuration: ConsumerConfiguration = ConsumerConfiguration()
    ) throws -> IggyGeoConsumer {
        try ConsumerConfiguration.validatePositive(discoveryInterval, named: "discoveryInterval")
        guard configuration.autoJoinConsumerGroup else {
            throw IggyError(.invalidConfiguration, context: "a geo consumer joins the group of each topic itself")
        }
        let local = try consumerGroup(name: name, streamID: streamID, topicID: topicID, configuration: configuration)
        let catalog = ClientGeoCatalog(client: self, local: local, configuration: configuration)
        return IggyGeoConsumer(
            name: name, sources: sources, discoveryInterval: discoveryInterval, catalog: catalog,
            commitsOnRead: configuration.pollOptions.commitsOnRead,
            countsAfterProcessing: configuration.pollOptions.autoCommit?.after == .processing,
            offsetDrainTimeout: configuration.offsetDrainTimeout, logger: logger)
    }
}
