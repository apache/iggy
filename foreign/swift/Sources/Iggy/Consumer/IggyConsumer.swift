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
import NIOConcurrencyHelpers

/// Thrown internally when ``IggyConsumer/shutdown()`` interrupts
/// ``IggyConsumer/waitForStreamAndTopic()``.
struct ConsumerInitCancelledError: Error {}

/// Reads the partitions of one topic and hands their messages over one at a
/// time, a port of `IggyConsumer` in the Rust SDK, on one
/// ``PartitionReader``.
///
/// Build a standalone consumer of chosen partitions with
/// ``IggyClient/consumer(name:streamID:topicID:partitions:configuration:)``,
/// or a member of a consumer group with
/// ``IggyClient/consumerGroup(name:streamID:topicID:configuration:)``, whose
/// partitions the server assigns. Call ``initialize()`` once, then read with
/// ``next()``, `for try await`, or ``consumeMessages(_:)``:
///
/// ```swift
/// let consumer = try client.consumerGroup(name: "billing", streamID: "orders", topicID: "created")
/// try await consumer.initialize()
/// for try await received in consumer {
///     print(received.partitionID, received.message.offset)
/// }
/// ```
///
/// The ``CommitPolicy`` of ``ConsumerConfiguration/pollOptions`` decides
/// who stores offsets: the application with ``commit(_:)`` under `manual`,
/// the server with each read under `onRead`, the consumer under `auto`,
/// which counts a message when it is handed over (``CommitAfter/delivery``),
/// once the application asked for the next one or its handler returned
/// (``CommitAfter/processing``), or once it is marked
/// (``CommitAfter/marked``). ``shutdown()`` stores the counted positions,
/// moves an `onRead` offset back to the last message handed over, and
/// leaves the group.
///
/// A failed read is thrown as a ``ReadError`` and the consumer can be read
/// on. ``next()`` returns nil only after ``shutdown()``. One reader consumes
/// a consumer: two loops over the same consumer split its messages.
public actor IggyConsumer: AsyncSequence {
    public typealias Element = ReceivedMessage

    public nonisolated let name: String
    public nonisolated let streamID: Identifier
    public nonisolated let topicID: Identifier
    public nonisolated let consumer: Consumer
    /// The partitions a standalone consumer reads, nil for a group member.
    public nonisolated let partitions: [UInt32]?
    /// The partition of the last message handed over, zero before the first.
    public private(set) var currentPartitionID: UInt32 = 0

    private static let lastConsumerID = NIOLockedValueBox<UInt64>(0)
    @TaskLocal private static var currentHandler: (consumer: UInt64, sequence: UInt64)?

    private let id: UInt64
    private let client: IggyClient
    private let configuration: ConsumerConfiguration
    private let logger: Logger
    private let rejoinCheck: (@Sendable () async throws -> Void)?
    private let reading = AsyncMutex()
    private let shutdownSignal = AsyncSemaphore(permits: 0)
    private(set) var reader: PartitionReader?
    private var initialization: Task<Void, any Error>?
    private(set) var isShutDown = false
    private var initCancelled = false
    private var offsetsClosed = false
    private var shutdownTask: Task<Void, Never>?
    private var activeHandlers = 0
    private var nextHandler: UInt64 = 0
    private var runningHandlers: Set<UInt64> = []
    private var handlerWaiter: (target: Int, continuation: CheckedContinuation<Void, Never>)?
    private var buffer: PolledMessages?
    private var bufferIndex = 0
    /// The last message handed over from each partition, which the replay
    /// filter skips up to.
    private var lastConsumed: [UInt32: Checkpoint] = [:]

    init(
        client: IggyClient, name: String, consumer: Consumer, streamID: Identifier, topicID: Identifier, partitions: [UInt32]?,
        configuration: ConsumerConfiguration, rejoinCheck: (@Sendable () async throws -> Void)? = nil
    ) throws {
        try configuration.validate()
        try configuration.reader(partitions: partitions).validate(group: consumer.kind == .consumerGroup)
        id = Self.lastConsumerID.withLockedValue { last in
            last += 1
            return last
        }
        self.client = client
        self.name = name
        self.consumer = consumer
        self.streamID = streamID
        self.topicID = topicID
        self.partitions = partitions
        self.configuration = configuration
        self.rejoinCheck = rejoinCheck
        logger = client.logger
    }

    public nonisolated func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(consumer: self)
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        /// Nil once an error or nil ended the iteration, as the protocol
        /// requires. The consumer itself can be read on after an error.
        var consumer: IggyConsumer?

        public mutating func next() async throws -> ReceivedMessage? {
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

    /// Looks the stream and topic up, retrying a missing one as
    /// ``ConsumerConfiguration/initRetries`` says, and builds the reader,
    /// which joins the group of a member that joins on its own. Concurrent
    /// calls share one run, and calling it again after it succeeded, or after
    /// ``shutdown()``, does nothing.
    public func initialize() async throws {
        try await initialize(lookingUp: true)
    }

    /// ``initialize()`` for a stream and topic that the caller just found, so
    /// the reader starts without looking them up again.
    func initializeFound() async throws {
        try await initialize(lookingUp: false)
    }

    private func initialize(lookingUp: Bool) async throws {
        if reader != nil || isShutDown {
            return
        }
        if let initialization {
            return try await initialization.value
        }
        let task = Task { try await self.start(lookingUp: lookingUp) }
        initialization = task
        defer { initialization = nil }
        try await task.value
    }

    private func start(lookingUp: Bool) async throws {
        logger.info("Initializing the consumer", metadata: metadata)
        do {
            if lookingUp {
                try await waitForStreamAndTopic()
            }
            guard !isShutDown, !initCancelled else {
                return
            }
            let built = try PartitionReader(
                client: client, streamID: streamID, topicID: topicID, consumer: consumer, configuration: configuration.reader(partitions: partitions),
                rejoinCheck: rejoinCheck)
            try await built.start { try await self.checkInitialization() }
            guard !isShutDown, !initCancelled else {
                try? await built.close()
                return
            }
            reader = built
            logger.info("The consumer has been initialized", metadata: metadata)
        } catch is ConsumerInitCancelledError {
            return
        }
    }

    /// Wakes an in-flight ``waitForStreamAndTopic()`` sleep when an enclosing
    /// geo consumer shuts down before opening this local consumer.
    func cancelInitWait() {
        guard !initCancelled else { return }
        initCancelled = true
        shutdownSignal.release(1)
    }

    private func checkInitialization() throws {
        if isShutDown || initCancelled { throw ConsumerInitCancelledError() }
    }

    /// Stops reading, waits for any running ``consumeMessages(_:)`` handler
    /// within ``ConsumerConfiguration/offsetDrainTimeout`` and closes the reader, which
    /// stores the counted positions, moves an `onRead` offset back to the last
    /// message handed over, and leaves the group. At
    /// ``ConsumerConfiguration/offsetDrainTimeout``, it cancels the close and
    /// waits for its end, as ``PartitionReader/close()`` describes. Once
    /// running handlers finish or the drain timeout expires, ``commit(_:)``
    /// and ``mark(_:)`` fail with ``IggyErrorCode/invalidCommand``. A handler
    /// that calls shutdown from the handler task or tasks it creates (not
    /// detached tasks) does not wait for itself. Its message can replay
    /// under ``CommitAfter/processing`` if the final store precedes its return.
    /// Other callers wait for the same shutdown. Failures are logged.
    public func shutdown() async {
        await shutdown(deadline: ContinuousClock.now + configuration.offsetDrainTimeout)
    }

    func stopWaitingForShutdown() async {
        await reader?.stopWaitingForShutdown()
    }

    func shutdown(deadline: ContinuousClock.Instant) async {
        let waitForHandlers = Self.currentHandler.map { $0.consumer != id || !runningHandlers.contains($0.sequence) } ?? true
        if let shutdownTask {
            if waitForHandlers { await shutdownTask.value }
            return
        }
        isShutDown = true
        cancelInitWait()
        let effectiveDeadline = Swift.min(ContinuousClock.now + configuration.offsetDrainTimeout, deadline)
        let task = Task { await self.drain(waitForHandlers: waitForHandlers, deadline: effectiveDeadline) }
        shutdownTask = task
        await task.value
    }

    private func drain(waitForHandlers: Bool, deadline: ContinuousClock.Instant) async {
        logger.info("Shutting down the consumer", metadata: metadata)
        if let initialization {
            _ = try? await initialization.value
        }
        let targetHandlers = waitForHandlers ? 0 : 1
        if activeHandlers > targetHandlers {
            let drained = try? await withDeadline(deadline) {
                await self.waitForHandlers(downTo: targetHandlers)
                return true
            }
            if drained == nil {
                logger.warning("A message handler did not finish within the offset drain timeout", metadata: metadata)
            }
        }
        offsetsClosed = true
        guard let reader else {
            return
        }
        let closed = try? await withDeadline(deadline) { [logger, metadata] in
            do {
                try await reader.close()
            } catch {
                logger.warning("The reader closed with an error", metadata: metadata.merging(["error": "\(error)"]) { $1 })
            }
            return true
        }
        if closed == nil {
            logger.warning("The reader did not close within the offset drain timeout", metadata: metadata)
        }
        logger.info("The consumer has been shut down", metadata: metadata)
    }

    private func waitForHandlers(downTo target: Int) async {
        guard activeHandlers > target else {
            return
        }
        await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                if activeHandlers <= target || Task.isCancelled {
                    continuation.resume()
                } else {
                    handlerWaiter = (target, continuation)
                }
            }
        } onCancel: {
            Task { await self.resumeHandlerWaiter() }
        }
    }

    private func resumeHandlerWaiter() {
        let waiter = handlerWaiter
        handlerWaiter = nil
        waiter?.continuation.resume()
    }

    private func finishHandler() {
        activeHandlers -= 1
        if let handlerWaiter, activeHandlers <= handlerWaiter.target {
            resumeHandlerWaiter()
        }
    }

    // MARK: Reading

    /// The next message, or nil once the consumer is shut down. Throws a
    /// ``ReadError`` and can be called again after it threw.
    public func next() async throws -> ReceivedMessage? {
        await countUnprocessed()
        return try await take(counting: .onNext)
    }

    /// Waits until the consumer holds a message, and hands nothing over, so
    /// the message does not count. False once the consumer is shut down.
    /// Throws what ``next()`` throws.
    func hold() async throws -> Bool {
        try await reading.lock()
        defer { reading.unlock() }
        return try await fill()
    }

    /// Hands over a message that ``hold()`` left, without a wait. Never runs
    /// at the same time as ``hold()`` or ``next()``.
    func takeHeld() async throws -> ReceivedMessage? {
        guard !isShutDown, let held = buffer, bufferIndex < held.messages.count else {
            return nil
        }
        if let reader, try await !reader.holds(held) {
            buffer = nil
            bufferIndex = 0
            return nil
        }
        // A seek or shutdown can have arrived while checking `reader.holds`.
        guard !isShutDown, let buffered = buffer, bufferIndex < buffered.messages.count else {
            return nil
        }
        return await handOver(buffered, counting: .onNext)
    }

    /// Hands every message to `handler` until the consumer shuts down, the
    /// task is cancelled, or a read error ends the reading with that error.
    /// A message that does not decode ends it, and so does
    /// ``IggyErrorCode/historyUnavailable`` for a position read in a history
    /// that is gone and ``IggyErrorCode/tieredReadFailed`` for tiered data
    /// that the object store refuses for good. Each stops its partition until a
    /// ``seek(partitionID:to:)``, and a seek to ``ReadError/skip`` steps over
    /// the message. So does ``IggyErrorCode/partitionLaneBlocked`` under
    /// ``CommitPolicy/onRead``: a lost committing read of another caller
    /// blocks the partition until ``IggyClient/abandonOperation(_:)`` takes
    /// that operation, after which the reader reads it again by itself. A
    /// lost range (``ReadError/lost``) ends it too: that error is the only
    /// report of the loss. Its partition does not stop, so a new call reads
    /// on. A client that is shut down or cannot come back without
    /// the caller ends it, and so does an invalid address. Other read errors
    /// are logged and reading goes on. Under ``CommitAfter/processing`` a
    /// message counts once its handler returned, and a handler that throws
    /// leaves its message uncounted and ends the reading with its error.
    /// Shutdown shares ``ConsumerConfiguration/offsetDrainTimeout`` between
    /// active handlers and the reader close. Once the handlers finish or the
    /// deadline passes, ``commit(_:)`` and ``mark(_:)`` throw ``IggyErrorCode/invalidCommand``.
    /// If a handler calls shutdown or misses the deadline, its message can
    /// replay under ``CommitAfter/processing``.
    /// Under any other policy a handler that throws is logged.
    public func consumeMessages(_ handler: @Sendable (ReceivedMessage) async throws -> Void) async throws {
        await countUnprocessed()
        let processing = configuration.pollOptions.autoCommit?.after == .processing
        while true {
            let received: ReceivedMessage
            do {
                guard let next = try await take(counting: .onConsume) else {
                    return
                }
                received = next
            } catch let error as ReadError {
                let recovers = await client.canRecover
                if error.stopsPartition || error.lost != nil || Self.endsConsumption(error.error) || !recovers {
                    logger.error("Reading stopped", metadata: metadata.merging(["error": "\(error)"]) { $1 })
                    throw error
                }
                logger.error("Failed to read a message", metadata: metadata.merging(["error": "\(error)"]) { $1 })
                continue
            }
            let endsBatch = isLastOfBatch
            nextHandler += 1
            let sequence = nextHandler
            runningHandlers.insert(sequence)
            defer {
                runningHandlers.remove(sequence)
                finishHandler()
            }
            do {
                try await Self.$currentHandler.withValue((id, sequence)) {
                    try await handler(received)
                }
            } catch {
                logger.error(
                    "The handler failed", metadata: metadata.merging(["offset": "\(received.message.offset)", "error": "\(error)"]) { $1 })
                if processing {
                    throw error
                }
                continue
            }
            if processing, let reader {
                await reader.count(received.checkpoint, messages: 1, endsBatch: endsBatch)
            }
        }
    }

    // MARK: Offsets

    /// Stores the offset of a checkpoint the consumer handed over, now. A
    /// checkpoint of an older generation of its partition stores nothing.
    /// For a consumer group, throws ``IggyErrorCode/consumerGroupPartitionNotOwned``
    /// under both ``CommitPolicy/manual`` and ``CommitPolicy/auto(_:)`` if
    /// another group member already advanced the partition's stored offset, or
    /// if a new session starts during the commit. After a new session the
    /// caller can commit the checkpoint again.
    /// Throws ``IggyErrorCode/invalidCommand`` under ``CommitPolicy/onRead``
    /// and once ``shutdown()`` has drained running handlers.
    public func commit(_ checkpoint: Checkpoint) async throws {
        guard !offsetsClosed else {
            throw IggyError(.invalidCommand, context: "the consumer is shut down")
        }
        try await requireReader().commit(checkpoint)
    }

    /// Counts a checkpoint the consumer handed over, under
    /// ``CommitPolicy/auto(_:)``, for messages processed concurrently with
    /// ``CommitAfter/marked``. Throws ``IggyErrorCode/invalidCommand``
    /// without `auto` and once ``shutdown()`` has drained running handlers.
    public func mark(_ checkpoint: Checkpoint) async throws {
        guard !offsetsClosed else {
            throw IggyError(.invalidCommand, context: "the consumer is shut down")
        }
        try await requireReader().mark(checkpoint)
    }

    /// Sets where `partitionID` reads next, as
    /// ``PartitionReader/seek(partitionID:to:)`` does, and drops its messages
    /// not handed over yet. A seek back hands the messages over again. A seek
    /// to `.next` keeps the messages that the server stored for this consumer
    /// before another group member advanced the stored offset.
    public func seek(partitionID: UInt32, to start: PollingStrategy) async throws {
        let sought = try await requireReader().seekPartition(partitionID: partitionID, to: start)
        if let buffered = buffer, buffered.partitionID == partitionID, (buffered.stamp?.generation ?? 0) < sought {
            buffer = nil
            bufferIndex = 0
        }
        if let consumed = lastConsumed[partitionID], (consumed.stamp?.generation ?? 0) < sought {
            lastConsumed[partitionID] = nil
        }
    }

    /// The offset of the last message handed over from the partition.
    public func lastConsumedOffset(partitionID: UInt32) -> UInt64? {
        lastConsumed[partitionID]?.offset
    }

    // MARK: Internals

    private var metadata: Logger.Metadata {
        ["consumer": "\(name)", "stream": "\(streamID)", "topic": "\(topicID)"]
    }

    private var isLastOfBatch: Bool {
        guard let buffer else {
            return true
        }
        return bufferIndex >= buffer.messages.count
    }

    private func requireReader() throws -> PartitionReader {
        guard let reader else {
            throw IggyError(.invalidCommand, context: "the consumer is not initialized")
        }
        return reader
    }

    /// The next message from the buffer, or from the next batch of the
    /// reader once it is empty, without those that replay skips.
    private func take(counting: PartitionReader.HandOverCounting) async throws -> ReceivedMessage? {
        try await reading.lock()
        defer { reading.unlock() }
        while !isShutDown {
            if let buffered = buffer, bufferIndex < buffered.messages.count, let reader {
                let index = bufferIndex
                if counting == .onConsume {
                    activeHandlers += 1
                }
                let checkpoint: Checkpoint?
                do {
                    checkpoint = try await reader.takeFromHeldBatch(buffered, at: index, counting: counting)
                } catch {
                    if counting == .onConsume {
                        finishHandler()
                    }
                    throw error
                }
                if let checkpoint {
                    if buffer != nil {
                        bufferIndex = index + 1
                    }
                    currentPartitionID = buffered.partitionID
                    lastConsumed[buffered.partitionID] = checkpoint
                    return ReceivedMessage(
                        message: buffered.messages[index], currentOffset: buffered.currentOffset, partitionID: buffered.partitionID, checkpoint: checkpoint)
                }
                if counting == .onConsume {
                    finishHandler()
                }
                if isShutDown {
                    return nil
                }
                buffer = nil
                continue
            }
            guard try await fill() else {
                return nil
            }
        }
        return nil
    }

    /// Reads the next batch unless the buffer holds a message. False once the
    /// consumer is shut down. The caller holds ``reading``.
    private func fill() async throws -> Bool {
        while !isShutDown {
            if let buffered = buffer, bufferIndex < buffered.messages.count {
                // A seek of its partition can have replaced its generation since
                // the batch was taken, as `yield_current` checks in the Rust SDK.
                if let reader, try await !reader.holds(buffered) {
                    buffer = nil
                    continue
                }
                if isShutDown {
                    return false
                }
                return true
            }
            buffer = nil
            guard let reader else {
                throw IggyError(.invalidCommand, context: "the consumer is not initialized")
            }
            guard var batch = try await reader.nextBatch(), !isShutDown else {
                return false
            }
            skipReplayed(&batch)
            buffer = batch
            bufferIndex = 0
        }
        return false
    }

    private func handOver(_ batch: PolledMessages, counting: PartitionReader.HandOverCounting) async -> ReceivedMessage? {
        guard !isShutDown, let reader else {
            return nil
        }
        let index = bufferIndex
        let message = batch.messages[index]
        let checkpoint = batch.checkpoint(at: index) ?? Checkpoint(partitionID: batch.partitionID, offset: message.offset, context: batch.context)
        let endsBatch = index + 1 == batch.messages.count
        guard await reader.handOver(checkpoint, endsBatch: endsBatch, counting: counting) else {
            return nil
        }
        bufferIndex = index + 1
        currentPartitionID = batch.partitionID
        lastConsumed[batch.partitionID] = checkpoint
        return ReceivedMessage(message: message, currentOffset: batch.currentOffset, partitionID: batch.partitionID, checkpoint: checkpoint)
    }

    /// Counts the message handed over last under ``CommitAfter/processing``.
    func countUnprocessed() async {
        guard configuration.pollOptions.autoCommit?.after == .processing else { return }
        await reader?.flushUncounted()
    }

    /// Drops the messages at or below the last one handed over from the same
    /// partition history, unless replay is allowed or a seek started a newer
    /// generation since that message was handed over.
    private func skipReplayed(_ batch: inout PolledMessages) {
        guard !configuration.allowReplay, let consumed = lastConsumed[batch.partitionID],
            PartitionReader.sameHistory(consumed.context, batch.context)
        else {
            return
        }
        if let sought = batch.stamp?.sought, sought > 0, (consumed.stamp?.generation ?? 0) < sought {
            return
        }
        batch.messages.removeAll { $0.offset <= consumed.offset }
        batch.count = UInt32(batch.messages.count)
    }

    @discardableResult
    func waitForStreamAndTopic() async throws -> (stream: StreamDetails, topic: TopicDetails) {
        let retries = configuration.initRetries ?? 0
        try checkInitialization()
        var stream = try await client.getStream(streamID)
        try checkInitialization()
        var topic: TopicDetails?
        if stream != nil {
            topic = try await client.getTopic(streamID: streamID, topicID: topicID)
            try checkInitialization()
        }
        var attempt: UInt32 = 0
        // A stream or topic may still be being created by someone else.
        while stream == nil || topic == nil, attempt < retries {
            attempt += 1
            logger.warning(
                "The stream or topic does not exist yet, retrying",
                metadata: metadata.merging(["retry": "\(attempt)/\(retries)", "stream_exists": "\(stream != nil)"]) { $1 })
            _ = try await shutdownSignal.acquire(1, deadline: ContinuousClock.now + configuration.initRetryInterval)
            try Task.checkCancellation()
            try checkInitialization()
            if stream == nil {
                stream = try await client.getStream(streamID)
                try checkInitialization()
            }
            if stream != nil {
                topic = try await client.getTopic(streamID: streamID, topicID: topicID)
                try checkInitialization()
            }
        }
        guard let stream else {
            throw streamID.name.map { IggyError(.streamNameNotFound, context: "stream \($0) was not found") }
                ?? IggyError(.streamIdNotFound, context: "stream \(streamID) was not found")
        }
        guard let topic else {
            throw topicID.name.map { IggyError(.topicNameNotFound, context: "topic \($0) was not found in stream \(streamID)") }
                ?? IggyError(.topicIdNotFound, context: "topic \(topicID) was not found in stream \(streamID)")
        }
        return (stream, topic)
    }

    static func endsConsumption(_ error: IggyError) -> Bool {
        switch error.code {
        case .invalidServerAddress, .invalidClientAddress, .clientShutdown: true
        default: false
        }
    }
}

extension IggyClient {
    /// A standalone consumer of `partitions`, identified by `name`. Building
    /// it never talks to the server, ``IggyConsumer/initialize()`` does.
    /// Throws ``IggyErrorCode/invalidConfiguration`` for an option out of
    /// range or partitions that are not 1 to 1000 distinct ids.
    public func consumer(
        name: String, streamID: Identifier, topicID: Identifier, partitions: [UInt32], configuration: ConsumerConfiguration = ConsumerConfiguration()
    ) throws -> IggyConsumer {
        try IggyConsumer(
            client: self, name: name, consumer: .consumer(try Identifier(named: name)), streamID: streamID, topicID: topicID, partitions: partitions,
            configuration: configuration)
    }

    /// A member of the consumer group `name`, which reads the partitions the
    /// server assigns to it. Building it never talks to the server,
    /// ``IggyConsumer/initialize()`` does. Throws what building a standalone
    /// consumer throws.
    public func consumerGroup(
        name: String, streamID: Identifier, topicID: Identifier, configuration: ConsumerConfiguration = ConsumerConfiguration()
    ) throws -> IggyConsumer {
        try IggyConsumer(
            client: self, name: name, consumer: .group(try Identifier(named: name)), streamID: streamID, topicID: topicID, partitions: nil,
            configuration: configuration)
    }
}
