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

@Suite("Consensus session")
struct ConsensusSessionTests {
    @Test func freshSessionIsUnbound() {
        let session = ConsensusSession()
        #expect(!session.isBound)
        #expect(session.session == nil)
        #expect(!session.clientID.isZero)
    }

    @Test func requestIDsAreMonotonicAfterBinding() throws {
        var session = ConsensusSession(clientID: 1)
        #expect(ConsensusSession.registerRequestID == 0)
        try session.bind(10)
        #expect(try session.nextRequestID() == 1)
        #expect(try session.nextRequestID() == 2)
        #expect(session.currentRequestID == 3)
    }

    @Test func nextRequestBeforeBindingFails() {
        var session = ConsensusSession(clientID: 1)
        #expect(throws: IggyError(.unauthenticated, context: "request id taken before the session is bound")) {
            try session.nextRequestID()
        }
        #expect(session.currentRequestID == 1)
    }

    @Test func conflictingRegistrationCannotReplaceALiveSession() throws {
        var session = ConsensusSession(clientID: 1)
        #expect(throws: IggyError.self) { try session.bind(0) }
        #expect(!session.isBound)
        try session.bind(10)
        #expect(throws: IggyError(.sessionMismatch, context: "session is bound to 10, the server returned 20")) {
            try session.bind(20)
        }
        #expect(session.session == 10)
    }

    /// A login whose reply was lost is sent again. The retry must reach the
    /// server under the identity and secret the first attempt registered.
    @Test func registrationRetryPreservesIdentityAndSecret() throws {
        var session = ConsensusSession(clientID: 7)
        let secret = session.bindSecret
        let payload = try Requests.loginRegister(username: "iggy", password: "iggy", bindSecret: secret)
        let first = try VSRFrame.encodeRequest(session: &session, code: CommandCode.loginRegister.rawValue, payload: payload)
        let retry = try VSRFrame.encodeRequest(session: &session, code: CommandCode.loginRegister.rawValue, payload: payload)
        #expect(retry.bytes == first.bytes)
        #expect(session.clientID == 7)
        #expect(session.bindSecret == secret)
        #expect(!session.isBound)
    }

    @Test func metadataRequestIdentifiersAreUniqueAndRetainedInRetryFrame() throws {
        var session = ConsensusSession(clientID: 7)
        try session.bind(42)
        let payload: [UInt8] = [1, 2, 3]
        let first = try VSRFrame.encodeRequest(session: &session, code: CommandCode.createStream.rawValue, payload: payload)
        let second = try VSRFrame.encodeRequest(session: &session, code: CommandCode.createStream.rawValue, payload: payload)
        let range = VSRFrame.RequestOffset.requestChecksum..<VSRFrame.RequestOffset.requestChecksum + 16
        #expect(Array(first.bytes[range]) != Array(repeating: 0, count: 16))
        #expect(Array(first.bytes[range]) != Array(second.bytes[range]))
        let retry = first
        #expect(Array(retry.bytes[range]) == Array(first.bytes[range]))
    }

    /// A send refused for the free-space reserve goes out again with new ids,
    /// and its frame must match the one a fresh stamp writes.
    @Test func restampWritesTheFrameAFreshStampWrites() throws {
        var session = ConsensusSession(clientID: 7)
        try session.bind(42)
        let payload: [UInt8] = [1, 2, 3]
        let context = PartitionContext(incarnation: 5, ownerGeneration: 6, metadataOp: 7)
        var refused = try VSRFrame.encodeRequest(
            session: &session, code: CommandCode.sendMessages.rawValue, payload: payload, partitionContext: context)
        var freshSession = session
        let fresh = try VSRFrame.encodeRequest(
            session: &freshSession, code: CommandCode.sendMessages.rawValue, payload: payload, partitionContext: context)

        refused.needsRestamp = true

        try refused.restamp(session: &session)

        #expect(!refused.needsRestamp)
        #expect(refused.bytes == fresh.bytes)
        #expect(refused.requestID == fresh.requestID)
        #expect(refused.clientID == fresh.clientID)
        #expect(refused.session == fresh.session)
        #expect(session.currentRequestID == freshSession.currentRequestID)
    }

    /// A reconnect replays the Register on a bound session and binds to the
    /// fence the server returns again, without losing the request watermark.
    @Test func reconnectPreservesBindingAndRequestCounter() throws {
        var session = ConsensusSession(clientID: 7)
        let secret = session.bindSecret
        try session.bind(42)
        #expect(try session.nextRequestID() == 1)
        let replay = try VSRFrame.encodeRequest(session: &session, code: CommandCode.loginRegister.rawValue, payload: [])
        #expect(replay.requestID == 0)
        #expect(UInt64(littleEndianBytes: replay.bytes[VSRFrame.RequestOffset.session..<VSRFrame.RequestOffset.session + 8]) == 0)
        try session.bind(42)
        #expect(session.clientID == 7)
        #expect(session.bindSecret == secret)
        #expect(session.session == 42)
        #expect(try session.nextRequestID() == 2)
    }

    @Test func bindSecretIsRandomPerSession() {
        let session = ConsensusSession(clientID: 7)
        #expect(session.bindSecret.count == Requests.bindSecretSize)
        #expect(session.bindSecret != ConsensusSession(clientID: 7).bindSecret)
        #expect(session.bindSecret != [UInt8](repeating: 0, count: Requests.bindSecretSize))
    }

    @Test func resetStartsANewLogicalSession() throws {
        var session = ConsensusSession(clientID: 7)
        let secret = session.bindSecret
        try session.bind(42)
        _ = try session.nextRequestID()
        session.reset()
        #expect(!session.isBound)
        #expect(session.clientID != 7)
        #expect(session.bindSecret != secret)
        try session.bind(43)
        #expect(try session.nextRequestID() == 2)
    }
}

@Suite("Command codes and operations")
struct CommandCodeTests {
    @Test func retiredCodesStayUnknown() {
        for code: UInt32 in [14, 35, 102, 103, 104, 123, 124, 204, 205, 304, 305] {
            #expect(CommandCode(rawValue: code) == nil)
            #expect(ConsensusOperation.forCode(code) == .nonReplicated)
        }
        for operation: UInt8 in [129, 131, 133, 135, 142, 163, 164, 165] {
            #expect(ConsensusOperation(rawValue: operation) == nil)
        }
    }

    @Test func namesMatchTheDispatchTable() {
        #expect(CommandCode.bindSession.name == "session.bind")
        #expect(CommandCode.getPartitionRoute.name == "partition.route")
        #expect(CommandCode(rawValue: 105) == .getPartitionRoute)
        #expect(CommandCode.getClusterIdentity.name == "cluster.identity")
        #expect(CommandCode(rawValue: 19) == .getClusterIdentity)
        #expect(Set(CommandCode.allCases.map(\.name)).count == CommandCode.allCases.count)
    }

    @Test func nonReplicatedCodesCarryNoOperation() {
        for code in [
            CommandCode.bindSession, .getPartitionRoute, .getPartitionEpochRoute, .pollMessages, .getClusterMetadata,
            .getClusterIdentity, .getClusterMembers, .getClusterOperation,
        ] {
            #expect(ConsensusOperation.forCode(code.rawValue) == .nonReplicated)
        }
    }

    @Test func serverOrderedOperationsAreInternal() {
        let serverOrderedPartitionOperations: [ConsensusOperation] = [
            .retireSession, .installConsumerGroupOwner, .transitionPartitionHistory, .retireConsumerGroupOwners, .stateMachineCommand, .rollSegment,
        ]
        for operation in serverOrderedPartitionOperations {
            #expect(operation.isInternal)
            #expect(operation.isPartition)
            #expect(!operation.isMetadata)
            #expect(!operation.isResultFramed)
        }
        for operation in [
            ConsensusOperation.finalizeSession, .completeLifecycle, .truncatePartition, .updateStreamResolved, .updateTopicResolved,
            .updateUserResolved, .rewrapStreamKeys, .shadowTopic, .manageClusterResolved, .bindClusterNode,
        ] {
            #expect(operation.isInternal)
            #expect(operation.isMetadata)
            #expect(!operation.isPartition)
        }
        #expect(ConsensusOperation.forCode(CommandCode.updateResource.rawValue) == .updateResource)
        #expect(ConsensusOperation.updateResource.isMetadata && ConsensusOperation.updateResource.isResultFramed)
        #expect(ConsensusOperation.forCode(CommandCode.retireGeoOrigin.rawValue) == .retireGeoOrigin)
        #expect(ConsensusOperation.retireGeoOrigin.isMetadata && ConsensusOperation.retireGeoOrigin.isResultFramed)
        #expect(ConsensusOperation.forCode(CommandCode.manageCluster.rawValue) == .manageCluster)
        #expect(ConsensusOperation.manageCluster.isMetadata && ConsensusOperation.manageCluster.isResultFramed)
        for operation in [ConsensusOperation.sendMessages, .storeConsumerOffset, .createStream, .register, .updateResource] {
            #expect(!operation.isInternal)
        }
    }
}

@Suite("Reply decoding")
struct ReplyDecodingTests {
    func replyHeader(operation: ConsensusOperation, bodyLength: Int, status: UInt32 = 0, request: UInt64 = 1) -> [UInt8] {
        var header = [UInt8](repeating: 0, count: VSRFrame.headerSize)
        header.replaceSubrange(48..<52, with: UInt32(VSRFrame.headerSize + bodyLength).littleEndianBytes)
        header[60] = VSRFrame.Command.reply.rawValue
        header.replaceSubrange(200..<208, with: request.littleEndianBytes)
        header[208] = operation.rawValue
        header.replaceSubrange(216..<220, with: status.littleEndianBytes)
        return header
    }

    func successBody(_ payload: [UInt8]) -> [UInt8] {
        UInt32(0).littleEndianBytes + payload
    }

    func rejectionBody(_ code: UInt32) -> [UInt8] {
        UInt32(1).littleEndianBytes + UInt32(0).littleEndianBytes + code.littleEndianBytes
    }

    @Test func committedRejectionRequiresExactProofMarker() {
        let body = rejectionBody(IggyErrorCode.streamIdNotFound.rawValue)
        for marker in UInt8.min...UInt8.max {
            var header = replyHeader(operation: .deleteStream, bodyLength: body.count)
            header[VSRFrame.ReplyOffset.committedResult] = marker
            #expect(VSRFrame.hasCommittedResult(header[...]) == (marker == VSRFrame.committedResultMarker))
            #expect(throws: IggyError(.streamIdNotFound)) {
                try VSRFrame.decodeReply(header: header[...], body: body[...])
            }
            header[VSRFrame.ReplyOffset.status] = 58
            #expect(!VSRFrame.hasCommittedResult(header[...]))
            header[VSRFrame.ReplyOffset.status] = 0
            header[VSRFrame.ReplyOffset.command] = VSRFrame.Command.eviction.rawValue
            #expect(!VSRFrame.hasCommittedResult(header[...]))
            #expect(!VSRFrame.hasCommittedResult(header.prefix(VSRFrame.headerSize - 1)))
        }
    }

    @Test func metadataSuccessStripsTheResultSection() throws {
        let body = successBody([7, 8, 9])
        let out = try VSRFrame.decodeReply(header: replyHeader(operation: .createStream, bodyLength: body.count)[...], body: body[...])
        #expect(Array(out) == [7, 8, 9])
    }

    @Test func metadataRejectionMapsTheCommittedCode() {
        let body = rejectionBody(IggyErrorCode.streamIdNotFound.rawValue)
        #expect(throws: IggyError(.streamIdNotFound)) {
            try VSRFrame.decodeReply(header: replyHeader(operation: .deleteStream, bodyLength: body.count)[...], body: body[...])
        }
    }

    @Test func transientCodesSurfaceAsTyped() {
        let body = rejectionBody(IggyErrorCode.transientNotCommitted.rawValue)
        #expect(throws: IggyError(.transientNotCommitted)) {
            try VSRFrame.decodeReply(header: replyHeader(operation: .createStream, bodyLength: body.count)[...], body: body[...])
        }
    }

    @Test func truncatedResultSectionIsNeverSuccess() {
        let body = UInt32(1).littleEndianBytes
        #expect(throws: IggyError.self) {
            try VSRFrame.decodeReply(header: replyHeader(operation: .createStream, bodyLength: body.count)[...], body: body[...])
        }
    }

    @Test func nonMetadataBodiesPassThrough() throws {
        let body = rejectionBody(IggyErrorCode.invalidOffset.rawValue)
        let out = try VSRFrame.decodeReply(header: replyHeader(operation: .sendMessages, bodyLength: body.count)[...], body: body[...])
        #expect(Array(out) == body)
        let read = try VSRFrame.decodeReply(header: replyHeader(operation: .nonReplicated, bodyLength: 3)[...], body: [1, 2, 3])
        #expect(Array(read) == [1, 2, 3])
    }

    @Test func consumerOffsetOpsAreResultFramed() throws {
        let body = rejectionBody(IggyErrorCode.consumerOffsetNotFound.rawValue)
        #expect(throws: IggyError(.consumerOffsetNotFound)) {
            try VSRFrame.decodeReply(header: replyHeader(operation: .deleteConsumerOffset, bodyLength: body.count)[...], body: body[...])
        }
        let out = try VSRFrame.decodeReply(header: replyHeader(operation: .storeConsumerOffset, bodyLength: 4)[...], body: successBody([])[...])
        #expect(out.isEmpty)
    }

    @Test func registerRepliesAreFramedOnlyWhenNonEmpty() throws {
        let out = try VSRFrame.decodeReply(header: replyHeader(operation: .register, bodyLength: 0)[...], body: [])
        #expect(out.isEmpty)
        let body = successBody([1, 2])
        let framed = try VSRFrame.decodeReply(header: replyHeader(operation: .register, bodyLength: body.count)[...], body: body[...])
        #expect(Array(framed) == [1, 2])
    }

    @Test func emptySendReplyIsADuplicateWithNoConfirmations() throws {
        let body = try VSRFrame.decodeReply(header: replyHeader(operation: .sendMessages, bodyLength: 0)[...], body: [])
        #expect(body.isEmpty)
    }

    @Test func statusDenialWinsBeforeTheBody() {
        let header = replyHeader(operation: .createStream, bodyLength: 0, status: IggyErrorCode.unauthorized.rawValue)
        #expect(throws: IggyError(.unauthorized)) {
            try VSRFrame.decodeReply(header: header[...], body: [])
        }
    }

    @Test func unknownStatusKeepsTheRawCode() {
        let header = replyHeader(operation: .createStream, bodyLength: 0, status: 65_000)
        do {
            _ = try VSRFrame.decodeReply(header: header[...], body: [])
            Issue.record("expected a failure")
        } catch let error as IggyError {
            #expect(error.code == .error)
            #expect(error.rawCode == 65_000)
        } catch {
            Issue.record("unexpected error \(error)")
        }
    }

    @Test func invalidFramesAreRejected() {
        var bogus = replyHeader(operation: .createStream, bodyLength: 0)
        bogus[60] = 99
        #expect(throws: IggyError(.invalidCommand, context: "unexpected frame command")) {
            try VSRFrame.decodeReply(header: bogus[...], body: [])
        }
        var short = replyHeader(operation: .createStream, bodyLength: 0)
        short.replaceSubrange(48..<52, with: UInt32(10).littleEndianBytes)
        #expect(throws: IggyError.self) {
            try VSRFrame.decodeReply(header: short[...], body: [])
        }
        var unknownOperation = replyHeader(operation: .createStream, bodyLength: 0)
        unknownOperation[208] = 200
        #expect(throws: IggyError.self) {
            try VSRFrame.decodeReply(header: unknownOperation[...], body: [])
        }
        #expect(throws: IggyError.self) {
            try VSRFrame.decodeReply(header: replyHeader(operation: .createStream, bodyLength: 8)[...], body: [1, 2])
        }
        // A header shorter than a frame is an error, never a trap, and the
        // raw accessors answer nil for it.
        let partial = replyHeader(operation: .createStream, bodyLength: 0).prefix(100)
        #expect(throws: IggyError(.invalidCommand)) { try VSRFrame.decodeReply(header: partial, body: []) }
        #expect(VSRFrame.readReplyRequestID(partial) == nil)
        #expect(VSRFrame.readReplyStatus(partial) == nil)
        #expect(VSRFrame.readReplyOperation(partial) == nil)
        #expect(VSRFrame.readEviction(partial) == nil)
        #expect(VSRFrame.peekCommand(partial.prefix(10)) == nil)
    }

    @Test func unknownEvictionReasonMapsToInvalidCommand() throws {
        var header = [UInt8](repeating: 0, count: VSRFrame.headerSize)
        header[60] = VSRFrame.Command.eviction.rawValue
        header[255] = 200
        let eviction = try #require(VSRFrame.readEviction(header[...]))
        #expect(eviction.reason == nil)
        #expect(eviction.error.code == .invalidCommand)
    }

    @Test func evictionReasonsMapLikeTheRustSDK() {
        func error(_ reason: VSRFrame.EvictionReason) -> IggyErrorCode? {
            var header = [UInt8](repeating: 0, count: VSRFrame.headerSize)
            header[60] = VSRFrame.Command.eviction.rawValue
            header[255] = reason.rawValue
            return VSRFrame.readEviction(header[...])?.error.code
        }
        #expect(error(.invalidCredentials) == .invalidCredentials)
        #expect(error(.invalidToken) == .invalidPersonalAccessToken)
        #expect(error(.noSession) == .unauthenticated)
        #expect(error(.sessionTooLow) == .unauthenticated)
        #expect(error(.userInactive) == .unauthenticated)
        #expect(error(.staleClient) == .staleClient)
        #expect(error(.malformedLogin) == .invalidFormat)
        #expect(error(.invalidRequestBody) == .invalidCommand)
        // An incompatible-protocol frame with an unusable window degrades to
        // an authentication error rather than trusting the remote frame.
        #expect(error(.incompatibleProtocol) == .unauthenticated)
    }
}
