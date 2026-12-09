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
import Iggy

/// The stream and topic steps that `metadata_changes.feature` uses, and the
/// helpers its steps share.
enum ResourceOptionsSteps {
    /// Option keys no read may ever return.
    static let hiddenKeys = ["encryption_key", "encryption_key_wrapped", "critical_keys"]

    static func register(into registry: inout StepRegistry) {
        registerStreams(into: &registry)
        registerTopics(into: &registry)
    }

    private static func registerStreams(into registry: inout StepRegistry) {
        let keyed: StepHandler = { world, groups in
            let key = Data(repeating: try number(groups[1], as: UInt8.self), count: EncryptionKey.length)
            try await createStream(world, name: groups[0], options: StreamCreateOptions(encryptionKey: key))
            world.streamKey = key
        }
        let keyless: StepHandler = { world, groups in
            world.streamKey = nil
            try await createStream(world, name: groups[0], options: StreamCreateOptions())
        }
        registry.step("I create a stream named \"([^\"]+)\" with an encryption key of 32 bytes valued (\\d+)", keyed)
        registry.step("I create a stream named \"([^\"]+)\" without an encryption key", keyless)
        registry.step("I rename the stream to \"([^\"]+)\"") { world, groups in
            try await world.requireClient().updateStream(try world.requireStream(), options: StreamUpdateOptions(name: groups[0]))
        }
    }

    private static func registerTopics(into registry: inout StepRegistry) {
        registry.step("I create a topic named \"([^\"]+)\" with (\\d+) partitions? in the stream") { world, groups in
            let options = TopicCreateOptions(partitionsCount: try number(groups[1]), messageExpiry: .never)
            world.lastTopicID = try await world.requireClient().createTopic(streamID: try world.requireStream(), name: groups[0], options: options).id
        }
    }

    static func createStream(_ world: World, name: String, options: StreamCreateOptions) async throws {
        let stream = try await world.requireClient().createStream(name: name, options: options)
        world.lastStreamID = stream.id
        world.lastStreamName = name
        world.createdStreams.append(stream.id)
    }

    static func createUser(_ world: World, username: String, password: String, permissions: Permissions?) async throws {
        let user = try await world.requireClient().createUser(username: username, password: password, permissions: permissions)
        world.userID = user.id
        world.createdUsers.append(user.id)
    }

    static func streamKey(_ world: World) throws -> Data {
        guard let key = world.streamKey else {
            throw StepFailure("the scenario created no keyed stream")
        }
        return key
    }

    /// Fails when `options` returns a hidden key or carries `key` raw, in
    /// base64 or in hex.
    static func checkNoKeyMaterial(_ options: ResourceOptions, key: Data?, label: String) throws {
        for hidden in hiddenKeys {
            try check(options[hidden] == nil, "\(label) returns \(hidden)")
        }
        guard let key else {
            return
        }
        let spellings = [Array(key), Array(key.base64EncodedString().utf8), Array(key.map { String(format: "%02x", $0) }.joined().utf8)]
        for (name, option) in options {
            for spelling in spellings {
                try check(!contains(option.value.bytes, spelling), "\(label) option \(name) carries the stream key")
            }
        }
    }

    private static func contains(_ bytes: [UInt8], _ needle: [UInt8]) -> Bool {
        guard bytes.count >= needle.count else {
            return false
        }
        return (0...(bytes.count - needle.count)).contains { start in bytes[start..<(start + needle.count)].elementsEqual(needle) }
    }
}
