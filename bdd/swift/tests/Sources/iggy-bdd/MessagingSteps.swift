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

/// The background every feature shares.
enum CommonSteps {
    static func register(into registry: inout StepRegistry) {
        registry.step("I have a running Iggy server") { world, _ in
            world.serverAddress = try Environment.serverAddress()
        }
        registry.step("I am authenticated as the root user") { world, _ in
            guard let address = world.serverAddress else {
                throw StepFailure("the server address was not read; the background is out of order")
            }
            let client = try await world.connect(to: address)
            try await client.ping()
            let root = try Environment.rootCredentials()
            _ = try await client.login(username: root.username, password: root.password)
        }
    }
}

/// `raw_command.feature`.
enum RawCommandSteps {
    static func register(into registry: inout StepRegistry) {
        registry.step("I send a raw command with code (\\d+) and an empty payload") { world, groups in
            let client = try world.requireClient()
            let code: UInt32 = try number(groups[0])
            await world.captureReply { try await client.sendRawRequest(code: code, payload: []) }
        }
        registry.step("I send a raw command with code (\\d+) and an empty payload to replica (\\d+)") { world, groups in
            let client = try world.requireClient()
            let code: UInt32 = try number(groups[0])
            let replica: UInt8 = try number(groups[1])
            await world.captureReply { try await client.sendRawRequest(code: code, payload: [], replica: replica) }
        }
        registry.step("the raw command should succeed with an empty response") { world, _ in
            try check(world.lastError == nil, "the raw command failed: \(world.lastError.map { "\($0)" } ?? "")")
            try check(world.lastRawResponse?.isEmpty == true, "expected an empty response, got \(world.lastRawResponse?.count ?? 0) bytes")
        }
        registry.step("the raw command should succeed with a non-empty response") { world, _ in
            try check(world.lastError == nil, "the raw command failed: \(world.lastError.map { "\($0)" } ?? "")")
            try check(world.lastRawResponse?.isEmpty == false, "expected a non-empty response")
        }
        registry.step("the raw command should fail with an invalid command error") { world, _ in
            try world.expectFailure(.invalidCommand)
        }
        registry.step("the raw command should fail with an invalid identifier error") { world, _ in
            try world.expectFailure(.invalidIdentifier)
        }
    }
}

extension World {
    /// Runs a call whose failure a later step checks.
    func capture(_ call: () async throws -> Void) async {
        lastError = nil
        do {
            try await call()
        } catch {
            lastError = error
        }
    }

    /// Runs a raw request whose reply or failure a later step checks.
    func captureReply(_ call: () async throws -> [UInt8]) async {
        lastRawResponse = nil
        await capture { lastRawResponse = try await call() }
    }

    func expectFailure(_ code: IggyErrorCode) throws {
        guard let error = lastError as? IggyError else {
            throw StepFailure("expected \(code.name), got \(lastError.map { "\($0)" } ?? "success")")
        }
        try check(error.code == code, "expected \(code.name), got \(error)")
    }
}
