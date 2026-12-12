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
