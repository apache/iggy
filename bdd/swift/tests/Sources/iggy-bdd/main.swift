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

// Runs the shared deferred polling scenarios with the Swift SDK. `BDD_FEATURE`
// is empty, `all` or `deferred_polling`. `BDD_SCENARIOS_DIR` points at the
// feature files and defaults to the repository's bdd/scenarios.
let feature = "deferred_polling"
let selected = ProcessInfo.processInfo.environment["BDD_FEATURE"].flatMap { $0.isEmpty || $0 == "all" ? nil : $0 }
guard selected == nil || selected == feature else {
    print("unknown BDD_FEATURE=\(selected ?? ""), supported: \(feature)")
    exit(2)
}

let scenariosDirectory: URL
if let configured = ProcessInfo.processInfo.environment["BDD_SCENARIOS_DIR"], !configured.isEmpty {
    scenariosDirectory = URL(fileURLWithPath: configured)
} else {
    scenariosDirectory = URL(fileURLWithPath: #filePath)
        .deletingLastPathComponent()  // main.swift
        .deletingLastPathComponent()  // iggy-bdd
        .deletingLastPathComponent()  // Sources
        .deletingLastPathComponent()  // tests
        .deletingLastPathComponent()  // swift
        .appendingPathComponent("scenarios")
}

let path = scenariosDirectory.appendingPathComponent("\(feature).feature")
let parsed: Feature
do {
    parsed = try GherkinParser.parse(try String(contentsOf: path, encoding: .utf8))
} catch {
    print("cannot load \(path.path): \(error)")
    exit(2)
}
var registry = StepRegistry()
CommonSteps.register(into: &registry)
DeferredPollingSteps.register(into: &registry)
let result = await Runner(registry: registry).run(parsed)
print("")
print("\(result.passed + result.failed) scenarios (\(result.passed) passed, \(result.failed) failed)")
exit(result.failed == 0 ? 0 : 1)
