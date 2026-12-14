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

/// The conformance agent of the Swift SDK. It reads JSON requests from stdin,
/// calls the SDK and writes one JSON answer per request to stdout. It never
/// judges a result. See conformance/README.md for the protocol.
@main
struct IggyAgent {
    static func main() async {
        // Stdout carries the answers, so every log, the SDK's included, goes
        // to stderr.
        LoggingSystem.bootstrap { label in
            var handler = StreamLogHandler.standardError(label: label)
            handler.logLevel = .warning
            return handler
        }
        let output = Output()
        await output.write(Hello.line)
        let agent = Agent()
        let inFlight = InFlight()
        // Each reset starts the next test, and a request belongs to the test
        // in which it arrived.
        var test: UInt64 = 0
        for await line in standardInputLines() {
            guard let request = Request(line: line) else {
                continue
            }
            // A reset cancels every request in flight before it runs.
            if request.op == "reset" {
                await inFlight.cancelAll()
                test += 1
            }
            // Each request runs on a task of its own, so a long call never
            // delays a reset or a cancellation behind it.
            let task = Task.detached { [test] in
                let reply = await agent.handle(request, test: test)
                await output.write(reply.line(id: request.id))
                await inFlight.remove(request.id)
            }
            await inFlight.add(request.id, task)
        }
        await inFlight.cancelAll()
        // The container of the agent stops only when this process exits, so
        // the closing of the entities gets a few seconds and no more.
        Task.detached {
            await agent.reset()
            exit(0)
        }
        try? await Task.sleep(for: .seconds(5))
        exit(0)
    }

    /// The requests that run, which a reset cancels before it runs. A request
    /// that ends before it is added stays until the next reset, which only
    /// cancels it again.
    actor InFlight {
        private var running: [UInt64: Task<Void, Never>] = [:]

        func add(_ id: UInt64, _ task: Task<Void, Never>) {
            running[id] = task
        }

        func remove(_ id: UInt64) {
            running[id] = nil
        }

        func cancelAll() {
            for task in running.values {
                task.cancel()
            }
            running = [:]
        }
    }

    /// The lines of stdin. A thread of its own reads them, so a blocking read
    /// never holds a thread of the concurrency pool.
    private static func standardInputLines() -> AsyncStream<String> {
        let (lines, continuation) = AsyncStream.makeStream(of: String.self)
        Thread.detachNewThread {
            while let line = readLine() {
                continuation.yield(line)
            }
            continuation.finish()
        }
        return lines
    }
}
