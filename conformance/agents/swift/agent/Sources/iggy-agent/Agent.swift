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

import Iggy

/// The entities and tasks of the agent. A call gives the actor up at each
/// SDK call it awaits, so a long call never delays the requests after it.
actor Agent {
    var clients: [String: IggyClient] = [:]
    var readers: [String: PartitionReader] = [:]
    var consumers: [String: IggyConsumer] = [:]
    /// The last `poll_messages` answer of each client that the orchestrator
    /// took, whose messages give the checkpoints of the position methods.
    var polls: [String: PolledMessages] = [:]
    private var tasks: [String: Task<Answer, Never>] = [:]
    /// The number of the test that runs, which each reset raises.
    private var currentTest: UInt64 = 0

    /// Answers one request. `test` is the number of the test in which the
    /// request arrived.
    func handle(_ request: Request, test: UInt64) async -> Reply {
        if request.op == "reset" {
            currentTest = test
            await reset()
            return .result(.null)
        }
        do {
            try checkCurrent(test)
        } catch {
            return Reply(error)
        }
        switch request.op {
        case "create":
            guard request.kind == "client" else {
                return .unsupported("creating a \(request.kind ?? "nameless kind") with create")
            }
            guard let entity = request.entity else {
                return .failure("create needs an entity")
            }
            return await createClient(entity, request.args, test: test)
        case "call":
            guard let entity = request.entity, let method = request.method else {
                return .failure("a call needs an entity and a method")
            }
            let answer = await call(entity, method, request.args, saveAs: request.saveAs, test: test)
            keep(answer.polled)
            return answer.reply
        case "start":
            guard let name = request.task, let entity = request.entity, let method = request.method else {
                return .failure("start needs a task, an entity and a method")
            }
            tasks[name]?.cancel()
            tasks[name] = Task {
                let began = ContinuousClock.now
                let answer = await self.call(entity, method, request.args, saveAs: nil, test: test)
                return Answer(reply: .timed(answer.reply, ContinuousClock.now - began), polled: answer.polled)
            }
            return .result(.null)
        case "await":
            guard let name = request.task, let task = tasks.removeValue(forKey: name) else {
                return .failure("no task \(request.task ?? "")")
            }
            // `tasks` no longer has the task, so a reset cancels it through
            // this request.
            let answer = await withTaskCancellationHandler {
                await task.value
            } onCancel: {
                task.cancel()
            }
            keep(answer.polled)
            return answer.reply
        case "cancel":
            guard let name = request.task, let task = tasks.removeValue(forKey: name) else {
                return .failure("no task \(request.task ?? "")")
            }
            task.cancel()
            return .result(.null)
        case "close":
            guard let entity = request.entity else {
                return .failure("close needs an entity")
            }
            do {
                try await close(entity)
            } catch {
                return Reply(error)
            }
            return .result(.null)
        default:
            return .failure("unknown op \(request.op)")
        }
    }

    /// Cancels every task and closes every entity, the readers and consumers
    /// before the clients that they read with.
    func reset() async {
        for task in tasks.values {
            task.cancel()
        }
        tasks = [:]
        polls = [:]
        for entity in Array(readers.keys) + Array(consumers.keys) + Array(clients.keys) {
            do {
                try await close(entity)
            } catch {
                log.warning("Cannot close the reader \(entity): \(error)")
            }
        }
    }

    private func createClient(_ entity: String, _ raw: JSON?, test: UInt64) async -> Reply {
        do {
            var args = try Arguments(raw)
            let transport: String = try args.required("transport")
            let address: String = try args.required("address")
            let login: Login? = try args.optional("login")
            let rack: String? = try args.optional("rack")
            try args.finish()
            guard transport == "tcp" else {
                throw Unsupported("the \(transport) transport")
            }
            let client = IggyClient(configuration: ClientConfiguration(address: address, clientRack: rack))
            do {
                try await client.connect()
                if let login {
                    _ = try await client.login(username: login.username, password: login.password)
                }
                try checkCurrent(test)
            } catch {
                await client.shutdown()
                throw error
            }
            clients[entity] = client
            return .result(.null)
        } catch {
            return Reply(error)
        }
    }

    /// Throws for a request of a test that a reset ended, and for a call that
    /// a cancel or a reset cancelled. The next test can reuse the name of an
    /// entity or a task, so a request checks this right before it looks one
    /// up or registers one, without giving up the actor. The reset does not
    /// find an entity that comes after it, so a call closes that one itself.
    func checkCurrent(_ test: UInt64) throws {
        guard test == currentTest else {
            throw Fault("a reset ended the test of this request")
        }
        try Task.checkCancellation()
    }

    /// Makes the batch of an answer the last poll of its client, while the
    /// entity still names that client. A cancel takes its task away, so no
    /// await keeps the batch of a cancelled poll, and the batch of a closed
    /// client does not reach a new client of the same name.
    private func keep(_ polled: Polled?) {
        guard let polled, clients[polled.entity] === polled.client else {
            return
        }
        polls[polled.entity] = polled.batch
    }

    /// A reader stores its pending offsets when it closes, so the close of a
    /// reader throws the error of that store.
    private func close(_ entity: String) async throws {
        if let reader = readers.removeValue(forKey: entity) {
            try await reader.close()
        }
        if let consumer = consumers.removeValue(forKey: entity) {
            await consumer.shutdown()
        }
        if let client = clients.removeValue(forKey: entity) {
            polls[entity] = nil
            await client.shutdown()
        }
    }
}

/// The answer of a call, with the batch of its poll, which the agent keeps
/// when the orchestrator takes the answer.
struct Answer: Sendable {
    let reply: Reply
    let polled: Polled?
}

/// The batch that a `poll_messages` call of a client read.
struct Polled: Sendable {
    let entity: String
    let client: IggyClient
    let batch: PolledMessages
}

/// The credentials of a client that signs in when it is created.
struct Login: ArgumentForm {
    let username: String
    let password: String

    init(argument: JSON) throws {
        var fields = try Arguments(argument)
        username = try fields.required("username")
        password = try fields.required("password")
        try fields.finish()
    }
}
