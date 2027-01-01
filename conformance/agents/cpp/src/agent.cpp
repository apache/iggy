/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "agent.hpp"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <thread>
#include <vector>

#include "args.hpp"
#include "canonical.hpp"

namespace agent {

namespace {

std::string Field(const Json &request, const char *name) {
    const auto field = request.find(name);
    return field != request.end() && field->is_string() ? field->get<std::string>() : std::string();
}

const Json &ArgsOf(const Json &request) {
    static const Json kNoArgs;
    const auto args = request.find("args");
    return args == request.end() ? kNoArgs : *args;
}

// Closes one part of an entity. A failed close still lets the other parts close.
template <typename Close>
void CloseQuietly(const std::string &entity, Close &&close) {
    try {
        Sdk(std::forward<Close>(close));
    } catch (const SdkFailure &failure) {
        std::cerr << "cannot close " << entity << ": " << failure.what() << '\n';
    }
}

void CloseEntity(const std::string &name, const ClientEntity &client) {
    CloseQuietly(name, [&](ffi::ErrorInfo &info) { client.Handle().shutdown(info); });
}

void CloseEntity(const std::string &name, const ReaderEntity &reader) {
    CloseQuietly(name, [&](ffi::ErrorInfo &info) { reader.handle->close(info); });
}

void CloseEntity(const std::string &name, const ConsumerEntity &consumer) {
    CloseQuietly(name, [&](ffi::ErrorInfo &info) { consumer.handle->close(info); });
}

}  // namespace

Reply Reply::Error(const SdkError &error) {
    Json value = {{"code", error.code}, {"message", error.message}};
    if (error.operation_id) {
        value["operation_id"] = std::to_string(*error.operation_id);
    }
    if (error.partition_id) {
        value["partition_id"] = *error.partition_id;
    }
    return Reply("error", std::move(value));
}

Reply Answer(const std::function<Json()> &call) {
    try {
        return Reply::Result(call());
    } catch (const SdkFailure &failure) {
        return Reply::Error(failure.Error());
    } catch (const Unsupported &unsupported) {
        return Reply::NotSupported(unsupported.what());
    } catch (const std::exception &failure) {
        return Reply::Failure(failure.what());
    }
}

SdkError ToSdkError(const ffi::ErrorInfo &info, const char *message) {
    SdkError error;
    error.code    = info.code;
    error.message = message;
    if (info.has_operation_id) {
        error.operation_id = info.operation_id;
    }
    if (info.has_blocked_partition_id) {
        error.partition_id = info.blocked_partition_id;
    }
    return error;
}

void TaskStop::Cancel() {
    const std::lock_guard<std::mutex> lock(mutex_);
    cancelled_.store(true);
    if (poll_ != nullptr) {
        // Signals cancellation; for committing binary polls it sends a server cancel frame and
        // waits up to 2 s for the server's definitive reply (preserving any already-committed batch).
        poll_->cancel();
    }
}

void Cancellation::ThrowIfRequested() const {
    if (Requested()) {
        throw AgentFailure("the call was cancelled");
    }
}

std::unique_lock<std::mutex> Cancellation::Lock() const {
    return task_ ? std::unique_lock<std::mutex>(task_->mutex_) : std::unique_lock<std::mutex>();
}

rust::Box<ffi::PolledBatch> Cancellation::Poll(const std::function<rust::Box<ffi::PendingPoll>()> &start) const {
    const auto poll = StartPoll(start);
    struct Forget {
        const Cancellation &cancellation;
        ~Forget() { cancellation.ForgetPoll(); }
    } const forget{*this};
    const auto wait = [&] {
        try {
            return Sdk([&](ffi::ErrorInfo &info) { return poll->wait(kWaitSliceMicros, info); });
        } catch (const SdkFailure &) {
            // A confirmed cancel or aborted poll fails wait(); recheck Requested() to report cancellation.
            ThrowIfRequested();
            throw;
        }
    };
    for (;;) {
        auto batch = wait();
        if (batch->is_present()) {
            return batch;
        }
        if (Requested()) {
            // Signals cancellation (sending a server cancel frame for a parked binary committing poll).
            poll->cancel();
            throw AgentFailure("the call was cancelled");
        }
    }
}

rust::Box<ffi::PendingPoll> Cancellation::StartPoll(const std::function<rust::Box<ffi::PendingPoll>()> &start) const {
    const auto lock = Lock();
    ThrowIfRequested();
    auto poll = start();
    if (task_) {
        task_->poll_ = &*poll;
    }
    return poll;
}

void Cancellation::ForgetPoll() const {
    if (task_) {
        const auto lock = Lock();
        task_->poll_    = nullptr;
    }
}

Json Reads::Next(const std::function<Json()> &read, const Cancellation &cancelled) {
    std::unique_lock<std::timed_mutex> turn(turn_, std::defer_lock);
    while (!turn.try_lock_for(std::chrono::microseconds(kWaitSliceMicros))) {
        cancelled.ThrowIfRequested();
    }
    for (;;) {
        auto value = cancelled.RunRead(read);
        if (!value.is_null()) {
            return value;
        }
    }
}

void LastPoll::Keep(rust::Box<ffi::PolledBatch> polled) {
    const std::lock_guard<std::mutex> lock(mutex_);
    polled_.emplace(std::move(polled));
}

std::optional<rust::Box<ffi::Checkpoint>> LastPoll::CheckpointAt(std::uint32_t message) const {
    const std::lock_guard<std::mutex> lock(mutex_);
    if (!polled_ || message >= (*polled_)->len()) {
        return std::nullopt;
    }
    return (*polled_)->checkpoint_at(message);
}

void Threads::Spawn(std::function<void()> work) {
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        ++running_;
    }
    std::thread([this, work = std::move(work)] {
        work();
        const std::lock_guard<std::mutex> lock(mutex_);
        if (--running_ == 0) {
            idle_.notify_all();
        }
    }).detach();
}

void Threads::Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    idle_.wait(lock, [this] { return running_ == 0; });
}

Reply Agent::Handle(const Json &request, const Scope &scope) {
    const auto op = Field(request, "op");
    if (op == "create") {
        return Answer([&] { return CreateClient(request, scope); });
    }
    if (op == "call") {
        return Answer([&] {
            return Call(Field(request, "entity"), Field(request, "method"), ArgsOf(request), Field(request, "save_as"),
                        Cancellation(scope));
        });
    }
    if (op == "start") {
        return Start(request, scope);
    }
    if (op == "await") {
        auto task = TakeTask(Field(request, "task"), scope);
        if (!task) {
            return Reply::Failure("no task " + Field(request, "task"));
        }
        // Answer() turns every exception of the call into an answer, so the task always sets one.
        return task->answer.get();
    }
    if (op == "cancel") {
        const auto task = TakeTask(Field(request, "task"), scope);
        if (!task) {
            return Reply::Failure("no task " + Field(request, "task"));
        }
        task->stop->Cancel();
        return Reply::Result(nullptr);
    }
    if (op == "close") {
        Close(Field(request, "entity"), scope);
        return Reply::Result(nullptr);
    }
    if (op == "reset") {
        Reset();
        return Reply::Result(nullptr);
    }
    return Reply::Failure("unknown op " + op);
}

Json Agent::CreateClient(const Json &request, const Scope &scope) {
    const auto kind = Field(request, "kind");
    if (kind != "client") {
        throw Unsupported("creating a " + kind + " with create");
    }
    Args args(ArgsOf(request));
    const auto transport = Text(args.Required("transport"), "transport");
    const auto address   = Text(args.Required("address"), "address");
    const auto *login    = args.Optional("login");
    const auto *rack     = args.Optional("rack");
    args.Finish();
    if (transport != "tcp") {
        throw Unsupported("the " + transport + " transport");
    }
    std::string username;
    std::string password;
    if (login != nullptr) {
        Args credentials(*login);
        username = Text(credentials.Required("username"), "username");
        password = Text(credentials.Required("password"), "password");
        credentials.Finish();
    }

    ffi::IggyClientConfig config{};
    config.server_address  = address;
    config.auto_login_kind = ffi::AutoLoginKind::Disabled;
    if (rack != nullptr) {
        config.client_rack = Text(*rack, "rack");
    }
    const auto client =
        std::make_shared<ClientEntity>(Sdk([&](ffi::ErrorInfo &) { return ffi::new_connection(std::move(config)); }));
    Sdk([&](ffi::ErrorInfo &info) { client->Handle().connect(info); });
    if (login != nullptr) {
        Sdk([&](ffi::ErrorInfo &info) { return client->Handle().login_user(username, password, info); });
    }
    Keep(clients_, Field(request, "entity"), client, Cancellation(scope));
    return nullptr;
}

Json Agent::Call(const std::string &entity,
                 const std::string &method,
                 const Json &args,
                 const std::string &save_as,
                 const Cancellation &cancelled) {
    std::shared_ptr<ClientEntity> client;
    std::shared_ptr<ReaderEntity> reader;
    std::shared_ptr<ConsumerEntity> consumer;
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        cancelled.ThrowIfRequested();
        if (const auto found = clients_.find(entity); found != clients_.end()) {
            client = found->second;
        }
        if (const auto found = readers_.find(entity); found != readers_.end()) {
            reader = found->second;
        }
        if (const auto found = consumers_.find(entity); found != consumers_.end()) {
            consumer = found->second;
        }
    }
    if (client) {
        return WireForm(
            CallClient(ClientCall{*this, client->Handle(), client->Polled(), save_as, cancelled}, method, args),
            method);
    }
    if (!reader && !consumer) {
        throw AgentFailure("no entity " + entity);
    }
    if (method != "next") {
        throw AgentFailure(method + " is not a method of a reader or a consumer");
    }
    return WireForm(reader ? NextBatch(*reader, args, cancelled) : NextMessage(*consumer, args, cancelled), method);
}

Reply Agent::Start(const Json &request, const Scope &scope) {
    const auto name = Field(request, "task");
    auto stop       = std::make_shared<TaskStop>();
    auto answer     = std::make_shared<std::promise<Reply>>();
    std::optional<Task> previous;
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        if (scope->load()) {
            return Reply::Failure("the call was cancelled");
        }
        if (const auto found = tasks_.find(name); found != tasks_.end()) {
            previous = std::move(found->second);
        }
        tasks_.insert_or_assign(name, Task{stop, answer->get_future()});
        started_.erase(std::remove_if(started_.begin(), started_.end(),
                                      [](const std::weak_ptr<TaskStop> &started) { return started.expired(); }),
                       started_.end());
        started_.push_back(stop);
    }
    if (previous) {
        previous->stop->Cancel();
    }
    threads_.Spawn([this, scope, stop, answer, entity = Field(request, "entity"), method = Field(request, "method"),
                    args = ArgsOf(request)] {
        const auto started = std::chrono::steady_clock::now();
        auto reply         = Answer([&] { return Call(entity, method, args, "", Cancellation(scope, stop)); });
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
        answer->set_value(reply.Timed(static_cast<std::uint64_t>(elapsed.count())));
    });
    return Reply::Result(nullptr);
}

Scope Agent::CurrentScope() {
    const std::lock_guard<std::mutex> lock(mutex_);
    return scope_;
}

void Agent::CancelCalls() {
    const std::lock_guard<std::mutex> lock(mutex_);
    scope_->store(true);
    scope_ = std::make_shared<std::atomic<bool>>(false);
}

std::optional<Agent::Task> Agent::TakeTask(const std::string &name, const Scope &scope) {
    const std::lock_guard<std::mutex> lock(mutex_);
    const auto found = tasks_.find(name);
    if (scope->load() || found == tasks_.end()) {
        return std::nullopt;
    }
    auto task = std::move(found->second);
    tasks_.erase(found);
    return task;
}

template <typename Entity>
void Agent::Keep(Entities<Entity> &entities,
                 const std::string &name,
                 std::shared_ptr<Entity> made,
                 const Cancellation &cancelled) {
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        if (!cancelled.Requested()) {
            entities[name] = std::move(made);
            return;
        }
    }
    CloseEntity(name, *made);
    throw AgentFailure("the call was cancelled");
}

void Agent::KeepReader(const std::string &entity,
                       rust::Box<ffi::PartitionReader> reader,
                       const Cancellation &cancelled) {
    Keep(readers_, entity, std::make_shared<ReaderEntity>(std::move(reader)), cancelled);
}

void Agent::KeepConsumer(const std::string &entity,
                         rust::Box<ffi::IggyConsumer> consumer,
                         const Cancellation &cancelled) {
    Keep(consumers_, entity, std::make_shared<ConsumerEntity>(std::move(consumer)), cancelled);
}

void Agent::Close(const std::string &entity, const Scope &scope) {
    std::shared_ptr<ClientEntity> client;
    std::shared_ptr<ReaderEntity> reader;
    std::shared_ptr<ConsumerEntity> consumer;
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        if (scope->load()) {
            return;
        }
        if (const auto found = clients_.find(entity); found != clients_.end()) {
            client = std::move(found->second);
            clients_.erase(found);
        }
        if (const auto found = readers_.find(entity); found != readers_.end()) {
            reader = std::move(found->second);
            readers_.erase(found);
        }
        if (const auto found = consumers_.find(entity); found != consumers_.end()) {
            consumer = std::move(found->second);
            consumers_.erase(found);
        }
    }
    // A close stores the offsets that the commit policy counted, so a group member resumes after the
    // messages that it handed over.
    if (consumer) {
        CloseEntity(entity, *consumer);
    }
    if (reader) {
        CloseEntity(entity, *reader);
    }
    if (client) {
        CloseEntity(entity, *client);
    }
}

void Agent::Reset() {
    std::map<std::string, Task> tasks;
    std::vector<std::weak_ptr<TaskStop>> started;
    Entities<ClientEntity> clients;
    Entities<ReaderEntity> readers;
    Entities<ConsumerEntity> consumers;
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        tasks.swap(tasks_);
        started.swap(started_);
        clients.swap(clients_);
        readers.swap(readers_);
        consumers.swap(consumers_);
    }
    for (const auto &task : started) {
        if (const auto stop = task.lock()) {
            stop->Cancel();
        }
    }
    // The readers and the consumers close before their clients, as in Close().
    for (const auto &[name, consumer] : consumers) {
        CloseEntity(name, *consumer);
    }
    for (const auto &[name, reader] : readers) {
        CloseEntity(name, *reader);
    }
    for (const auto &[name, client] : clients) {
        CloseEntity(name, *client);
    }
}

}  // namespace agent
