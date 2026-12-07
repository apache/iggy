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

#pragma once

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "iggy.hpp"
#include "lib.rs.h"

namespace bdd {

// Plain-C++ snapshot of a poll result so the scenario context never stores cxx types
// (rust::Vec) across steps.
struct PolledData {
    std::uint32_t count = 0;
    std::vector<std::uint64_t> offsets;
    std::vector<std::uint64_t> id_los;
    std::vector<std::string> payloads;
    std::vector<std::uint32_t> payload_lengths;
};

// Scenario-scoped state shared across cucumber-cpp steps. cucumber::ScenarioScope creates
// one instance per scenario (via a shared_ptr) and releases it when the scenario ends, so
// the destructor owns closing the Iggy connection. Copying is disabled to keep that single
// ownership unambiguous.
struct GlobalContext {
    iggy::ffi::Client *client     = nullptr;
    std::uint64_t last_sent_id_lo = 0;
    std::string last_sent_payload;
    PolledData polled;
    std::vector<std::uint8_t> raw_response;
    std::string raw_error;
    // Public client for the option and metadata change steps, see sdk_client().
    std::optional<iggy::IggyBlockingClient> sdk;
    std::optional<std::uint32_t> last_stream_id;
    std::optional<std::uint32_t> last_topic_id;
    std::optional<std::uint32_t> last_user_id;
    std::optional<std::vector<std::uint8_t>> last_stream_key;
    bool last_update_rejected = false;
    std::vector<iggy::OptionSpec> last_option_specs;
    std::string call_error;
    std::optional<std::uint32_t> call_error_code;
    std::vector<iggy::MetadataChangeGroup> last_change_groups;
    std::optional<iggy::MetadataChangeCursor> last_change_cursor;
    std::vector<iggy::MetadataChangeRecord> last_changes;
    std::vector<iggy::MetadataCurrentItem> last_current_items;
    // Deferred polling steps. A parked poll holds its connection, so it runs on a client of
    // its own, which outlives the poll so that a cancelled poll still has a link for its
    // cancellation.
    std::optional<std::string> last_stream_name;
    std::optional<std::string> last_topic_name;
    std::optional<iggy::IggyBlockingClient> background;
    std::optional<iggy::PendingPoll> deferred_poll;
    std::chrono::steady_clock::time_point deferred_poll_started;
    std::optional<iggy::PartitionReader> reader;
    std::optional<iggy::IggyConsumer> consumer;
    // The client that disconnected under its poll. Its partition block belongs to it, so the
    // later polls of the scenario run on it.
    iggy::IggyBlockingClient *poll_owner = nullptr;
    std::optional<std::uint64_t> lost_operation_id;

    GlobalContext()                                 = default;
    GlobalContext(const GlobalContext &)            = delete;
    GlobalContext &operator=(const GlobalContext &) = delete;

    ~GlobalContext() {
        if (client != nullptr) {
            try {
                iggy::ffi::delete_client(client);
            } catch (...) {
            }
            client = nullptr;
        }
    }
};

inline std::string required_env(const char *name) {
    const char *value = std::getenv(name);
    if (value == nullptr || *value == '\0') {
        throw std::runtime_error(std::string(name) + " must be set. Run the suite via scripts/run-bdd-tests.sh");
    }
    return std::string(value);
}

inline iggy::IggyBlockingClient connect_root_client() {
    auto client = iggy::IggyBlockingClient::Builder()
                      .WithServerAddress(required_env("IGGY_TCP_ADDRESS"))
                      .WithAutoLogin(required_env("IGGY_ROOT_USERNAME"), required_env("IGGY_ROOT_PASSWORD"))
                      .Build();
    client.Connect();
    return client;
}

// Public client for the option, metadata change and deferred polling steps, connected as root
// on first use.
inline iggy::IggyBlockingClient &sdk_client(GlobalContext &context) {
    if (!context.sdk) {
        context.sdk.emplace(connect_root_client());
    }
    return *context.sdk;
}

inline iggy::ffi::Identifier make_string_identifier(const std::string &value) {
    iggy::ffi::Identifier identifier;
    identifier.set_string(value);
    return identifier;
}

inline iggy::ffi::Identifier make_numeric_identifier(const std::uint32_t value) {
    iggy::ffi::Identifier identifier;
    identifier.set_numeric(value);
    return identifier;
}

// The bridge answers a lookup of a resource that does not exist with an empty vector.
template <typename Value>
Value require_found(rust::Vec<Value> found) {
    if (found.empty()) {
        throw std::runtime_error("The resource does not exist");
    }
    return std::move(found[0]);
}

inline iggy::ffi::PollingStrategy make_offset_strategy(const std::uint64_t offset) {
    iggy::ffi::PollingStrategy strategy{};
    strategy.kind  = "offset";
    strategy.value = offset;
    return strategy;
}

inline iggy::ffi::PollOptions make_poll_options(const std::uint32_t count) {
    iggy::ffi::PollOptions options = iggy::ffi::default_poll_options();
    options.count                  = count;
    return options;
}

inline rust::Vec<std::uint8_t> to_payload(const std::string &value) {
    rust::Vec<std::uint8_t> bytes;
    for (const char c : value) {
        bytes.push_back(static_cast<std::uint8_t>(c));
    }
    return bytes;
}

inline std::string payload_to_string(const rust::Vec<std::uint8_t> &payload) {
    std::string value;
    value.reserve(payload.size());
    for (const std::uint8_t byte : payload) {
        value.push_back(static_cast<char>(byte));
    }
    return value;
}

inline rust::Vec<std::uint8_t> partition_id_bytes(std::uint32_t id) {
    rust::Vec<std::uint8_t> bytes;
    bytes.push_back(static_cast<std::uint8_t>(id & 0xFF));
    bytes.push_back(static_cast<std::uint8_t>((id >> 8) & 0xFF));
    bytes.push_back(static_cast<std::uint8_t>((id >> 16) & 0xFF));
    bytes.push_back(static_cast<std::uint8_t>((id >> 24) & 0xFF));
    return bytes;
}

// Payload for message `index` (0-based), matching the convention shared with the other SDK
// BDD suites so the feature's "expected payload content" assertion stays consistent.
inline std::string expected_payload(std::uint32_t index) {
    return "test message " + std::to_string(index);
}

}  // namespace bdd
