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

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <initializer_list>
#include <memory>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include <gtest/gtest.h>

#include "iggy.hpp"
#include "lib.rs.h"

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

// The bridge answers a lookup of a resource that does not exist with an empty vector. A test that
// needs the resource fails at the lookup when it is missing.
template <typename Value>
Value require_found(rust::Vec<Value> found) {
    if (found.empty()) {
        throw std::runtime_error("The resource does not exist");
    }
    return std::move(found[0]);
}

inline rust::Vec<std::uint8_t> to_payload(const std::string &s) {
    rust::Vec<std::uint8_t> v;
    for (const char c : s) {
        v.push_back(static_cast<std::uint8_t>(c));
    }
    return v;
}

inline rust::Vec<std::uint8_t> partition_id_bytes(std::uint32_t id) {
    rust::Vec<std::uint8_t> v;
    v.push_back(static_cast<std::uint8_t>(id & 0xFF));
    v.push_back(static_cast<std::uint8_t>((id >> 8) & 0xFF));
    v.push_back(static_cast<std::uint8_t>((id >> 16) & 0xFF));
    v.push_back(static_cast<std::uint8_t>((id >> 24) & 0xFF));
    return v;
}

inline iggy::ffi::PollingStrategy make_polling_strategy(const std::string &kind, const std::uint64_t value) {
    iggy::ffi::PollingStrategy strategy{};
    strategy.kind  = kind;
    strategy.value = value;
    return strategy;
}

inline iggy::ffi::PollOptions make_poll_options(
    const std::uint32_t count,
    const iggy::ffi::CommitPolicy commit = iggy::ffi::CommitPolicy::Manual) {
    iggy::ffi::PollOptions options = iggy::ffi::default_poll_options();
    options.count                  = count;
    options.commit                 = commit;
    return options;
}

inline rust::Vec<rust::String> make_snapshot_types(std::initializer_list<const char *> values) {
    rust::Vec<rust::String> snapshot_types;
    for (const auto *const value : values) {
        snapshot_types.push_back(value);
    }
    return snapshot_types;
}

inline iggy::ffi::HeaderField make_header_field(const iggy::ffi::HeaderKind kind, rust::Vec<std::uint8_t> value) {
    iggy::ffi::HeaderField field;
    field.kind  = static_cast<std::uint8_t>(kind);
    field.value = std::move(value);
    return field;
}

inline iggy::ffi::HeaderEntry make_header_entry(iggy::ffi::HeaderField key, iggy::ffi::HeaderField value) {
    iggy::ffi::HeaderEntry entry;
    entry.key   = std::move(key);
    entry.value = std::move(value);
    return entry;
}

inline bool has_header(const rust::Vec<iggy::ffi::HeaderEntry> &headers,
                       const std::uint8_t key_kind,
                       const rust::Vec<std::uint8_t> &key_value,
                       const std::uint8_t value_kind,
                       const rust::Vec<std::uint8_t> &value_value) {
    for (const auto &header : headers) {
        if (header.key.kind == key_kind && header.value.kind == value_kind &&
            header.key.value.size() == key_value.size() &&
            std::equal(header.key.value.begin(), header.key.value.end(), key_value.begin()) &&
            header.value.value.size() == value_value.size() &&
            std::equal(header.value.value.begin(), header.value.value.end(), value_value.begin())) {
            return true;
        }
    }

    return false;
}

inline iggy::ffi::TopicCreateOptions make_topic_create_options(
    std::uint32_t partitions_count,
    const std::string &compression_algorithm = "none",
    const std::string &message_expiry_kind   = "server_default",
    std::uint64_t message_expiry_value       = 0,
    const std::string &max_topic_size        = "server_default") {
    iggy::ffi::TopicCreateOptions opts{};
    opts.has_partitions_count      = true;
    opts.partitions_count          = partitions_count;
    opts.has_compression_algorithm = true;
    opts.compression_algorithm     = compression_algorithm;
    opts.has_message_expiry        = true;
    opts.message_expiry_kind       = message_expiry_kind;
    opts.message_expiry_value      = message_expiry_value;
    opts.has_max_topic_size        = true;
    opts.max_topic_size            = max_topic_size;
    return opts;
}

inline iggy::ffi::UserUpdateOptions make_user_update_options(const std::string &username,
                                                             const iggy::ffi::UserStatus status) {
    iggy::ffi::UserUpdateOptions options{};
    options.has_username = true;
    options.username     = username;
    options.has_status   = true;
    options.status       = status;
    return options;
}

// Joining commits the membership at once, but a member owns its partitions only after every
// affected partition installs it as owner. Until then group polls and group offset calls fail
// with ConsumerGroupPartitionNotOwned (5009).
inline ::testing::AssertionResult wait_for_consumer_group_assignment(iggy::ffi::Client *client,
                                                                     const iggy::ffi::Identifier &stream_id,
                                                                     const iggy::ffi::Identifier &topic_id,
                                                                     const iggy::ffi::Identifier &group_id,
                                                                     const std::uint32_t members_count) {
    constexpr auto assignment_timeout       = std::chrono::seconds(10);
    constexpr auto assignment_poll_interval = std::chrono::milliseconds(100);
    const auto deadline                     = std::chrono::steady_clock::now() + assignment_timeout;
    iggy::ffi::ErrorInfo error_info{};
    while (true) {
        const auto group = require_found(client->get_consumer_group(stream_id, topic_id, group_id, error_info));
        std::set<std::uint32_t> assigned;
        std::uint32_t fewest = group.partitions_count;
        std::uint32_t most   = 0;
        for (const auto &member : group.members) {
            for (const auto partition : member.partitions) {
                if (!assigned.insert(partition).second) {
                    return ::testing::AssertionFailure() << "partition " << partition << " has more than one owner";
                }
            }
            fewest = std::min(fewest, member.partitions_count);
            most   = std::max(most, member.partitions_count);
        }
        if (group.members_count == members_count && assigned.size() == group.partitions_count && most <= fewest + 1) {
            return ::testing::AssertionSuccess();
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return ::testing::AssertionFailure()
                   << "consumer group did not converge to " << members_count << " members owning all "
                   << group.partitions_count << " partitions within " << assignment_timeout.count() << " s; "
                   << group.members_count << " members own " << assigned.size() << " partitions";
        }
        std::this_thread::sleep_for(assignment_poll_interval);
    }
}

inline ::testing::AssertionResult wait_for_consumer_group_assignment(iggy::IggyBlockingClient &client,
                                                                     const iggy::Identifier &stream_id,
                                                                     const iggy::Identifier &topic_id,
                                                                     const iggy::Identifier &group_id,
                                                                     const std::uint32_t members_count) {
    constexpr auto assignment_timeout       = std::chrono::seconds(10);
    constexpr auto assignment_poll_interval = std::chrono::milliseconds(100);
    const auto deadline                     = std::chrono::steady_clock::now() + assignment_timeout;
    while (true) {
        const auto group = client.GetConsumerGroup(stream_id, topic_id, group_id).value();
        std::set<std::uint32_t> assigned;
        std::uint32_t fewest = group.PartitionsCount();
        std::uint32_t most   = 0;
        for (const auto &member : group.Members()) {
            for (const auto partition : member.Partitions()) {
                if (!assigned.insert(partition).second) {
                    return ::testing::AssertionFailure() << "partition " << partition << " has more than one owner";
                }
            }
            fewest = std::min(fewest, member.PartitionsCount());
            most   = std::max(most, member.PartitionsCount());
        }
        if (group.MembersCount() == members_count && assigned.size() == group.PartitionsCount() && most <= fewest + 1) {
            return ::testing::AssertionSuccess();
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return ::testing::AssertionFailure()
                   << "consumer group did not converge to " << members_count << " members owning all "
                   << group.PartitionsCount() << " partitions within " << assignment_timeout.count() << " s; "
                   << group.MembersCount() << " members own " << assigned.size() << " partitions";
        }
        std::this_thread::sleep_for(assignment_poll_interval);
    }
}

struct TrackedConsumerGroup {
    std::string stream_name;
    std::string topic_name;
    std::string group_name;
};

class E2ETestFixture : public ::testing::Test {
  public:
    ~E2ETestFixture() override { CleanupBestEffort(); }
    void TearDown() override { Cleanup(); }

  protected:
    void TrackClient(iggy::ffi::Client *client) {
        ASSERT_NE(client, nullptr);
        clients_.push_back(client);
    }

    iggy::ffi::Client *GetLoggedOutClient() {
        iggy::ffi::Client *client = nullptr;
        EXPECT_NO_THROW({ client = iggy::ffi::new_connection({}); });
        EXPECT_NE(client, nullptr);
        if (client == nullptr) {
            return nullptr;
        }

        TrackClient(client);
        return client;
    }

    iggy::ffi::Client *GetLoggedInClient() {
        iggy::ffi::ErrorInfo error_info{};
        iggy::ffi::Client *client = GetLoggedOutClient();
        if (client == nullptr) {
            return nullptr;
        }

        EXPECT_NO_THROW(client->connect(error_info));
        EXPECT_NO_THROW(client->login_user("iggy", "iggy", error_info));

        return client;
    }

    iggy::IggyBlockingClient GetLoggedOutHighLevelClient() { return iggy::IggyBlockingClient::Builder().Build(); }

    iggy::IggyBlockingClient GetLoggedInHighLevelClient(std::string username = "iggy", std::string password = "iggy") {
        auto client = GetLoggedOutHighLevelClient();
        client.Connect();
        client.Login(std::move(username), std::move(password));
        return client;
    }

    std::string GetRandomName(const std::size_t max_length = 255) {
        if (max_length == 0) {
            return {};
        }

        static constexpr char alphabet[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        static thread_local std::mt19937 generator(std::random_device{}());
        const std::size_t min_length = std::min<std::size_t>(8, max_length);
        std::uniform_int_distribution<std::size_t> length_distribution(min_length, max_length);
        std::uniform_int_distribution<std::size_t> distribution(0, sizeof(alphabet) - 2);
        const std::size_t length = length_distribution(generator);

        std::string name;
        name.reserve(length);
        name.push_back('a');
        for (std::size_t i = 1; i < length; ++i) {
            name.push_back(alphabet[distribution(generator)]);
        }

        return name;
    }

    iggy::ffi::UserInfoDetails CreateUser(iggy::ffi::Client *client,
                                          const std::string &username,
                                          const std::string &password,
                                          const iggy::ffi::UserStatus status,
                                          const bool has_permissions         = false,
                                          iggy::ffi::Permissions permissions = {}) {
        iggy::ffi::ErrorInfo error_info{};
        auto user =
            client->create_user(username, password, status, has_permissions, std::move(permissions), {}, error_info);
        tracked_user_names_.push_back(username);
        return user;
    }

    iggy::UserInfoDetails CreateUser(iggy::IggyBlockingClient &client,
                                     const std::string &username,
                                     const std::string &password,
                                     const iggy::UserStatus status,
                                     std::optional<iggy::Permissions> permissions = std::nullopt,
                                     const iggy::UserCreateOptions &options       = {}) {
        auto user = client.CreateUser(username, password, status, permissions, options);
        tracked_user_names_.push_back(username);
        return user;
    }

    void ForgetUser(const std::string &username) {
        tracked_user_names_.erase(std::remove(tracked_user_names_.begin(), tracked_user_names_.end(), username),
                                  tracked_user_names_.end());
    }

    void RenameTrackedUser(const std::string &from, const std::string &to) {
        const auto tracked_user = std::find(tracked_user_names_.begin(), tracked_user_names_.end(), from);
        ASSERT_NE(tracked_user, tracked_user_names_.end());
        *tracked_user = to;
    }

    void TrackStream(const std::string &stream_name) { tracked_stream_names_.push_back(stream_name); }
    void TrackStream(const std::uint32_t stream_id) { tracked_stream_ids_.push_back(stream_id); }
    void TrackConsumerGroup(const std::string &stream_name,
                            const std::string &topic_name,
                            const std::string &group_name) {
        tracked_consumer_groups_.push_back({stream_name, topic_name, group_name});
    }
    void ForgetTrackedStream(const std::string &stream_name) {
        tracked_stream_names_.erase(
            std::remove(tracked_stream_names_.begin(), tracked_stream_names_.end(), stream_name),
            tracked_stream_names_.end());
        for (std::size_t i = 0; i < tracked_consumer_groups_.size();) {
            const auto &group = tracked_consumer_groups_[i];
            if (group.stream_name == stream_name) {
                ForgetTrackedConsumerGroup(group.stream_name, group.topic_name, group.group_name);
                continue;
            }
            ++i;
        }
    }
    void ForgetTrackedStream(const std::uint32_t stream_id) {
        tracked_stream_ids_.erase(std::remove(tracked_stream_ids_.begin(), tracked_stream_ids_.end(), stream_id),
                                  tracked_stream_ids_.end());
    }
    void ForgetTrackedConsumerGroup(const std::string &stream_name,
                                    const std::string &topic_name,
                                    const std::string &group_name) {
        for (std::size_t i = 0; i < tracked_consumer_groups_.size();) {
            const auto &tracked_group = tracked_consumer_groups_[i];
            if (tracked_group.stream_name == stream_name && tracked_group.topic_name == topic_name &&
                tracked_group.group_name == group_name) {
                tracked_consumer_groups_.erase(tracked_consumer_groups_.begin() + i);
                continue;
            }
            ++i;
        }
    }

    void DeleteClient(iggy::ffi::Client *&client) {
        iggy::ffi::Client *client_to_delete = client;
        client                              = nullptr;
        ForgetClient(client_to_delete);
        iggy::ffi::delete_client(client_to_delete);
    }

    void Cleanup() {
        if (HasTrackedResources()) {
            RunAsRoot([this](iggy::ffi::Client *client) {
                CleanupConsumerGroups(client);
                CleanupStreams(client);
                CleanupUsers(client);
            });
        }
        CleanupClients();
    }

  private:
    using ClientPtr = std::unique_ptr<iggy::ffi::Client, decltype(&iggy::ffi::delete_client)>;

    void CleanupBestEffort() noexcept {
        if (HasTrackedResources()) {
            RunAsRootBestEffort([this](iggy::ffi::Client *client) {
                CleanupConsumerGroupsBestEffort(client);
                CleanupStreamsBestEffort(client);
                CleanupUsersBestEffort(client);
            });
        }
        CleanupClientsBestEffort();
    }

    void ForgetClient(iggy::ffi::Client *client) {
        const auto found = std::find(clients_.begin(), clients_.end(), client);
        if (found != clients_.end()) {
            *found = nullptr;
        }
    }

    void CleanupUsers(iggy::ffi::Client *client) {
        for (const auto &username : tracked_user_names_) {
            iggy::ffi::ErrorInfo error_info{};
            EXPECT_NO_THROW(client->delete_user(make_string_identifier(username), error_info));
        }
        tracked_user_names_.clear();
    }

    void CleanupUsersBestEffort(iggy::ffi::Client *client) noexcept {
        try {
            for (const auto &username : tracked_user_names_) {
                iggy::ffi::ErrorInfo error_info{};
                client->delete_user(make_string_identifier(username), error_info);
            }
        } catch (...) {
        }

        tracked_user_names_.clear();
    }

    void CleanupStreams(iggy::ffi::Client *client) {
        for (const auto &stream_name : tracked_stream_names_) {
            EXPECT_NO_THROW(DeleteTrackedStream(client, make_string_identifier(stream_name)));
        }
        for (const auto stream_id : tracked_stream_ids_) {
            EXPECT_NO_THROW(DeleteTrackedStream(client, make_numeric_identifier(stream_id)));
        }
        tracked_stream_names_.clear();
        tracked_stream_ids_.clear();
    }

    static void DeleteTrackedStream(iggy::ffi::Client *client, iggy::ffi::Identifier stream) {
        iggy::ffi::ErrorInfo error_info{};
        try {
            client->delete_stream(std::move(stream), error_info);
        } catch (const std::exception &) {
            if (!error_info.has_operation_id || std::string(error_info.kind) != "operation_uncertain") {
                throw;
            }
            constexpr auto timeout = std::chrono::duration_cast<std::chrono::microseconds>(
                iggy::IggyBlockingClient::kDefaultResolutionTimeout);
            client->resolve_operation(error_info.operation_id, timeout.count(), error_info);
        }
    }

    void CleanupStreamsBestEffort(iggy::ffi::Client *client) noexcept {
        try {
            for (const auto &stream_name : tracked_stream_names_) {
                iggy::ffi::ErrorInfo error_info{};
                client->delete_stream(make_string_identifier(stream_name), error_info);
            }
            for (const auto stream_id : tracked_stream_ids_) {
                iggy::ffi::ErrorInfo error_info{};
                client->delete_stream(make_numeric_identifier(stream_id), error_info);
            }
        } catch (...) {
        }

        tracked_stream_names_.clear();
        tracked_stream_ids_.clear();
    }

    void CleanupConsumerGroups(iggy::ffi::Client *client) {
        for (const auto &group : tracked_consumer_groups_) {
            iggy::ffi::ErrorInfo error_info{};
            EXPECT_NO_THROW(client->delete_consumer_group(make_string_identifier(group.stream_name),
                                                          make_string_identifier(group.topic_name),
                                                          make_string_identifier(group.group_name), error_info));
        }
        tracked_consumer_groups_.clear();
    }

    void CleanupConsumerGroupsBestEffort(iggy::ffi::Client *client) noexcept {
        try {
            for (const auto &group : tracked_consumer_groups_) {
                iggy::ffi::ErrorInfo error_info{};
                client->delete_consumer_group(make_string_identifier(group.stream_name),
                                              make_string_identifier(group.topic_name),
                                              make_string_identifier(group.group_name), error_info);
            }
        } catch (...) {
        }

        tracked_consumer_groups_.clear();
    }

    template <typename Cleanup>
    void RunAsRoot(Cleanup &&cleanup) {
        iggy::ffi::ErrorInfo error_info{};
        ClientPtr cleanup_client{nullptr, iggy::ffi::delete_client};
        ASSERT_NO_THROW(cleanup_client.reset(iggy::ffi::new_connection({})));
        ASSERT_NE(cleanup_client, nullptr);
        ASSERT_NO_THROW(cleanup_client->connect(error_info));
        ASSERT_NO_THROW(cleanup_client->login_user("iggy", "iggy", error_info));
        cleanup(cleanup_client.get());
    }

    template <typename Cleanup>
    void RunAsRootBestEffort(Cleanup &&cleanup) noexcept {
        ClientPtr cleanup_client{nullptr, iggy::ffi::delete_client};
        try {
            cleanup_client.reset(iggy::ffi::new_connection({}));
            if (cleanup_client != nullptr) {
                iggy::ffi::ErrorInfo error_info{};
                cleanup_client->connect(error_info);
                cleanup_client->login_user("iggy", "iggy", error_info);
                cleanup(cleanup_client.get());
            }
        } catch (...) {
        }
    }

    void CleanupClients() {
        for (iggy::ffi::Client *&client : clients_) {
            iggy::ffi::Client *client_to_delete = client;
            client                              = nullptr;
            iggy::ffi::delete_client(client_to_delete);
        }
        clients_.clear();
    }

    void CleanupClientsBestEffort() noexcept {
        for (iggy::ffi::Client *&client : clients_) {
            iggy::ffi::Client *client_to_delete = client;
            client                              = nullptr;
            iggy::ffi::delete_client(client_to_delete);
        }
        clients_.clear();
    }

    bool HasTrackedResources() const {
        return !tracked_consumer_groups_.empty() || !tracked_stream_names_.empty() || !tracked_stream_ids_.empty() ||
               !tracked_user_names_.empty();
    }

    std::vector<iggy::ffi::Client *> clients_;
    std::vector<std::string> tracked_user_names_;
    std::vector<std::string> tracked_stream_names_;
    std::vector<std::uint32_t> tracked_stream_ids_;
    std::vector<TrackedConsumerGroup> tracked_consumer_groups_;
};
