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

#include <algorithm>
#include <cctype>
#include <cstring>

#include "iggy.hpp"

namespace iggy {

using detail::RethrowAsIggyException;

namespace {

// cxx has no Option, so the bridge answers a lookup of a resource that does not exist with an
// empty vector.
template <typename Value, typename FfiValue>
std::optional<Value> FoundOrNone(rust::Vec<FfiValue> found, Value (*from_ffi)(FfiValue)) {
    if (found.empty()) {
        return std::nullopt;
    }
    return from_ffi(std::move(found[0]));
}

rust::Vec<ffi::HeaderEntry> ToFfiRawOptions(const std::map<std::string, std::string> &raw_options) {
    rust::Vec<ffi::HeaderEntry> ffi_options;
    ffi_options.reserve(raw_options.size());
    for (const auto &[key, value] : raw_options) {
        ffi::HeaderEntry ffi_entry;
        ffi_entry.key.kind = static_cast<std::uint8_t>(HeaderKind::String);
        ffi_entry.key.value.reserve(key.size());
        for (const char character : key) {
            ffi_entry.key.value.push_back(static_cast<std::uint8_t>(character));
        }
        ffi_entry.value.kind = static_cast<std::uint8_t>(HeaderKind::String);
        ffi_entry.value.value.reserve(value.size());
        for (const char character : value) {
            ffi_entry.value.value.push_back(static_cast<std::uint8_t>(character));
        }
        ffi_options.push_back(std::move(ffi_entry));
    }
    return ffi_options;
}

template <typename Key>
rust::Vec<rust::String> ToFfiResetKeys(const std::set<Key> &keys) {
    rust::Vec<rust::String> ffi_keys;
    ffi_keys.reserve(keys.size());
    for (const auto key : keys) {
        const auto name = to_string(key);
        ffi_keys.push_back(rust::String(name.data(), name.size()));
    }
    return ffi_keys;
}

rust::Vec<rust::String> ToFfiRawResetKeys(const std::set<std::string> &keys) {
    rust::Vec<rust::String> ffi_keys;
    ffi_keys.reserve(keys.size());
    for (const auto &key : keys) {
        ffi_keys.push_back(rust::String(key));
    }
    return ffi_keys;
}

rust::Vec<std::uint8_t> ToFfiBytes(const std::vector<std::uint8_t> &bytes) {
    return ffi::copy_bytes(rust::Slice<const std::uint8_t>(bytes.data(), bytes.size()), false);
}

void SetGeoTopicDuration(bool &has_value, std::uint64_t &micros, std::optional<std::chrono::microseconds> duration) {
    if (duration) {
        has_value = true;
        micros    = static_cast<std::uint64_t>(duration->count());
    }
}

template <typename Options>
ffi::GeoTopicDurations ToFfiGeoTopicDurations(const Options &options) {
    ffi::GeoTopicDurations durations{};
    SetGeoTopicDuration(durations.has_fresh_upload_interval, durations.fresh_upload_interval_micros,
                        options.FreshUploadInterval());
    SetGeoTopicDuration(durations.has_consumer_offset_upload_interval, durations.consumer_offset_upload_interval_micros,
                        options.ConsumerOffsetUploadInterval());
    SetGeoTopicDuration(durations.has_positions_publish_interval, durations.positions_publish_interval_micros,
                        options.PositionsPublishInterval());
    SetGeoTopicDuration(durations.has_tombstone_grace, durations.tombstone_grace_micros, options.TombstoneGrace());
    SetGeoTopicDuration(durations.has_positions_resume_timeout, durations.positions_resume_timeout_micros,
                        options.PositionsResumeTimeout());
    SetGeoTopicDuration(durations.has_long_term_rewrite_max_interval, durations.long_term_rewrite_max_interval_micros,
                        options.LongTermRewriteMaxInterval());
    return durations;
}

void SetTopicReadCacheBytes(bool &has_value, std::uint64_t &bytes, std::optional<std::uint64_t> value) {
    if (value) {
        has_value = true;
        bytes     = *value;
    }
}

template <typename Options>
ffi::TopicReadCache ToFfiTopicReadCache(const Options &options) {
    ffi::TopicReadCache read_cache{};
    SetTopicReadCacheBytes(read_cache.has_read_cache_size, read_cache.read_cache_size, options.ReadCacheSize());
    SetTopicReadCacheBytes(read_cache.has_read_ahead, read_cache.read_ahead, options.ReadAhead());
    return read_cache;
}

template <typename FfiOptions, typename Options>
void SetMutableTopicOptions(FfiOptions &ffi_options, const Options &options) {
    if (const auto &value = options.MessageExpiry()) {
        ffi_options.has_message_expiry   = true;
        ffi_options.message_expiry_kind  = std::string(value->Kind());
        ffi_options.message_expiry_value = value->Value();
    }
    if (const auto &value = options.MaxTopicSize()) {
        ffi_options.has_max_topic_size = true;
        ffi_options.max_topic_size     = std::string(value->Value());
    }
    if (const auto value = options.TieredStorage()) {
        ffi_options.has_tiered_storage = true;
        ffi_options.tiered_storage     = *value;
    }
    if (const auto &value = options.LocalRetentionAge()) {
        ffi_options.has_local_retention_age   = true;
        ffi_options.local_retention_age_kind  = std::string(value->Kind());
        ffi_options.local_retention_age_value = value->Value();
    }
    if (const auto &value = options.LocalRetentionSize()) {
        ffi_options.has_local_retention_size = true;
        ffi_options.local_retention_size     = std::string(value->Value());
    }
    ffi_options.geo_durations = ToFfiGeoTopicDurations(options);
    ffi_options.read_cache    = ToFfiTopicReadCache(options);
    ffi_options.raw_options   = ToFfiRawOptions(options.RawEntries());
}

}  // namespace

IggyBlockingClient::IggyBlockingClient(IggyBlockingClient &&other) noexcept
    : client_(std::exchange(other.client_, nullptr)) {}

IggyBlockingClient &IggyBlockingClient::operator=(IggyBlockingClient &&other) noexcept {
    if (this != &other) {
        Reset();
        client_ = std::exchange(other.client_, nullptr);
    }
    return *this;
}

IggyBlockingClient::~IggyBlockingClient() {
    Reset();
}

IggyBlockingClient IggyBlockingClient::FromConnectionString(std::string connection_string) {
    return RethrowAsIggyException(
        [&connection_string] { return IggyBlockingClient(ffi::from_connection_string(connection_string)); });
}

void IggyBlockingClient::Connect() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { Handle()->connect(error_info); });
}

void IggyBlockingClient::Disconnect() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { Handle()->disconnect(error_info); });
}

void IggyBlockingClient::Shutdown() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { Handle()->shutdown(error_info); });
}

std::string GenerateClusterRequestId() {
    return RethrowAsIggyException([] { return std::string(ffi::generate_cluster_request_id()); });
}

JoinGrantSecret GenerateJoinGrantSecret() {
    return RethrowAsIggyException([] { return JoinGrantSecret(ffi::generate_join_grant_secret()); });
}

const ffi::JoinGrantSecret &JoinGrantSecret::Handle() const {
    if (inner_.operator->() == nullptr) {
        throw IggyException("Join grant secret has been moved");
    }
    return *inner_;
}

std::string JoinGrantSecret::ExposeHex() const {
    return std::string(Handle().expose_hex());
}

std::string DeriveJoinGrantVerifier(std::string_view cluster_id, const JoinGrantSecret &secret) {
    return RethrowAsIggyException([&] {
        return std::string(ffi::derive_join_grant_verifier_from_secret(rust::Str(cluster_id.data(), cluster_id.size()),
                                                                       secret.Handle()));
    });
}

std::string DeriveJoinGrantVerifier(std::string_view cluster_id, std::string_view secret) {
    return RethrowAsIggyException([&] {
        return std::string(ffi::derive_join_grant_verifier(rust::Str(cluster_id.data(), cluster_id.size()),
                                                           rust::Str(secret.data(), secret.size())));
    });
}

ClusterIdentity IggyBlockingClient::GetClusterIdentity() {
    return RethrowAsIggyException(
        [&](ffi::ErrorInfo &info) { return ClusterIdentity::FromFfi(Handle()->get_cluster_identity(info)); });
}

ClusterMetadata IggyBlockingClient::GetClusterMetadata() {
    return RethrowAsIggyException(
        [&](ffi::ErrorInfo &info) { return ClusterMetadata::FromFfi(Handle()->get_cluster_metadata(info)); });
}

ClusterMembers IggyBlockingClient::GetClusterMembersPage(const PageQuery &query) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMembers::FromFfi(Handle()->get_cluster_members_page(query.ToFfi(), info));
    });
}

ClusterOperation IggyBlockingClient::GetClusterOperation(const ClusterOperationSelector &selector,
                                                         const PageQuery &query) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterOperation::FromFfi(Handle()->get_cluster_operation(selector.ToFfi(), query.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::AdmitClusterNode(const iggy::AdmitClusterNode &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->admit_cluster_node(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::CancelClusterOperation(const iggy::CancelClusterOperation &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->cancel_cluster_operation(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::MoveClusterPartition(const iggy::MoveClusterPartition &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->move_cluster_partition(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::EvacuateClusterNode(const iggy::EvacuateClusterNode &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->evacuate_cluster_node(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::RedistributeClusterNodes(const iggy::RedistributeClusterNodes &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->redistribute_cluster_nodes(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::ReplaceClusterNode(const iggy::ReplaceClusterNode &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->replace_cluster_node(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::MaintainClusterNode(const iggy::MaintainClusterNode &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->maintain_cluster_node(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::PromoteMetadataVoters(const iggy::PromoteMetadataVoters &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->promote_metadata_voters(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::RemoveMetadataVoter(const iggy::RemoveMetadataVoter &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->remove_metadata_voter(request.ToFfi(), info));
    });
}

ClusterMutation IggyBlockingClient::ActivateRelease(const iggy::ActivateRelease &request) {
    return RethrowAsIggyException([&](ffi::ErrorInfo &info) {
        return ClusterMutation::FromFfi(Handle()->activate_release(request.ToFfi(), info));
    });
}

ConnectionInfo IggyBlockingClient::GetConnectionInfo() {
    return RethrowAsIggyException([this] { return ConnectionInfo::FromFfi(Handle()->get_connection_info()); });
}

void IggyBlockingClient::ResolveOperation(std::uint64_t operation_id, std::chrono::microseconds timeout) {
    if (timeout.count() <= 0) {
        throw IggyException("Resolution timeout must be positive");
    }
    RethrowAsIggyException([this, operation_id, timeout](ffi::ErrorInfo &error_info) {
        Handle()->resolve_operation(operation_id, static_cast<std::uint64_t>(timeout.count()), error_info);
    });
}

void IggyBlockingClient::AbandonOperation(std::uint64_t operation_id) {
    RethrowAsIggyException(
        [this, operation_id](ffi::ErrorInfo &error_info) { Handle()->abandon_operation(operation_id, error_info); });
}

LoginInfo IggyBlockingClient::Login(std::string username, std::string password) {
    return RethrowAsIggyException([this, &username, &password](ffi::ErrorInfo &error_info) {
        return LoginInfo::FromFfi(Handle()->login_user(username, password, error_info));
    });
}

LoginInfo IggyBlockingClient::LoginWithPersonalAccessToken(const std::string &token) {
    return RethrowAsIggyException([this, &token](ffi::ErrorInfo &error_info) {
        return LoginInfo::FromFfi(Handle()->login_with_personal_access_token(token, error_info));
    });
}

void IggyBlockingClient::Logout() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { Handle()->logout_user(error_info); });
}

std::optional<UserInfoDetails> IggyBlockingClient::GetUser(const Identifier &user) {
    return RethrowAsIggyException([this, &user](ffi::ErrorInfo &error_info) {
        return FoundOrNone(Handle()->get_user(user.ToFfi(), error_info), &UserInfoDetails::FromFfi);
    });
}

std::vector<UserInfo> IggyBlockingClient::GetUsers() {
    return RethrowAsIggyException([this](ffi::ErrorInfo &error_info) {
        std::vector<UserInfo> users;
        auto ffi_users = Handle()->get_users(error_info);
        users.reserve(ffi_users.size());
        for (auto &user : ffi_users) {
            users.push_back(UserInfo::FromFfi(std::move(user)));
        }
        return users;
    });
}

UsersPage IggyBlockingClient::GetUsersPage(const NamedPageQuery &query) {
    return RethrowAsIggyException([this, &query](ffi::ErrorInfo &error_info) {
        return UsersPage::FromFfi(Handle()->get_users_page(query.ToFfi(), error_info));
    });
}

std::vector<PersonalAccessTokenInfo> IggyBlockingClient::GetPersonalAccessTokens() {
    return RethrowAsIggyException([this](ffi::ErrorInfo &error_info) {
        std::vector<PersonalAccessTokenInfo> tokens;
        auto ffi_tokens = Handle()->get_personal_access_tokens(error_info);
        tokens.reserve(ffi_tokens.size());
        for (auto &token : ffi_tokens) {
            tokens.push_back(PersonalAccessTokenInfo::FromFfi(std::move(token)));
        }
        return tokens;
    });
}

void IggyBlockingClient::DeletePersonalAccessToken(std::string name) {
    RethrowAsIggyException(
        [this, &name](ffi::ErrorInfo &error_info) { Handle()->delete_personal_access_token(name, error_info); });
}

UserInfoDetails IggyBlockingClient::CreateUser(std::string username,
                                               std::string password,
                                               UserStatus status,
                                               const std::optional<Permissions> &permissions,
                                               const UserCreateOptions &options) {
    return RethrowAsIggyException([this, &username, &password, status, &permissions,
                                   &options](ffi::ErrorInfo &error_info) {
        auto ffi_permissions = permissions ? permissions->ToFfi() : ffi::Permissions{};
        ffi::UserCreateOptions ffi_options{};
        ffi_options.raw_options = ToFfiRawOptions(options.RawEntries());
        return UserInfoDetails::FromFfi(Handle()->create_user(username, password, static_cast<ffi::UserStatus>(status),
                                                              permissions.has_value(), std::move(ffi_permissions),
                                                              std::move(ffi_options), error_info));
    });
}

void IggyBlockingClient::DeleteUser(const Identifier &user) {
    RethrowAsIggyException(
        [this, &user](ffi::ErrorInfo &error_info) { Handle()->delete_user(user.ToFfi(), error_info); });
}

void IggyBlockingClient::UpdateUser(const Identifier &user, const UserUpdateOptions &options) {
    RethrowAsIggyException([this, &user, &options](ffi::ErrorInfo &error_info) {
        ffi::UserUpdateOptions ffi_options{};
        ffi_options.has_username = options.Username().has_value();
        ffi_options.username     = options.Username().value_or("");
        ffi_options.has_status   = options.Status().has_value();
        ffi_options.status       = static_cast<ffi::UserStatus>(options.Status().value_or(UserStatus::Active));
        ffi_options.reset        = ToFfiResetKeys(options.ResetKeys());
        ffi_options.raw_reset    = ToFfiRawResetKeys(options.RawResetKeys());
        ffi_options.raw_options  = ToFfiRawOptions(options.RawEntries());
        Handle()->update_user(user.ToFfi(), std::move(ffi_options), error_info);
    });
}

std::string IggyBlockingClient::CreatePersonalAccessToken(std::string name, const Expiry &expiry) {
    return RethrowAsIggyException([this, &name, &expiry](ffi::ErrorInfo &error_info) {
        return std::string(Handle()->create_personal_access_token(std::move(name), std::string(expiry.Kind()),
                                                                  expiry.Value(), error_info));
    });
}

StreamDetails IggyBlockingClient::CreateStream(std::string name, const StreamCreateOptions &options) {
    return RethrowAsIggyException([this, &name, &options](ffi::ErrorInfo &error_info) {
        ffi::StreamCreateOptions ffi_options{};
        if (options.encryption_key_) {
            ffi_options.has_encryption_key = true;
            ffi_options.encryption_key     = ToFfiBytes(*options.encryption_key_);
        }
        if (options.encryption_key_base64_) {
            ffi_options.has_encryption_key_base64 = true;
            ffi_options.encryption_key_base64     = *options.encryption_key_base64_;
        }
        ffi_options.raw_options = ToFfiRawOptions(options.RawEntries());
        return StreamDetails::FromFfi(Handle()->create_stream(name, std::move(ffi_options), error_info));
    });
}

void IggyBlockingClient::UpdateStream(const Identifier &stream, const StreamUpdateOptions &options) {
    RethrowAsIggyException([this, &stream, &options](ffi::ErrorInfo &error_info) {
        ffi::StreamUpdateOptions ffi_options{};
        ffi_options.has_name    = options.Name().has_value();
        ffi_options.name        = options.Name().value_or("");
        ffi_options.reset       = ToFfiResetKeys(options.ResetKeys());
        ffi_options.raw_reset   = ToFfiRawResetKeys(options.RawResetKeys());
        ffi_options.raw_options = ToFfiRawOptions(options.RawEntries());
        Handle()->update_stream(stream.ToFfi(), std::move(ffi_options), error_info);
    });
}

std::vector<Stream> IggyBlockingClient::GetStreams() {
    return RethrowAsIggyException([this](ffi::ErrorInfo &error_info) {
        std::vector<Stream> streams;
        auto ffi_streams = Handle()->get_streams(error_info);
        streams.reserve(ffi_streams.size());
        for (auto &stream : ffi_streams) {
            streams.push_back(Stream::FromFfi(std::move(stream)));
        }
        return streams;
    });
}

StreamsPage IggyBlockingClient::GetStreamsPage(const NamedPageQuery &query) {
    return RethrowAsIggyException([this, &query](ffi::ErrorInfo &error_info) {
        return StreamsPage::FromFfi(Handle()->get_streams_page(query.ToFfi(), error_info));
    });
}

std::optional<StreamDetails> IggyBlockingClient::GetStream(const Identifier &stream) {
    return RethrowAsIggyException([this, &stream](ffi::ErrorInfo &error_info) {
        return FoundOrNone(Handle()->get_stream(stream.ToFfi(), error_info), &StreamDetails::FromFfi);
    });
}

void IggyBlockingClient::DeleteStream(const Identifier &stream) {
    RethrowAsIggyException(
        [this, &stream](ffi::ErrorInfo &error_info) { Handle()->delete_stream(stream.ToFfi(), error_info); });
}

TopicDetails IggyBlockingClient::CreateTopic(const Identifier &stream,
                                             std::string name,
                                             const TopicCreateOptions &options) {
    return RethrowAsIggyException([this, &stream, &name, &options](ffi::ErrorInfo &error_info) {
        ffi::TopicCreateOptions ffi_options{};
        SetMutableTopicOptions(ffi_options, options);
        if (const auto &value = options.CompressionAlgorithm()) {
            ffi_options.has_compression_algorithm = true;
            ffi_options.compression_algorithm     = std::string(value->Value());
        }
        if (auto value = options.PartitionsCount()) {
            ffi_options.has_partitions_count = true;
            ffi_options.partitions_count     = *value;
        } else {
            ffi_options.has_partitions_count = false;
            ffi_options.partitions_count     = 0;
        }
        if (auto value = options.SegmentSize()) {
            ffi_options.has_segment_size = true;
            ffi_options.segment_size     = *value;
        } else {
            ffi_options.has_segment_size = false;
            ffi_options.segment_size     = 0;
        }
        if (auto value = options.Durability()) {
            ffi_options.has_durability = true;
            ffi_options.durability     = std::string(iggy::to_string(*value));
        } else {
            ffi_options.has_durability = false;
            ffi_options.durability     = "";
        }
        if (auto value = options.ConsumerOffsetDurability()) {
            ffi_options.has_consumer_offset_durability = true;
            ffi_options.consumer_offset_durability     = std::string(iggy::to_string(*value));
        } else {
            ffi_options.has_consumer_offset_durability = false;
            ffi_options.consumer_offset_durability     = "";
        }
        if (auto value = options.PartitionResizePolicy()) {
            ffi_options.has_partition_resize_policy = true;
            ffi_options.partition_resize_policy     = std::string(iggy::to_string(*value));
        }
        if (auto value = options.MessagesRequiredToSave()) {
            ffi_options.has_messages_required_to_save = true;
            ffi_options.messages_required_to_save     = *value;
        } else {
            ffi_options.has_messages_required_to_save = false;
            ffi_options.messages_required_to_save     = 0;
        }
        if (auto value = options.SizeOfMessagesRequiredToSave()) {
            ffi_options.has_size_of_messages_required_to_save = true;
            ffi_options.size_of_messages_required_to_save     = *value;
        } else {
            ffi_options.has_size_of_messages_required_to_save = false;
            ffi_options.size_of_messages_required_to_save     = 0;
        }
        if (auto value = options.PreallocateSegments()) {
            ffi_options.has_preallocate_segments = true;
            ffi_options.preallocate_segments     = *value;
        } else {
            ffi_options.has_preallocate_segments = false;
            ffi_options.preallocate_segments     = false;
        }
        if (auto value = options.ReplicationFactor()) {
            ffi_options.has_replication_factor = true;
            ffi_options.replication_factor     = *value;
        } else {
            ffi_options.has_replication_factor = false;
            ffi_options.replication_factor     = 0;
        }
        if (const auto &value = options.SegmentMaxAge()) {
            ffi_options.has_segment_max_age   = true;
            ffi_options.segment_max_age_kind  = std::string(value->Kind());
            ffi_options.segment_max_age_value = value->Value();
        }
        if (auto value = options.TopicType()) {
            ffi_options.has_topic_type = true;
            ffi_options.topic_type     = std::string(iggy::to_string(*value));
        }
        if (auto value = options.GeoMode()) {
            ffi_options.has_geo_mode = true;
            ffi_options.geo_mode     = std::string(iggy::to_string(*value));
        }
        return TopicDetails::FromFfi(Handle()->create_topic(stream.ToFfi(), name, std::move(ffi_options), error_info));
    });
}

void IggyBlockingClient::UpdateTopic(const Identifier &stream,
                                     const Identifier &topic,
                                     const TopicUpdateOptions &options) {
    RethrowAsIggyException([this, &stream, &topic, &options](ffi::ErrorInfo &error_info) {
        ffi::TopicUpdateOptions ffi_options{};
        SetMutableTopicOptions(ffi_options, options);
        ffi_options.has_name  = options.Name().has_value();
        ffi_options.name      = options.Name().value_or("");
        ffi_options.reset     = ToFfiResetKeys(options.ResetKeys());
        ffi_options.raw_reset = ToFfiRawResetKeys(options.RawResetKeys());
        if (auto value = options.GeoMode()) {
            ffi_options.has_geo_mode = true;
            ffi_options.geo_mode     = std::string(iggy::to_string(*value));
        }

        Handle()->update_topic(stream.ToFfi(), topic.ToFfi(), std::move(ffi_options), error_info);
    });
}

std::vector<Topic> IggyBlockingClient::GetTopics(const Identifier &stream) {
    return RethrowAsIggyException([this, &stream](ffi::ErrorInfo &error_info) {
        std::vector<Topic> topics;
        auto ffi_topics = Handle()->get_topics(stream.ToFfi(), error_info);
        topics.reserve(ffi_topics.size());
        for (auto &topic : ffi_topics) {
            topics.push_back(Topic::FromFfi(std::move(topic)));
        }
        return topics;
    });
}

TopicsPage IggyBlockingClient::GetTopicsPage(const Identifier &stream, const NamedPageQuery &query) {
    return RethrowAsIggyException([this, &stream, &query](ffi::ErrorInfo &error_info) {
        return TopicsPage::FromFfi(Handle()->get_topics_page(stream.ToFfi(), query.ToFfi(), error_info));
    });
}

std::optional<TopicDetails> IggyBlockingClient::GetTopic(const Identifier &stream, const Identifier &topic) {
    return RethrowAsIggyException([this, &stream, &topic](ffi::ErrorInfo &error_info) {
        return FoundOrNone(Handle()->get_topic(stream.ToFfi(), topic.ToFfi(), error_info), &TopicDetails::FromFfi);
    });
}

void IggyBlockingClient::DeleteTopic(const Identifier &stream, const Identifier &topic) {
    RethrowAsIggyException([this, &stream, &topic](ffi::ErrorInfo &error_info) {
        Handle()->delete_topic(stream.ToFfi(), topic.ToFfi(), error_info);
    });
}

void IggyBlockingClient::CreatePartitions(const Identifier &stream,
                                          const Identifier &topic,
                                          const std::uint32_t partitions_count) {
    RethrowAsIggyException([this, &stream, &topic, partitions_count](ffi::ErrorInfo &error_info) {
        Handle()->create_partitions(stream.ToFfi(), topic.ToFfi(), partitions_count, error_info);
    });
}

void IggyBlockingClient::DeletePartitions(const Identifier &stream,
                                          const Identifier &topic,
                                          const std::uint32_t partitions_count) {
    RethrowAsIggyException([this, &stream, &topic, partitions_count](ffi::ErrorInfo &error_info) {
        Handle()->delete_partitions(stream.ToFfi(), topic.ToFfi(), partitions_count, error_info);
    });
}

PartitionsPage IggyBlockingClient::GetPartitionsPage(const Identifier &stream,
                                                     const Identifier &topic,
                                                     const PageQuery &query) {
    return RethrowAsIggyException([this, &stream, &topic, &query](ffi::ErrorInfo &error_info) {
        return PartitionsPage::FromFfi(
            Handle()->get_partitions_page(stream.ToFfi(), topic.ToFfi(), query.ToFfi(), error_info));
    });
}

void IggyBlockingClient::DeleteSegments(const Identifier &stream,
                                        const Identifier &topic,
                                        const std::uint32_t partition_id,
                                        const std::uint32_t segments_count) {
    RethrowAsIggyException([this, &stream, &topic, partition_id, segments_count](ffi::ErrorInfo &error_info) {
        Handle()->delete_segments(stream.ToFfi(), topic.ToFfi(), partition_id, segments_count, error_info);
    });
}

ConsumerGroupDetails IggyBlockingClient::CreateConsumerGroup(const Identifier &stream,
                                                             const Identifier &topic,
                                                             std::string name) {
    return RethrowAsIggyException([this, &stream, &topic, &name](ffi::ErrorInfo &error_info) {
        return ConsumerGroupDetails::FromFfi(
            Handle()->create_consumer_group(stream.ToFfi(), topic.ToFfi(), name, error_info));
    });
}

std::optional<ConsumerGroupDetails> IggyBlockingClient::GetConsumerGroup(const Identifier &stream,
                                                                         const Identifier &topic,
                                                                         const Identifier &group) {
    return RethrowAsIggyException([this, &stream, &topic, &group](ffi::ErrorInfo &error_info) {
        return FoundOrNone(Handle()->get_consumer_group(stream.ToFfi(), topic.ToFfi(), group.ToFfi(), error_info),
                           &ConsumerGroupDetails::FromFfi);
    });
}

std::vector<ConsumerGroup> IggyBlockingClient::GetConsumerGroups(const Identifier &stream, const Identifier &topic) {
    return RethrowAsIggyException([this, &stream, &topic](ffi::ErrorInfo &error_info) {
        std::vector<ConsumerGroup> groups;
        auto ffi_groups = Handle()->get_consumer_groups(stream.ToFfi(), topic.ToFfi(), error_info);
        groups.reserve(ffi_groups.size());
        for (auto &group : ffi_groups) {
            groups.push_back(ConsumerGroup::FromFfi(std::move(group)));
        }
        return groups;
    });
}

ConsumerGroupsPage IggyBlockingClient::GetConsumerGroupsPage(const Identifier &stream,
                                                             const Identifier &topic,
                                                             const NamedPageQuery &query) {
    return RethrowAsIggyException([this, &stream, &topic, &query](ffi::ErrorInfo &error_info) {
        return ConsumerGroupsPage::FromFfi(
            Handle()->get_consumer_groups_page(stream.ToFfi(), topic.ToFfi(), query.ToFfi(), error_info));
    });
}

void IggyBlockingClient::DeleteConsumerGroup(const Identifier &stream,
                                             const Identifier &topic,
                                             const Identifier &group) {
    RethrowAsIggyException([this, &stream, &topic, &group](ffi::ErrorInfo &error_info) {
        Handle()->delete_consumer_group(stream.ToFfi(), topic.ToFfi(), group.ToFfi(), error_info);
    });
}

void IggyBlockingClient::JoinConsumerGroup(const Identifier &stream, const Identifier &topic, const Identifier &group) {
    RethrowAsIggyException([this, &stream, &topic, &group](ffi::ErrorInfo &error_info) {
        Handle()->join_consumer_group(stream.ToFfi(), topic.ToFfi(), group.ToFfi(), error_info);
    });
}

void IggyBlockingClient::LeaveConsumerGroup(const Identifier &stream,
                                            const Identifier &topic,
                                            const Identifier &group) {
    RethrowAsIggyException([this, &stream, &topic, &group](ffi::ErrorInfo &error_info) {
        Handle()->leave_consumer_group(stream.ToFfi(), topic.ToFfi(), group.ToFfi(), error_info);
    });
}

void IggyBlockingClient::StoreConsumerOffset(const Consumer &consumer,
                                             const Identifier &stream,
                                             const Identifier &topic,
                                             const std::optional<std::uint32_t> partition_id,
                                             const std::uint64_t offset) {
    RethrowAsIggyException([this, &consumer, &stream, &topic, offset, partition_id](ffi::ErrorInfo &error_info) {
        constexpr auto unspecified_partition_id = std::numeric_limits<std::uint32_t>::max();
        if (partition_id == unspecified_partition_id) {
            throw std::invalid_argument("partition_id cannot be the maximum std::uint32_t value");
        }
        const auto ffi_partition_id = partition_id.value_or(unspecified_partition_id);
        Handle()->store_consumer_offset(stream.ToFfi(), topic.ToFfi(), ffi_partition_id, consumer.ToFfi(), offset,
                                        error_info);
    });
}

void IggyBlockingClient::StoreConsumerPosition(const Consumer &consumer,
                                               const Identifier &stream,
                                               const Identifier &topic,
                                               const Checkpoint &checkpoint) {
    RethrowAsIggyException([this, &consumer, &stream, &topic, &checkpoint](ffi::ErrorInfo &error_info) {
        Handle()->store_consumer_position(stream.ToFfi(), topic.ToFfi(), consumer.ToFfi(), *checkpoint.inner_,
                                          error_info);
    });
}

void IggyBlockingClient::DeleteConsumerPosition(const Consumer &consumer,
                                                const Identifier &stream,
                                                const Identifier &topic,
                                                const Checkpoint &checkpoint) {
    RethrowAsIggyException([this, &consumer, &stream, &topic, &checkpoint](ffi::ErrorInfo &error_info) {
        Handle()->delete_consumer_position(stream.ToFfi(), topic.ToFfi(), consumer.ToFfi(), *checkpoint.inner_,
                                           error_info);
    });
}

std::optional<ConsumerOffsetInfo> IggyBlockingClient::GetConsumerOffset(
    const Consumer &consumer,
    const Identifier &stream,
    const Identifier &topic,
    const std::optional<std::uint32_t> partition_id) {
    return RethrowAsIggyException([this, &consumer, &stream, &topic, partition_id](ffi::ErrorInfo &error_info) {
        constexpr auto unspecified_partition_id = std::numeric_limits<std::uint32_t>::max();
        if (partition_id == unspecified_partition_id) {
            throw std::invalid_argument("partition_id cannot be the maximum std::uint32_t value");
        }
        const auto ffi_partition_id = partition_id.value_or(unspecified_partition_id);
        return FoundOrNone(Handle()->get_consumer_offset(stream.ToFfi(), topic.ToFfi(), ffi_partition_id,
                                                         consumer.ToFfi(), error_info),
                           &ConsumerOffsetInfo::FromFfi);
    });
}

void IggyBlockingClient::DeleteConsumerOffset(const Consumer &consumer,
                                              const Identifier &stream,
                                              const Identifier &topic,
                                              const std::optional<std::uint32_t> partition_id) {
    RethrowAsIggyException([this, &consumer, &stream, &topic, partition_id](ffi::ErrorInfo &error_info) {
        constexpr auto unspecified_partition_id = std::numeric_limits<std::uint32_t>::max();
        if (partition_id == unspecified_partition_id) {
            throw std::invalid_argument("partition_id cannot be the maximum std::uint32_t value");
        }
        const auto ffi_partition_id = partition_id.value_or(unspecified_partition_id);
        Handle()->delete_consumer_offset(stream.ToFfi(), topic.ToFfi(), ffi_partition_id, consumer.ToFfi(), error_info);
    });
}

ClientInfoDetails IggyBlockingClient::GetMe() {
    return RethrowAsIggyException(
        [this](ffi::ErrorInfo &error_info) { return ClientInfoDetails::FromFfi(Handle()->get_me(error_info)); });
}

std::optional<ClientInfoDetails> IggyBlockingClient::GetClient(std::uint32_t client_id) {
    return RethrowAsIggyException([this, client_id](ffi::ErrorInfo &error_info) {
        return FoundOrNone(Handle()->get_client(client_id, error_info), &ClientInfoDetails::FromFfi);
    });
}

std::vector<ClientInfo> IggyBlockingClient::GetClients() {
    return RethrowAsIggyException([this](ffi::ErrorInfo &error_info) {
        std::vector<ClientInfo> clients;
        auto ffi_clients = Handle()->get_clients(error_info);
        clients.reserve(ffi_clients.size());
        for (auto &client : ffi_clients) {
            clients.push_back(ClientInfo::FromFfi(std::move(client)));
        }
        return clients;
    });
}

std::vector<OptionSpec> IggyBlockingClient::DescribeOptions(OptionsScope scope) {
    return RethrowAsIggyException([this, scope](ffi::ErrorInfo &error_info) {
        const auto scope_name = to_string(scope);
        std::vector<OptionSpec> specs;
        auto ffi_specs = Handle()->describe_options(rust::String(scope_name.data(), scope_name.size()), error_info);
        specs.reserve(ffi_specs.size());
        for (auto &spec : ffi_specs) {
            specs.push_back(OptionSpec::FromFfi(std::move(spec)));
        }
        return specs;
    });
}

MetadataChanges IggyBlockingClient::GetMetadataChanges(const MetadataChangesQuery &query) {
    return RethrowAsIggyException([this, &query](ffi::ErrorInfo &error_info) {
        return MetadataChanges::FromFfi(Handle()->get_metadata_changes(query.ToFfi(), error_info));
    });
}

Stats IggyBlockingClient::GetStats() {
    return RethrowAsIggyException(
        [this](ffi::ErrorInfo &error_info) { return Stats::FromFfi(Handle()->get_stats(error_info)); });
}

void IggyBlockingClient::RetireGeoOrigin(const std::string &origin) {
    RethrowAsIggyException(
        [this, &origin](ffi::ErrorInfo &error_info) { Handle()->retire_geo_origin(origin, error_info); });
}

namespace detail {
struct SendStaging {
    std::vector<ffi::FlatMessageMeta> metas;
    std::vector<ffi::FlatHeaderMeta> headers;
    std::vector<std::uint8_t> header_bytes;
};

struct SendStagingCapacities {
    std::size_t metas_bytes;
    std::size_t headers_bytes;
    std::size_t header_bytes_capacity;
};

constexpr std::size_t kMaxRetainedSendStagingBytes = 4 * 1024 * 1024;
thread_local SendStaging tls_send_staging;

template <typename T>
void TrimStagingVector(std::vector<T> &vec) {
    vec.clear();
    if (vec.capacity() * sizeof(T) > kMaxRetainedSendStagingBytes) {
        std::vector<T>().swap(vec);
    }
}

struct SendStagingGuard {
    SendStaging &staging;
    ~SendStagingGuard() {
        TrimStagingVector(staging.metas);
        TrimStagingVector(staging.headers);
        TrimStagingVector(staging.header_bytes);
    }
};

SendStagingCapacities ThreadSendStagingCapacities() noexcept {
    return SendStagingCapacities{
        tls_send_staging.metas.capacity() * sizeof(ffi::FlatMessageMeta),
        tls_send_staging.headers.capacity() * sizeof(ffi::FlatHeaderMeta),
        tls_send_staging.header_bytes.capacity(),
    };
}
}  // namespace detail

SendMessagesResponse IggyBlockingClient::SendMessages(const Identifier &stream,
                                                      const Identifier &topic,
                                                      const Partitioning &partitioning,
                                                      const std::vector<IggyMessageToSend> &messages) {
    static const std::size_t kMaxPayloadSize = ffi::max_payload_size();

    return RethrowAsIggyException([this, &stream, &topic, &partitioning, &messages](ffi::ErrorInfo &error_info) {
        auto &staging = detail::tls_send_staging;
        const detail::SendStagingGuard trim_guard{staging};
        staging.metas.clear();
        staging.headers.clear();
        staging.header_bytes.clear();

        std::size_t total_payload_bytes = 0;
        std::size_t total_headers       = 0;
        std::size_t total_header_bytes  = 0;
        for (const auto &message : messages) {
            const auto payload_len = message.Payload().size();
            if (payload_len > kMaxPayloadSize) {
                ffi::validate_payload_size(payload_len);
            }
            if (payload_len > std::numeric_limits<std::size_t>::max() - total_payload_bytes) {
                ffi::validate_payload_size(std::numeric_limits<std::size_t>::max());
            }
            total_payload_bytes += payload_len;
            const auto &hdrs = message.UserHeaders();
            total_headers += hdrs.size();
            for (const auto &entry : hdrs) {
                total_header_bytes += entry.Key().Value().size() + entry.Value().Value().size();
            }
        }

        staging.metas.reserve(messages.size());
        if (total_headers > 0) {
            staging.headers.reserve(total_headers);
            staging.header_bytes.resize(total_header_bytes);
        }

        auto payload_buf  = ffi::new_send_payload_buffer(total_payload_bytes);
        auto payload_dest = payload_buf->as_mut_slice();

        std::size_t payload_offset = 0;
        std::size_t header_offset  = 0;
        for (const auto &message : messages) {
            const auto &payload          = message.Payload();
            const auto &hdrs             = message.UserHeaders();
            const std::size_t hdrs_start = staging.headers.size();
            if (!payload.empty()) {
                std::memcpy(payload_dest.data() + payload_offset, payload.data(), payload.size());
            }
            for (const auto &entry : hdrs) {
                const auto &key       = entry.Key();
                const auto &value     = entry.Value();
                const auto &key_bytes = key.Value();
                const auto &val_bytes = value.Value();
                const auto key_off    = header_offset;
                if (!key_bytes.empty()) {
                    std::memcpy(staging.header_bytes.data() + header_offset, key_bytes.data(), key_bytes.size());
                    header_offset += key_bytes.size();
                }
                const auto val_off = header_offset;
                if (!val_bytes.empty()) {
                    std::memcpy(staging.header_bytes.data() + header_offset, val_bytes.data(), val_bytes.size());
                    header_offset += val_bytes.size();
                }
                staging.headers.push_back(ffi::FlatHeaderMeta{
                    static_cast<std::uint8_t>(key.Kind()),
                    key_off,
                    key_bytes.size(),
                    static_cast<std::uint8_t>(value.Kind()),
                    val_off,
                    val_bytes.size(),
                });
            }
            staging.metas.push_back(ffi::FlatMessageMeta{
                absl::Uint128Low64(message.Id()),
                absl::Uint128High64(message.Id()),
                payload_offset,
                payload.size(),
                hdrs_start,
                hdrs.size(),
            });
            payload_offset += payload.size();
        }

        const auto part_kind  = partitioning.Kind();
        const auto &part_val  = partitioning.Value();
        const auto kind_str   = rust::Str(part_kind.data(), part_kind.size());
        const auto part_slice = rust::Slice<const std::uint8_t>(part_val.data(), part_val.size());

        return SendMessagesResponse::FromFfi(Handle()->send_batch_flat(
            stream.ToFfi(), topic.ToFfi(), kind_str, part_slice,
            rust::Slice<const ffi::FlatMessageMeta>(staging.metas.data(), staging.metas.size()), std::move(payload_buf),
            rust::Slice<const ffi::FlatHeaderMeta>(staging.headers.data(), staging.headers.size()),
            rust::Slice<const std::uint8_t>(staging.header_bytes.data(), staging.header_bytes.size()), error_info));
    });
}

void IggyBlockingClient::Ping() {
    RethrowAsIggyException([this](ffi::ErrorInfo &error_info) { Handle()->ping(error_info); });
}

std::chrono::microseconds IggyBlockingClient::HeartbeatInterval() {
    return RethrowAsIggyException([this] { return std::chrono::microseconds(Handle()->heartbeat_interval()); });
}

std::vector<std::uint8_t> IggyBlockingClient::Snapshot(const SnapshotCompression &compression,
                                                       const std::vector<SystemSnapshotType> &types) {
    return RethrowAsIggyException([this, &compression, &types](ffi::ErrorInfo &error_info) {
        rust::Vec<rust::String> ffi_types;
        ffi_types.reserve(types.size());
        for (const auto &snapshot_type : types) {
            ffi_types.push_back(rust::String(std::string(snapshot_type.SnapshotTypeValue())));
        }
        auto ffi_snapshot = Handle()->snapshot(std::string(compression.Value()), std::move(ffi_types), error_info);
        return std::vector<std::uint8_t>(ffi_snapshot.begin(), ffi_snapshot.end());
    });
}

std::vector<std::uint8_t> IggyBlockingClient::SendBinaryRequest(std::uint32_t code,
                                                                const std::vector<std::uint8_t> &payload) {
    return RethrowAsIggyException([this, code, &payload](ffi::ErrorInfo &error_info) {
        auto ffi_response = Handle()->send_binary_request(code, ToFfiBytes(payload), error_info);
        return std::vector<std::uint8_t>(ffi_response.begin(), ffi_response.end());
    });
}

std::vector<std::uint8_t> IggyBlockingClient::SendBinaryRequestToReplica(std::uint32_t code,
                                                                         const std::vector<std::uint8_t> &payload,
                                                                         std::uint8_t replica_id) {
    return RethrowAsIggyException([this, code, &payload, replica_id](ffi::ErrorInfo &error_info) {
        auto ffi_response = Handle()->send_binary_request_to_replica(code, ToFfiBytes(payload), replica_id, error_info);
        return std::vector<std::uint8_t>(ffi_response.begin(), ffi_response.end());
    });
}

void IggyBlockingClient::UpdatePermissions(const Identifier &user, const std::optional<Permissions> &permissions) {
    RethrowAsIggyException([this, &user, &permissions](ffi::ErrorInfo &error_info) {
        auto ffi_permissions = permissions ? permissions->ToFfi() : ffi::Permissions{};
        Handle()->update_permissions(user.ToFfi(), permissions.has_value(), std::move(ffi_permissions), error_info);
    });
}

void IggyBlockingClient::ChangePassword(const Identifier &user,
                                        std::string current_password,
                                        std::string new_password) {
    RethrowAsIggyException([this, &user, &current_password, &new_password](ffi::ErrorInfo &error_info) {
        Handle()->change_password(user.ToFfi(), current_password, new_password, error_info);
    });
}

IggyBlockingClient::IggyBlockingClient(ffi::Client *client) : client_(client) {
    if (client_ == nullptr) {
        throw IggyException("Could not create Iggy client");
    }
}

ffi::Client *IggyBlockingClient::Handle() const {
    if (client_ == nullptr) {
        throw IggyException("Cannot use a moved-from IggyBlockingClient");
    }
    return client_;
}

void IggyBlockingClient::Reset() noexcept {
    if (client_ == nullptr) {
        return;
    }

    ffi::Client *client{std::exchange(client_, nullptr)};
    ffi::delete_client(client);
}

std::string EncryptionKeyFingerprint(const std::vector<std::uint8_t> &key) {
    return RethrowAsIggyException([&key](ffi::ErrorInfo &error_info) {
        const auto fingerprint =
            ffi::encryption_key_fingerprint(rust::Slice<const std::uint8_t>(key.data(), key.size()), error_info);
        return std::string(fingerprint.data(), fingerprint.size());
    });
}

std::string EncryptionKeyFingerprint(const std::string &key_base64) {
    return RethrowAsIggyException([&key_base64](ffi::ErrorInfo &error_info) {
        const auto fingerprint =
            ffi::encryption_key_fingerprint_base64(rust::Str(key_base64.data(), key_base64.size()), error_info);
        return std::string(fingerprint.data(), fingerprint.size());
    });
}

MetadataChangeCursor MetadataChangeCursor::Parse(const std::string &text) {
    return RethrowAsIggyException([&text](ffi::ErrorInfo &error_info) {
        return FromFfi(ffi::parse_metadata_change_cursor(
            rust::Slice<const std::uint8_t>(reinterpret_cast<const std::uint8_t *>(text.data()), text.size()),
            error_info));
    });
}

MetadataCurrentPageToken MetadataCurrentPageToken::Parse(const std::string &text) {
    return RethrowAsIggyException([&text](ffi::ErrorInfo &error_info) {
        return FromFfi(ffi::parse_metadata_current_page_token(
            rust::Slice<const std::uint8_t>(reinterpret_cast<const std::uint8_t *>(text.data()), text.size()),
            error_info));
    });
}

void MetadataChangesQuery::Validate() const {
    RethrowAsIggyException(
        [this](ffi::ErrorInfo &error_info) { ffi::validate_metadata_changes_query(ToFfi(), error_info); });
}

std::vector<std::uint8_t> MetadataChangesQuery::ToBytes() const {
    return RethrowAsIggyException([this](ffi::ErrorInfo &error_info) {
        const auto bytes = ffi::encode_metadata_changes_query(ToFfi(), error_info);
        return std::vector<std::uint8_t>(bytes.begin(), bytes.end());
    });
}

MetadataChanges MetadataChanges::FromBytes(const std::vector<std::uint8_t> &payload) {
    return RethrowAsIggyException([&payload](ffi::ErrorInfo &error_info) {
        return FromFfi(
            ffi::decode_metadata_changes(rust::Slice<const std::uint8_t>(payload.data(), payload.size()), error_info));
    });
}

MetadataChangeRecord MetadataChangeRecord::FromBytes(const std::vector<std::uint8_t> &bytes) {
    return RethrowAsIggyException([&bytes](ffi::ErrorInfo &error_info) {
        return FromFfi(ffi::decode_metadata_change_record(rust::Slice<const std::uint8_t>(bytes.data(), bytes.size()),
                                                          error_info));
    });
}

MetadataCurrentItem MetadataCurrentItem::FromBytes(const std::vector<std::uint8_t> &bytes) {
    return RethrowAsIggyException([&bytes](ffi::ErrorInfo &error_info) {
        return FromFfi(
            ffi::decode_metadata_current_item(rust::Slice<const std::uint8_t>(bytes.data(), bytes.size()), error_info));
    });
}

IggyBlockingClient::Builder::Builder() = default;

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithServerAddress(std::string server_address) {
    if (server_address.empty()) {
        throw IggyException("Server address cannot be empty");
    }
    server_address_ = std::move(server_address);
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithAutoLogin(std::string username, std::string password) {
    if (username.empty() || password.empty()) {
        throw IggyException("Automatic login username and password cannot be empty");
    }
    auto_login_kind_     = ffi::AutoLoginKind::UsernamePassword;
    auto_login_username_ = std::move(username);
    auto_login_password_ = std::move(password);
    personal_access_token_.clear();
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithPersonalAccessToken(std::string token) {
    if (token.empty()) {
        throw IggyException("Personal access token cannot be empty");
    }
    auto_login_kind_       = ffi::AutoLoginKind::PersonalAccessToken;
    personal_access_token_ = std::move(token);
    auto_login_username_.clear();
    auto_login_password_.clear();
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithReconnectionMaxRetries(std::uint32_t retries) {
    reconnection_max_retries_ = retries;
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithoutReconnectionLimit() {
    reconnection_max_retries_.reset();
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithReconnectionInterval(std::chrono::microseconds interval) {
    if (interval.count() < 0) {
        throw IggyException("Reconnection interval cannot be negative");
    }
    reconnection_interval_micros_ = static_cast<std::uint64_t>(interval.count());
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithReestablishAfter(std::chrono::microseconds duration) {
    if (duration.count() < 0) {
        throw IggyException("Reestablish duration cannot be negative");
    }
    reestablish_after_micros_ = static_cast<std::uint64_t>(duration.count());
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithTlsEnabled(bool enabled) {
    tls_enabled_ = enabled;
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithTlsDomain(std::string domain) {
    if (domain.empty()) {
        throw IggyException("TLS domain cannot be empty");
    }
    tls_domain_ = std::move(domain);
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithTlsCaFile(std::string path) {
    if (path.empty()) {
        throw IggyException("TLS CA file cannot be empty");
    }
    tls_ca_file_ = std::move(path);
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithTlsCertificateValidation(bool enabled) {
    tls_validate_certificate_ = enabled;
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithNoDelay() {
    no_delay_ = true;
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithClientRack(std::string rack) {
    const auto is_space = [](const unsigned char character) { return std::isspace(character) != 0; };
    if (std::all_of(rack.begin(), rack.end(), is_space)) {
        throw IggyException("Client rack cannot be empty or whitespace-only");
    }
    client_rack_ = std::move(rack);
    return *this;
}

IggyBlockingClient::Builder &IggyBlockingClient::Builder::WithPendingOperations(std::uint64_t max_operations,
                                                                                std::uint64_t max_bytes) {
    if (max_operations == 0 || max_bytes == 0) {
        throw IggyException("Pending operation limits must be positive");
    }
    has_pending_operations_ = true;
    pending_max_operations_ = max_operations;
    pending_max_bytes_      = max_bytes;
    return *this;
}

IggyBlockingClient IggyBlockingClient::Builder::Build() const {
    return RethrowAsIggyException([this] {
        ffi::IggyClientConfig config{};
        config.server_address               = server_address_;
        config.auto_login_kind              = auto_login_kind_;
        config.username                     = auto_login_username_;
        config.password                     = auto_login_password_;
        config.personal_access_token        = personal_access_token_;
        config.has_reconnection_max_retries = reconnection_max_retries_.has_value();
        config.reconnection_max_retries     = reconnection_max_retries_.value_or(0);
        config.has_reconnection_interval    = reconnection_interval_micros_.has_value();
        config.reconnection_interval_micros = reconnection_interval_micros_.value_or(0);
        config.has_reestablish_after        = reestablish_after_micros_.has_value();
        config.reestablish_after_micros     = reestablish_after_micros_.value_or(0);
        config.tls_enabled                  = tls_enabled_;
        config.tls_domain                   = tls_domain_;
        config.tls_ca_file                  = tls_ca_file_;
        config.has_tls_validate_certificate = tls_validate_certificate_.has_value();
        config.tls_validate_certificate     = tls_validate_certificate_.value_or(false);
        config.no_delay                     = no_delay_;
        config.client_rack                  = client_rack_;
        config.has_pending_operations       = has_pending_operations_;
        config.pending_max_operations       = pending_max_operations_;
        config.pending_max_bytes            = pending_max_bytes_;
        return IggyBlockingClient(ffi::new_connection(std::move(config)));
    });
}

}  // namespace iggy
